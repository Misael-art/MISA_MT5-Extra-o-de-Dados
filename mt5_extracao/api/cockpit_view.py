"""Visão geral (cockpit, §11.3) no MT5 Plus: carteira com risco até o stop e a trava PARAR TUDO, em leitura.

Carteira é ``mt5x portfolio`` (``robots.portfolio.snapshot``) lida pela mesma ponte somente leitura da API quando o
terminal está conectado e, sem ele, ``mt5x portfolio --guardian`` (``portfolio.read_guardian``: o retrato que o
HDK_AccountGuardian grava em Common\\Files). A trava é o arquivo de parada que o HADOUKEN lê a cada ciclo
(``mt5_tools.kill_file``): enquanto existe, nenhum robô opera. Aqui ela só é lida; ligar e desligar seguem no
MT5 Extração (e PARAR TUDO no Plus chega com a F6). Nada aqui envia, altera ou cancela ordens.
"""
from .studies import StudyError


def _jsonable(value):
    from mt5_extracao.cli import _jsonable as convert
    return convert(value)


class _Bridge:
    """O módulo MetaTrader5 visto pela ponte da API: cada leitura passa pelo lock do gateway; queda vira erro."""

    READS = ("account_info", "positions_get", "orders_get", "symbol_info", "order_calc_profit")

    def __init__(self, gateway):
        self._gateway = gateway

    def __getattr__(self, name):
        if name not in self.READS:                      # só leituras: nenhuma função de envio ou checagem de ordem
            raise AttributeError(name)

        def read(*args, **kwargs):
            value, problem = self._gateway._call(name, *args, **kwargs)
            if problem:
                raise RuntimeError("A ponte do MT5 caiu durante a leitura da carteira; tente de novo.")
            return value
        return read


def portfolio(config, db, gateway) -> dict:
    """``mt5x portfolio`` pela ponte (terminal conectado) ou ``--guardian`` (retrato gravado), com a origem."""
    from mt5_extracao.robots import catalog, portfolio as core
    status = gateway.status() if gateway is not None else {"state": "indisponivel", "message": "Sem ponte do terminal."}
    if status.get("state") == "conectado":
        limit = config.getfloat("ROBOTS", "max_account_risk_pct", fallback=0.0)
        groups = config.get("ROBOTS", "account_exposure_groups", fallback="")
        try:
            data = core.snapshot(_Bridge(gateway), catalog.load_catalog(config, db), limit, groups)
        except (RuntimeError, ValueError) as error:
            return {"available": False, "source": "bridge", "portfolio": None, "message": str(error)}
        # A API não recalcula o risco. Usa a mesma fração e o mesmo limite da leitura oficial.
        totals = data["totals"]
        pct = totals["risk_pct"] if totals["risk_complete"] and totals["balance"] > 0 else None
        return {"available": True, "source": "bridge", "portfolio": _jsonable(data), "message": None,
                "login_text": str(data["login"]), "limit_pct": limit or None, "risk_pct": pct,
                "risk_money": totals["risk_open"] + totals["risk_pending"] if totals["risk_complete"] else None}
    data = core.read_guardian(config)
    if data is not None:
        components = [data.get(k) for k in ("risk_open", "risk_pending")]
        complete = data.get("risk_complete") is True and all(type(n) in (float, int) for n in components)
        return {"available": True, "source": "guardian", "portfolio": _jsonable(data),
                "login_text": str(data.get("login") or ""), "risk_money": sum(components) if complete else None,
                "message": f"Terminal indisponível; retrato do HDK_AccountGuardian gravado em {data.get('updated')} "
                           "(horário do servidor)."}
    return {"available": False, "source": None, "portfolio": None,
            "message": f"{status.get('message') or 'Terminal indisponível.'} Sem retrato do HDK_AccountGuardian."}


def kill_switch(config) -> dict:
    """A trava PARAR TUDO do HADOUKEN: o arquivo de parada existe? (Só leitura.)"""
    from mt5_extracao.robots import mt5_tools
    try:
        path = mt5_tools.kill_file(config)
    except (OSError, ValueError) as error:
        return {"known": False, "active": None, "message": str(error)}
    active = path.exists()
    return {"known": True, "active": active,
            "message": "PARAR TUDO está ligado: nenhum robô opera enquanto o arquivo de parada existir."
            if active else "Trava PARAR TUDO desligada."}


def cockpit(config, db, gateway) -> dict:
    if config is None:
        raise StudyError("config_indisponivel", "Configuração indisponível.", 503)
    from datetime import datetime, timezone
    return {"portfolio": portfolio(config, db, gateway), "kill_switch": kill_switch(config),
            "checked_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
