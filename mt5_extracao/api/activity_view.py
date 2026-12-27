"""Atividade no MT5 Plus (§11.9): fila de trabalhos, retrato do projeto, auditoria e catálogo de comandos.

Trabalhos são os cálculos em segundo plano que esta sessão da API já executa (estudo do Laboratório, Filtro C de
Validar, execução de plano de Campanhas, lote de Backtests, bateria da Minha base e materialização de características), cada um com seu progresso e cancelamento; a fila só os reúne. Retrato é
``mt5x status`` (``agent.status``), auditoria é ``mt5x audit [--mt5] [--fail-on]`` (``audit.run_audit``) e o catálogo
é ``mt5x commands`` (``automation.catalog.command_tree``), com o mesmo objeto ``data`` da CLI. A consulta da conta
para a auditoria lê o terminal pela mesma ponte somente leitura do restante da API. Nada aqui envia ordem.
"""
import time

from .studies import StudyError

ACTIVE = ("na_fila", "executando")
KINDS = {"estudo": "Estudo do Laboratório", "validacao": "Validação (Filtro C)", "campanha": "Campanha (plano de TFs)",
         "lote": "Lote de backtests", "bateria": "Bateria da Minha base",
         "caracteristicas": "Materialização de características", "extracao": "Atualização incremental do MT5"}
WHERE = {"estudo": "Laboratório › Analisar", "validacao": "Laboratório › Validar e comparar",
         "campanha": "Laboratório › Validar e comparar › Campanhas", "lote": "Backtests",
         "bateria": "Dados › Minha base", "caracteristicas": "Laboratório › Características", "extracao": "Dados › Histórico de barras do MT5"}
LINKS = {"estudo": "#/laboratorio?aba=analisar", "validacao": "#/laboratorio?destino=validar",
         "campanha": "#/laboratorio?destino=validar", "lote": "#/backtests",
         "bateria": "#/dados", "caracteristicas": "#/laboratorio?aba=analisar", "extracao": "#/dados"}


def _jsonable(value):
    from mt5_extracao.cli import _jsonable as convert
    return convert(value)


def _title(kind: str, job: dict) -> str:
    if kind in ("estudo", "extracao"):
        request = job.get("request") or {}
        if kind == "extracao" and request.get("symbols"):
            return f"{len(request['symbols'])} ativos · {request['timeframe']}"
        return f"{request.get('symbol', '?')} {request.get('timeframe', '?')}"
    if kind == "validacao":
        request = job.get("request") or {}
        return (f"{request.get('timeframe', '?')} · {len(request.get('symbols') or [])} ativo(s) × "
                f"{len(request.get('strategies') or [])} estratégia(s)")
    if kind == "lote":
        request = job.get("request") or {}
        return (f"{len(request.get('robots') or [])} robô(s) × {len(request.get('symbols') or [])} ativo(s) × "
                f"{len(request.get('timeframes') or [])} TF(s) · lote {str(job.get('batch_id', ''))[:12]}")
    if kind == "bateria":
        request = job.get("request") or {}
        return (f"{len(request.get('series') or [])} série(s) × {len(request.get('robots') or [])} robô(s) · "
                f"lote {str(job.get('batch_id', ''))[:12]}")
    if kind == "caracteristicas":
        request = job.get("request") or {}
        chosen = request.get("features")
        return (f"{request.get('symbol', '?')} {request.get('timeframe', '?')} · "
                f"{f'{len(chosen)} característica(s)' if chosen else 'registry inteiro'}")
    return f"Plano {str(job.get('batch_id', ''))[:12]} · {job.get('robot', '?')}"


def _row(kind: str, job: dict, now: float) -> dict:
    current = job.get("completed") if kind == "campanha" else job.get("current")
    running = job["state"] in ACTIVE
    error = job.get("error") or {}
    return {"kind": kind, "kind_label": KINDS[kind], "where": WHERE[kind], "link": LINKS[kind], "job_id": job["job_id"],
            "title": _title(kind, job), "state": job["state"],
            "stage": job.get("stage") if kind != "campanha" else job["state"],
            "current": current, "total": job.get("total"), "active": running,
            "cancel_requested": kind == "extracao" and job.get("cancel_requested", False),
            "elapsed_s": round(now - job["created"], 1) if running else job.get("elapsed_s"),
            "message": error.get("message")}


def jobs(registries: dict) -> list:
    """Trabalhos desta sessão da API, ativos primeiro e depois os mais recentes."""
    now = time.monotonic()
    rows = []
    for kind, registry in registries.items():
        for job in registry.items():
            rows.append((job["created"], _row(kind, job, now)))
    rows.sort(key=lambda item: (not item[1]["active"], -item[0]))
    return [row for _, row in rows]


def cancel(registries: dict, kind: str, job_id: str) -> dict:
    registry = registries.get(kind)
    if registry is None:
        raise StudyError("tipo_invalido", f"Tipo de trabalho desconhecido: {kind}.", 400)
    job = registry.cancel(job_id)
    if job is None:
        raise StudyError("trabalho_ausente", "Trabalho não encontrado (a prévia foi reiniciada?).", 404)
    return _row(kind, job, time.monotonic())


def status(config, db) -> dict:
    """``mt5x --json status`` (data): base, robôs, validações e próximas ações sugeridas."""
    from mt5_extracao import agent
    return _jsonable(agent.status(config, db))


def account_for_audit(gateway):
    """A conta como ``connector.account_summary()`` da CLI (login, servidor, demo), lida pela ponte somente leitura."""
    if gateway is None:
        return None, "Sem ponte do terminal nesta sessão."
    state = gateway.status(fresh=True)
    account = state.get("account")
    if not account:
        return None, state.get("message") or "Terminal sem conta conectada."
    return {"login": account.get("login", ""), "server": account.get("server", "") or "",
            "demo": account.get("trade_mode") == "DEMO"}, None


def audit(config, db, fail_on: str, account=None, account_note=None) -> dict:
    """``mt5x --json audit [--fail-on]`` (data), com a conta já lida quando a tela pediu ``--mt5``."""
    from mt5_extracao import audit as audit_core
    from mt5_extracao.cli import PROJECT_ROOT
    if fail_on not in audit_core.SEVERITIES[:4]:
        raise StudyError("gravidade_invalida", "Gravidade mínima deve ser crítico, alto, médio ou baixo.", 400)
    findings = audit_core.run_audit(PROJECT_ROOT, config, db, account)
    blocking = audit_core.failures(findings, fail_on)
    data = {"summary": audit_core.summarize(findings), "findings": [f.to_dict() for f in findings],
            "blocking": [f.id for f in blocking]}
    data = _jsonable(data)
    data["fail_on"] = fail_on
    data["account_note"] = account_note
    return data


def commands() -> dict:
    """``mt5x --json commands`` (data): lido do próprio analisador da CLI."""
    from mt5_extracao.automation.catalog import command_tree
    tree = command_tree()
    return _jsonable({"commands": tree["subcommands"], "exit_codes": {"0": "sucesso", "1": "falha", "2": "uso incorreto"},
                      "global_flags": ["--config", "--db", "--json", "-v"], "schema_version": 1,
                      "global_arguments": tree["arguments"]})
