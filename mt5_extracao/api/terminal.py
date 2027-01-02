"""Leitura do terminal MT5 para o MT5 Plus, somente leitura (INV-1, INV-2, INV-3).

O acesso passa pelo backend único (`mt5_backend.get_mt5`): no Windows, o pacote MetaTrader5; no Linux, a ponte
RPyC restrita. Esta camada **não inicializa** o terminal por conta própria: ela só anexa à sessão que a ponte já
tem. Conectar (que pode abrir o terminal) é ação explícita do usuário, delegada ao `MT5Connector` existente.

Estados devolvidos por `status()`:

- ``backend_ausente``: pacote MetaTrader5 ou ponte não configurados/indisponíveis;
- ``terminal_desconectado``: a ponte responde, mas nenhum terminal está inicializado nela;
- ``conectado``: terminal e conta lidos agora.
"""
from __future__ import annotations

import datetime as _dt
import logging
import math
import threading
import time
from typing import Callable, Optional

log = logging.getLogger(__name__)

UNAVAILABLE, DISCONNECTED, CONNECTED = "backend_ausente", "terminal_desconectado", "conectado"
READ_OK, READ_EMPTY, READ_UNAVAILABLE, READ_FAILED = "ok", "vazio", "indisponivel", "falha"
TRADE_MODES = {0: "DEMO", 1: "CONCURSO", 2: "REAL"}
MARGIN_MODES = {0: "netting", 1: "exchange", 2: "hedging"}
DEAL_TYPES = {0: "compra", 1: "venda", 2: "saldo", 3: "crédito", 4: "cobrança", 5: "correção", 6: "bônus",
              7: "comissão", 8: "comissão diária", 9: "comissão mensal", 10: "comissão de agente diária",
              11: "comissão de agente mensal", 12: "juros", 13: "compra cancelada", 14: "venda cancelada",
              15: "dividendo", 16: "dividendo franqueado", 17: "imposto"}
DEAL_ENTRIES = {0: "entrada", 1: "saída", 2: "reversão", 3: "saída por posição oposta"}
ACCOUNT_FIELDS = ("login", "server", "name", "company", "currency", "leverage", "balance", "equity", "margin",
                  "margin_free", "margin_level", "profit", "credit")
POSITION_FIELDS = ("ticket", "time", "time_msc", "type", "magic", "identifier", "volume", "price_open", "sl", "tp",
                   "price_current", "swap", "profit", "symbol", "comment")
ORDER_FIELDS = ("ticket", "time_setup", "time_setup_msc", "type", "state", "magic", "volume_initial",
                "volume_current", "price_open", "sl", "tp", "price_current", "price_stoplimit", "symbol", "comment",
                "type_time", "time_expiration")
HISTORY_ORDER_FIELDS = ORDER_FIELDS + ("time_done", "time_done_msc", "type_filling", "position_id",
                                       "position_by_id", "reason", "external_id")
DEAL_FIELDS = ("ticket", "order", "time", "time_msc", "type", "entry", "magic", "position_id", "reason", "volume",
               "price", "commission", "swap", "profit", "fee", "symbol", "comment", "external_id")


def _valid_history_order(row):
    ticket, state, volume = row.get("ticket"), row.get("state"), row.get("volume_initial")
    return (type(ticket) is int and 0 < ticket <= 2**63 - 1 and type(state) is int
            and type(volume) in (int, float) and math.isfinite(volume) and volume >= 0
            and any(type(row.get(field)) is int and 0 < row[field] < 2**63 // 1000
                    for field in ("time_done_msc", "time_done", "time_setup_msc", "time_setup")))


def _plain(value):
    if hasattr(value, "item") and not isinstance(value, (int, float, str, bool)):
        return value.item()
    return value


def _fields(obj, names) -> dict:
    return {name: _plain(getattr(obj, name, None)) for name in names}


def _native(obj, names) -> dict:
    """Todos os campos que o MT5 entregou (``_asdict`` da namedtuple), com os conhecidos garantidos.
    Campo conhecido ausente fica None (nunca zero)."""
    out = _fields(obj, names)
    asdict = getattr(obj, "_asdict", None)
    extra = None
    if callable(asdict):
        try:
            extra = dict(asdict())
        except Exception:       # netref da ponte sem _asdict utilizável: ficam os campos conhecidos
            extra = None
    elif hasattr(obj, "__dict__"):
        extra = dict(vars(obj))
    for key, value in (extra or {}).items():
        if isinstance(key, str) and not key.startswith("_"):
            out[key] = _plain(value)
    return out


def _plain_error(value):
    try:
        return tuple(_plain(v) for v in value)
    except TypeError:
        return _plain(value)


class TerminalGateway:
    """Leitor do terminal com estado em cache curto, seguro para várias conexões da API."""

    def __init__(self, config_path: str, provider: Optional[Callable] = None,
                 connector_factory: Optional[Callable] = None, cache_seconds: float = 0.5):
        self.config_path = config_path
        self._provider = provider
        self._connector_factory = connector_factory
        self._lock = threading.RLock()
        self._cache_seconds = cache_seconds
        self._status_cache = (0.0, None)
        self.last_error: Optional[str] = None

    # --- backend ------------------------------------------------------------------------------------

    def _mt5(self):
        if self._provider is not None:
            return self._provider()
        from mt5_extracao import mt5_backend
        return mt5_backend.available_mt5(self.config_path, self._backend_reachable)

    def _backend_reachable(self) -> bool:
        """Confere, sem log, se vale chamar o backend (evita um erro no log por segundo enquanto ele falta):
        com a ponte ligada no config, a porta precisa responder; sem ponte, o pacote MetaTrader5 precisa existir."""
        import configparser
        import importlib.util
        import socket
        config = configparser.ConfigParser(interpolation=None)
        config.read(self.config_path, encoding="utf-8")
        if not config.getboolean("BRIDGE", "enabled", fallback=False):
            return importlib.util.find_spec("MetaTrader5") is not None
        host = config.get("BRIDGE", "host", fallback="127.0.0.1")
        port = config.getint("BRIDGE", "port", fallback=18812)
        try:
            with socket.create_connection((host, port), timeout=0.3):
                return True
        except OSError:
            return False

    def _forget_backend(self):
        if self._provider is None:
            from mt5_extracao import mt5_backend
            mt5_backend.reset()

    def _call(self, name, *args, **kwargs):
        """Chama uma função de leitura; queda da ponte vira estado, não exceção para a rota."""
        mt5 = self._mt5()
        if mt5 is None:
            return None, UNAVAILABLE
        try:
            with self._lock:
                return getattr(mt5, name)(*args, **kwargs), None
        except Exception as error:      # ponte caiu no meio: esquece a conexão e informa
            self.last_error = f"{name}: {error}"
            log.warning("Leitura %s do MT5 falhou: %s", name, error)
            self._forget_backend()
            return None, UNAVAILABLE

    # --- estado --------------------------------------------------------------------------------------

    def status(self, fresh: bool = False) -> dict:
        now = time.monotonic()
        cached_at, cached = self._status_cache
        if not fresh and cached is not None and now - cached_at < self._cache_seconds:
            return cached
        result = self._read_status()
        self._status_cache = (now, result)
        return result

    def status_for_directory(self, directory: str) -> dict:
        """Leitura sem cache. A instalação precisa conferir antes de ler a conta."""
        return self._read_status(directory)

    def _read_status(self, directory=None) -> dict:
        checked = _dt.datetime.now(_dt.timezone.utc).isoformat(timespec="seconds")
        info, problem = self._call("terminal_info")
        if problem == UNAVAILABLE:
            return {"state": UNAVAILABLE, "checked_at": checked, "terminal": None, "account": None,
                    "message": "Terminal indisponível: a ponte do MT5 (ou o pacote MetaTrader5) não respondeu. "
                               "No Linux, inicie o MT5 Extração ou ./scripts/mt5-bridge.sh start."}
        if info is None or getattr(info, "connected", None) is False:
            return {"state": DISCONNECTED, "checked_at": checked, "terminal": None, "account": None,
                    "message": "Terminal indisponível: a ponte responde, mas nenhum terminal está conectado a ela."}
        if directory is not None:
            from pathlib import PureWindowsPath
            if PureWindowsPath(getattr(info, "path", "") or "") != PureWindowsPath(directory):
                raise ValueError("O diretório do terminal diverge do cadastro.")
        account_raw, problem = self._call("account_info")
        account = None
        if account_raw is not None:
            account = _fields(account_raw, ACCOUNT_FIELDS)
            account["login_text"] = str(account["login"]) if account["login"] else None
            mode = _plain(getattr(account_raw, "trade_mode", None))
            margin = _plain(getattr(account_raw, "margin_mode", None))
            account["trade_mode"] = TRADE_MODES.get(mode, "desconhecido")
            account["margin_mode"] = MARGIN_MODES.get(margin, "desconhecido")
            account["trade_allowed"] = _plain(getattr(account_raw, "trade_allowed", None))
        terminal = {name: _plain(getattr(info, name, None)) for name in
                    ("name", "company", "connected", "trade_allowed", "build", "ping_last", "community_account")}
        return {"state": CONNECTED, "checked_at": checked, "terminal": terminal, "account": account,
                "message": "Conectado (somente leitura)." if account else "Terminal sem conta conectada."}

    def connected(self) -> bool:
        return self.status()["state"] == CONNECTED

    # --- leituras ------------------------------------------------------------------------------------

    def _rows(self, name, fields, *args, **kwargs):
        """Lista de linhas, ou None quando o terminal não devolveu dado (queda ou None do MT5): None nunca vira []."""
        result = self.read(name, fields, *args, **kwargs)
        return result["rows"] if result["state"] in (READ_OK, READ_EMPTY) else None

    def read(self, name, fields, *args, **kwargs) -> dict:
        """Leitura com estado explícito:

        - ``ok`` / ``vazio``: o terminal respondeu com linhas / com uma coleção vazia (consulta saudável);
        - ``indisponivel``: o terminal não está conectado ou devolveu None (``last_error`` do MT5 anexado);
        - ``falha``: a chamada levantou erro (ponte caiu no meio).
        """
        if not self.connected():
            return {"state": READ_UNAVAILABLE, "rows": None, "error": "terminal não conectado"}
        rows, problem = self._call(name, *args, **kwargs)
        if problem:
            return {"state": READ_FAILED, "rows": None, "error": self.last_error or "a ponte do MT5 não respondeu"}
        if rows is None:
            code = self._last_error()
            return {"state": READ_UNAVAILABLE, "rows": None,
                    "error": f"o terminal devolveu None em {name} (last_error={_plain_error(code)})"}
        out = [_native(row, fields) for row in rows]
        return {"state": READ_OK if out else READ_EMPTY, "rows": out, "error": None}

    def positions(self):
        return self._rows("positions_get", POSITION_FIELDS)

    def orders(self):
        return self._rows("orders_get", ORDER_FIELDS)

    def history_orders(self, date_from: _dt.datetime, date_to: _dt.datetime) -> dict:
        """Preserva o estado da consulta e os campos nativos da ordem finalizada."""
        result = self.read("history_orders_get", HISTORY_ORDER_FIELDS, date_from, date_to)
        if result["state"] != READ_OK:
            return result
        rows = result["rows"]
        valid = [row for row in rows if _valid_history_order(row)]
        if len(valid) == len(rows):
            return result
        return {"state": "parcial", "rows": valid, "read": len(rows),
                "error": f"{len(rows) - len(valid)} ordem(ns) sem ticket, estado, horário ou volume inicial válido"}

    def deals(self, date_from: _dt.datetime, date_to: _dt.datetime) -> dict:
        """Histórico de deals com estado (ver `read`) e todos os campos nativos que o MT5 entregou."""
        return self.read("history_deals_get", DEAL_FIELDS, date_from, date_to)

    def _last_error(self):
        mt5 = self._mt5()
        try:
            with self._lock:
                return mt5.last_error() if mt5 is not None and hasattr(mt5, "last_error") else None
        except Exception:
            return None

    def account_identity(self):
        """(login, servidor) lidos agora do terminal, ou None se indeterminado."""
        account = (self.status(fresh=True).get("account") or {})
        login, server = account.get("login"), account.get("server")
        if login in (None, 0, "") or not server:
            return None
        return int(login), str(server)

    def symbols(self, visible_only: bool = True):
        if not self.connected():
            return None
        if visible_only:
            from mt5_extracao import mt5_backend
            with self._lock:
                backend = self._mt5()
                if isinstance(backend, mt5_backend.RemoteMT5):
                    try:
                        rows = backend.visible_symbols()
                        if rows is None:
                            return None
                        if rows is not NotImplemented:
                            return [dict(name=name, description=_plain(desc), path=_plain(path), digits=_plain(digits))
                                    for name, desc, path, digits in rows]
                    except Exception as exc:
                        log.warning("Consulta do catálogo interrompida (%s).", type(exc).__name__)
                        self._forget_backend()
                        return None
        rows, problem = self._call("symbols_get")
        if problem or rows is None:
            return None
        out = []
        for row in rows:
            if visible_only and getattr(row, "visible", True) is False:
                continue
            out.append({"name": row.name, "description": _plain(getattr(row, "description", "")),
                        "path": _plain(getattr(row, "path", "")), "digits": _plain(getattr(row, "digits", None))})
        return out

    def rates(self, symbol: str, timeframe_value: int, count: int, *, start_pos: int = 0, visible_only=False):
        if not self.connected():
            return None
        if visible_only:
            info, problem = self._call("symbol_info", symbol)
            if problem or getattr(info, "name", None) != symbol or not getattr(info, "visible", False):
                return None
        else:
            selected, problem = self._call("symbol_select", symbol, True)
            if problem or selected is False:
                return None
        data, problem = self._call("copy_rates_from_pos", symbol, timeframe_value, start_pos, int(count))
        if problem or data is None:
            return None
        return data

    def ticks_between(self, symbol, start, end):
        """copy_ticks_range inclui a borda direita. O extrator escolhe os milissegundos de cada bloco."""
        first = int(start.replace(tzinfo=_dt.timezone.utc).timestamp())
        last = int(end.replace(tzinfo=_dt.timezone.utc).timestamp())
        flags = getattr(self._mt5(), "COPY_TICKS_ALL", None)
        if flags is None:
            return None
        data, problem = self._call("copy_ticks_range", symbol, first, last, flags)
        return None if problem else data

    def rates_between(self, symbol, timeframe_value, start, end):
        """Lê um intervalo inclusivo usando a mesma coordenada de tempo retornada pelo MT5."""
        first = int(start.replace(tzinfo=_dt.timezone.utc).timestamp())
        last = int(end.replace(tzinfo=_dt.timezone.utc).timestamp())
        data, problem = self._call("copy_rates_range", symbol, timeframe_value, first, last)
        return None if problem else data

    def read_market(self, symbol, read, *, grouped=None):
        """Uma passagem pelo backend por amostra. Nunca inicia o MT5 nem seleciona o ativo.

        A sessão e o contrato não vêm da tela. A segunda conferência continua
        obrigatória mesmo em leituras curtas, sem reutilizar o cache de status.
        Com read=None, só tentar o agrupamento da ponte. Na ausência desse
        recurso, o chamador faz cada consulta normal no seu próprio intervalo.
        """
        from .simulation import SimulationError

        def identity(mt5):
            if not getattr(mt5.terminal_info(), "connected", False):
                return None
            account = mt5.account_info()
            if not getattr(account, "login", None) or not getattr(account, "server", None):
                return None
            return int(account.login), str(account.server)

        with self._lock:
            try:
                from mt5_extracao import mt5_backend
                mt5 = self._mt5()
                if grouped is not None and isinstance(mt5, mt5_backend.RemoteMT5):
                    batch = grouped(mt5)
                    if batch is not NotImplemented:
                        return batch
                if read is None:
                    return NotImplemented
                before = identity(mt5) if mt5 is not None else None
                if not before:
                    return None
                info = mt5.symbol_info(symbol)
                if (getattr(info, "name", None) != symbol or getattr(info, "custom", True)
                        or not getattr(info, "visible", False)):
                    return None
                value = read(mt5, before, info)
                return value if before == identity(mt5) else None
            except SimulationError:
                raise
            except (AttributeError, IndexError, KeyError, ArithmeticError, TypeError, ValueError):
                return None
            except Exception as error:
                # A exceção remota pode incluir dados da instalação e da conta.
                self.last_error = "Falha na leitura do mercado."
                log.warning("Leitura do mercado interrompida (%s).", type(error).__name__)
                self._forget_backend()
                return None

    def release_depth(self, backend, symbol):
        # Liberar no backend que aceitou a assinatura, jamais no de uma
        # nova sessão. Não inicializar o terminal na saída da tela.
        with self._lock:
            try:
                if backend.market_book_release(symbol):
                    return
            except Exception:
                pass  # A ponte também pode ter sido encerrada durante a leitura.
            log.warning("O terminal não confirmou a liberação do livro de ofertas.")

    def chart_observation(self, symbol, timeframe_value, *, count=180):
        """Leitura completa para o ensaio, curta para a cotação e a vela em formação."""
        def observe(mt5, owner, info):
            rates = mt5.copy_rates_from_pos(symbol, timeframe_value, 0, count) if count else ()
            if rates is None or len(rates) < min(18, count):
                return None
            tick = mt5.symbol_info_tick(symbol)
            if tick is None:
                return None
            return owner, tick, getattr(info, "trade_tick_size", None), rates

        def grouped(mt5):
            if count not in (0, 1, 180):
                return NotImplemented
            return mt5.chart_sample(symbol, timeframe_value, count)
        return self.read_market(symbol, observe, grouped=grouped)

    def diagnostic_observation(self, symbol):
        """Lê a identidade atual duas vezes e retorna só os campos públicos do diagnóstico."""
        with self._lock:
            raw, problem = self._call("account_info")
            if problem or not getattr(raw,"login",None):
                raise ValueError("Confira a conexão com a conta DEMO.")
            terms = _fields(raw,("server","currency","leverage"))
            return self.portfolio_observation(symbol,terms,expected_owner=raw.login)[1]

    def portfolio_observation(self, symbol, terms, *, expected_owner=None):
        """Somente identidade DEMO e propriedades do ativo. Nunca envia ordens ou muda de conta."""
        from mt5_extracao.laboratory.ultra_market import CONTRACT
        with self._lock:
            def current():
                raw, problem = self._call("account_info")
                attrs = ("login","server","currency","trade_mode","leverage","margin_mode","currency_digits")
                account = _fields(raw,attrs)
                if (problem or not account["login"] or account["trade_mode"] != 0 or account["margin_mode"] != 2
                        or account["currency_digits"] != 2 or (expected_owner and expected_owner!=account["login"]) or
                        any(not terms.get(k) or terms[k]!=account[k] for k in ("currency","leverage","server"))):
                    raise ValueError("O passe exige a mesma conta DEMO hedging, servidor, moeda e alavancagem.")
                return account
            before = current()
            info, problem = self._call("symbol_info",symbol)
            data = _fields(info,CONTRACT)
            if (problem or before!=current() or getattr(info,"name",None)!=symbol or getattr(info,"custom",True)
                    or any(type(x) not in (float,int) or not math.isfinite(x) for x in data.values())):
                raise ValueError("Confira o ativo nativo e as propriedades do mercado no terminal da conta DEMO.")
            return before["login"], dict(source=dict(mode="demo",server=before["server"]),
                    account={k:before[k] for k in ("currency","leverage","margin_mode","currency_digits")},
                    contract=dict(current=data))

    def contract_observation(self, symbol, owner):
        """Uma leitura serializada, sem selecionar símbolo, trocar a conta ou enviar ordem."""
        from .contracts_view import observe

        with self._lock:
            def read(name, *args):
                value, problem = self._call(name, *args)
                if problem:
                    raise ValueError("Ponte indisponível durante a conferência do contrato.")
                return value

            account = self.status(fresh=True).get("account") or {}
            keys = ("login", "server", "currency", "leverage")
            if not owner or any(account.get(k) != owner.get(k) for k in keys):
                raise ValueError("A conta do MT5 mudou. Confira a instância antes de atualizar.")
            observed = observe(symbol, account, read)
            final = self.status(fresh=True).get("account") or {}
            if any(account.get(k) != final.get(k) for k in keys):
                raise ValueError("A conta do MT5 mudou durante a leitura. Contrato descartado.")
            return observed

    def cash_contract(self, symbol, owner):
        """Confirmação positiva do lote padrão da B3, sem inferir praça pelo ticker."""
        with self._lock:
            info, problem = self._call("symbol_info", symbol)
            return bool(not problem and info and getattr(info, "name", None) == symbol
                        and getattr(info, "exchange", "") in ("B3", "BVMF", "BOVESPA")
                        and getattr(info, "currency_profit", "") == "BRL"
                        and getattr(info, "trade_contract_size", None) == 1
                        and getattr(info, "trade_tick_size", None) == .01
                        and getattr(info, "volume_min", None) == getattr(info, "volume_step", None) == 100
                        and self.account_identity() == owner)

    def symbol_is_observed(self, symbol):
        info, problem = self._call("symbol_info", symbol)
        return not problem and getattr(info, "custom", None) is False and getattr(info, "name", None) == symbol

    # --- conexão explícita ---------------------------------------------------------------------------

    def connect(self) -> dict:
        """Conecta com o `MT5Connector` existente (pode abrir o terminal no Wine). Sem ordens."""
        if self._connector_factory is not None:
            connector = self._connector_factory()
        else:
            from mt5_extracao.mt5_connector import MT5Connector
            connector = MT5Connector(config_path=self.config_path)
        ok = bool(connector.initialize())
        self._status_cache = (0.0, None)
        mode = getattr(connector, "connection_mode", "")
        return {"connected": ok, "mode": mode, "status": self.status(fresh=True)}
