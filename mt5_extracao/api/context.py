"""Contexto da API do MT5 Plus: configuração, base, terminal e leituras dos serviços existentes.

Cada função aqui chama um serviço que já existe (base, registro de indicadores, catálogo de robôs, estatística,
logs) e só converte o resultado para JSON. Nenhum cálculo financeiro novo vive na tela (INV-9).
"""
from __future__ import annotations

import collections
import configparser
import datetime as _dt
import json
import logging
import os
import re
import threading
import time
import uuid
from pathlib import Path
from typing import NamedTuple, Optional

log = logging.getLogger(__name__)

PRODUCT = "MT5 Plus"
API_VERSION = "0.1.0"
SECRET_HINTS = ("pass", "senha", "token", "secret", "segredo", "key", "chave", "credential", "login")
LOG_LINE = re.compile(r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}),\d+ - ([\w.]+) - (\w+) - (.*)$")
MAX_BARS = 5000


def _release_sha():
    from mt5_extracao.bootstrap import paths

    try:
        manifest = json.loads((paths.PROJECT_ROOT / "mt5x-release.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    sha = manifest.get("app") if isinstance(manifest, dict) else None
    return sha if isinstance(sha, str) and re.fullmatch(r"[0-9a-f]{40}", sha) else None


class Events:
    """Trilha da sessão da API (tópico ``activity``): sequência monotônica, gravada no log antes de publicar."""

    def __init__(self, size: int = 500):
        self._items = collections.deque(maxlen=size)
        self._seq = 0
        self._lock = threading.Lock()

    def add(self, kind: str, message: str, level: str = "INFO", *, reference=None) -> dict:
        logging.getLogger("mt5_extracao.api.events").log(getattr(logging, level, logging.INFO),
                                                         "%s: %s", kind, message)
        with self._lock:
            self._seq += 1
            local = _dt.datetime.now().astimezone()
            item = {"seq": self._seq, "time": local.isoformat(timespec="seconds"), "kind": kind,
                    "level": level, "message": message}
            if reference is not None:
                item["reference"] = dict(reference)
            self._items.append(item)
            return item

    def since(self, seq: int = 0) -> tuple:
        with self._lock:
            oldest = self._items[0]["seq"] if self._items else self._seq + 1
            gap = seq > 0 and (seq + 1 < oldest or seq > self._seq)
            after = 0 if gap else seq
            return [item for item in self._items if item["seq"] > after], gap, self._seq

    @property
    def seq(self) -> int:
        return self._seq


def _plain(value):
    if isinstance(value, (_dt.datetime, _dt.date)):
        return value.isoformat()
    if hasattr(value, "item") and not isinstance(value, (int, float, str, bool)):
        return value.item()
    return value


def redact(name: str, value: str) -> str:
    return "••• (protegido)" if any(hint in name.lower() for hint in SECRET_HINTS) and value else value


def _price_bars(frame, times):
    volumes = frame.get("tick_volume")
    if volumes is None:
        volumes = [float("nan")] * len(frame)
    return [{"time": t, "open": float(o), "high": float(h), "low": float(l), "close": float(c),
             "volume": float(v) if v == v else None}
            for t, o, h, l, c, v in zip(times, frame["open"], frame["high"], frame["low"], frame["close"], volumes)]


class _ClosedStudies(NamedTuple):
    revision: str
    payload: str


def _closed_study_key(frame, symbol, timeframe, wanted):
    """Somente séries fechadas do terminal. Uma correção antiga também invalida o cálculo."""
    # A entrada vem do DataFrame criado por bars() a partir do MT5, com índice posicional.
    # Limitar o volume por entrada mesmo no pedido do catálogo inteiro.
    if len(frame) * len(wanted) > 20_000 or len(frame.columns) > 12:
        return None
    columns = []
    for name in frame.columns:
        values = frame[name].to_numpy(copy=False)
        if values.dtype.kind not in "fiubM" or values.dtype.itemsize > 8:
            return None
        columns.append((name, values.dtype.str, values.tobytes()))
    return symbol, timeframe, json.dumps(wanted, sort_keys=True), tuple(columns)


class ApiContext:
    def __init__(self, config_path: str, gateway=None, db=None, log_dir: Optional[Path] = None):
        from mt5_extracao import services
        self.config_path = services.resolve_config_path(config_path)
        self.config = configparser.ConfigParser(interpolation=None)
        if os.path.exists(self.config_path):
            self.config.read(self.config_path, encoding="utf-8")
        if gateway is None:
            from mt5_extracao.api.terminal import TerminalGateway
            gateway = TerminalGateway(self.config_path)
        self.gateway = gateway
        self._db = db
        self._db_error = None
        self._db_lock = threading.Lock()
        self.events = Events()
        self.release_sha = _release_sha()
        self.started = time.time()
        self.log_dir = Path(log_dir) if log_dir else None
        self._cache = {}
        self._closed_studies = collections.OrderedDict()
        self._results_revision = 0
        self.instance_probes = threading.BoundedSemaphore(2)
        self._cache_lock = threading.Lock()

    # --- base -----------------------------------------------------------------------------------------

    @property
    def db(self):
        with self._db_lock:
            if self._db is None and self._db_error is None:
                try:
                    from mt5_extracao import services
                    self._db = services.create_db_manager(self.config)
                    if not self._db.is_connected():
                        self._db_error = "Base de dados indisponível (veja o log)."
                        self._db = None
                except Exception as error:     # base ausente ou config incompleta: a tela informa
                    log.warning("Base indisponível para o MT5 Plus: %s", error)
                    self._db_error = str(error)
            return self._db

    @property
    def db_error(self) -> Optional[str]:
        return self._db_error

    def retry_database(self):
        """A releitura explícita pode recuperar uma abertura que falhou. Preserva a conexão saudável."""
        with self._db_lock:
            if self._db is None:
                self._db_error = None
        return self.db

    def invalidate_results(self):
        """Evita publicar dados anteriores ao encerramento de um teste."""
        with self._cache_lock:
            self._results_revision += 1
            for key in ("robots", "base_extras"):
                self._cache.pop(key, None)

    def release_market_journal(self):
        """A última leitura em voo conserva sua própria referência até encerrar a transação."""
        with self._cache_lock:
            self._cache.pop("market.follow", None)

    def cached(self, key, seconds, producer):
        now = time.monotonic()
        with self._cache_lock:
            revision = self._results_revision
            hit = self._cache.get(key)
            if hit and now - hit[0] < seconds:
                return hit[1]
        value = producer()
        with self._cache_lock:
            # Um produtor anterior ao encerramento pode acabar depois da invalidação.
            if key not in ("robots", "base_extras") or revision == self._results_revision:
                self._cache[key] = (now, value)
        return value

    # --- saúde e aparência ------------------------------------------------------------------------------

    def health(self) -> dict:
        rss = None
        try:
            import psutil
            rss = round(psutil.Process().memory_info().rss / 2 ** 20, 1)
        except Exception:
            pass
        return {"status": "ok", "product": PRODUCT, "api_version": API_VERSION, "app_sha": self.release_sha, "readonly": True,
                "pid": os.getpid(), "rss_mib": rss, "uptime_s": round(time.time() - self.started, 1),
                "database": "ok" if self._db is not None else (self._db_error or "não aberta ainda"),
                "events_seq": self.events.seq}

    @staticmethod
    def tokens() -> dict:
        from mt5_extracao.ui import visual_tokens as vt
        return {"light": {k: list(v) if isinstance(v, tuple) else v for k, v in vt.LIGHT.items()},
                "dark": {k: list(v) if isinstance(v, tuple) else v for k, v in vt.DARK.items()},
                "typography": dict(vt.TYPOGRAPHY), "spacing": dict(vt.SPACING), "dimensions": dict(vt.DIMENSIONS),
                "fonts": list(vt.FONT_FAMILY_PREFERENCE), "reading_scales": list(vt.READING_SCALE_OPTIONS)}

    # --- instâncias ------------------------------------------------------------------------------------

    def instances(self) -> list:
        status = self.gateway.status()
        account = status.get("account") or {}
        return [{
            "id": "principal", "name": "Instância principal (config.ini)", "color": "accent",
            "terminal_path": self.config.get("MT5", "path", fallback=""),
            "bridge": {"enabled": self.config.getboolean("BRIDGE", "enabled", fallback=False),
                       "port": self.config.getint("BRIDGE", "port", fallback=18812)},
            "state": status["state"], "message": status["message"],
            "login": account.get("login"), "login_text": account.get("login_text"), "server": account.get("server"),
            "trade_mode": account.get("trade_mode"), "margin_mode": account.get("margin_mode"),
            "registry": "Verificar conexão consulta uma ponte Wine já ativa e confere a instalação sem iniciar o terminal. A leitura é pontual. Apenas a principal alimenta as demais telas."}]

    # --- configurações -----------------------------------------------------------------------------------

    def settings(self) -> dict:
        sections = []
        for name in self.config.sections():
            sections.append({"name": name, "items": [{"key": key, "value": redact(key, value)}
                                                      for key, value in self.config.items(name, raw=True)]})
        return {"config_path": self.config_path, "sections": sections,
                "note": "Somente leitura nesta entrega. Segredos ficam no .env e nunca aparecem aqui (INV-7)."}

    # --- dados -------------------------------------------------------------------------------------------

    def inventory(self, fresh: bool = False) -> dict:
        """Séries da base (cache de 30 s; ``fresh`` relê agora, como o "Atualizar lista" do MT5 Extração)."""
        from mt5_extracao import timeframes
        db = self.db
        if db is None:
            return {"available": False, "message": self.db_error or "Base indisponível.", "items": []}
        if fresh:
            with self._cache_lock:
                self._cache.pop("inventory", None)
        items = self.cached("inventory", 30, db.data_inventory)
        by_label = {tf.label: tf.name for tf in timeframes.Timeframe}
        return {"available": True, "time_basis": getattr(db, "time_basis", "broker"),
                "items": [{**{k: _plain(v) for k, v in item.items()},
                           "timeframe_name": by_label.get(item.get("timeframe"))} for item in items]}

    # --- gráfico -----------------------------------------------------------------------------------------

    def _chart_indicators(self) -> list:
        from mt5_extracao.capabilities import manifest
        from mt5_extracao.laboratory import angular
        data = self.cached("manifest", 300, manifest.build)
        indicators = []
        for entry in data["entries"]:
            if entry["family"] != "indicador":
                continue
            plot, reason = plot_kind(entry)
            indicators.append({"id": entry["aliases"]["indicators"], "label": entry["label"], "unit": entry.get("unit"),
                               "group": entry.get("group"), "plot": plot, "reason": reason,
                               "stage": entry["stage"], "blocked": entry.get("blocked")})
        return indicators + angular.chart_definitions()

    def chart_catalog(self, *, fresh: bool = False) -> dict:
        from mt5_extracao import timeframes

        by_label = {tf.label: tf.name for tf in timeframes.Timeframe}
        inventory = self.inventory(fresh=fresh)["items"]
        series = [{"symbol": item["symbol"], "timeframe": by_label.get(item["timeframe"], item["timeframe"])}
                  for item in inventory]
        symbols, source = None, "base"
        if self.gateway.connected():
            symbols, source = self.gateway.symbols(), "terminal"
        if symbols is None:
            names = sorted({item["symbol"] for item in series})
            symbols = [{"name": name, "description": "", "path": "", "digits": None} for name in names]
            source = "base"
        return {"timeframes": [{"name": tf.name, "label": tf.label} for tf in timeframes.Timeframe],
                "main_timeframes": [tf.name for tf in timeframes.MAIN],
                "indicators": self._chart_indicators(), "symbols": symbols[:2000], "symbols_source": source, "base_series": series,
                "coverage": [dict(s, start=r.get("start"), end=r.get("end")) for s, r in zip(series, inventory)],
                "default_count": 1000, "max_count": MAX_BARS}

    def bars(self, symbol: str, timeframe: str, count: int = 1000, source: str = "auto", *, start=None, end=None) -> tuple:
        """DataFrame com time (datetime), OHLC e volumes + descrição da origem e do relógio."""
        import pandas as pd
        from mt5_extracao import timeframes
        try:
            tf = timeframes.Timeframe[timeframe]
        except KeyError:
            raise ValueError(f"Timeframe desconhecido: {timeframe[:10]}")
        if (start or end) and source != "base":
            raise ValueError("O recorte de datas do gráfico exige origem Base.")
        if start and end and start > end:
            raise ValueError("Início posterior ao fim da série.")
        count = max(10, min(int(count), MAX_BARS))
        if source == "treino":
            from . import b3_training
            frame, step = b3_training.series(symbol, tf.name, count)
            return frame, {"source": source, "clock": "fictício", "timeframe": tf.name, "step": step}
        if source in ("auto", "terminal") and self.gateway.connected():
            data = self.gateway.rates(symbol, tf.mt5, count, visible_only=True)
            if data is not None and len(data):
                frame = pd.DataFrame(data)
                frame["time"] = pd.to_datetime(frame["time"], unit="s")
                return frame, {"source": "terminal", "clock": "servidor", "timeframe": tf.name}
            if source == "terminal":
                raise LookupError("O terminal não devolveu barras para este ativo/timeframe.")
        elif source == "terminal":
            raise LookupError("Terminal indisponível. Conecte o MT5 ou escolha a origem Base.")
        db = self.db
        if db is None:
            raise LookupError(self.db_error or "Base indisponível. Consulte o diagnóstico em Configurações.")
        frame = db.load_ohlcv(symbol, tf.label, start, end, limit=count)
        if frame.empty:
            raise LookupError(f"Sem barras de {symbol} em {tf.label} na base local. "
                              "Confira a cobertura em Dados ou escolha outra série.")
        return frame, {"source": "base", "clock": "servidor", "timeframe": tf.name}

    def chart(self, symbol: str, timeframe: str, count: int, indicator_ids=(), source: str = "auto",
              *, closed_only=False, closed_revision=None, **window) -> dict:
        frame, origin = self.bars(symbol, timeframe, count, source, **window)
        if origin["source"] == "terminal" and not frame["time"].hasnans:
            # O MT5 entrega segundos inteiros. Preservar o mesmo relógio sem
            # criar um objeto datetime por vela durante a troca de período.
            times = frame["time"].to_numpy(dtype="datetime64[s]").astype("int64").tolist()
        else:
            times = [int(ts.timestamp()) if ts.tzinfo else int(ts.replace(tzinfo=_dt.timezone.utc).timestamp())
                     for ts in frame["time"]]
        prices, stamps = frame, times
        if closed_only and origin["source"] == "terminal" and indicator_ids:
            # O preço segue o tick. O registro recebe apenas o trecho fechado,
            # inclusive para indicadores que deslocam o ponto de exibição.
            frame, times = frame.iloc[:-1].copy(), times[:-1]
            origin["closed_through"] = times[-1] if times else None
        indicators = self._indicators(
            frame, times, indicator_ids, symbol=symbol, timeframe=origin["timeframe"], source=origin["source"],
            cache_closed="closed_through" in origin)
        if isinstance(indicators, _ClosedStudies):
            # A revisão identifica somente o trecho fechado idêntico. O último
            # preço e a disponibilidade do terminal sempre vêm da leitura atual.
            if closed_revision is not None and len(prices) > 1:
                origin["closed_revision"] = indicators.revision
                if closed_revision == indicators.revision:
                    current = _price_bars(prices.iloc[-1:], stamps[-1:])[0]
                    return {"symbol": symbol, **origin, "count": len(prices), "current_bar": current}
            indicators = json.loads(indicators.payload)
        return {"symbol": symbol, **origin, "bars": _price_bars(prices, stamps), "indicators": indicators}

    def _indicators(self, frame, times, indicator_ids, *, symbol, timeframe, source,
                    cache_closed=False) -> list | _ClosedStudies:
        if not indicator_ids:
            return []
        from mt5_extracao.analytics import indicator_registry as registry
        from mt5_extracao.laboratory import angular
        catalog = {item["id"]: item for item in self._chart_indicators()}
        wanted = []
        for ident in indicator_ids:
            item = catalog.get(ident)
            if item is None:
                raise ValueError(f"Indicador fora do registro: {ident[:60]}")
            if item["plot"] is None:
                raise ValueError(f"{item['label']}: {item['reason']}")
            wanted.append(item)
        native = [item["id"] for item in wanted if item["id"] not in angular.FEATURES]
        key = None
        if cache_closed and source == "terminal" and len(native) == len(wanted):
            key = _closed_study_key(frame, symbol, timeframe, wanted)
            if key is not None:
                with self._cache_lock:
                    saved = self._closed_studies.get(key)
                    if saved is not None:
                        self._closed_studies.move_to_end(key)
                if saved is not None:
                    return saved
        records = registry.iter_core(frame, feature_ids=native)
        by_id = {item["id"]: {**item, "points": [], "states": {}} for item in wanted}
        position = {index: pos for pos, index in enumerate(frame.index)}
        for record in records:
            target = by_id[record["feature_id"]]
            target["states"][record["state"]] = target["states"].get(record["state"], 0) + 1
            target["algorithm_version"] = record["algorithm_version"]
            if record["value"] is None:
                continue
            shift = int(record.get("display_offset_bars") or 0)
            pos = position[record["bar_index"]] + shift
            if pos >= len(times):
                target["dropped_by_shift"] = target.get("dropped_by_shift", 0) + 1
                continue
            target["points"].append({"time": times[pos], "value": record["value"]})
        pilot = [item for item in wanted if item["id"] in angular.FEATURES]
        if pilot:
            db = self.db if source == "base" else None
            by_id.update(angular.chart_series(db, frame, times, pilot, symbol=symbol, timeframe=timeframe,
                source=source, as_of=_dt.datetime.now(_dt.timezone.utc)))
        result = list(by_id.values())
        if key is not None:
            # Snapshots independentes dos dicts mutáveis devolvidos ao chamador.
            payload = json.dumps(result, separators=(",", ":"), allow_nan=False)
            if len(payload) <= 1_500_000:
                with self._cache_lock:
                    saved = self._closed_studies.setdefault(key, _ClosedStudies(uuid.uuid4().hex, payload))
                    self._closed_studies.move_to_end(key)
                    if len(self._closed_studies) > 4:
                        self._closed_studies.popitem(last=False)
                return saved
        return result

    # --- robôs -------------------------------------------------------------------------------------------

    def robots(self) -> dict:
        def load():
            from mt5_extracao.robots import catalog
            robots = catalog.overview(self.config, self.db)
            return [{"key": r.key, "name": r.name, "kind": r.kind_label, "stage": r.stage_label,
                     "version": r.version, "timeframes": list(r.timeframes), "markets": r.markets,
                     "regime": r.regime, "risk": getattr(r.risk, "level", str(r.risk)),
                      "presets": len(r.presets), "notes": list(r.notes)[:5], "has_source": r.has_source,
                     "backtest_source_timeframe":r.backtest_source_timeframe,
                     "runs": len(r.runs), "checks": len(r.checks)} for r in robots]
        try:
            return {"available": True, "items": self.cached("robots", 60, load),
                    "live": "Robôs em operação (MP-ROB) chegam na F8; nada aqui inicia ou para robôs."}
        except Exception as error:
            log.warning("Catálogo de robôs indisponível: %s", error)
            return {"available": False, "items": [], "message": str(error)}

    # --- atividade ---------------------------------------------------------------------------------------

    def activity(self, limit: int = 300, level: str = "") -> dict:
        from mt5_extracao import logging_setup
        directory = self.log_dir or logging_setup.default_log_dir()
        entries = []
        for name in ("mt5_plus.log", logging_setup.LOG_FILE):
            path = directory / name
            if not path.exists():
                continue
            try:
                with open(path, "rb") as handle:
                    handle.seek(0, os.SEEK_END)
                    size = handle.tell()
                    handle.seek(max(0, size - 256 * 1024))
                    lines = handle.read().decode("utf-8", "replace").splitlines()[-limit * 2:]
            except OSError:
                continue
            for line in lines:
                match = LOG_LINE.match(line)
                if match and (not level or match.group(3) == level.upper()):
                    entries.append({"time": match.group(1), "module": match.group(2), "level": match.group(3),
                                    "message": match.group(4)[:500], "file": name})
        entries.sort(key=lambda item: item["time"])
        return {"events": self.events.since(0)[0][-100:], "log": entries[-limit:]}


def plot_kind(entry) -> tuple:
    """Como o gráfico desenha um indicador do registro (ou por que ainda não desenha)."""
    if entry.get("blocked"):
        return None, entry["blocked"]
    unit, group, key = entry.get("unit") or "", entry.get("group") or "", entry["key"]
    if group == "structure":
        return None, "Pivôs exigem origem × confirmação no desenho (§18.1.8); pendente na F5."
    if unit.startswith("direction_code"):
        return None, "Código de estado (-1/0/1): exibido como marcador na F5."
    if unit == "price_units" and group in ("channel", "trend") and not any(
            part in key for part in ("width", "distance", "separation")):
        return "overlay", ""
    return "pane", ""
