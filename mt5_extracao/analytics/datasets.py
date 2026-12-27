"""Revisões imutáveis dos dados de pesquisa na base canônica (T20.4)."""
import copy
import hashlib
import json
import math
import re
import threading
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd
from sqlalchemy import inspect, text

from mt5_extracao import timeframes

VERSION = 3
FEATURE_VERSION = 4  # opt-in; capturas sem fatos de indicadores conservam o formato anterior
FEATURE_ONLY_VERSION = 5  # opt-in: séries UTC sem inventar barras de mercado
ZONED_VERSION = 6  # Analisar: relógio broker legado e abertura UTC congelada em cada barra
_METAQUOTES_ZONE = "Europe/Athens"
_METAQUOTES_M1_CLOCK = "metaquotes-demo-eurusd-m1-eet-v1"
_METAQUOTES_INTRADAY_CLOCK = "metaquotes-demo-intraday-eet-v1"
FEATURE_HISTORY_BASIS = "all_revisions_for_observations_in_selected_bar_window"
FEATURE_ONLY_HISTORY_BASIS = "all_revisions_for_observations_in_explicit_utc_window"
BLOCK_ROWS = 512
_LOCK = threading.RLock()
_TABLES = ("_dataset_origin", "_dataset_blocks", "_dataset_manifests", "_dataset_references")
_SESSION_COLUMNS = ("symbol", "session_id", "open_utc", "close_utc", "open_broker", "close_broker",
                    "segments_json", "source", "timezone_offset_hours", "observed_at_utc", "input_hash", "revision")


def _json(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _hash(payload):
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def selection_time(value):
    return pd.Timestamp(value).isoformat() if value is not None else None


def _value(value):
    if value is pd.NA:
        return {"missing": "pdNA"}
    if value is pd.NaT:
        return {"missing": "NaT"}
    if isinstance(value, (pd.Timestamp, datetime)):
        return {"timestamp": pd.Timestamp(value).isoformat()}
    if hasattr(value, "item"):
        value = value.item()
    if isinstance(value, float) and not math.isfinite(value):
        return {"number": "nan" if math.isnan(value) else "inf" if value > 0 else "-inf"}
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    raise ValueError(f"Tipo de dado não suportado pelo snapshot: {type(value).__name__}; revise a origem.")


def _specification(row):
    # A tabela MT5 guarda JSON, mas o boletim histórico contém o mesmo perfil
    # já decodificado. O manifesto aceita só escalares e os marcadores de _value.
    from mt5_extracao.strategies.contract import profile
    return {key: _json(profile(value)) if key == "execution_profile" and isinstance(value, dict)
            else _value(value) for key, value in row.items()}


def _restore(value):
    if not isinstance(value, dict):
        return value
    if set(value) == {"timestamp"}:
        return pd.Timestamp(value["timestamp"])
    if value == {"missing": "pdNA"}:
        return pd.NA
    if value == {"missing": "NaT"}:
        return pd.NaT
    if set(value) == {"number"} and value["number"] in ("nan", "inf", "-inf"):
        return float(value["number"])
    raise ValueError("Snapshot sem integridade: valor desconhecido; reimporte uma cópia íntegra.")


def _frame_payload(frame):
    return {"columns": list(frame.columns), "dtypes": [str(dtype) for dtype in frame.dtypes],
            "rows": [[_value(value) for value in row] for row in frame.itertuples(index=False, name=None)]}


def _decode_frame(payload):
    frame = pd.DataFrame([[_restore(v) for v in row] for row in payload["rows"]], columns=payload["columns"])
    for column, dtype in zip(payload["columns"], payload["dtypes"]):
        if not re.fullmatch(r"(?:object|string|bool|boolean|[uU]?[iI]nt(?:8|16|32|64)|[fF]loat(?:32|64)|datetime64\[[^\]]+\])", dtype):
            raise ValueError("Snapshot sem integridade: tipo de coluna não suportado.")
        if dtype.startswith("datetime64"):
            converted = pd.to_datetime(frame[column])
            # Uma coluna só com NaT perde o fuso na inferência, embora o dtype gravado o declare.
            # Não localizar timestamps presentes: um horário ingênuo continua sendo inválido.
            if (isinstance(pd.api.types.pandas_dtype(dtype), pd.DatetimeTZDtype) and
                    converted.isna().all() and converted.dt.tz is None):
                converted = converted.dt.tz_localize("UTC")
            frame[column] = converted.astype(dtype)
        else:
            frame[column] = frame[column].astype(dtype)
    return frame


def _coalescible_frames(payloads):
    """Somente escalares canônicos cujo dtype independe da divisão em blocos."""
    first = payloads[0]
    if not isinstance(first, dict):
        return False
    columns, dtypes = first.get("columns"), first.get("dtypes")
    if (not isinstance(columns, list) or not columns or not all(isinstance(c, str) for c in columns)
            or len(set(columns)) != len(columns) or not isinstance(dtypes, list) or len(dtypes) != len(columns)):
        return False
    specs = []
    for dtype in dtypes:
        if not isinstance(dtype, str):
            return False
        if re.fullmatch(r"u?int(?:8|16|32|64)", dtype):
            limits = np.iinfo(dtype)
            specs.append(("integer", int(limits.min), int(limits.max)))
        elif dtype in ("float32", "float64", "bool"):
            specs.append((dtype, None, None))
        elif re.fullmatch(r"datetime64\[(?:s|ms|us|ns)\]", dtype):
            specs.append(("datetime", None, None))
        else:
            # Object/nullable/fusos podem mudar a inferência ou concatenação.
            return False
    for payload in payloads:
        if (not isinstance(payload, dict) or payload.get("columns") != columns or payload.get("dtypes") != dtypes
                or not isinstance(payload.get("rows"), list)):
            return False
        for row in payload["rows"]:
            if not isinstance(row, list) or len(row) != len(columns):
                return False
            for value, (kind, low, high) in zip(row, specs):
                if kind == "integer":
                    if type(value) is not int or not low <= value <= high:
                        return False
                elif kind == "bool":
                    if type(value) is not bool:
                        return False
                elif kind in ("float32", "float64"):
                    if not (type(value) is float or isinstance(value, dict) and len(value) == 1
                            and value.get("number") in ("nan", "inf", "-inf")):
                        return False
                elif not (isinstance(value, dict) and (value == {"missing": "NaT"} or
                        set(value) == {"timestamp"} and isinstance(value["timestamp"], str) and
                        re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?", value["timestamp"]))):
                    return False
    return True


def _decode_frames(payloads):
    """Uma conversão por coleção homogênea; casos complexos conservam a leitura por bloco."""
    iterator = iter(payloads)
    first = next(iterator)
    if _coalescible_frames([first]):
        buffered = [first, *iterator]
        if len(buffered) > 1 and _coalescible_frames(buffered):
            return _decode_frame(dict(first, rows=[row for payload in buffered for row in payload["rows"]]))
        chunks = [_decode_frame(payload) for payload in buffered]
    else:
        # Fusos/object/nullable continuam progressivos: não reter todos os payloads JSON.
        chunks = [_decode_frame(first)]
        chunks.extend(_decode_frame(payload) for payload in iterator)
    return pd.concat(chunks, ignore_index=True) if len(chunks) > 1 else chunks[0]


def _schema(db):
    with _LOCK, db.engine.begin() as conn:
        conn.execute(text("CREATE TABLE IF NOT EXISTS _dataset_origin (slot TEXT PRIMARY KEY, origin_id TEXT NOT NULL)"))
        conn.execute(text("CREATE TABLE IF NOT EXISTS _dataset_blocks (block_id TEXT PRIMARY KEY, payload_json TEXT NOT NULL)"))
        conn.execute(text("CREATE TABLE IF NOT EXISTS _dataset_manifests (manifest_id TEXT PRIMARY KEY, "
                          "payload_json TEXT NOT NULL, captured_at TEXT NOT NULL)"))
        conn.execute(text("CREATE TABLE IF NOT EXISTS _dataset_references (run_id TEXT PRIMARY KEY, "
                          "manifest_id TEXT NOT NULL REFERENCES _dataset_manifests(manifest_id))"))
        conn.execute(text("INSERT INTO _dataset_origin (slot,origin_id) VALUES ('default',:id) "
                          "ON CONFLICT(slot) DO NOTHING"), {"id": uuid.uuid4().hex})
        return conn.execute(text("SELECT origin_id FROM _dataset_origin WHERE slot='default'")).scalar_one()


def _source(source, origin):
    source = dict(source or {})
    if set(source) - {"provider", "server", "derivation"}:
        raise ValueError("Proveniência aceita somente provider, server e derivation; não informe conta ou credenciais.")
    for value in source.values():
        if value is not None and (not isinstance(value, str) or len(value) > 256 or
                                  any(c in value for c in ("/", "\\", "@", "\n", "\r"))):
            raise ValueError("Proveniência deve usar rótulos sem caminhos, URLs ou dados pessoais.")
    return {"namespace": origin, "provider": source.get("provider") or "local_database",
            "server": source.get("server") or None, "derivation": source.get("derivation") or "stored_ohlcv_v1",
            "server_status": "declared" if source.get("server") else "unknown"}


_SOURCE_SLOTS = ("provider", "server")


def _slots(conn):
    return {row.slot: row.origin_id for row in conn.execute(text("SELECT slot, origin_id FROM _dataset_origin"))}


def identity(db, *, connection=None):
    """Identidade lógica da base: vive no conteúdo do banco/schema, nunca no nome do arquivo.

    Backup/restauração e movimentação conservam o namespace; derivação independente usa ``fork``.
    ``provider``/``server`` são a fonte declarada da base (``None`` = não declarada, sem feed inventado).
    """
    if connection is None:
        namespace = _schema(db)
        with db.engine.connect() as conn:
            slots = _slots(conn)
    else:
        # Leitura de uma imagem já inicializada pelo chamador; nunca DDL neste caminho.
        slots = _slots(connection)
        namespace = slots["default"]
    return {"namespace": namespace, "parent_namespace": slots.get("parent"),
            "lineage": "fork" if slots.get("parent") else "original",
            "provider": slots.get("provider"), "server": slots.get("server"),
            "backend": db.engine.dialect.name}


def fork(db):
    """Declara esta cópia como base derivada independente: novo namespace, origem registrada.

    Uma cópia que vai divergir precisa passar por aqui; sem isso, cópia = backup da mesma base.
    """
    parent = _schema(db)
    child = uuid.uuid4().hex
    with _LOCK, db.engine.begin() as conn:
        conn.execute(text("UPDATE _dataset_origin SET origin_id=:child WHERE slot='default'"), {"child": child})
        conn.execute(text("INSERT INTO _dataset_origin (slot,origin_id) VALUES ('parent',:parent) "
                          "ON CONFLICT(slot) DO UPDATE SET origin_id=excluded.origin_id"), {"parent": parent})
    return identity(db)


def declare_source(db, source):
    """Vincula a base a uma fonte; fonte incompatível é recusada, nunca misturada.

    A primeira declaração fixa ``provider``/``server``; repeti-la é idempotente. Outra fonte exige
    uma base nova, porque as chaves por símbolo não distinguem feeds; ``fork`` conserva a fonte.
    """
    wanted = _source(source, "validation")
    _schema(db)
    with _LOCK, db.engine.begin() as conn:
        slots = _slots(conn)
        for slot in _SOURCE_SLOTS:
            value = wanted[slot] if slot == "server" else (source or {}).get("provider")
            if value is None:
                continue
            current = slots.get(slot)
            if current is not None and current != value:
                raise ValueError(f"Base vinculada a {slot}={current!r}; recusada a gravação de {value!r}. "
                                 "Grave essa fonte numa base nova (outro banco ou schema); fork() deriva a mesma "
                                 "fonte e conserva a origem dos fatos herdados.")
            if current is None:
                conn.execute(text("INSERT INTO _dataset_origin (slot,origin_id) VALUES (:slot,:value)"),
                             {"slot": slot, "value": value})
    current = identity(db)
    return {key: current[key] for key in _SOURCE_SLOTS}


def _bound_source(db, source):
    """Fonte efetiva da captura: a declarada na base, validada contra a informada."""
    declared = declare_source(db, source) if source else identity(db)
    merged = dict(source or {})
    for slot in _SOURCE_SLOTS:
        if declared.get(slot) is not None:
            merged[slot] = declared[slot]
    return merged or None


def _blocks(frame, time_column, blocks):
    # Agrupar por dia evita deslocar todo o histórico se uma barra antiga chegar tarde.
    groups = [frame] if frame.empty else [group for _, group in frame.groupby(
        pd.to_datetime(frame[time_column], format="ISO8601").dt.strftime("%Y-%m-%d"), sort=True, dropna=False)]
    ids = []
    for group in groups:
        for begin in range(0, max(1, len(group)), BLOCK_ROWS):
            payload = _json(_frame_payload(group.iloc[begin:begin + BLOCK_ROWS].reset_index(drop=True)))
            digest = _hash(payload)
            blocks[digest] = payload
            ids.append(digest)
    return ids


@dataclass(frozen=True)
class Snapshot:
    manifest_id: str
    _manifest: dict
    _frames: dict

    @property
    def manifest(self):
        return copy.deepcopy(self._manifest)

    @property
    def bars(self):
        if self._manifest['schema_version']==FEATURE_ONLY_VERSION:
            return pd.DataFrame(dict(time=pd.Series(dtype='datetime64[ns]'),**{
                k:pd.Series(dtype=float) for k in ('open','high','low','close','tick_volume','real_volume','spread')}))
        return self._frames["bars"].copy(deep=True)

    @property
    def events(self):
        if self._manifest['schema_version']==FEATURE_ONLY_VERSION:
            raise ValueError('Snapshot contém somente séries; calendário econômico não foi congelado.')
        return self._frames["events"].copy(deep=True)

    @property
    def market_calendar(self):
        if self._manifest['schema_version']==FEATURE_ONLY_VERSION:
            return pd.DataFrame(columns=_SESSION_COLUMNS)
        return self._frames["market_calendar"].copy(deep=True)

    @property
    def derived_bars(self):
        """Evidência de sessão/revisão congelada junto às barras do snapshot."""
        if self._manifest['schema_version']==FEATURE_ONLY_VERSION:
            return pd.DataFrame(columns=_DERIVED_FIELDS)
        return self._frames["derived_bars"].copy(deep=True)

    @property
    def instrument_history(self):
        frame = self._frames.get("instrument_history")
        return frame.copy(deep=True) if frame is not None else None

    @property
    def feature_history(self):
        if "feature_history" not in self._frames:
            raise ValueError("Snapshot sem fatos de indicadores congelados; capture as versões explicitamente.")
        return self._frames["feature_history"].copy(deep=True)

    @property
    def feature_definitions(self):
        if "feature_definitions" not in self._frames:
            raise ValueError("Snapshot sem contratos de indicadores congelados; capture as versões explicitamente.")
        return [json.loads(value) for value in self._frames["feature_definitions"].definition_json]

    @property
    def feature_window_utc(self):
        if "feature_history" not in self._frames:
            raise ValueError("Snapshot sem fatos de indicadores congelados; capture as versões explicitamente.")
        if self._manifest['schema_version']==FEATURE_ONLY_VERSION:
            return tuple(pd.Timestamp(self._manifest['selection'][k]) for k in ('start','end'))
        return _window_utc(self._frames["bars"], self._manifest["timeframe"],
                           self._manifest["time"]["broker_utc_offset_hours"])

    @property
    def quality(self):
        from mt5_extracao.analytics import data_eligibility
        recorded = self._manifest["derivation"].get("data_quality")
        if self._manifest["schema_version"] >= 3 and recorded is not None:
            return copy.deepcopy(recorded)
        tf = timeframes.parse(self._manifest["timeframe"])
        report = data_eligibility.assess(self.bars, bar_minutes=tf.minutes or 1440)
        report["evidence_basis"] = ('feature_only_no_market_data' if self._manifest['schema_version']==FEATURE_ONLY_VERSION
                                    else 'legacy_snapshot_no_acquisition_proof')
        return report

    def market_frame(self, family):
        if family not in ("ticks", "book"):
            raise ValueError("Família de mercado inválida.")
        if family not in self._frames:
            raise ValueError("Família não capturada nesta revisão; capture-a antes de consumir.")
        return self._frames[family].copy(deep=True)

    @property
    def spec_row(self):
        row = self._manifest["specification"]
        return {key: _restore(value) for key, value in row.items()} if row else None

    @property
    def spec(self):
        from mt5_extracao.strategies.backtester import SymbolSpec
        from mt5_extracao.strategies.specs import to_symbol_spec
        from mt5_extracao.analytics import instruments
        provenance = self._manifest["derivation"].get("instrument_context", {
            "specification_status": "unknown", "historical_validity": "legacy_snapshot_without_history"})
        row = self.spec_row
        if provenance["specification_status"] == "known":
            fact = instruments.specification(self._frames["instrument_history"], _snapshot_first_utc(
                self._frames["bars"], self._manifest["time"]))
            row = fact["payload"]
        result = to_symbol_spec(self._manifest["symbol"], row) if row else SymbolSpec(
            symbol=self._manifest["symbol"], known=False)
        result.provenance = copy.deepcopy(provenance)
        return result

    def view(self):
        return SnapshotView(self)


class SnapshotView:
    """Leitor do snapshot para consumidores existentes; nunca consulta a base atual."""
    def __init__(self, snapshot):
        self.snapshot = snapshot

    @property
    def snapshot_events(self):
        return self.snapshot.events

    def load_ohlcv(self, symbol, timeframe_name, start=None, end=None):
        if self.snapshot._manifest['schema_version']==FEATURE_ONLY_VERSION:
            raise ValueError('Snapshot contém somente séries UTC; não há barras de preço para estratégia/relação com mercado.')
        tf = timeframes.parse(timeframe_name)
        manifest = self.snapshot._manifest
        if symbol != manifest["symbol"] or tf is None or tf.name != manifest["timeframe"]:
            raise ValueError("Snapshot não contém esse ativo/timeframe; capture a origem correspondente.")
        frame = self.snapshot.bars
        if start is not None:
            frame = frame[frame.time >= pd.Timestamp(start)]
        if end is not None:
            frame = frame[frame.time <= pd.Timestamp(end)]
        return frame.drop(columns="time_utc", errors="ignore").reset_index(drop=True)

    def get_symbol_spec(self, symbol):
        if symbol != self.snapshot._manifest["symbol"]:
            raise ValueError("Snapshot não contém a especificação desse ativo.")
        from mt5_extracao.analytics import instruments
        row = self.snapshot.spec_row
        spec = self.snapshot.spec
        if spec.provenance.get("specification_status") == "known":
            row = instruments.specification(self.snapshot._frames["instrument_history"], _snapshot_first_utc(
                self.snapshot._frames["bars"], self.snapshot._manifest["time"]))["payload"]
        return dict(row, provenance=spec.provenance) if row else None

    def load_market_frame(self, symbol, family, start_utc=None, end_utc=None):
        if symbol != self.snapshot._manifest["symbol"]:
            raise ValueError("Snapshot não contém esse ativo.")
        frame = self.snapshot.market_frame(family)
        if start_utc is not None:
            frame = frame[frame.event_time_utc >= pd.Timestamp(start_utc)]
        if end_utc is not None:
            frame = frame[frame.event_time_utc < pd.Timestamp(end_utc)]
        return frame.reset_index(drop=True)


_EVIDENCE_COLUMNS = ["table_name", "block_start", "block_end", "rows", "status", "quality_json"]
_QUALITY_KEYS = {"quality_version", "family", "origin", "origin_basis", "reported_fields", "minute_proofs",
                 "received_at", "complete_market_coverage", "clock_basis", "symbol", "bar_proofs", "duplicate_bar_times", "timeframe",
                 "offline_derivation"}
_DERIVED_FIELDS = ["symbol", "tf", "session_id", "bar_start_utc", "bar_start_broker", "bar_end_utc", "open", "high",
                   "low", "close", "tick_volume", "real_volume", "real_volume_known", "quality_status",
                   "coverage_ratio", "revision", "input_hash", "computed_at_utc"]


def _derived_evidence(symbol, tf, conn):
    if not inspect(conn).has_table("_bars_derived"):
        return pd.DataFrame(columns=_DERIVED_FIELDS)
    return pd.read_sql(text("SELECT " + ",".join(_DERIVED_FIELDS) + " FROM _bars_derived "
                             "WHERE symbol=:symbol AND tf=:tf ORDER BY bar_start_utc,session_id,revision"), conn,
                       params={"symbol": symbol, "tf": "1D" if tf.name == "D1" else tf.name})


def _evidence_items(frame):
    items = []
    for raw in frame.quality_json.dropna():
        item = json.loads(raw)
        if item.get("quality_version") == 1 and item.get("family") in ("ticks", "book", "bars"):
            if set(item) - _QUALITY_KEYS:
                raise ValueError("Metadados de coleta desconhecidos; confira o contrato de evidência.")
            items.append(item)
    return items


def _acquisition_evidence(db, symbol, families, conn, first_utc, end_utc, bars):
    frame = pd.DataFrame(columns=_EVIDENCE_COLUMNS)
    if not families:
        return frame
    tables = [db.find_table_for_symbol(symbol, family, connection=conn) for family in families]
    tables = [table for table in tables if table is not None]
    if not tables:
        return frame
    if inspect(conn).has_table("_extraction_log"):
        marks = ",".join(f":t{i}" for i in range(len(tables)))
        frame = pd.read_sql(text(f"SELECT {','.join(_EVIDENCE_COLUMNS)} FROM _extraction_log "
                                 f"WHERE table_name IN ({marks}) ORDER BY table_name,block_start,block_end"),
                            conn, params={f"t{i}": table for i, table in enumerate(tables)})
    first_minute = int(first_utc.value // 60_000_000_000)
    last_minute = int((end_utc.value - 1) // 60_000_000_000)
    times = {pd.Timestamp(value).isoformat() for value in bars.time}
    tf = timeframes.parse(families[0])
    for index, value in frame.quality_json.items():
        # Nunca exportar configuração/metadados livres de um importador externo.
        try:
            source = json.loads(value) if value else {}
            clean = {"quality_version": source.get("quality_version") if source.get("quality_version") == 1 else None,
                     "family": source.get("family") if source.get("family") in ("ticks", "book", "bars") else None,
                     "origin": source.get("origin") if source.get("origin") in ("observed", "generated") else "unknown",
                     "origin_basis": "provider_declaration_api_response_not_independent_venue_validation",
                     "symbol": symbol if source.get("symbol") == symbol else None,
                     "timeframe": tf.name if tf is not None and source.get("timeframe") == tf.name else None,
                     "complete_market_coverage": None}
            clean["minute_proofs"] = [dict(minute=proof["minute"], rows=proof["rows"], sha256=proof["sha256"])
                                      for proof in source.get("minute_proofs", ())
                                      if type(proof.get("minute")) is int and type(proof.get("rows")) is int and proof["rows"] >= 0
                                      and re.fullmatch(r"[a-f0-9]{64}", str(proof.get("sha256", "")))
                                      and first_minute <= proof["minute"] <= last_minute]
            clean["reported_fields"] = [field for field in source.get("reported_fields", ())
                                        if field in {"time", "open", "high", "low", "close", "spread", "real_volume", "tick_volume", *db.TICK_FIELDS, *db.BOOK_FIELDS}]
            clean["bar_proofs"] = [dict(time=proof["time"], sha256=proof["sha256"]) for proof in source.get("bar_proofs", ())
                                   if proof.get("time") in times and re.fullmatch(r"[a-f0-9]{64}", str(proof.get("sha256", "")))]
            clean["duplicate_bar_times"] = [value for value in source.get("duplicate_bar_times", ()) if value in times]
            received = pd.Timestamp(source.get("received_at")) if source.get("received_at") else pd.NaT
            clean["received_at"] = received.tz_convert("UTC").isoformat() if pd.notna(received) and received.tzinfo else None
            if source.get("clock_basis") == "collector_request_utc_not_venue_event_time":
                clean["clock_basis"] = source["clock_basis"]
            frame.at[index, "quality_json"] = _json(clean)
        except (ValueError, TypeError, KeyError, AttributeError):
            frame.at[index, "quality_json"] = None
    # O comprovante nasce da leitura consistente de preços. Nunca confiar nesse campo no log de terceiros.
    from .offline_derivation import inspect_window
    proof = inspect_window(db, conn, bars, symbol, tf)
    if proof:
        metadata = dict(quality_version=1, family="bars", symbol=symbol, timeframe=tf.name, origin="generated",
                        offline_derivation=proof, duplicate_bar_times=[], bar_proofs=[])
        frame.loc[len(frame)] = [tables[0], str(bars.time.iloc[0]), str(bars.time.iloc[-1]), len(bars),
                                 "resampled", _json(metadata)]
    return frame


def _feature_selection(stored_features):
    if not isinstance(stored_features, (list, tuple)):
        raise ValueError("stored_features exige pares explícitos (feature_id, algorithm_version).")
    pairs = []
    for pair in stored_features:
        if (not isinstance(pair, (list, tuple)) or len(pair) != 2 or
                not all(isinstance(value, str) and value.strip() for value in pair)):
            raise ValueError("stored_features exige pares explícitos (feature_id, algorithm_version).")
        pairs.append(tuple(value.strip() for value in pair))
    return sorted(set(pairs))


def _capture_features(db, connection, pairs, symbol, timeframe, start, end, *, guard=lambda:None):
    from mt5_extracao.analytics import feature_store, query_service

    contracts = {(item["feature_id"], item["algorithm_version"]):item
                 for item in query_service.definition_catalog(db, connection=connection)}
    definitions, frames, count = [], [], 0
    for ident, version in pairs:
        guard()
        entry = contracts.get((ident, version))
        if entry is None or entry["registered_definition"] is None:
            raise ValueError(f"Definição não registrada: {ident}@{version}. Confira features catalog.")
        definitions.append(dict(feature_id=ident, algorithm_version=version,
            registered_at_utc=entry["registered_at_utc"], definition_json=_json(entry)))
        history = feature_store.query_history(db, symbol=symbol, timeframe=timeframe, feature_id=ident,
            algorithm_version=version, start=start, end=end, connection=connection,
            max_rows=query_service.MAX_SELECTION_ROWS - count)
        guard()
        count += len(history)
        if not history.empty:
            history["numeric_value"] = pd.to_numeric(history.numeric_value, errors="raise").astype(float)
            frames.append(history)
    history = pd.concat(frames, ignore_index=True) if frames else feature_store._empty_values()
    return pd.DataFrame(definitions), history


def _window_utc(bars, timeframe, offset):
    from mt5_extracao.analytics import instruments

    tf = timeframes.parse(timeframe)
    first = instruments.broker_utc(bars.time.iloc[0], offset)
    last = pd.Timestamp(bars.time.iloc[-1])
    close = last + (pd.offsets.MonthBegin(1) if tf.name == "MN1" else pd.Timedelta(minutes=tf.minutes or 1440))
    return first, instruments.broker_utc(close, offset)


def _snapshot_first_utc(bars, clock):
    from mt5_extracao.analytics import instruments

    if clock.get("offset_state") == "zone":
        return bars.time_utc.iloc[0]
    return instruments.broker_utc(bars.time.iloc[0], clock["broker_utc_offset_hours"])


def _metaquotes_study_period(timeframe):
    tf = timeframes.parse(timeframe)
    # A mudança do servidor é de 60 min. Esses candles podem fechar pela mesma duração em UTC.
    return tf is not None and 60 % tf.minutes == 0


def _metaquotes_server(source):
    return (source.get("provider"), source.get("server")) == ("mt5", "MetaQuotes-Demo")


def uses_legacy_metaquotes_clock(db):
    """Origem e armazenamento elegíveis à interpretação sazonal da MetaQuotes-Demo."""
    return (getattr(db, "time_basis", None) == "broker"
            and db.time_context()["offset_state"] == "unknown"
            and db.get_metadata("time_basis") == "broker"
            and _metaquotes_server(identity(db)))


def has_legacy_study_clock(db, timeframe):
    """Perfil do relógio da MetaQuotes-Demo para candles de duração fixa até H1."""
    return _metaquotes_study_period(timeframe) and uses_legacy_metaquotes_clock(db)


def _freeze_legacy_clock(bars):
    import pytz
    from pytz.exceptions import AmbiguousTimeError, NonExistentTimeError

    try:
        zone = pytz.timezone(_METAQUOTES_ZONE)
        utc = bars.time.dt.tz_localize(zone, ambiguous="raise", nonexistent="raise").dt.tz_convert("UTC")
    except AmbiguousTimeError as error:
        raise ValueError("A janela inclui horário local repetido na volta do horário de verão. A chave legada "
                         "não distingue essas barras; recupere o intervalo com timestamps UTC.") from error
    except NonExistentTimeError as error:
        raise ValueError("A janela inclui horário local inexistente na entrada do horário de verão. Confira a "
                         "origem dessa barra antes de congelar o estudo.") from error
    return bars.assign(time_utc=utc)


def _zoned_clock(symbol, timeframe):
    profile = _METAQUOTES_M1_CLOCK if (symbol, timeframe) == ("EURUSD", "M1") else _METAQUOTES_INTRADAY_CLOCK
    return {"storage_basis": "broker", "consumer_basis": "broker", "broker_utc_offset_hours": None,
            "offset_state": "zone", "broker_timezone": _METAQUOTES_ZONE,
            "utc_basis": "frozen_bar_open", "clock_profile": profile}


def capture(db, symbol, timeframe, start=None, end=None, *, source=None, families=(), stored_features=(),
            feature_only=False, guard=None, study_broker_clock=False):
    """Captura dados consistentes e grava blocos deduplicados após encerrar a leitura."""
    tf = timeframes.parse(timeframe)
    if tf is None:
        raise ValueError(f"Timeframe inválido: {timeframe}")
    if db is None or getattr(db, "engine", None) is None:
        raise ValueError("Banco indisponível; confira a conexão antes de capturar os dados.")
    feature_selection = _feature_selection(stored_features)
    if type(feature_only) is not bool:raise ValueError('feature_only precisa ser booleano.')
    _source(source, "validation")  # Rejeitar configuração pessoal antes de qualquer escrita.
    if isinstance(families, str) or set(families) - {"ticks", "book"}:
        raise ValueError("Famílias adicionais aceitas: ticks e book; informe uma lista explícita.")
    if feature_only:
        if not feature_selection or families:
            raise ValueError('Snapshot somente de séries exige versões explícitas e não aceita ticks/book.')
        return _capture_feature_only(db,symbol,tf.name,start,end,source,feature_selection,guard or (lambda:None))
    if hasattr(db, "require_fixed_offset"):
        db.require_fixed_offset("A captura de snapshot (datasets.capture)")
    if feature_selection and (not hasattr(db, "time_context") or db.time_context()["offset_state"] != "declared"):
        raise ValueError("Congelar indicadores exige fuso do corretor declarado; não use um offset presumido.")
    if study_broker_clock and (families or feature_selection or source is not None or not has_legacy_study_clock(db, tf)):
        raise ValueError("O relógio histórico do estudo requer barras de timeframes até H1 da MetaQuotes-Demo.")
    origin = _schema(db)
    source = _bound_source(db, source)
    from mt5_extracao.trade_analytics import calendar
    from mt5_extracao.analytics import instruments
    from mt5_extracao.analytics import data_eligibility
    with db.consistent_read() as conn:
        bars = db.load_ohlcv(symbol, tf.label, start, end, connection=conn)
        if bars.empty:
            raise ValueError(f"Sem barras de {symbol} {tf.name}; extraia o período antes de capturar os dados.")
        if study_broker_clock:
            bars = _freeze_legacy_clock(bars)
            first_utc, end_utc = bars.time_utc.iloc[0], bars.time_utc.iloc[-1] + pd.Timedelta(minutes=tf.minutes)
        else:
            first_utc, end_utc = _window_utc(bars, tf.name, db.broker_utc_offset)
        market = {family: db.load_market_frame(symbol, family, first_utc, end_utc, connection=conn)
                  for family in sorted(set(families))}
        acquisition_evidence = _acquisition_evidence(db, symbol, (tf.label, *families), conn, first_utc, end_utc, bars)
        derived = _derived_evidence(symbol, tf, conn)
        spec = db.get_symbol_spec(symbol, connection=conn)
        instrument_history = instruments.history(db, symbol, connection=conn)
        instruments.validate_history(instrument_history)
        if spec:
            fields = set(db.SPEC_FIELDS) | {"symbol", "updated_at", "spread_profile", "execution_profile"}
            spec = {key: value for key, value in spec.items() if key in fields and (key != "execution_profile" or value is not None)}
        events = calendar.merged(db, connection=conn)
        if not events.empty:
            events = events.sort_values(["event_time", "sources", "symbol", "currency", "name"],
                                        na_position="last").reset_index(drop=True)
        sessions = pd.DataFrame(columns=list(_SESSION_COLUMNS))
        if inspect(conn).has_table("_market_calendar"):
            sessions = pd.read_sql(text("SELECT " + ",".join(_SESSION_COLUMNS) +
                                        " FROM _market_calendar WHERE symbol=:symbol "
                                        "ORDER BY open_utc,session_id,revision"), conn, params={"symbol": symbol})
        if feature_selection:
            definitions, history = _capture_features(db, conn, feature_selection, symbol, tf.name, first_utc, end_utc,guard=guard or (lambda:None))
    blocks = {}
    context_bars = bars.assign(time=bars.time_utc) if study_broker_clock else bars
    instrument_context = instruments.context(instrument_history, context_bars, db.broker_utc_offset)
    if instrument_context["specification_status"] == "known":
        fact = instruments.specification(instrument_history, first_utc)
        spec = dict(fact["payload"], symbol=symbol)
    version = ZONED_VERSION if study_broker_clock else FEATURE_VERSION if feature_selection else VERSION
    manifest = {"schema_version": version, "source": _source(source, origin), "symbol": symbol,
                "timeframe": tf.name, "selection": {"start": selection_time(start), "end": selection_time(end)},
                "period": {"first": str(bars.time.iloc[0]), "last": str(bars.time.iloc[-1]), "rows": len(bars)},
                "time": {"storage_basis": db.time_basis, "consumer_basis": "broker",
                         "broker_utc_offset_hours": db.broker_utc_offset,
                         "offset_state": db.time_context()["offset_state"] if hasattr(db, "time_context") else "declared"},
                "specification": _specification(spec) if spec else None,
                "derivation": {"ohlcv_reader": 1, "economic_calendar_merge": 1,
                               "session_free_metadata": "omitted_input_hash_retained",
                               "instrument_context": instrument_context,
                               "market_families": sorted(set(families)),
                               "data_quality": data_eligibility.assess(bars, bar_minutes=tf.minutes or 1440,
                                   ticks=market.get("ticks"), book=market.get("book"), evidence=_evidence_items(acquisition_evidence), derived=derived, symbol=symbol, timeframe=tf.name)},
                "frames": {"bars": _blocks(bars, "time", blocks),
                           "events": _blocks(events, "event_time", blocks),
                           "market_calendar": _blocks(sessions, "open_utc", blocks),
                           "instrument_history": _blocks(instrument_history, "known_at", blocks),
                           "acquisition_evidence": _blocks(acquisition_evidence, "block_start", blocks),
                           "derived_bars": _blocks(derived, "bar_start_utc", blocks),
                           **{family: _blocks(frame, "event_time_utc", blocks) for family, frame in market.items()}}}
    if study_broker_clock:
        manifest["time"] = _zoned_clock(symbol, tf.name)
    if feature_selection:
        manifest["selection"]["stored_features"] = [list(pair) for pair in feature_selection]
        manifest["derivation"]["feature_history_basis"] = FEATURE_HISTORY_BASIS
        manifest["frames"].update(feature_definitions=_blocks(definitions, "registered_at_utc", blocks),
                                   feature_history=_blocks(history, "observation_time", blocks))
    payload = _json(manifest)
    bundle = {"format": f"mt5x.dataset.v{version}", "manifest_id": _hash(payload), "manifest": manifest, "blocks": blocks}
    if guard is not None:guard()
    saved = _persist(db, bundle, guard=guard)
    return _reopen(db, saved)


def _feature_only_bounds(manifest):
    from mt5_extracao.analytics import feature_store
    selection=manifest['selection']
    if set(selection)!={'start','end','stored_features'}:
        raise ValueError('Seleção de séries desconhecida; use somente intervalo UTC e versões explícitas.')
    start,end=[feature_store._utc_timestamp(selection[k],k) for k in ('start','end')]
    if not start<end or end>pd.Timestamp.now(tz='UTC') or any(t.nanosecond for t in (start,end)):
        raise ValueError('Janela de séries exige início<fim já ocorrido, fuso explícito e precisão de microssegundos.')
    if [start.isoformat(),end.isoformat()]!=[selection[k] for k in ('start','end')]:
        raise ValueError('Janela de séries precisa de representação UTC canônica.')
    return start,end


def _capture_feature_only(db,symbol,timeframe,start,end,source,pairs,guard):
    from mt5_extracao.analytics import feature_store
    guard()
    if not isinstance(symbol,str) or not symbol.strip():raise ValueError('Snapshot exige símbolo/tema explícito.')
    first,last=[feature_store._utc_timestamp(v,k) for v,k in ((start,'start'),(end,'end'))]
    selection=dict(start=first.isoformat(),end=last.isoformat(),stored_features=[list(p) for p in pairs])
    _feature_only_bounds({'selection':selection})
    _schema(db);source=_bound_source(db,source)
    with db.consistent_read() as conn:
        origin=identity(db,connection=conn)
        definitions,history=_capture_features(db,conn,pairs,symbol,timeframe,first,last,guard=guard)
    guard();blocks={}
    manifest=dict(schema_version=FEATURE_ONLY_VERSION,source=_source(source,origin['namespace']),symbol=symbol,timeframe=timeframe,
        selection=selection,period=dict(first=first.isoformat(),last=last.isoformat(),rows=len(history)),
        time=dict(storage_basis='UTC',consumer_basis='UTC',broker_utc_offset_hours=0,offset_state='declared'),
        specification=None,derivation=dict(feature_history_basis=FEATURE_ONLY_HISTORY_BASIS,market_data_included=False,
            instrument_context=dict(specification_status='unknown',historical_validity='no_market_data_in_feature_only_snapshot')),
        frames={})
    for role,frame,column in [('feature_definitions',definitions,'registered_at_utc'),('feature_history',history,'observation_time')]:
        guard();manifest['frames'][role]=_blocks(frame,column,blocks)
    payload=_json(manifest);bundle=dict(format=f'mt5x.dataset.v{FEATURE_ONLY_VERSION}',manifest_id=_hash(payload),manifest=manifest,blocks=blocks)
    guard();_persist(db,bundle,guard=guard)
    return load(db,bundle['manifest_id'])


def _validate_features(manifest, frames):
    from mt5_extracao.analytics import feature_store, query_service

    offset = manifest["time"]["broker_utc_offset_hours"]
    if (manifest["time"]["offset_state"] != "declared" or type(offset) not in (int, float) or
            not math.isfinite(offset)):
        raise ValueError("relógio dos indicadores não declarado")
    pairs = _feature_selection(manifest["selection"]["stored_features"])
    if not pairs or manifest["selection"]["stored_features"] != [list(pair) for pair in pairs]:
        raise ValueError("seleção de indicadores divergente")
    expected_basis=FEATURE_ONLY_HISTORY_BASIS if manifest['schema_version']==FEATURE_ONLY_VERSION else FEATURE_HISTORY_BASIS
    if manifest["derivation"].get("feature_history_basis") != expected_basis:
        raise ValueError("recorte de indicadores desconhecido")
    definitions, history = frames["feature_definitions"], frames["feature_history"]
    if list(definitions.columns) != ["feature_id", "algorithm_version", "registered_at_utc", "definition_json"]:
        raise ValueError("colunas de contratos desconhecidas")
    if definitions.duplicated(["feature_id", "algorithm_version"]).any():
        raise ValueError("contrato duplicado")
    registered = {}
    for row in definitions.itertuples(index=False):
        entry = json.loads(row.definition_json)
        key = row.feature_id, row.algorithm_version
        if (not isinstance(entry, dict) or _json(entry) != row.definition_json or
                (entry.get("feature_id"), entry.get("algorithm_version")) != key or
                entry.get("registered_at_utc") != row.registered_at_utc):
            raise ValueError("identidade do contrato divergente")
        stored = entry.get("registered_definition")
        if not isinstance(stored, dict) or (stored.get("feature_id"), stored.get("algorithm_version")) != key:
            raise ValueError("contrato sem registro de origem")
        for name, value in stored.items():
            if entry.get(name) != value:
                raise ValueError("contrato divergente dos metadados registrados")
        registered[key] = stored
    if set(registered) != set(pairs):
        raise ValueError("contratos divergentes da seleção")
    if list(history.columns) != list(feature_store.VALUE_COLUMNS) or len(history) > query_service.MAX_SELECTION_ROWS:
        raise ValueError("histórico de indicadores sem limites ou colunas conhecidas")
    if history.empty:
        return
    if history.duplicated(["symbol", "tf", "observation_time", "feature_id", "algorithm_version", "revision"]).any():
        raise ValueError("revisão de indicador duplicada")
    for name in ("observation_time", "available_at_utc", "observed_at_utc", "valid_until_utc"):
        if not isinstance(history[name].dtype, pd.DatetimeTZDtype) or str(history[name].dt.tz) != "UTC":
            raise ValueError("relógio dos indicadores sem UTC explícito")
        if name != "valid_until_utc" and history[name].isna().any():
            raise ValueError("horário obrigatório ausente")
    if ((history.available_at_utc < history.observed_at_utc).any() or
            (history.valid_until_utc.notna() & (history.valid_until_utc <= history.available_at_utc)).any()):
        raise ValueError("disponibilidade de indicador inválida")
    tf = timeframes.parse(manifest["timeframe"])
    if manifest['schema_version']==FEATURE_ONLY_VERSION:
        start,end=_feature_only_bounds(manifest)
    else:
        bars, offset = frames["bars"], manifest["time"]["broker_utc_offset_hours"]
        start, end = _window_utc(bars, tf.name, offset)
    if ((history.observation_time < start) | (history.observation_time >= end)).any():
        raise ValueError("observação fora da janela congelada")
    for row in history.itertuples(index=False):
        key = row.feature_id, row.algorithm_version
        if key not in registered or row.symbol != manifest["symbol"] or row.tf != tf.name:
            raise ValueError("fato pertence a outro contrato, ativo ou timeframe")
        if (isinstance(row.revision, (bool, np.bool_)) or pd.isna(row.revision) or row.revision < 1 or
                int(row.revision) != row.revision):
            raise ValueError("número de revisão inválido")
        if not isinstance(row.quality, str) or not row.quality:
            raise ValueError("qualidade ausente")
        numeric, category = pd.notna(row.numeric_value), pd.notna(row.categorical_value)
        if numeric and category:
            raise ValueError("valor numérico e categoria simultâneos")
        value = row.numeric_value if numeric else row.categorical_value if category else None
        if value is not None:
            feature_store._normalize_value(value)
        elif row.quality not in {"INVALIDATED", "UNAVAILABLE"}:
            raise ValueError("valor ausente sem estado explícito")
        kind = registered[key].get("value_type")
        if kind == "BOOLEAN" and category:
            if value not in {"true", "false"}:
                raise ValueError("booleano armazenado inválido")
            value = value == "true"
        feature_store._validate_declared_value_type(value, kind, quality=row.quality)
        if not isinstance(json.loads(row.metadata_json), dict):
            raise ValueError("metadados do fato precisam ser objeto")


def _validated(bundle):
    try:
        if set(bundle) != {"format", "manifest_id", "manifest", "blocks"}:
            raise ValueError("envelope desconhecido")
        manifest = bundle["manifest"]
        version = manifest["schema_version"]
        if type(version) is not int or version not in (1, 2, 3, FEATURE_VERSION, FEATURE_ONLY_VERSION, ZONED_VERSION) or bundle["format"] != f"mt5x.dataset.v{version}":
            raise ValueError("versão desconhecida")
        if _hash(_json(manifest)) != bundle["manifest_id"]:
            raise ValueError("hash do manifesto divergente")
        if set(manifest) != {"schema_version", "source", "symbol", "timeframe", "selection", "period", "time",
                             "specification", "derivation", "frames"}:
            raise ValueError("campos de manifesto desconhecidos")
        clock = manifest["time"]
        if not {"storage_basis", "consumer_basis", "broker_utc_offset_hours"} <= clock.keys():
            raise ValueError("metadados do relógio ausentes")
        # V1/V2 e o V3 anterior ao BD05 gravavam o offset sem offset_state.
        # Desde V4 o estado é obrigatório. O manifesto importado mantém seu hash.
        offset_state = clock.get("offset_state") if version <= 3 else clock["offset_state"]
        provenance = manifest["source"]
        if not re.fullmatch(r"[a-f0-9]{32}", provenance["namespace"]):
            raise ValueError("origem lógica inválida")
        if _source({k: provenance[k] for k in ("provider", "server", "derivation")}, provenance["namespace"]) != provenance:
            raise ValueError("proveniência inválida")
        frames = {}
        referenced = set()
        roles = {"bars", "events", "market_calendar"} | ({"instrument_history"} if version >= 2 else set())
        if version in (3, FEATURE_VERSION, ZONED_VERSION):
            families = manifest["derivation"]["market_families"]
            if not isinstance(families, list) or families != sorted(set(families)) or set(families) - {"ticks", "book"}:
                raise ValueError("famílias de mercado inválidas")
            roles |= {"acquisition_evidence", "derived_bars", *families}
        if version == FEATURE_ONLY_VERSION:
            roles={'feature_definitions','feature_history'}
        if version == FEATURE_VERSION:
            roles |= {"feature_definitions", "feature_history"}
        for role, ids in manifest["frames"].items():
            if role not in roles or not ids:
                raise ValueError("coleção desconhecida")
            def payloads():
                for digest in ids:
                    referenced.add(digest)
                    payload = bundle["blocks"][digest]
                    if _hash(payload) != digest:
                        raise ValueError("hash do bloco divergente")
                    yield json.loads(payload)
            frames[role] = _decode_frames(payloads())
        if set(frames) != roles:
            raise ValueError("coleção ausente")
        if set(bundle["blocks"]) != referenced:
            raise ValueError("blocos não cobertos pelo manifesto")
        if version==FEATURE_ONLY_VERSION:
            start,end=_feature_only_bounds(manifest)
            if (timeframes.parse(manifest['timeframe']) is None or not isinstance(manifest['symbol'],str) or not manifest['symbol'].strip() or
                type(manifest['period'].get('rows')) is not int or
                manifest['period']!=dict(first=start.isoformat(),last=end.isoformat(),rows=len(frames['feature_history'])) or
                manifest['time']!=dict(storage_basis='UTC',consumer_basis='UTC',broker_utc_offset_hours=0,offset_state='declared') or
                manifest['specification'] is not None or manifest['derivation']!=dict(feature_history_basis=FEATURE_ONLY_HISTORY_BASIS,
                    market_data_included=False,instrument_context=dict(specification_status='unknown',historical_validity='no_market_data_in_feature_only_snapshot'))):
                raise ValueError('Snapshot somente de séries não pode declarar mercado/especificação/relógio implícitos.')
            _validate_features(manifest,frames)
            return Snapshot(bundle['manifest_id'],copy.deepcopy(manifest),frames)
        bars = frames["bars"]
        if (bars.empty or manifest["period"]["rows"] != len(bars) or
                manifest["period"]["first"] != str(bars.time.iloc[0]) or
                manifest["period"]["last"] != str(bars.time.iloc[-1])):
            raise ValueError("período divergente do conteúdo")
        if version == ZONED_VERSION:
            tf = timeframes.parse(manifest["timeframe"])
            if (manifest["time"] != _zoned_clock(manifest["symbol"], manifest["timeframe"]) or families or
                    not _metaquotes_server(provenance) or not _metaquotes_study_period(tf)):
                raise ValueError("perfil do relógio histórico divergente")
            local = pd.DatetimeIndex(bars.time)
            utc = pd.DatetimeIndex(bars.time_utc)
            if (str(utc.tz) != "UTC" or local.tz is not None or
                    any(times.hasnans or not times.is_monotonic_increasing or times.has_duplicates
                        for times in (local, utc)) or
                    not (local - utc.tz_localize(None)).isin(pd.to_timedelta([2, 3], unit="h")).all() or
                    (utc[1:] - utc[:-1] < pd.Timedelta(minutes=tf.minutes)).any()):
                raise ValueError("horários UTC incompatíveis com o perfil histórico")
        elif "time_utc" in bars or offset_state == "zone":
            raise ValueError("horários zonados exigem o formato de snapshot correspondente")
        if version >= 2:
            from mt5_extracao.analytics import instruments
            instruments.validate_history(frames["instrument_history"])
            if any(frames["instrument_history"].symbol != manifest["symbol"]):
                raise ValueError("histórico pertence a outro instrumento")
            context_bars = bars.assign(time=bars.time_utc) if version == ZONED_VERSION else bars
            context = instruments.context(frames["instrument_history"], context_bars, manifest["time"]["broker_utc_offset_hours"])
            if manifest["derivation"].get("instrument_context") != context:
                raise ValueError("vigência do instrumento divergente do histórico")
            if context["specification_status"] == "known":
                fact = instruments.specification(frames["instrument_history"], _snapshot_first_utc(bars, manifest["time"]))
                expected = _specification(dict(fact["payload"], symbol=manifest["symbol"]))
                if manifest["specification"] != expected:
                    raise ValueError("propriedades divergentes da vigência declarada")
        if version >= 3:
            from mt5_extracao.analytics import data_eligibility
            if list(frames["acquisition_evidence"].columns) != _EVIDENCE_COLUMNS:
                raise ValueError("colunas de evidência desconhecidas")
            if list(frames["derived_bars"].columns) != _DERIVED_FIELDS:
                raise ValueError("colunas de derivação desconhecidas")
            for role in ("ticks", "book", "derived_bars"):
                if role in frames and ("symbol" not in frames[role] or any(frames[role].symbol != manifest["symbol"])):
                    raise ValueError("família de outro ativo")
            tf = timeframes.parse(manifest["timeframe"])
            recorded = manifest["derivation"]["data_quality"]
            quality = data_eligibility.assess(
                bars, bar_minutes=tf.minutes or 1440, ticks=frames.get("ticks"), book=frames.get("book"),
                evidence=_evidence_items(frames["acquisition_evidence"]), derived=frames["derived_bars"],
                symbol=manifest["symbol"], timeframe=tf.name, version=recorded["version"])
            if _json(quality) != _json(recorded):
                raise ValueError("qualidade divergente dos dados capturados")
        if version == FEATURE_VERSION:
            _validate_features(manifest, frames)
        return Snapshot(bundle["manifest_id"], copy.deepcopy(manifest), frames)
    except (KeyError, TypeError, ValueError, AttributeError, IndexError, OverflowError) as error:
        raise ValueError("Snapshot sem integridade; reimporte uma cópia íntegra ou recapture a origem.") from error


def _persist(db, bundle, *, guard=None):
    saved = _validated(bundle)
    _schema(db)
    with _LOCK, db.engine.begin() as conn:
        _persist_validated(conn, bundle,guard=guard)
        if guard is not None:guard()
    return saved


def _persist_validated(conn, bundle, *, guard=None):
    """Publica bytes já validados, também na transação de um consumidor composto."""
    for digest, payload in bundle["blocks"].items():
        if guard is not None:guard()
        conn.execute(text("INSERT INTO _dataset_blocks (block_id,payload_json) VALUES (:id,:payload) "
                          "ON CONFLICT(block_id) DO NOTHING"), {"id": digest, "payload": payload})
        actual = conn.execute(text("SELECT payload_json FROM _dataset_blocks WHERE block_id=:id"),
                              {"id": digest}).scalar_one()
        if actual != payload:
            raise ValueError("Bloco existente sem integridade; restaure uma cópia íntegra em destino isolado.")
    payload = _json(bundle["manifest"])
    conn.execute(text("INSERT INTO _dataset_manifests (manifest_id,payload_json,captured_at) "
                      "VALUES (:id,:payload,:stamp) ON CONFLICT(manifest_id) DO NOTHING"),
                 {"id": bundle["manifest_id"], "payload": payload,
                  "stamp": datetime.now(timezone.utc).isoformat()})
    actual = conn.execute(text("SELECT payload_json FROM _dataset_manifests WHERE manifest_id=:id"),
                          {"id": bundle["manifest_id"]}).scalar_one()
    if actual != payload:
        raise ValueError("Manifesto existente sem integridade; restaure uma cópia íntegra.")


def _bundle(db, manifest_id):
    if (db is None or getattr(db, "engine", None) is None or
            not re.fullmatch(r"[a-f0-9]{64}", str(manifest_id)) or not inspect(db.engine).has_table("_dataset_manifests")):
        raise ValueError("Revisão de dados indisponível; importe o snapshot ou recapture a origem.")
    with db.consistent_read() as conn:
        if not inspect(conn).has_table("_dataset_blocks"):
            raise ValueError("Snapshot sem integridade; recupere os blocos de uma cópia íntegra.")
        payload = conn.execute(text("SELECT payload_json FROM _dataset_manifests WHERE manifest_id=:id"),
                               {"id": manifest_id}).scalar()
        if payload is None:
            raise ValueError("Revisão de dados indisponível; importe o snapshot ou recapture a origem.")
        try:
            manifest = json.loads(payload)
            version = manifest["schema_version"]
            blocks = {}
            for ids in manifest["frames"].values():
                for digest in ids:
                    value = conn.execute(text("SELECT payload_json FROM _dataset_blocks WHERE block_id=:id"),
                                         {"id": digest}).scalar()
                    if value is None:
                        raise ValueError("bloco ausente")
                    blocks[digest] = value
        except (KeyError, TypeError, ValueError) as error:
            raise ValueError("Snapshot sem integridade; reimporte uma cópia íntegra.") from error
    return {"format": f"mt5x.dataset.v{version}", "manifest_id": manifest_id, "manifest": manifest, "blocks": blocks}


def _reopen(db, saved):
    """Depois do commit, reler todos os blocos. Somente bytes idênticos conservam a decodificação."""
    manifest_id = saved.manifest_id
    bundle = _bundle(db, manifest_id)
    if (_hash(_json(bundle["manifest"])) != manifest_id or _hash(_json(saved._manifest)) != manifest_id or
            any(_hash(block) != digest for digest, block in bundle["blocks"].items())):
        raise ValueError("Snapshot sem integridade. Recupere o manifesto e seus blocos.")
    return saved


class BatchReader:
    """Decodificação compartilhada em leituras sequenciais da mesma base.

    Guarda no máximo quatro revisões e limita a soma das estimativas de bytes
    dos quadros e manifestos. Cada uso relê e confere os blocos persistidos.
    As propriedades públicas de Snapshot já devolvem cópias independentes.
    """
    def __init__(self, db, limit=32*1024**2):
        self.db, self.limit = db, limit
        self._items = {}

    def remember(self, snapshot):
        frames = snapshot._frames
        if any(name in frames for name in ("ticks", "book", "feature_history")):
            return
        size = len(_json(snapshot._manifest).encode()) + sum(
            int(frame.memory_usage(index=True, deep=True).sum()) for frame in frames.values())
        if size > self.limit:
            return
        self._items.pop(snapshot.manifest_id, None)
        while len(self._items) >= 4 or sum(n for _, n in self._items.values()) + size > self.limit:
            del self._items[next(iter(self._items))]
        self._items[snapshot.manifest_id] = (snapshot, size)

    def load(self, db, manifest_id):
        if self.db is not db:
            raise ValueError("Lote de outra base de dados.")
        item = self._items.pop(manifest_id, None)
        if item is None:
            snapshot = load(db, manifest_id)
            self.remember(snapshot)
            return snapshot
        saved = _reopen(db, item[0])
        self._items[manifest_id] = item
        return saved


def load(db, manifest_id):
    return _validated(_bundle(db, manifest_id))


def bind(db, run_id, manifest_id, *, connection=None):
    """Referência imutável; com connection integra a mesma transação que publica o run."""
    if connection is None:
        load(db, manifest_id)
        with db.engine.begin() as conn:
            return bind(db, run_id, manifest_id, connection=conn)
    if not inspect(connection).has_table("_dataset_manifests") or connection.execute(text(
            "SELECT 1 FROM _dataset_manifests WHERE manifest_id=:id"), {"id": manifest_id}).scalar() is None:
        raise ValueError("Revisão de dados indisponível; não publique o run sem recuperar a origem.")
    connection.execute(text("INSERT INTO _dataset_references (run_id,manifest_id) VALUES (:run,:id) "
                            "ON CONFLICT(run_id) DO NOTHING"), {"run": run_id, "id": manifest_id})
    actual = connection.execute(text("SELECT manifest_id FROM _dataset_references WHERE run_id=:run"),
                                {"run": run_id}).scalar_one()
    if actual != manifest_id:
        raise ValueError("Run já referencia outra revisão; crie uma execução nova para os dados alterados.")


def for_run(db, run_id, *, reader=None):
    if db is None or getattr(db, "engine", None) is None:
        return None
    with db.engine.connect() as conn:
        ident = None
        if inspect(conn).has_table("_dataset_references"):
            ident = conn.execute(text("SELECT manifest_id FROM _dataset_references WHERE run_id=:run"),
                                 {"run": run_id}).scalar()
        if inspect(conn).has_table("_robot_runs"):
            metrics = conn.execute(text("SELECT metrics_json FROM _robot_runs WHERE run_id=:run"),
                                   {"run": run_id}).scalar()
            if metrics:
                try:
                    advertised = json.loads(metrics).get("data_manifest_id")
                except (ValueError, AttributeError) as error:
                    raise ValueError("Proveniência do run sem integridade; recupere o registro original.") from error
                if advertised is not None and advertised != ident:
                    raise ValueError("Referência de dados indisponível; recupere o snapshot antes de analisar o run.")
    if ident is None:
        return None
    return load(db, ident) if reader is None else reader.load(db, ident)


def bars_revision(db, manifest):
    """Compara, sem gravar, as barras congeladas de um manifesto com a base atual.

    Relê a mesma janela (início da seleção até a última barra congelada) pelo leitor de ``capture`` e confere os
    blocos. Estados: ``igual``, ``ampliada`` (janela intacta e barras novas depois dela), ``revisada`` (alguma barra
    da janela mudou ou sumiu) e ``removida`` (série ausente). Snapshots só de séries não têm barras: ``sem_barras``.
    """
    if manifest.get("schema_version") == FEATURE_ONLY_VERSION:
        return {"state": "sem_barras", "message": "Snapshot só de séries persistidas; não há barras a conferir."}
    tf = timeframes.parse(manifest["timeframe"])
    period = manifest["period"]
    frozen = manifest["frames"]["bars"]
    bars = db.load_ohlcv(manifest["symbol"], tf.label, manifest["selection"]["start"], period["last"])
    if bars.empty:
        return {"state": "removida", "rows": 0, "frozen_rows": period["rows"],
                "message": f"A base não tem mais barras de {manifest['symbol']} {tf.name} na janela congelada."}
    if manifest["schema_version"] == ZONED_VERSION:
        try:
            bars = _freeze_legacy_clock(bars)
        except ValueError as error:
            return {"state": "revisada", "rows": len(bars), "frozen_rows": period["rows"], "message": str(error)}
    if _blocks(bars, "time", {}) != frozen:
        return {"state": "revisada", "rows": len(bars), "frozen_rows": period["rows"],
                "message": f"A janela congelada mudou na base ({period['rows']} barras congeladas, {len(bars)} agora); "
                           "o estudo mostra os valores congelados."}
    newer = db.load_ohlcv(manifest["symbol"], tf.label, pd.Timestamp(period["last"]) + pd.Timedelta(seconds=1), None)
    if len(newer):
        return {"state": "ampliada", "rows": len(bars), "frozen_rows": period["rows"], "newer_rows": len(newer),
                "newer_last": str(newer.time.iloc[-1]),
                "message": f"Janela congelada intacta; a base tem {len(newer)} barra(s) depois dela."}
    return {"state": "igual", "rows": len(bars), "frozen_rows": period["rows"],
            "message": "A base ainda tem exatamente as barras congeladas."}


def export_snapshot(db, manifest_id, destination):
    bundle = _bundle(db, manifest_id)
    _validated(bundle)
    path = Path(destination)
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = _json(bundle)
    # Não sobrescrever um arquivo do usuário ou uma exportação anterior diferente.
    try:
        with path.open("x", encoding="utf-8", newline="\n") as output:
            output.write(payload)
    except FileExistsError:
        if path.read_text(encoding="utf-8") != payload:
            raise ValueError("Destino já contém outro arquivo; escolha um nome novo para exportar.") from None
    return str(path)


def import_snapshot(db, source):
    try:
        text = Path(source).read_text(encoding="utf-8")
    except (ValueError, OSError) as error:
        raise ValueError("Arquivo sem integridade; confira o pacote de dados antes de importar.") from error
    return import_snapshot_text(db, text)


def import_snapshot_text(db, text):
    """Mesmo contrato de import_snapshot para o conteúdo já lido (ex.: arquivo enviado pela interface)."""
    try:
        bundle = json.loads(text)
        snapshot = _validated(bundle)
    except (ValueError, TypeError) as error:
        raise ValueError("Arquivo sem integridade; confira o pacote de dados antes de importar.") from error
    _persist(db, bundle)
    return snapshot
