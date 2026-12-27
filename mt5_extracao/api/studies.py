"""Estudos persistidos do MT5 Plus: percurso Dados → gráfico → estudo → resultado verificável → reabertura.

O cálculo é o do Laboratório (Analisar, T20.22-LAB1), o mesmo de Tkinter, CLI e SDK:
``laboratory.service.capture_selection`` congela a janela no store de snapshots (``_dataset_manifests``) e
``laboratory.service.analyze`` produz o relatório com ``analysis_id``. Este módulo só valida o pedido, executa o
serviço em segundo plano com cancelamento, grava o relatório **exatamente** como ``analyze --out`` o escreveria e o
reabre por ``service.load_report``. Nenhum indicador é calculado aqui nem no navegador (INV-9).

Tabelas novas e aditivas (INV-6): ``_mt5p_studies`` (``study_id + revision``) e ``_mt5p_study_annotations``
(notas, linhas e regiões do modelo LAB-08 ``laboratory.annotations.Study``, amarradas ao ``analysis_id`` da revisão). A primeira gravação cria a revisão 1;
salvar de novo o mesmo ``analysis_id`` não cria revisão; um resultado diferente (outros parâmetros, janela ou corte)
vira a revisão seguinte, com o pedido e o ``analysis_id`` próprios. Preferências de tela continuam no navegador.
"""
from __future__ import annotations

import datetime as _dt
import json
import logging
import secrets
import threading
import time
from typing import Optional

from sqlalchemy import Column, Integer, MetaData, String, Table, Text, and_, func, inspect, insert, select
from sqlalchemy.exc import IntegrityError

log = logging.getLogger(__name__)

STUDIES_TABLE = "_mt5p_studies"
SCHEMA_VERSION = 1
KIND = "laboratory.analyze"
MAX_FEATURES = 8
MAX_IMPORT_BYTES = 32 * 1024 * 1024
MIN_BARS, DEFAULT_BARS = 50, 500
MAX_JOBS = 4

_metadata = MetaData()
studies = Table(
    STUDIES_TABLE, _metadata,
    Column("study_id", String(32), primary_key=True),
    Column("revision", Integer, primary_key=True, autoincrement=False),
    Column("kind", String(32)), Column("title", String(200)), Column("symbol", String(64)),
    Column("timeframe", String(8)), Column("analysis_id", String(64)), Column("formula_source_sha256", String(64)),
    Column("request_json", Text), Column("report_json", Text), Column("created_at", String(32)),
    Column("schema_version", Integer),
)
annotations = Table(
    "_mt5p_study_annotations", _metadata,
    Column("study_id", String(32), primary_key=True),
    Column("revision", Integer, primary_key=True, autoincrement=False),
    Column("analysis_id", String(64)), Column("study_json", Text), Column("updated_at", String(32)),
    Column("schema_version", Integer),
)
_schema_lock = threading.Lock()
_write_lock = threading.Lock()


class StudyError(ValueError):
    """Pedido recusado com estado explícito (``state``) e status HTTP."""

    def __init__(self, state: str, message: str, status: int = 422, **extra):
        super().__init__(message)
        self.state, self.status, self.extra = state, status, extra

    def payload(self) -> dict:
        return {"ok": False, "state": self.state, "message": str(self), **self.extra}


def _now() -> str:
    return _dt.datetime.now(_dt.timezone.utc).isoformat(timespec="seconds")


def ensure_schema(engine) -> None:
    with _schema_lock:
        _metadata.create_all(engine, tables=[studies, annotations])


# --- catálogo e validação ----------------------------------------------------------------------------------

def catalog() -> dict:
    """Indicadores que o Laboratório aceita, com fórmula, versão, unidade, aquecimento e parâmetros."""
    from mt5_extracao.laboratory import angular
    from mt5_extracao.analytics import indicator_registry
    from mt5_extracao.laboratory import service
    items = [{"id": d["feature_id"], "name": d["name"], "family": d["family"], "unit": d["unit"],
              "algorithm_version": d["algorithm_version"], "formula": d["formula"], "parameters": d["parameters"],
              "warmup": d["warmup_count"], "warmup_unit": d["warmup_unit"], "availability": d["availability_rule"],
              "source": d["source_id"]} for d in [*indicator_registry.definitions(), *angular.definitions()]]
    strategies = [{"key": item["key"], "name": item["name"], "params": item["params"], "warmup": item["warmup"],
                   "parameters": item["parameters"], "basis": item["basis"]} for item in service.catalog()["strategies"]]
    return {"kind": KIND, "laboratory_version": service.VERSION, "formula_source_sha256": service.formula_source_hash(),
            "indicators": items, "strategies": strategies, "default_features": list(service.DEFAULT_FEATURES),
            "limits": {"features": MAX_FEATURES, "min_bars": MIN_BARS, "default_bars": DEFAULT_BARS,
                       "max_bars": service.MAX_BARS, "timeframes": service.MAX_TIMEFRAMES,
                       "channels": service.MAX_CHANNELS}}


MAX_SNAPSHOT_BYTES = 64 * 1024 * 1024        # o mesmo teto do Tk em "Importar e vincular snapshot…"


def import_link_snapshot(db, text: str) -> dict:
    """Importa um snapshot exportado (pacote de dados íntegro) no store e devolve o vínculo congelado a escolher."""
    from mt5_extracao.analytics import datasets
    if not isinstance(text, str) or not text.strip():
        raise StudyError("parametro_invalido", "Envie o conteúdo do snapshot JSON.")
    if len(text.encode("utf-8")) > MAX_SNAPSHOT_BYTES:
        raise StudyError("parametro_invalido", "Snapshot excede 64 MiB; exporte uma janela menor antes de importar.")
    try:
        snapshot = datasets.import_snapshot_text(db, text)
    except ValueError as error:
        raise StudyError("snapshot_recusado", str(error))
    manifest = snapshot.manifest
    return {"manifest_id": snapshot.manifest_id, "symbol": manifest.get("symbol"), "timeframe": manifest.get("timeframe"),
            "features": [[d["feature_id"], d["algorithm_version"]] for d in snapshot.feature_definitions]}


def crossings(db, study_id: str, revision: Optional[int] = None, cancel_check=None) -> dict:
    """"Calcular todos os pares da análise" (Tk) / `laboratory crossings --analysis`: lê o relatório gravado."""
    from mt5_extracao.laboratory import angular
    from mt5_extracao.laboratory import service
    row = load(db.engine, study_id, revision)["row"]
    report = angular.load_report(row["report_json"])
    try:
        result = service.crossings(report, cancel_check=cancel_check)
    except ValueError as error:
        raise StudyError("cruzamentos_indisponiveis", str(error))
    return {"study_id": study_id, "revision": row["revision"], **result}


def _frozen(db, study_id: str, revision: Optional[int]):

    from mt5_extracao.laboratory import angular
    row = load(db.engine, study_id, revision)["row"]
    return row, angular.load_report(row["report_json"])


def report_html(db, study_id: str, revision: Optional[int] = None, *, protocol_id: str = "", key: str = "",
                execution: Optional[dict] = None) -> dict:
    """"Exportar relatório HTML…" (Tk) / `laboratory report --analysis --out [--evaluation]`: o mesmo renderizador."""
    from mt5_extracao.laboratory import report as renderer
    row, report = _frozen(db, study_id, revision)
    evaluation = None
    if protocol_id or key:
        evaluation = protocol_receipt(db, study_id, protocol_id, key, revision)["receipt"]
    try:
        html = renderer.render(report, evaluation=evaluation, execution=execution)
    except ValueError as error:
        raise StudyError("recibo_recusado", str(error))
    return {"html": html, "analysis_id": report["analysis_id"], "revision": row["revision"]}


# --- protocolo registrado (Tk "Registrar protocolo JSON…"/"Avaliar…", CLI protocol-register/-evaluate) -------
def protocol_template(db, study_id: str, revision: Optional[int] = None) -> dict:
    """Ponto de partida editável: terços cronológicos, horizontes 1 e 6, até 24 hipóteses, sem calendário inventado."""
    import pandas as pd
    _row, report = _frozen(db, study_id, revision)
    times, n = report["times"], len(report["times"])
    edges = [0, n // 3, n * 2 // 3, n]
    roles = ("train", "validation", "holdout")
    windows = {role: {"start": times[a], "end": times[b] if b < n else (pd.Timestamp(times[-1]) + pd.Timedelta(nanoseconds=1)).isoformat()}
               for role, a, b in zip(roles, edges[:-1], edges[1:])}
    calendar = bool(report.get("calendar_receipts")) and len(report.get("session_ids") or []) == n \
        and all(report.get("session_ids") or [])
    channels = [c["id"] for c in report["channels"]][:12]
    return {"name": "plus.relacoes", "revision": 1, "channels": channels, "horizons": [1, 6], "windows": windows,
            "session_basis": "frozen_calendar" if calendar else "utc_day_exploratory", "method": "spearman",
            "bootstrap_replicates": 99, "seed": 7}


def protocol_register(db, study_id: str, definition, revision: Optional[int] = None) -> dict:
    from mt5_extracao import sdk
    _row, report = _frozen(db, study_id, revision)
    if not isinstance(definition, dict):
        raise StudyError("parametro_invalido", "Envie {\"definition\": <protocolo JSON>}.")
    try:
        return sdk.register_laboratory_protocol(db, report, definition)
    except ValueError as error:
        raise StudyError("protocolo_recusado", str(error))


def protocol_evaluate(db, study_id: str, protocol_id: str, key, revision: Optional[int] = None) -> dict:
    """Admissão e exposição são gravadas no ledger antes do cálculo (relations.evaluate); a mesma chave devolve o recibo."""
    from mt5_extracao import sdk
    from mt5_extracao.analytics import producer_jobs
    _row, report = _frozen(db, study_id, revision)
    if not isinstance(key, str) or not key.strip():
        raise StudyError("parametro_invalido", "Informe a chave desta avaliação (letras, números e hífen).")
    memory = producer_jobs.process_memory_budget_mb()                                        # mesmo orçamento do Tk
    try:
        return sdk.evaluate_laboratory_protocol(db, report, protocol_id, key=key.strip(), max_memory_mb=memory)
    except (ValueError, KeyError, LookupError) as error:
        raise StudyError("avaliacao_recusada", str(error))


def protocol_receipt(db, study_id: str, protocol_id: str, key: str, revision: Optional[int] = None) -> dict:
    from mt5_extracao.experiments import relations
    _row, report = _frozen(db, study_id, revision)
    value = relations.receipt(db, protocol_id, key) if protocol_id and key else None
    if value is None:
        raise StudyError("recibo_ausente", "Nenhum recibo com esse protocolo e chave nesta base.", 404)
    try:
        return {"receipt": relations.validate_receipt(report, value)}
    except ValueError as error:
        raise StudyError("recibo_recusado", str(error))


def candle(db, study_id: str, index: int, revision: Optional[int] = None, *, execution: Optional[dict] = None) -> dict:
    """Aba Candle do Tk / `laboratory candle --analysis --index [--execution]`: valores, recebimentos e publicação."""
    from mt5_extracao import sdk
    _row, report = _frozen(db, study_id, revision)
    try:
        result = sdk.laboratory_candle(report, index, execution=execution)
        evidence = {channel["id"]: channel["angular"][index] for channel in report["channels"] if "angular" in channel}
        for channel in result["channels"]:
            if channel["id"] in evidence:
                channel["angular"] = evidence[channel["id"]]
        return result
    except ValueError as error:
        raise StudyError("parametro_invalido", str(error))


def link_sources(db, *, query: str = "", page: int = 0, size: int = 50) -> dict:
    """Séries armazenadas que podem ser vinculadas ao ativo (Tk: inventário de "Fontes"); nenhuma é coletada aqui."""
    from mt5_extracao.laboratory import inventory
    terms = str(query or "").casefold().split()
    rows = []
    for entry in inventory.entries(db):
        for series in entry["series"]:
            text = f"{entry['name']} {entry['feature_id']} {series['symbol']} {series['timeframe']}".casefold()
            if all(term in text for term in terms):
                rows.append({"feature_id": entry["feature_id"], "algorithm_version": entry["algorithm_version"],
                             "name": entry["name"], "family": entry.get("family"), "unit": entry.get("unit"),
                             "origin": entry.get("origin"), "symbol": series["symbol"],
                             "timeframe": series["timeframe"], "first": _text(series.get("first")),
                             "last": _text(series.get("last")), "facts": series.get("facts"),
                             # Janela padrão do Tk: da primeira observação até o fim exclusivo da última.
                             "window": _window(series)})
    page = max(0, min(int(page), max(0, (len(rows) - 1) // size)))
    return {"total": len(rows), "page": page, "size": size, "items": rows[page * size:(page + 1) * size]}


def _window(series) -> Optional[dict]:
    import pandas as pd
    from mt5_extracao import timeframes
    tf = timeframes.parse(series["timeframe"])
    if tf is None or tf.minutes is None or not series.get("first") or not series.get("last"):
        return None
    return {"start": str(series["first"]),
            "end": (pd.Timestamp(series["last"]) + pd.Timedelta(minutes=tf.minutes)).isoformat()}


def _text(value):
    return value.isoformat() if hasattr(value, "isoformat") else (None if value is None else str(value))


def stored_catalog(db) -> list:
    """Versões gravadas na base que o Laboratório aceita como fato congelado (Tk: origem "Armazenados")."""
    from mt5_extracao.laboratory import service
    rows = service.catalog(db)["stored_indicators"]
    return [{"feature_id": r["feature_id"], "algorithm_version": r["algorithm_version"], "name": r.get("name"),
             "name_status": r.get("name_status"), "family": r.get("family"), "unit": r.get("unit"),
             "origin": r.get("origin"), "metadata_state": r.get("metadata_state"),
             "value_type": r.get("value_type")} for r in rows]


def validate_request(body) -> dict:
    from mt5_extracao.laboratory import angular
    from mt5_extracao import timeframes

    from mt5_extracao.laboratory import service
    if not isinstance(body, dict):
        raise StudyError("parametro_invalido", "O pedido precisa ser um objeto JSON.")
    symbol, timeframe = body.get("symbol"), body.get("timeframe")
    if not isinstance(symbol, str) or not 0 < len(symbol) <= 64:
        raise StudyError("parametro_invalido", "Informe o ativo (até 64 caracteres).")
    tf = timeframes.parse(timeframe) if isinstance(timeframe, str) else None
    if tf is None or tf.minutes is None:
        raise StudyError("parametro_invalido", "Timeframe desconhecido para o Laboratório.")
    bars = body.get("bars", DEFAULT_BARS)
    if isinstance(bars, bool) or not isinstance(bars, int) or not MIN_BARS <= bars <= service.MAX_BARS:
        raise StudyError("parametro_invalido", f"bars deve ser um inteiro entre {MIN_BARS} e {service.MAX_BARS}.")
    extra = body.get("timeframes", [tf.name])
    if not isinstance(extra, list) or not all(isinstance(item, str) for item in extra):
        raise StudyError("parametro_invalido", "timeframes precisa ser uma lista de nomes (ex.: [\"M5\", \"M15\"]).")
    parsed = [timeframes.parse(item) for item in [tf.name, *extra]]
    if any(item is None or item.minutes is None for item in parsed):
        raise StudyError("parametro_invalido", "Timeframe desconhecido para o Laboratório.")
    names = sorted({item.name for item in parsed}, key=lambda name: timeframes.parse(name).minutes)
    if len(names) > service.MAX_TIMEFRAMES:
        raise StudyError("parametro_invalido", f"Escolha até {service.MAX_TIMEFRAMES} timeframes do mesmo ativo.")
    strategy = body.get("strategy")
    if strategy is not None:
        if (not isinstance(strategy, dict) or not isinstance(strategy.get("key"), str)
                or not isinstance(strategy.get("params", {}), dict)):
            raise StudyError("parametro_invalido", "strategy precisa ser {\"key\": chave registrada, \"params\": {...}}.")
        if strategy["key"] not in service.REGISTRY:
            raise StudyError("parametro_invalido", f"Estratégia fora do registro: {strategy['key'][:60]}")
        strategy = {"key": strategy["key"], "params": strategy.get("params") or {}}
    # Comparação de intenções (`laboratory analyze --compare`, Tk "Comparar outras estratégias"): as marcadas usam o
    # padrão canônico de cada uma; a principal, os parâmetros editados. Repetir a principal não conta.
    compare = body.get("compare", [])
    if not isinstance(compare, list) or not all(isinstance(key, str) for key in compare):
        raise StudyError("parametro_invalido", "compare precisa ser uma lista de chaves de estratégia.")
    extras = []
    for key in compare:
        if key not in service.REGISTRY:
            raise StudyError("parametro_invalido", f"Estratégia fora do registro: {key[:60]}")
        if key != (strategy or {}).get("key") and key not in extras:
            extras.append(key)
    # Fatos gravados (`laboratory freeze/analyze --stored-feature ID VERSAO`): pares explícitos de definição e versão,
    # congelados no snapshot com a disponibilidade declarada de cada decisão; nada é recalculado.
    stored = body.get("stored_features", [])
    try:
        from mt5_extracao.analytics import datasets as _datasets
        stored = [list(pair) for pair in _datasets._feature_selection(stored)] if stored else []
    except ValueError as error:
        raise StudyError("parametro_invalido", str(error))
    if len(stored) > MAX_FEATURES:
        raise StudyError("parametro_invalido", f"Escolha até {MAX_FEATURES} fatos gravados.")
    # Fontes vinculadas (Tk "Fontes, candle e relatório…", CLI --links): o ativo estudado é o do pedido; a forma de
    # cada vínculo é conferida por service.capture_linked_sources ao congelar. Perspectiva: recebimento ou publicação.
    linked = body.get("linked_sources", [])
    if not isinstance(linked, list) or len(linked) > service.MAX_CHANNELS or not all(isinstance(i, dict) for i in linked):
        raise StudyError("parametro_invalido", f"linked_sources precisa ser uma lista de até {service.MAX_CHANNELS} vínculos.")
    basis = body.get("timeline_basis", "received")
    if basis not in ("received", "publication"):
        raise StudyError("parametro_invalido", "timeline_basis precisa ser received (recebimento) ou publication.")
    linked_count = 0
    for item in linked:
        if not isinstance(item.get("features"), list) or not isinstance(item.get("relationship"), str):
            raise StudyError("parametro_invalido", "Cada vínculo exige features [[id, versão]] e relationship (texto).")
        linked_count += len(item["features"])
    features = body.get("features", [])
    if (not isinstance(features, list) or len(features) > MAX_FEATURES
            or (not features and strategy is None and not extras and not stored and not linked)
            or not all(isinstance(f, str) for f in features) or len(set(features)) != len(features)):
        raise StudyError("parametro_invalido", f"Escolha até {MAX_FEATURES} indicadores distintos, fatos gravados ou uma estratégia.")
    channels = (len(features) + len(stored) + (strategy is not None) + len(extras)) * len(names) + linked_count
    if channels > service.MAX_CHANNELS:
        raise StudyError("parametro_invalido", f"{channels} canais; o limite do Laboratório é {service.MAX_CHANNELS}. "
                         "Retire indicadores ou timeframes.")
    for ident in features:
        try:
            angular.get_definition(ident)
        except (KeyError, ValueError):
            raise StudyError("parametro_invalido", f"Indicador fora do registro: {ident[:60]}")
    if any(ident in angular.FEATURES for ident in features):
        if symbol != angular.SYMBOL or names != [angular.TF]:
            raise StudyError("parametro_invalido", "O piloto de angulação exige somente EURUSD M15.")
        if stored or linked or strategy or extras:
            raise StudyError("parametro_invalido", "Calcule o piloto em um estudo de indicadores sem estratégias ou fontes adicionais.")
    as_of = body.get("as_of")
    if as_of is None:
        as_of = _dt.datetime.now(_dt.timezone.utc).isoformat(timespec="seconds")
    elif not isinstance(as_of, str) or len(as_of) > 40:
        raise StudyError("parametro_invalido", "as_of precisa ser uma data ISO com fuso explícito.")
    # Snapshot de uma execução gravada (`laboratory analyze --manifest <data_manifest_id do run>`): a análise usa o
    # snapshot congelado do backtest, sem capturar outro; é o que permite vincular a execução ao candle.
    run_snapshot = body.get("run_snapshot")
    if run_snapshot is not None:
        if not isinstance(run_snapshot, str) or not 0 < len(run_snapshot) <= 200:
            raise StudyError("parametro_invalido", "run_snapshot precisa ser o run_id de uma execução gravada.")
        if len(names) > 1 or stored:
            raise StudyError("parametro_invalido", "O snapshot da execução tem um TF e nenhum fato gravado; retire os TFs "
                             "adicionais e os fatos gravados para analisá-lo.")
    bounds = {}
    if body.get("date_from") or body.get("date_to"):
        from .data_tools import _day
        first, last = _day(body.get("date_from")), _day(body.get("date_to"), end_of_day=True)
        if run_snapshot or (first and last and first > last):
            raise StudyError("janela_invalida", "Revise o período. A janela de um snapshot é fixa.")
        bounds = dict(date_from=body.get("date_from"), date_to=body.get("date_to"))
    return {**bounds, "symbol": symbol, "timeframe": names[0], "timeframes": names, "bars": bars, "features": features,
            "stored_features": stored, "strategy": strategy, "compare": extras, "as_of": as_of,
            "linked_sources": linked, "timeline_basis": basis if linked else None, "run_snapshot": run_snapshot}


def _run_snapshot(db, request: dict):
    """Carrega o snapshot congelado de uma execução; ativo e TF precisam ser os do pedido."""
    from mt5_extracao.analytics import datasets
    from mt5_extracao.robots import store
    runs = store.load_runs(db, run_id=request["run_snapshot"])
    if len(runs) != 1 or not runs[0].get("data_manifest_id"):
        raise StudyError("execucao_ausente", "Execução não encontrada ou sem snapshot congelado nesta base.", 404)
    run = runs[0]
    if (run["symbol"], run["timeframe"]) != (request["symbol"], request["timeframe"]):
        raise StudyError("contexto_diferente", f"A execução é de {run['symbol']} {run['timeframe']}; escolha essa série.", 409)
    try:
        snapshot = datasets.load(db, run["data_manifest_id"])
    except ValueError as error:
        raise StudyError("fonte_removida", f"Snapshot da execução ausente nesta base: {error}", 409)
    period = snapshot.manifest.get("period") or {}
    return [snapshot], {"start": period.get("first"), "end": period.get("last"), "requested_bars": None,
                        "series_rows": period.get("rows"), "reduced": False, "run_id": run["run_id"],
                        "manifest_id": snapshot.manifest_id, "grid_timeframe": request["timeframe"]}


def runs_page(db, *, offset: int = 0) -> list:
    """"Listar execuções" (Tk): as 50 mais recentes, só metadados; nenhum backtest é executado."""
    from mt5_extracao.robots import store
    try:
        return store.run_index(db, limit=50, offset=offset)
    except ValueError as error:
        raise StudyError("parametro_invalido", str(error))


def execution_receipt(db, study_id: str, run_id: str, revision: Optional[int] = None) -> dict:
    """"Vincular execução selecionada" (Tk) / `laboratory execution-link`: recibo observacional, recalculado do run."""
    from mt5_extracao import sdk
    _row, report = _frozen(db, study_id, revision)
    try:
        return sdk.link_laboratory_execution(db, report, run_id)
    except ValueError as error:
        raise StudyError("execucao_recusada", str(error))


def execution_summary(receipt: dict) -> dict:
    """O que a tela precisa do recibo (os eventos por candle vêm no candle)."""
    events = sum(len(items) for items in receipt["events_by_index"])
    return {key: receipt[key] for key in ("run_id", "analysis_id", "trajectory_id", "source", "observation_basis",
                                          "currency", "outside_or_after_cut", "limitations", "receipt_sha256",
                                          "operational_acceptance", "historical_receipt_proven", "ledger_precision")} | {
        "events": events, "candles_with_events": [i for i, items in enumerate(receipt["events_by_index"]) if items][:500]}


def plan_window(db, request: dict) -> dict:
    """Janela explícita (início e fim no relógio da base): as últimas ``bars`` barras do menor timeframe.

    Os demais timeframes do mesmo ativo usam a mesma janela; quem tem menos barras que o aquecimento aparece com o
    diagnóstico do próprio Laboratório (``WARMUP_EXCEEDS_WINDOW``), sem ser escondido.
    """
    from mt5_extracao.laboratory import angular
    from mt5_extracao import timeframes

    from mt5_extracao.laboratory import derived, service
    names = request.get("timeframes") or [request["timeframe"]]
    inventory = {item["timeframe"]: item for item in db.data_inventory() if item["symbol"] == request["symbol"]}
    rows = {}
    for name in names:
        row = inventory.get(timeframes.parse(name).label)
        if row is None or not row["rows"]:
            raise StudyError("serie_ausente", f"Não há barras de {request['symbol']} {name} na base. Extraia a série "
                             "em Dados (MT5 Extração) ou retire este timeframe.", 404, timeframe=name)
        rows[name] = row
    grid, row = names[0], rows[names[0]]
    warmups = [angular.get_definition(f)["warmup_count"] for f in request["features"]]
    if request.get("strategy"):
        warmups.append(service.get_strategy(request["strategy"]["key"], **request["strategy"]["params"]).min_bars)
    warmups.extend(service.get_strategy(key).min_bars for key in request.get("compare") or ())
    warmup = max(warmups, default=0)                 # fatos gravados não têm aquecimento: chegam congelados
    if any(f in angular.FEATURES for f in request["features"]) and request["bars"] < warmup:
        raise StudyError("cobertura_insuficiente", f"A janela do piloto exige pelo menos {warmup} barras.", 422,
                         warmup=warmup, timeframe=grid)
    if row["rows"] <= warmup:
        raise StudyError("cobertura_insuficiente", f"{request['symbol']} {grid} tem {row['rows']} barra(s); a seleção "
                         f"exige aquecimento de {warmup}. Extraia mais histórico ou escolha indicadores com aquecimento "
                         "menor.", 422, rows=row["rows"], warmup=warmup, timeframe=grid)
    scoped = request.get("date_from") or request.get("date_to")
    if scoped:
        from .data_tools import _day
        subset = db.load_ohlcv(request["symbol"], timeframes.parse(grid).label,
                               _day(request.get("date_from")), _day(request.get("date_to"), end_of_day=True),
                               limit=request["bars"])
        if len(subset) <= warmup:
            raise StudyError("cobertura_insuficiente", "Sem amostra após o aquecimento neste período.", 422,
                             rows=len(subset), warmup=warmup, timeframe=grid)
        start = subset.time.iloc[0].isoformat()
        reduced = len(subset) < request["bars"]
    else:
        start = derived.earliest_of_last(db, request["symbol"], grid, limit=request["bars"])
        reduced = start is None
    text = lambda value: value.isoformat() if hasattr(value, "isoformat") else str(value)
    if reduced and not scoped:
        start = text(row["start"])
    end = subset.time.iloc[-1].isoformat() if scoped else text(row["end"])
    return {"start": start, "end": end, "requested_bars": request["bars"], "series_rows": row["rows"],
            "series_start": str(row["start"]), "series_end": text(row["end"]), "reduced": reduced, "warmup": warmup,
            "table": row.get("table"), "grid_timeframe": grid,
            "series": {name: {"rows": rows[name]["rows"], "start": text(rows[name]["start"]),
                              "end": text(rows[name]["end"]), "table": rows[name].get("table")} for name in names}}


def compute(db, request: dict, *, cancel_check=None, stage=lambda name: None) -> dict:
    """Congela a janela e roda o Laboratório. Devolve ``{"request": ..., "window": ..., "report": ...}``."""
    from mt5_extracao.laboratory import angular
    from mt5_extracao.analytics.indicator_materializer import Cancelled
    from mt5_extracao.laboratory import service

    def guard():
        if cancel_check is not None and cancel_check():
            raise Cancelled("Estudo cancelado; snapshots já confirmados ficam no store para reuso.")

    stage("planejando")
    stored = [tuple(pair) for pair in request.get("stored_features") or ()]
    if request.get("run_snapshot"):
        stage("congelando")
        snapshots, window = _run_snapshot(db, request)
    else:
        window = plan_window(db, request)
        guard()
        stage("congelando")
        snapshots = service.capture_selection(db, symbol=request["symbol"],
                                              timeframes_selected=request.get("timeframes") or [request["timeframe"]],
                                              start=window["start"], end=window["end"], stored_features=stored, guard=guard)
    guard()
    stage("calculando")
    strategy = request.get("strategy") or {}
    common = {"feature_ids": request["features"], "as_of": request["as_of"], "cancel_check": cancel_check}
    if stored:
        common["stored_features"] = stored
    if request.get("linked_sources"):
        from mt5_extracao.analytics import producer_jobs
        stage("vinculando")
        # O guarda mede o RSS do processo da API inteiro; o teto acompanha o processo, como no Tk.
        common["max_memory_mb"] = producer_jobs.process_memory_budget_mb()
        try:
            common["linked_sources"] = service.capture_linked_sources(
                db, target_symbol=request["symbol"], selections=request["linked_sources"], cancel_check=cancel_check,
                max_memory_mb=common["max_memory_mb"])
        except ValueError as error:
            raise StudyError("vinculo_recusado", f"Fonte vinculada recusada: {error}")
        common["timeline_basis"] = request["timeline_basis"]
        guard()
    if request.get("compare"):
        # Mesma lista que a CLI monta com --strategy/--params/--compare (e o Tk com comparison_arguments).
        items = [{"key": strategy["key"], "params": strategy.get("params") or {}}] if strategy.get("key") else []
        items.extend(request["compare"])
        report = angular.analyze(snapshots, strategies=items, **common)
    else:
        report = angular.analyze(snapshots, strategy_key=strategy.get("key"),
                                 strategy_params=strategy.get("params") or None, **common)
    return {"request": {**request, "window": window}, "report": report}


# Campos do relatório que a tela não desenha: ficam no relatório completo (export, conferência, CLI).
SCREEN_OMITTED = ("pairs", "channels[].source_ends", "channels[].directions", "channels[].event_confirmation_ends")


def screen_view(report: dict) -> dict:
    """Projeção de exibição de um relatório já conferido: tira o que a tela não usa, sem alterar valores.

    O relatório inteiro continua em ``GET /api/studies/{id}/report.json`` e é o que a conferência usa.
    """
    from mt5_extracao.laboratory import angular
    from mt5_extracao.laboratory import angular_outcomes
    view = {key: value for key, value in report.items() if key != "pairs"}
    view["channels"] = [{key: value for key, value in channel.items()
                         if key not in ("source_ends", "directions", "event_confirmation_ends")}
                        for channel in report["channels"]]
    strategy_ids = {c["id"]: c["timeframe"] for c in report["channels"] if c.get("rule") == "candidate"}
    view["strategy_pairs"] = [pair for pair in report.get("pairs") or ()
                              if pair["lag_bars"] == 0 and pair["left"] != pair["right"]
                              and pair["left"] in strategy_ids and pair["right"] in strategy_ids
                              and strategy_ids[pair["left"]] == strategy_ids[pair["right"]]]
    # Projeção para desenhar defasagens avaliadas de direção angular. O estudo e seus pares ficam congelados.
    angle_sources = {channel["id"]: angular.FEATURES[channel["feature"]][0] for channel in report["channels"]
                     if channel.get("feature") in angular.FEATURES and angular.FEATURES[channel["feature"]][1] == "angle"}
    if len(angle_sources) > 1:
        view["angular_lag_links"] = []
        for pair in report.get("pairs") or ():
            left, right = angle_sources.get(pair["left"]), angle_sources.get(pair["right"])
            holdout = pair.get("out_of_sample") or {}
            if (not left or not right or left == right or pair["lag_bars"] <= 0
                    or holdout.get("verdict") != "HOLDOUT_CONSISTENT"
                    or holdout.get("holdout_correlation") is None):
                continue
            view["angular_lag_links"].append(dict(left=left, right=right, lag_bars=pair["lag_bars"],
                correlation=holdout["holdout_correlation"], holdout_pairs=holdout["holdout_pairs"]))
    if angular_summary := angular_outcomes.describe(report):
        view["angular_outcomes"] = angular_summary
    view["display_projection"] = {"omitted": list(SCREEN_OMITTED), "pairs": len(report.get("pairs") or []),
                                  "strategy_pairs": "pares sem defasagem entre estratégias do mesmo TF, inalterados",
                                  "full": "GET /api/studies/{id}/report.json"}
    return view


# --- trabalhos em segundo plano ------------------------------------------------------------------------------

class Jobs:
    """Um cálculo ativo por janela: pedir outro cancela o anterior (troca rápida de ativo/TF)."""

    def __init__(self):
        self._lock = threading.Lock()
        self._jobs: dict = {}

    def submit(self, ctx, request: dict) -> dict:
        job = {"job_id": secrets.token_hex(8), "state": "na_fila", "stage": "na_fila", "request": request,
               "created": time.monotonic(), "cancel": threading.Event(), "result": None, "error": None}
        with self._lock:
            for other in self._jobs.values():
                if other["state"] in ("na_fila", "executando"):
                    other["cancel"].set()
            self._jobs[job["job_id"]] = job
            finished = [k for k, v in sorted(self._jobs.items(), key=lambda kv: kv[1]["created"])
                        if v["state"] not in ("na_fila", "executando")]
            for key in finished[:-MAX_JOBS]:
                self._jobs.pop(key, None)
        threading.Thread(target=self._run, args=(ctx, job), name=f"mt5p-estudo-{job['job_id']}", daemon=True).start()
        return self.public(job)

    def _run(self, ctx, job):
        from mt5_extracao.analytics.indicator_materializer import Cancelled
        job["state"] = "executando"
        started = time.monotonic()
        try:
            db = ctx.db
            if db is None:
                raise StudyError("base_indisponivel", ctx.db_error or "Base indisponível.", 503)
            job["result"] = compute(db, job["request"], cancel_check=job["cancel"].is_set,
                                    stage=lambda name: job.__setitem__("stage", name))
            job["state"] = "cancelado" if job["cancel"].is_set() else "concluido"
        except Cancelled as error:
            job.update(state="cancelado", error={"state": "cancelado", "message": str(error)})
        except StudyError as error:
            job.update(state="erro", error=error.payload())
        except ValueError as error:                       # recusa do serviço canônico: mensagem e ação dele
            job.update(state="erro", error={"state": "recusado_pelo_laboratorio", "message": str(error)})
        except Exception as error:                       # falha inesperada não derruba a API
            log.exception("Estudo do Laboratório falhou")
            job.update(state="erro", error={"state": "falha", "message": str(error)})
        job["elapsed_s"] = round(time.monotonic() - started, 3)
        job["stage"] = job["state"]

    def get(self, job_id: str) -> Optional[dict]:
        with self._lock:
            return self._jobs.get(job_id)

    def items(self) -> list:
        with self._lock:
            return list(self._jobs.values())

    def cancel(self, job_id: str) -> Optional[dict]:
        job = self.get(job_id)
        if job is not None and job["state"] in ("na_fila", "executando"):
            job["cancel"].set()
        return job

    @staticmethod
    def public(job: dict, full: bool = False, screen: bool = False) -> dict:
        data = {"job_id": job["job_id"], "state": job["state"], "stage": job["stage"],
                "request": job["request"], "elapsed_s": job.get("elapsed_s"), "error": job["error"]}
        if job["state"] == "concluido" and job["result"] is not None:
            data["window"] = job["result"]["request"]["window"]
            data["analysis_id"] = job["result"]["report"]["analysis_id"]
            if full:
                report = job["result"]["report"]
                data["report"] = screen_view(report) if screen else report
        return data


# --- persistência --------------------------------------------------------------------------------------------

def _exists(engine) -> bool:
    return inspect(engine).has_table(STUDIES_TABLE)


def _latest(conn, study_id):
    return conn.execute(select(studies.c.revision, studies.c.analysis_id, studies.c.symbol, studies.c.timeframe,
                               studies.c.title)
                        .where(studies.c.study_id == study_id).order_by(studies.c.revision.desc()).limit(1)).first()


def save(engine, result: dict, *, title: str = "", study_id: Optional[str] = None) -> dict:
    """Grava o relatório como ``analyze --out`` o escreveria. Idempotente por ``analysis_id`` dentro do estudo."""
    report, request = result["report"], result["request"]
    text = json.dumps(report, ensure_ascii=False, allow_nan=False)
    given = (title or "").strip()[:200]
    parts = list(request.get("features") or report["selection"]["feature_ids"])
    chosen = report["selection"].get("strategy") or {}
    if chosen.get("key"):
        parts.append("estratégia " + chosen["key"])
    if report["selection"].get("strategies"):
        parts.append("comparação " + " × ".join(item["key"] for item in report["selection"]["strategies"]))
    if report["selection"].get("linked_sources"):
        parts.append(f"{len(report['selection']['linked_sources'])} fonte(s) vinculada(s)")
    if report["selection"].get("stored_features"):
        parts.append("fatos " + ", ".join(f"{ident}@{version}" for ident, version in report["selection"]["stored_features"]))
    tfs = "+".join(p["timeframe"] for p in report["populations"])
    default = f"{report['symbol']} {tfs} · " + ", ".join(parts)
    ensure_schema(engine)
    with _write_lock:
        for _attempt in range(2):
            with engine.begin() as conn:
                if study_id:
                    last = _latest(conn, study_id)
                    if last is None:
                        raise StudyError("estudo_ausente", "Estudo não encontrado.", 404)
                    if (last.symbol, last.timeframe) != (report["symbol"], report["grid_timeframe"]):
                        raise StudyError("contexto_diferente", f"Este estudo é de {last.symbol} {last.timeframe}; "
                                         "salve o novo ativo/timeframe como outro estudo.", 409)
                    if last.analysis_id == report["analysis_id"]:
                        return {"ok": True, "state": "sem_mudanca", "study_id": study_id, "revision": last.revision,
                                "analysis_id": last.analysis_id,
                                "message": f"Mesmo resultado da revisão {last.revision}; nada novo foi gravado."}
                    revision, ident, state = last.revision + 1, study_id, "nova_revisao"
                    title = given or last.title
                else:
                    revision, ident, state = 1, "est_" + secrets.token_hex(8), "criado"
                    title = given or default[:200]
                try:
                    conn.execute(insert(studies).values(
                        study_id=ident, revision=revision, kind=KIND, title=title, symbol=report["symbol"],
                        timeframe=report["grid_timeframe"], analysis_id=report["analysis_id"],
                        formula_source_sha256=report["formula_source_sha256"],
                        request_json=json.dumps(request, ensure_ascii=False, sort_keys=True), report_json=text,
                        created_at=_now(), schema_version=SCHEMA_VERSION))
                except IntegrityError:
                    continue                                 # outra janela gravou a mesma revisão: relê e tenta de novo
            return {"ok": True, "state": state, "study_id": ident, "revision": revision,
                    "analysis_id": report["analysis_id"],
                    "message": ("Estudo salvo (revisão 1)." if state == "criado" else
                                f"Resultado diferente gravado como revisão {revision}.")}
    raise StudyError("conflito", "Gravação concorrente do mesmo estudo; tente de novo.", 409)


def listing(engine) -> list:
    if not _exists(engine):
        return []
    with engine.connect() as conn:
        latest = (select(studies.c.study_id, func.max(studies.c.revision).label("revision"),
                         func.count().label("revisions"), func.min(studies.c.created_at).label("created_at"))
                  .group_by(studies.c.study_id).subquery())
        rows = conn.execute(select(studies.c.study_id, studies.c.revision, studies.c.title, studies.c.symbol,
                                   studies.c.timeframe, studies.c.analysis_id, studies.c.created_at.label("updated_at"),
                                   latest.c.revisions, latest.c.created_at)
                            .join(latest, and_(latest.c.study_id == studies.c.study_id,
                                               latest.c.revision == studies.c.revision))
                            .order_by(studies.c.created_at.desc())).mappings().all()
    return [dict(row) for row in rows]


def load(engine, study_id: str, revision: Optional[int] = None) -> dict:
    if not _exists(engine):
        raise StudyError("estudo_ausente", "Nenhum estudo gravado nesta base.", 404)
    with engine.connect() as conn:
        revisions = conn.execute(select(studies.c.revision, studies.c.analysis_id, studies.c.created_at,
                                        studies.c.request_json, studies.c.title)
                                 .where(studies.c.study_id == study_id).order_by(studies.c.revision)).all()
        if not revisions:
            raise StudyError("estudo_ausente", "Estudo não encontrado nesta base.", 404)
        wanted = revision or revisions[-1].revision
        row = conn.execute(select(studies).where(and_(studies.c.study_id == study_id,
                                                      studies.c.revision == wanted))).mappings().first()
    if row is None:
        raise StudyError("revisao_ausente", f"Revisão {wanted} não existe neste estudo.", 404)
    return {"row": dict(row), "revisions": [{"revision": r.revision, "analysis_id": r.analysis_id,
                                             "created_at": r.created_at, "title": r.title,
                                             "request": json.loads(r.request_json)} for r in revisions]}


def reopen(db, study_id: str, revision: Optional[int] = None) -> dict:
    """Reabre sem recalcular e diz, com estado explícito, se o relatório, o snapshot e a base ainda conferem."""
    from mt5_extracao.laboratory import angular
    from mt5_extracao.analytics import datasets

    loaded = load(db.engine, study_id, revision)
    row = loaded["row"]
    base = {"study_id": study_id, "revision": row["revision"], "title": row["title"], "created_at": row["created_at"],
            "kind": row["kind"], "request": json.loads(row["request_json"]), "revisions": loaded["revisions"],
            "stored_analysis_id": row["analysis_id"]}
    try:
        report = angular.load_report(row["report_json"])
    except ValueError as error:
        return {**base, "status": "incompativel", "report": None, "checks": [
            {"check": "relatorio", "state": "incompativel", "message": str(error)}]}
    checks = []
    if report["analysis_id"] != row["analysis_id"]:
        checks.append({"check": "identidade", "state": "incompativel",
                       "message": "analysis_id gravado no índice difere do relatório."})
    current = angular.formula_source_hash(report["selection"].get("feature_ids", ()))
    checks.append({"check": "formulas", "state": "igual" if current == report["formula_source_sha256"] else "alteradas",
                   "frozen": report["formula_source_sha256"], "current": current,
                   "message": "Fórmulas iguais às do congelamento." if current == report["formula_source_sha256"] else
                   "O código das fórmulas mudou desde o congelamento; os valores exibidos são os congelados."})
    for manifest_id in report["selection"]["manifests"]:
        try:
            snapshot = datasets.load(db, manifest_id)
        except ValueError as error:
            checks.append({"check": "snapshot", "manifest_id": manifest_id, "state": "removido",
                           "message": f"Snapshot ausente do store: {error} O relatório gravado continua legível."})
            continue
        checks.append({"check": "snapshot", "manifest_id": manifest_id, "state": "presente",
                       "message": "Snapshot íntegro no store (hash do manifesto conferido)."})
        checks.append({"check": "base", "manifest_id": manifest_id, **datasets.bars_revision(db, snapshot.manifest)})
    base["annotations"] = load_annotations(db.engine, study_id, row["revision"], report)
    states = {c["state"] for c in checks}
    status = ("incompativel" if "incompativel" in states else "fonte_removida" if states & {"removido", "removida"}
              else "fonte_revisada" if "revisada" in states else "formulas_alteradas" if "alteradas" in states
              else "fonte_ampliada" if "ampliada" in states else "integro")
    return {**base, "status": status, "checks": checks, "report": report}


def verify(db, study_id: str, revision: Optional[int] = None, *, cancel_check=None) -> dict:
    """Recalcula pelo serviço canônico com os mesmos snapshots, indicadores e corte e compara com o gravado."""
    from mt5_extracao.laboratory import angular
    from mt5_extracao.analytics import datasets
    from mt5_extracao.laboratory import service
    loaded = load(db.engine, study_id, revision)
    stored = angular.load_report(loaded["row"]["report_json"])
    selection = stored["selection"]
    try:
        snapshots = [datasets.load(db, ident) for ident in selection["manifests"]]
        # Vínculos: os mesmos snapshots congelados das fontes (como `laboratory analyze --links`, que só aceita
        # manifest_id), na mesma perspectiva gravada.
        from mt5_extracao.analytics import producer_jobs
        budget = producer_jobs.process_memory_budget_mb()
        linked = service.capture_linked_sources(
            db, target_symbol=stored["symbol"], frozen_only=True, cancel_check=cancel_check, max_memory_mb=budget,
            selections=[{"manifest_id": s["manifest_id"], "features": s["features"], "relationship": s["relationship"]}
                        for s in selection["linked_sources"]]) if selection.get("linked_sources") else None
    except ValueError as error:
        raise StudyError("fonte_removida", f"Snapshot ausente nesta base: {error} Sem ele não há como recalcular; os "
                         "valores gravados continuam legíveis.", 409)
    kwargs = {"feature_ids": selection["feature_ids"], "as_of": selection["as_of"], "cancel_check": cancel_check}
    if selection.get("strategy"):
        kwargs.update(strategy_key=selection["strategy"]["key"], strategy_params=selection["strategy"]["params"] or None)
    if selection.get("strategies"):
        kwargs["strategies"] = [{"key": item["key"], "params": item["params"]} for item in selection["strategies"]]
    if selection.get("stored_features"):
        kwargs["stored_features"] = [tuple(pair) for pair in selection["stored_features"]]
    if linked is not None:
        kwargs.update(linked_sources=linked, timeline_basis=selection.get("timeline_basis", "received"), max_memory_mb=budget)
    started = time.monotonic()
    again = angular.analyze(snapshots, **kwargs)
    elapsed = round(time.monotonic() - started, 3)
    differing = sorted(key for key in set(stored) | set(again) if stored.get(key) != again.get(key))
    channels = []
    for left in stored["channels"]:
        right = next((c for c in again["channels"] if c["id"] == left["id"]), None)
        comparison = {"id": left["id"], "values_equal": right is not None and right["values"] == left["values"],
                      "available": left["available"], "total": left["total"]}
        if left.get("feature") in angular.FEATURES:
            comparison["events_equal"] = right is not None and right["angular"] == left["angular"]
        channels.append(comparison)
    return {"study_id": study_id, "revision": loaded["row"]["revision"], "producer": ("laboratory.angular.analyze" if any(f in angular.FEATURES for f in selection["feature_ids"])
                         else "laboratory.service.analyze"),
            "stored_analysis_id": stored["analysis_id"], "recomputed_analysis_id": again["analysis_id"],
            "match": not differing, "differing_keys": differing, "channels": channels,
            "formula_source_sha256": {"stored": stored["formula_source_sha256"],
                                      "current": again["formula_source_sha256"]},
            "elapsed_s": elapsed, "checked_at": _now()}


# --- anotações (LAB-08) e importação ------------------------------------------------------------------------

def _annotations_exist(engine) -> bool:
    return inspect(engine).has_table("_mt5p_study_annotations")


def load_annotations(engine, study_id: str, revision: int, report: dict) -> dict:
    """Notas, linhas, regiões e séries ocultas/removidas da revisão; vazio quando nada foi gravado."""
    from mt5_extracao.laboratory.annotations import Study
    series = [channel["id"] for channel in report["channels"]]
    if _annotations_exist(engine):
        with engine.connect() as conn:
            text = conn.execute(select(annotations.c.study_json).where(and_(
                annotations.c.study_id == study_id, annotations.c.revision == revision))).scalar()
        if text:
            try:
                study = Study.from_json(text, report["analysis_id"], series)
            except ValueError as error:
                return {"state": "incompativel", "message": str(error), "study": None}
            return {"state": "gravadas", "study": json.loads(study.to_json())}
    return {"state": "vazio", "study": json.loads(Study.for_report(report).to_json())}


def save_annotations(engine, study_id: str, revision: int, payload) -> dict:
    """Valida pelo modelo do Tk (``Study.from_json``) contra a análise da revisão e grava; idempotente."""

    from mt5_extracao.laboratory import angular
    from mt5_extracao.laboratory.annotations import MAX_ITEMS, Study
    row = load(engine, study_id, revision)["row"]
    report = angular.load_report(row["report_json"])
    text = payload if isinstance(payload, str) else json.dumps(payload, ensure_ascii=False, allow_nan=False)
    if len(text) > 2 * 1024 * 1024:
        raise StudyError("parametro_invalido", "Anotações acima de 2 MiB.")
    try:
        study = Study.from_json(text, report["analysis_id"], [c["id"] for c in report["channels"]])
    except (ValueError, TypeError, KeyError) as error:
        raise StudyError("anotacoes_invalidas", str(error))
    if len(study.items) > MAX_ITEMS:
        raise StudyError("anotacoes_invalidas", f"Limite de {MAX_ITEMS} anotações por estudo.")
    if study.identity is None:
        from mt5_extracao.laboratory.annotations import identity_from_report
        study.identity = identity_from_report(report)
    clean = study.to_json()
    ensure_schema(engine)
    with _write_lock, engine.begin() as conn:
        key = and_(annotations.c.study_id == study_id, annotations.c.revision == row["revision"])
        current = conn.execute(select(annotations.c.study_json).where(key)).scalar()
        if current == clean:
            return {"ok": True, "state": "sem_mudanca", "items": len(study.items), "study": json.loads(clean),
                    "message": "Anotações iguais às gravadas."}
        values = dict(analysis_id=report["analysis_id"], study_json=clean, updated_at=_now(),
                      schema_version=SCHEMA_VERSION)
        if current is None:
            conn.execute(insert(annotations).values(study_id=study_id, revision=row["revision"], **values))
        else:
            conn.execute(annotations.update().where(key).values(**values))
    return {"ok": True, "state": "gravadas", "items": len(study.items), "analysis_id": report["analysis_id"],
            "study": json.loads(clean),
            "message": f"{len(study.items)} anotação(ões) gravada(s) na revisão {row['revision']}."}


def annotations_file(engine, study_id: str, revision: Optional[int] = None) -> dict:
    """"Exportar estudo": o JSON gravado da revisão, no formato de ``Study.to_json`` (aceito por `laboratory study`)."""
    row = load(engine, study_id, revision)["row"]
    ensure_schema(engine)
    with engine.connect() as conn:
        text = conn.execute(select(annotations.c.study_json).where(and_(
            annotations.c.study_id == study_id, annotations.c.revision == row["revision"]))).scalar()
    if text is None:
        raise StudyError("sem_anotacoes", "Esta revisão ainda não tem anotações gravadas; salve antes de exportar.",
                         404)
    return {"text": text, "analysis_id": row["analysis_id"], "revision": row["revision"]}


def import_report(engine, text: str, *, title: str = "", filename: str = "") -> dict:
    """"Abrir análise…": aceita o JSON exportado pelo Tk, pela CLI ou pela prévia e o grava como estudo novo.

    A identidade é conferida por ``service.load_report``; nada é recalculado. Se os snapshots não estiverem nesta
    base, a reabertura diz isso (``fonte_removida``) e mostra os valores congelados do arquivo.
    """
    from mt5_extracao.laboratory import angular
    from mt5_extracao.laboratory import service
    if not isinstance(text, str) or not text.strip():
        raise StudyError("parametro_invalido", "Envie o conteúdo JSON da análise.")
    if len(text.encode("utf-8")) > MAX_IMPORT_BYTES:
        raise StudyError("parametro_invalido", "Arquivo acima de 32 MiB.")
    try:
        report = angular.load_report(text)
    except ValueError as error:
        raise StudyError("incompativel", str(error))
    selection = report["selection"]
    request = {"imported": True, "filename": str(filename)[:200], "symbol": report["symbol"],
               "timeframe": report["grid_timeframe"], "timeframes": [p["timeframe"] for p in report["populations"]],
               "features": list(selection.get("feature_ids") or []), "strategy": selection.get("strategy"),
               "strategies": selection.get("strategies"), "stored_features": selection.get("stored_features") or [],
               "linked_sources": selection.get("linked_sources") or [], "timeline_basis": selection.get("timeline_basis"),
               "as_of": selection.get("as_of"), "bars": len(report["times"]), "window": None}
    return save(engine, {"request": request, "report": report}, title=title or f"Importado · {filename}"[:200])
