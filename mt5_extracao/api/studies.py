"""Estudos persistidos do MT5 Plus: percurso Dados → gráfico → estudo → resultado verificável → reabertura.

O cálculo é o do Laboratório (Analisar, T20.22-LAB1), o mesmo de Tkinter, CLI e SDK:
``laboratory.service.capture_selection`` congela a janela no store de snapshots (``_dataset_manifests``) e
``laboratory.service.analyze`` produz o relatório com ``analysis_id``. Este módulo só valida o pedido, executa o
serviço em segundo plano com cancelamento, grava o relatório **exatamente** como ``analyze --out`` o escreveria e o
reabre por ``service.load_report``. Nenhum indicador é calculado aqui nem no navegador (INV-9).

Tabela nova e aditiva ``_mt5p_studies`` (INV-6): ``study_id + revision``. A primeira gravação cria a revisão 1;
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
        _metadata.create_all(engine, tables=[studies])


# --- catálogo e validação ----------------------------------------------------------------------------------

def catalog() -> dict:
    """Indicadores que o Laboratório aceita, com fórmula, versão, unidade, aquecimento e parâmetros."""
    from mt5_extracao.analytics import indicator_registry
    from mt5_extracao.laboratory import service
    items = [{"id": d["feature_id"], "name": d["name"], "family": d["family"], "unit": d["unit"],
              "algorithm_version": d["algorithm_version"], "formula": d["formula"], "parameters": d["parameters"],
              "warmup": d["warmup_count"], "warmup_unit": d["warmup_unit"], "availability": d["availability_rule"],
              "source": d["source_id"]} for d in indicator_registry.definitions()]
    return {"kind": KIND, "laboratory_version": service.VERSION, "formula_source_sha256": service.formula_source_hash(),
            "indicators": items, "default_features": list(service.DEFAULT_FEATURES),
            "limits": {"features": MAX_FEATURES, "min_bars": MIN_BARS, "default_bars": DEFAULT_BARS,
                       "max_bars": service.MAX_BARS}}


def validate_request(body) -> dict:
    from mt5_extracao import timeframes
    from mt5_extracao.analytics import indicator_registry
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
    features = body.get("features")
    if (not isinstance(features, list) or not 1 <= len(features) <= MAX_FEATURES
            or not all(isinstance(f, str) for f in features) or len(set(features)) != len(features)):
        raise StudyError("parametro_invalido", f"Escolha de 1 a {MAX_FEATURES} indicadores distintos.")
    for ident in features:
        try:
            indicator_registry.get_definition(ident)
        except (KeyError, ValueError):
            raise StudyError("parametro_invalido", f"Indicador fora do registro: {ident[:60]}")
    as_of = body.get("as_of")
    if as_of is None:
        as_of = _dt.datetime.now(_dt.timezone.utc).isoformat(timespec="seconds")
    elif not isinstance(as_of, str) or len(as_of) > 40:
        raise StudyError("parametro_invalido", "as_of precisa ser uma data ISO com fuso explícito.")
    return {"symbol": symbol, "timeframe": tf.name, "bars": bars, "features": features, "as_of": as_of}


def plan_window(db, request: dict) -> dict:
    """Janela explícita (início e fim no relógio da base) das últimas ``bars`` barras da série gravada."""
    from mt5_extracao import timeframes
    from mt5_extracao.analytics import indicator_registry
    from mt5_extracao.laboratory import derived
    tf = timeframes.parse(request["timeframe"])
    row = next((item for item in db.data_inventory() if item["symbol"] == request["symbol"]
                and item["timeframe"] == tf.label), None)
    if row is None or not row["rows"]:
        raise StudyError("serie_ausente", f"Não há barras de {request['symbol']} {tf.name} na base. Extraia a série "
                         "em Dados (MT5 Extração) ou escolha outra do inventário.", 404)
    warmup = max(indicator_registry.get_definition(f)["warmup_count"] for f in request["features"])
    if row["rows"] <= warmup:
        raise StudyError("cobertura_insuficiente", f"{request['symbol']} {tf.name} tem {row['rows']} barra(s); os "
                         f"indicadores escolhidos exigem aquecimento de {warmup}. Extraia mais histórico ou escolha "
                         "indicadores com aquecimento menor.", 422, rows=row["rows"], warmup=warmup)
    start = derived.earliest_of_last(db, request["symbol"], tf.name, limit=request["bars"])
    reduced = start is None
    if reduced:
        start = row["start"].isoformat() if hasattr(row["start"], "isoformat") else str(row["start"])
    end = row["end"].isoformat() if hasattr(row["end"], "isoformat") else str(row["end"])
    return {"start": start, "end": end, "requested_bars": request["bars"], "series_rows": row["rows"],
            "series_start": str(row["start"]), "series_end": end, "reduced": reduced, "warmup": warmup,
            "table": row.get("table")}


def compute(db, request: dict, *, cancel_check=None, stage=lambda name: None) -> dict:
    """Congela a janela e roda o Laboratório. Devolve ``{"request": ..., "window": ..., "report": ...}``."""
    from mt5_extracao.analytics.indicator_materializer import Cancelled
    from mt5_extracao.laboratory import service

    def guard():
        if cancel_check is not None and cancel_check():
            raise Cancelled("Estudo cancelado; snapshots já confirmados ficam no store para reuso.")

    stage("planejando")
    window = plan_window(db, request)
    guard()
    stage("congelando")
    snapshots = service.capture_selection(db, symbol=request["symbol"], timeframes_selected=[request["timeframe"]],
                                          start=window["start"], end=window["end"], guard=guard)
    guard()
    stage("calculando")
    report = service.analyze(snapshots, feature_ids=request["features"], as_of=request["as_of"],
                             cancel_check=cancel_check)
    return {"request": {**request, "window": window}, "report": report}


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

    def cancel(self, job_id: str) -> Optional[dict]:
        job = self.get(job_id)
        if job is not None and job["state"] in ("na_fila", "executando"):
            job["cancel"].set()
        return job

    @staticmethod
    def public(job: dict, full: bool = False) -> dict:
        data = {"job_id": job["job_id"], "state": job["state"], "stage": job["stage"],
                "request": job["request"], "elapsed_s": job.get("elapsed_s"), "error": job["error"]}
        if job["state"] == "concluido" and job["result"] is not None:
            data["window"] = job["result"]["request"]["window"]
            data["analysis_id"] = job["result"]["report"]["analysis_id"]
            if full:
                data["report"] = job["result"]["report"]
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
    default = f"{report['symbol']} {report['grid_timeframe']} · " + ", ".join(request["features"])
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
    from mt5_extracao.analytics import datasets
    from mt5_extracao.laboratory import service
    loaded = load(db.engine, study_id, revision)
    row = loaded["row"]
    base = {"study_id": study_id, "revision": row["revision"], "title": row["title"], "created_at": row["created_at"],
            "kind": row["kind"], "request": json.loads(row["request_json"]), "revisions": loaded["revisions"],
            "stored_analysis_id": row["analysis_id"]}
    try:
        report = service.load_report(row["report_json"])
    except ValueError as error:
        return {**base, "status": "incompativel", "report": None, "checks": [
            {"check": "relatorio", "state": "incompativel", "message": str(error)}]}
    checks = []
    if report["analysis_id"] != row["analysis_id"]:
        checks.append({"check": "identidade", "state": "incompativel",
                       "message": "analysis_id gravado no índice difere do relatório."})
    current = service.formula_source_hash()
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
    states = {c["state"] for c in checks}
    status = ("incompativel" if "incompativel" in states else "fonte_removida" if states & {"removido", "removida"}
              else "fonte_revisada" if "revisada" in states else "formulas_alteradas" if "alteradas" in states
              else "fonte_ampliada" if "ampliada" in states else "integro")
    return {**base, "status": status, "checks": checks, "report": report}


def verify(db, study_id: str, revision: Optional[int] = None, *, cancel_check=None) -> dict:
    """Recalcula pelo serviço canônico com os mesmos snapshots, indicadores e corte e compara com o gravado."""
    from mt5_extracao.analytics import datasets
    from mt5_extracao.laboratory import service
    loaded = load(db.engine, study_id, revision)
    stored = service.load_report(loaded["row"]["report_json"])
    selection = stored["selection"]
    snapshots = [datasets.load(db, ident) for ident in selection["manifests"]]
    started = time.monotonic()
    again = service.analyze(snapshots, feature_ids=selection["feature_ids"], as_of=selection["as_of"],
                            cancel_check=cancel_check)
    elapsed = round(time.monotonic() - started, 3)
    differing = sorted(key for key in set(stored) | set(again) if stored.get(key) != again.get(key))
    channels = []
    for left in stored["channels"]:
        right = next((c for c in again["channels"] if c["id"] == left["id"]), None)
        channels.append({"id": left["id"], "values_equal": right is not None and right["values"] == left["values"],
                         "available": left["available"], "total": left["total"]})
    return {"study_id": study_id, "revision": loaded["row"]["revision"], "producer": "laboratory.service.analyze",
            "stored_analysis_id": stored["analysis_id"], "recomputed_analysis_id": again["analysis_id"],
            "match": not differing, "differing_keys": differing, "channels": channels,
            "formula_source_sha256": {"stored": stored["formula_source_sha256"],
                                      "current": again["formula_source_sha256"]},
            "elapsed_s": elapsed, "checked_at": _now()}
