"""Laboratório › Características no MT5 Plus: ``mt5x analytics features`` pelos mesmos serviços.

Catálogo (``query_service.catalog``), definições (``features.list_features``/``get_feature``), dependentes de uma fonte
(``features.affected_by``), valores no corte (``feature_store.query_as_of``), série paginada (``query_service.series``),
contexto por decisão (``indicator_context.context``), exportação CSV (``DataExporter.export_indicator_values``), fontes
gravadas (``sdk.stored_series_sources``), observações congeladas por janela (``sdk.query_stored_observations``, o
``data.observations`` da CLI) e fontes econômicas (``sdk.macro_source_capabilities``), com o mesmo objeto
``data`` da CLI. Materializar (``indicator_materializer.materialize``) grava o registry canônico sobre barras derivadas
fechadas, com a guarda de escrita de Recursos; aqui roda em segundo plano, uma por vez, cancelável e listada em
Atividade. Barras derivadas por sessão vêm de ``mt5x resample --session-aware``, que precisa do terminal.
Nada aqui envia ordem.
"""
import logging
import secrets
import shutil
import threading
import time
from pathlib import Path
from typing import Optional

from .studies import StudyError

log = logging.getLogger(__name__)
MAX_VALUES = 2000
MAX_FEATURES = 200
MAX_JOBS = 20


def _jsonable(value):
    from mt5_extracao.cli import _jsonable as convert
    return convert(value)


def _refused(function, *args, **kwargs):
    try:
        return function(*args, **kwargs)
    except StudyError:
        raise
    except (ValueError, KeyError) as error:
        raise StudyError("recusado_pelas_caracteristicas", str(error).strip("'\""), 400)


def _ids(raw) -> Optional[list]:
    if raw in (None, ""):
        return None
    items = raw if isinstance(raw, list) else str(raw).split(",")
    ids = [str(item).strip() for item in items if str(item).strip()]
    if len(ids) > MAX_FEATURES:
        raise StudyError("parametro_invalido", f"No máximo {MAX_FEATURES} características por pedido.", 400)
    return ids or None


def catalog(db) -> dict:
    """``mt5x analytics features catalog``: o envelope com fórmulas e todas as versões registradas."""
    from mt5_extracao.analytics import query_service
    return {"envelope": _jsonable(query_service.catalog(db))}


def listing(db, all_versions: bool = False) -> dict:
    from mt5_extracao.analytics import features
    return {"features": _jsonable(features.list_features(db, include_versions=all_versions))}


def show(db, feature_id: str, algorithm_version: Optional[str] = None) -> dict:
    from mt5_extracao.analytics import features
    return {"feature": _jsonable(_refused(features.get_feature, db, feature_id, algorithm_version or None))}


def affected(db, changed: str) -> dict:
    from mt5_extracao.analytics import features
    items = [item.strip() for item in (changed or "").split(",") if item.strip()]
    if not items:
        raise StudyError("parametro_invalido", "Informe ao menos uma fonte alterada (ex.: bars:M1, feature:<id>).", 400)
    return {"changed": items, "affected": _jsonable(features.affected_by(db, items))}


def values(db, as_of, symbol=None, timeframe=None, feature_id=None, algorithm_version=None, start=None, end=None) -> dict:
    """``values``: a última revisão disponível no corte; a tela recebe as primeiras ``MAX_VALUES`` e o total."""
    from mt5_extracao.analytics import feature_store
    if not as_of:
        raise StudyError("parametro_invalido", "Informe o corte (as_of) com fuso.", 400)
    frame = _refused(feature_store.query_as_of, db, as_of, symbol=symbol or None, timeframe=timeframe or None,
                     feature_id=feature_id or None, algorithm_version=algorithm_version or None,
                     start=start or None, end=end or None)
    records = frame.to_dict("records")
    return {"values": _jsonable(records[:MAX_VALUES]), "total": len(records), "truncated": len(records) > MAX_VALUES}


def series(db, symbol, timeframe, feature_ids, as_of, start=None, end=None, algorithm_version=None, page_size=500,
           cursor=None) -> dict:
    from mt5_extracao.analytics import query_service
    return {"envelope": _jsonable(query_service.series(
        db, symbol=symbol, timeframe=timeframe, feature_ids=_ids(feature_ids) or [], as_of=as_of, start=start or None,
        end=end or None, algorithm_version=algorithm_version or None, page_size=page_size, cursor=cursor or None))}


def context(db, symbol, timeframe, as_of, feature_ids=None, algorithm_version=None) -> dict:
    """``context`` sem snapshot: uma decisão, com valor, estado e proveniência de cada característica."""
    import pandas as pd
    from mt5_extracao.analytics import indicator_context
    if not (symbol and timeframe and as_of):
        raise StudyError("parametro_invalido", "Informe ativo, TF e o corte (as_of) com fuso.", 400)
    frame = _refused(indicator_context.context, db, pd.DataFrame({"decision_time": [as_of]}), symbol=symbol,
                     timeframe=timeframe, feature_ids=_ids(feature_ids), algorithm_version=algorithm_version or None)
    return {"schema_version": 1, "context": _jsonable(indicator_context.records(frame))}


def export(db, config, symbol, timeframe, as_of, feature_ids=None, algorithm_version=None, start=None, end=None) -> dict:
    """``export --out``: o CSV num arquivo temporário em exports/ (o chamador entrega e apaga a pasta)."""
    from mt5_extracao.data_exporter import DataExporter
    from mt5_extracao.resources import guard
    from .data_tools import _workdir
    if not (symbol and timeframe and as_of):
        raise StudyError("parametro_invalido", "Informe ativo, TF e o corte (as_of) com fuso.", 400)
    folder = _workdir()
    target = folder / f"caracteristicas_{''.join(c if c.isalnum() else '_' for c in symbol)}_{timeframe}.csv"
    try:
        path = _refused(DataExporter(db).export_indicator_values, target, symbol=symbol, timeframe=timeframe,
                        as_of=as_of, feature_ids=_ids(feature_ids), algorithm_version=algorithm_version or None,
                        start=start or None, end=end or None, write_guard=guard.make(db, config))
    except Exception:
        shutil.rmtree(folder, ignore_errors=True)
        raise
    if not path:
        shutil.rmtree(folder, ignore_errors=True)
        raise StudyError("sem_dados", "Nada exportado para esse recorte.", 404)
    return {"path": str(path), "filename": Path(path).name, "folder": str(folder)}


def stored_sources(db) -> dict:
    from mt5_extracao import sdk
    return {"sources": _jsonable(sdk.stored_series_sources(db))}


def super_atr_capabilities(config) -> dict:
    from mt5_extracao.analytics.super_atr_capabilities import pinned_capabilities
    from mt5_extracao.robots.catalog import library_dirs
    return {"capabilities": _refused(pinned_capabilities, library_dirs(config))}


def stored_observations(db, manifest_id: str, as_of: str, mean_period: int = 3) -> dict:
    """``stored-observations``: o ``data.observations`` da CLI, sem outro cálculo nem gravação."""
    from mt5_extracao import sdk
    if not str(manifest_id or "").strip() or not str(as_of or "").strip():
        raise StudyError("parametro_invalido", "Informe o snapshot e o corte com fuso.", 400)
    if isinstance(mean_period, bool) or not isinstance(mean_period, int):
        raise StudyError("parametro_invalido", "Período da média precisa ser inteiro entre 1 e 500.", 400)
    result = _refused(sdk.query_stored_observations, db, str(manifest_id).strip(), as_of=str(as_of).strip(),
                      mean_period=mean_period)
    return {"observations": _jsonable(result)}


def macro_sources() -> dict:
    from mt5_extracao import sdk
    return {"sources": _jsonable(sdk.macro_source_capabilities())}


class Materializations:
    """``analytics features materialize`` em segundo plano: uma por vez, cancelável entre lotes (``cancel_check``)."""

    def __init__(self):
        self._lock = threading.Lock()
        self._jobs: dict = {}

    def submit(self, ctx, body) -> dict:
        from mt5_extracao.analytics import resampling
        body = body if isinstance(body, dict) else {}
        if ctx.db is None:
            raise StudyError("base_indisponivel", ctx.db_error or "Base indisponível.", 503)
        symbol, tf = str(body.get("symbol") or "").strip(), str(body.get("timeframe") or "").strip()
        if not symbol or not tf:
            raise StudyError("parametro_invalido", "Informe o ativo e o TF da série derivada.", 400)
        _refused(resampling.parse_target, tf)
        ids = _ids(body.get("features"))
        batch = body.get("batch_size", 5000)
        if isinstance(batch, bool) or not isinstance(batch, int):
            raise StudyError("parametro_invalido", "batch_size deve ser inteiro.", 400)
        with self._lock:
            if any(j["state"] in ("na_fila", "executando") for j in self._jobs.values()):
                raise StudyError("materializacao_em_andamento", "Já há uma materialização em andamento; aguarde ou cancele.", 409)
            job = {"job_id": secrets.token_hex(8), "state": "executando", "stage": "materializando",
                   "request": {"symbol": symbol, "timeframe": tf, "features": ids, "batch_size": batch},
                   "created": time.monotonic(), "current": 0, "total": 1, "result": None, "error": None,
                   "canceled": False}
            self._jobs[job["job_id"]] = job
            finished = [k for k, v in sorted(self._jobs.items(), key=lambda kv: kv[1]["created"])
                        if v["state"] not in ("na_fila", "executando")]
            for key in finished[:-MAX_JOBS]:
                self._jobs.pop(key, None)
        threading.Thread(target=self._run, args=(ctx, job), name=f"mt5p-caracteristicas-{job['job_id']}",
                         daemon=True).start()
        return self.public(job)

    def _run(self, ctx, job):
        from mt5_extracao.analytics import indicator_materializer
        from mt5_extracao.resources import guard
        request = job["request"]
        try:
            result = indicator_materializer.materialize(
                ctx.db, request["symbol"], request["timeframe"], feature_ids=request["features"],
                batch_size=request["batch_size"], write_guard=guard.make(ctx.db, ctx.config),
                cancel_check=lambda: job["canceled"])
            job["result"] = _jsonable({"materialization": result})
            job["state"], job["current"] = "concluido", 1
        except Exception as error:                     # recusa do serviço, cancelamento ou falha: o job registra
            job["state"] = "cancelado" if job["canceled"] else "erro"
            job["error"] = {"state": job["state"], "message": str(error)}
            if not job["canceled"]:
                log.warning("Materialização de características falhou: %s", error)
        job["elapsed_s"] = round(time.monotonic() - job["created"], 3)
        job["stage"] = job["state"]
        m = (job["result"] or {}).get("materialization") or {}
        ctx.events.add("características", f"Materialização {request['symbol']} {request['timeframe']}: {job['state']}"
                       + (f" ({m.get('inserted', 0)} novos, {m.get('revised', 0)} revisados)." if m else
                          f": {(job['error'] or {}).get('message', '')}"),
                       "INFO" if job["state"] == "concluido" else "WARNING")

    def get(self, job_id: str) -> Optional[dict]:
        with self._lock:
            return self._jobs.get(job_id)

    def items(self) -> list:
        with self._lock:
            return list(self._jobs.values())

    def cancel(self, job_id: str) -> Optional[dict]:
        job = self.get(job_id)
        if job is not None and job["state"] in ("na_fila", "executando"):
            job["canceled"] = True
        return job

    @staticmethod
    def public(job: dict) -> dict:
        data = {k: job.get(k) for k in ("job_id", "state", "stage", "request", "current", "total", "elapsed_s", "error")}
        if job["state"] == "concluido":
            data["result"] = job["result"]
        return data
