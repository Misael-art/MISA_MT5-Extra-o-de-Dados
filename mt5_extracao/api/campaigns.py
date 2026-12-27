"""Validar e comparar › Campanhas no MT5 Plus: plano de ativos × TFs com prévia, checkpoint e comparação.

Mesmos serviços de ``mt5x robots backtest-plan/-show/-run/-compare`` e do diálogo "Ativos e tempos gráficos" do Tk:
``robots.backtest_scope`` (prévia congela snapshots e grava o plano pendente; o executor confere o plano e retoma pelo
checkpoint do lote) e ``robots.matrix.compare_scope`` (matriz do lote com as métricas gravadas). Executar exige a
assinatura exata do plano revisado, como ``--confirm-plan``. Aqui só rodam robôs Python sobre a base local; o Tester
nativo (MQL5) segue no MT5 Extração. Nada aqui envia ordem.
"""
import logging
import secrets
import threading
import time
from typing import Optional

from .studies import StudyError

log = logging.getLogger(__name__)

MAX_SYMBOLS = 64
_PREVIEW = threading.Lock()              # uma prévia por vez: captura snapshots e grava o plano


def _jsonable(value):
    # Mesmo conversor da saída --json da CLI: a paridade é comparada objeto a objeto.
    from mt5_extracao.cli import _jsonable as convert
    return convert(value)


def _robot(config, db, key):
    from .presets import _robot as find           # catálogo já guardado 30 s pelo Compor
    return find(config, db, key)


def robots(config, db) -> dict:
    from mt5_extracao.robots import catalog
    from .presets import _catalog
    items = [{"key": r.key, "name": r.name, "kind": r.kind, "timeframes": list(r.timeframes or []),
              "executable": r.kind == catalog.PYTHON, "source_timeframe": r.backtest_source_timeframe,
              "note": None if r.kind == catalog.PYTHON else "Prévia aqui; executar no Tester segue no MT5 Extração."}
             for r in _catalog(config, db) if r.kind == catalog.PYTHON]
    return {"items": sorted(items, key=lambda r: (r["kind"] != catalog.PYTHON, r["name"].lower()))}


def plans(db) -> dict:
    from mt5_extracao.robots import backtest_scope
    return _jsonable({"items": backtest_scope.list_plans(db)})


def show(db, batch_id: str) -> dict:
    """``robots backtest-plan-show``."""
    from mt5_extracao import sdk
    try:
        return _jsonable({"backtest_plan": sdk.inspect_backtest_scope(db, batch_id)})
    except ValueError as error:
        raise StudyError("plano_ausente", str(error), 404)


def preview(config, db, body) -> dict:
    """``robots backtest-plan``: congela um snapshot por ativo × TF elegível e grava o plano, sem executar."""
    from mt5_extracao import sdk
    body = body if isinstance(body, dict) else {}
    robot = _robot(config, db, str(body.get("robot", "")))
    symbols = body.get("symbols")
    if symbols is not None and (not isinstance(symbols, list) or any(not isinstance(s, str) for s in symbols)
                                or len(symbols) > MAX_SYMBOLS):
        raise StudyError("parametro_invalido", f"Ativos: lista de até {MAX_SYMBOLS} símbolos.")
    if not _PREVIEW.acquire(blocking=False):
        raise StudyError("previa_em_andamento", "Já há uma prévia em preparo; aguarde.", 409)
    try:
        plan = sdk.preview_backtest_scope(db, config, robot, None, symbols=symbols or None,
                                          all_symbols=bool(body.get("all_symbols")), scope=body.get("scope") or "Todos",
                                          require_contract=True,
                                          start=body.get("start"), end=body.get("end"), preset=body.get("preset") or None)
    except ValueError as error:
        raise StudyError("plano_recusado", str(error))
    finally:
        _PREVIEW.release()
    return _jsonable({"backtest_plan": plan})


def compare(db, batch_id: str) -> dict:
    """``robots backtest-plan-compare``: matriz do lote e métricas gravadas; nenhum executor é chamado."""
    from mt5_extracao import sdk
    try:
        return _jsonable({"comparison": sdk.compare_backtest_scope(db, batch_id)})
    except ValueError as error:
        raise StudyError("comparacao_recusada", str(error))


def compare_html(db, batch_id: str) -> dict:
    """O HTML de ``backtest-plan-compare --report`` como download, sem gravar na máquina."""
    from mt5_extracao import sdk
    from mt5_extracao.laboratory.report import render_runs
    try:
        comparison = sdk.compare_backtest_scope(db, batch_id)
    except ValueError as error:
        raise StudyError("comparacao_recusada", str(error))
    return {"html": render_runs(comparison), "filename": f"campanha-{batch_id[:12]}.html"}


class CampaignRuns:
    """Uma execução por vez (backtests pesados no host); cancelar não começa novos testes, os em curso terminam."""

    def __init__(self):
        self._lock = threading.Lock()
        self._jobs: dict = {}

    def submit(self, ctx, body, *, controls=None) -> dict:
        from mt5_extracao import sdk
        from mt5_extracao.robots import catalog
        body = body if isinstance(body, dict) else {}
        db = ctx.db
        if db is None:
            raise StudyError("base_indisponivel", ctx.db_error or "Base indisponível.", 503)
        batch_id = str(body.get("batch_id", ""))
        try:
            plan = sdk.inspect_backtest_scope(db, batch_id)
        except ValueError as error:
            raise StudyError("plano_ausente", str(error), 404)
        if body.get("confirm_plan") != plan["signature"]:
            raise StudyError("assinatura_divergente", "Revise o plano e confirme com a assinatura exata exibida.", 409)
        robot = _robot(ctx.config, db, plan["robot"])
        if robot.kind != catalog.PYTHON:
            raise StudyError("tester_no_mt5_extracao", "Execução no Strategy Tester segue no MT5 Extração; aqui só a prévia "
                                                       "e a comparação de planos nativos.", 409)
        with self._lock:
            if any(j["state"] in ("na_fila", "executando") for j in self._jobs.values()):
                raise StudyError("campanha_em_andamento", "Já há uma campanha em execução; aguarde ou pare-a.", 409)
            job = {"job_id": secrets.token_hex(8), "state": "na_fila", "batch_id": batch_id, "robot": robot.key,
                   "total": plan["eligible"], "completed": 0, "cells": {}, "cancel": threading.Event(),
                   "created": time.monotonic(), "result": None, "error": None}
            job["controls"], job["signature"] = controls, plan["signature"]
            self._jobs[job["job_id"]] = job
        threading.Thread(target=self._run, args=(ctx, job, robot), name=f"mt5p-campanha-{job['job_id']}", daemon=True).start()
        return self.public(job)

    def _run(self, ctx, job, robot):
        from mt5_extracao import sdk
        from mt5_extracao.robots import runner
        job["state"] = "executando"
        started = time.monotonic()

        def on_event(event):
            item = event.get("job")
            if item is None:
                return
            key = f"{item.symbol}|{item.timeframe}"
            if event["kind"] == runner.STARTED:
                job["cells"][key] = "executando"
            elif event["kind"] == runner.DONE:
                job["completed"] = event.get("completed", job["completed"])
                job["cells"][key] = ("concluido" if event.get("run") is not None else
                                     "interrompido" if event.get("interrupted") else "falhou")

        try:
            db = ctx.db
            batch = sdk.create_backtest_scope_runner(db, ctx.config, robot, job["batch_id"], on_event=on_event)
            from .backtest_resume import Resume
            batch.observe(ctx.backtest_monitor, "Campanha")
            batch.watch.recovery = Resume(db, "campaign", {"batch_id": job["batch_id"],
                                                           "confirm_plan": job["signature"]}, job["controls"])
            batch.start()
            while not batch.join(.25):
                if job["cancel"].is_set():
                    batch.cancel()
            ctx.invalidate_results()
            plan = sdk.inspect_backtest_scope(db, job["batch_id"])
            # Mesmo objeto de `robots backtest-plan-run --json` (data).
            job["result"] = _jsonable(dict(backtest_plan=plan, batch_id=batch.batch_id, error=batch.error,
                results=[dict(symbol=r["job"].symbol, timeframe=r["job"].timeframe,
                              run_id=(r["run"] or {}).get("run_id"), error=r["error"]) for r in batch.results]))
            done = sum(r["run"] is not None for r in batch.results)
            job["state"] = "cancelado" if job["cancel"].is_set() and done < plan["eligible"] else "concluido"
        except ValueError as error:
            job.update(state="erro", error={"state": "recusado_pelo_plano", "message": str(error)})
        except Exception as error:                       # falha inesperada não derruba a API
            log.exception("Campanha do plano de TFs falhou")
            job.update(state="erro", error={"state": "falha", "message": str(error)})
        job["elapsed_s"] = round(time.monotonic() - started, 3)
        ctx.events.add("campanha", f"Plano {job['batch_id'][:12]}: {job['state']} ({job['completed']}/{job['total']}, "
                                   f"{job['elapsed_s']} s).")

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
    def public(job: dict) -> dict:
        data = {k: job.get(k) for k in ("job_id", "state", "batch_id", "robot", "total", "completed", "elapsed_s", "error")}
        data["cells"] = dict(job["cells"])
        if job["state"] in ("concluido", "cancelado"):
            data["result"] = job["result"]
        return data
