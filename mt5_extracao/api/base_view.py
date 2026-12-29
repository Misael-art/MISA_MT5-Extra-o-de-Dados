"""Dados › Minha base no MT5 Plus: a aba "Minha base" do MT5 Extração (``ui/inventory.py``) pelos mesmos serviços.

Linhas, textos e ordenação são os de ``asset_table`` (``build_rows`` por série, ``sort_rows`` com favoritos no topo e
``display``), com volume médio diário (``asset_table.volumes``), o robô lucrativo do backtest mais recente de cada robô
(``profit_cells`` de ``robots.store.load_runs``), a situação da base e o benchmark. Favoritos e benchmark são gravados em
``_asset_prefs`` (``asset_table.save_favorites``/``set_benchmark``); sem a tabela, os favoritos do ``config/favorites.json``
antigo são lidos e levados para o banco na primeira gravação, como faz o Tk ao abrir.

A bateria de backtests das séries marcadas é o ``robots.runner.BatchRunner`` do botão "Iniciar Backtest" (testes
simultâneos limitados por ``[ROBOTS] batch_max_cpu_pct|batch_max_ram_pct|batch_max_workers``, checkpoint e cancelar que
não começa testes novos). Robôs MQL5 exigem o Strategy Tester em um fluxo separado. Nada aqui envia ordem.
"""
import json
import logging
import secrets
import time
from pathlib import Path
from typing import Optional

from .batch_history import LocalBatchHistory
from .studies import StudyError

log = logging.getLogger(__name__)
MAX_BATTERY = 200
MAX_JOBS = 20


def _jsonable(value):
    from mt5_extracao.cli import _jsonable as convert
    return convert(value)


def _favorites_file() -> Path:
    from mt5_extracao.bootstrap import paths
    return Path(paths.PROJECT_ROOT) / "config" / "favorites.json"


def prefs(db) -> dict:
    """Favoritos e benchmarks do banco; sem a tabela, os favoritos do arquivo antigo (e nenhum benchmark)."""
    from mt5_extracao import asset_table
    stored = asset_table.load_prefs(db)
    if stored is not None:
        return {**stored, "source": "banco"}
    try:
        favorites = json.loads(_favorites_file().read_text(encoding="utf-8")) if _favorites_file().exists() else []
    except (OSError, ValueError):
        favorites = []
    return {"favorites": [str(s) for s in favorites if isinstance(s, str)], "benchmarks": {}, "source": "arquivo"}


def quality_summary(db) -> dict:
    """Agrega os mesmos relatórios da CLI. Ausência de análise não equivale a zero ocorrências."""
    from mt5_extracao import data_quality
    result = {}
    for key, report in db.iter_saved_quality():
        counts = result.setdefault(key, {"blocks": 0, "problems": 0, "gaps": None, "unreadable": 0})
        if not isinstance(report, dict) or not report:
            counts["unreadable"] += 1
            continue
        try:
            problems = data_quality.has_problems(report)
            gaps = report.get("gaps", {}).get("count")
        except (AttributeError, TypeError):
            counts["unreadable"] += 1
            continue
        counts["blocks"] += 1
        counts["problems"] += int(problems)
        if isinstance(gaps, int):
            counts["gaps"] = (counts["gaps"] or 0) + gaps
    return result


def coverage(item):
    """Identidade e limites da série lida. Uma alteração de extremos ou contagem exige nova revisão."""
    return {"key": item["table"], "symbol": item["symbol"], "timeframe": item["timeframe"],
            "rows": int(item["rows"] or 0), "start": item.get("start"), "end": item.get("end")}


def extras(db) -> dict:
    """As colunas que pedem leitura da base: volume médio diário e o resultado dos robôs por série."""
    from mt5_extracao import asset_table, resample
    from mt5_extracao.robots import store
    from mt5_extracao.robots.saved_evidence import displayed_returns
    inventory = db.data_inventory()
    latest = {}
    cells = asset_table.profit_cells(store.load_run_summaries(db), latest=latest)
    return {"inventory": inventory, "quality": quality_summary(db), "built": resample.origins(db),
            "volumes": asset_table.volumes(db, inventory),
            "cells": cells, "evidence": displayed_returns(cells, latest)}


def rows(db, extra: dict, sort: Optional[str] = None, reverse: bool = False, selected=()) -> dict:
    """Uma linha por série (ativo × timeframe), na ordem de ``asset_table.sort_rows``, com os textos do Tk."""
    from mt5_extracao import asset_table, timeframes
    if sort not in (None, "") and sort not in asset_table.COLUMNS:
        raise StudyError("parametro_invalido", f"Coluna desconhecida: {sort}.", 400)
    stored = prefs(db)
    inventory = extra["inventory"]
    by_table = {item["table"]: item for item in inventory}
    frame = asset_table.sort_rows(asset_table.build_rows(
        ((item["table"], item["symbol"], [item]) for item in inventory), stored["favorites"], extra["volumes"],
        extra["cells"], stored["benchmarks"], set(selected) & set(by_table), per_series=True), sort or None, reverse)
    names = {tf.label: tf.name for tf in timeframes.Timeframe}
    out = []
    for row in frame.itertuples():
        item = by_table[row.key]
        name = names.get(item["timeframe"])
        out.append({**coverage(item), "timeframe_name": name, "quality": extra["quality"].get(row.key),
                    "built_from": extra["built"].get((item["symbol"], name)),
                    "return_evidence": extra.get("evidence", {}).get((item["symbol"], name)),
                    "favorite": bool(row.favorite),
                    "volume": row.volume, "profit": row.profit, "fresh": row.fresh, "benchmark": row.benchmark,
                    "details": row.details, "selected": bool(row.selected), "texts": list(asset_table.display(row))})
    symbols = {item["symbol"] for item in inventory}
    return _jsonable({"columns": list(asset_table.COLUMNS), "rows": out, "favorites_source": stored["source"],
                      "time_basis": getattr(db, "time_basis", "broker"),
                      "sort": {"column": sort or None, "reverse": bool(reverse)},
                      "summary": {"symbols": len(symbols), "series": len(inventory),
                                  "bars": sum(int(item["rows"] or 0) for item in inventory)}})


def set_favorite(db, body) -> dict:
    from mt5_extracao import asset_table
    symbol = body.get("symbol") if isinstance(body, dict) else None
    favorite = body.get("favorite") if isinstance(body, dict) else None
    if not isinstance(symbol, str) or not symbol.strip() or len(symbol) > 64 or not isinstance(favorite, bool):
        raise StudyError("parametro_invalido", "Informe o ativo e se ele é favorito (verdadeiro ou falso).", 400)
    symbol = symbol.strip()
    current = prefs(db)["favorites"]
    chosen = [s for s in current if s != symbol] + ([symbol] if favorite else [])
    asset_table.save_favorites(db, chosen)
    return {"symbol": symbol, "favorite": favorite, "favorites": chosen}


def set_benchmark(db, body) -> dict:
    from mt5_extracao import asset_table
    symbol = body.get("symbol") if isinstance(body, dict) else None
    benchmark = body.get("benchmark", "") if isinstance(body, dict) else None
    if not isinstance(symbol, str) or not symbol.strip() or len(symbol) > 64 or not isinstance(benchmark, str) \
            or len(benchmark) > 64:
        raise StudyError("parametro_invalido", "Informe o ativo e o benchmark (texto; em branco desvincula).", 400)
    asset_table.set_benchmark(db, symbol.strip(), benchmark)
    return {"symbol": symbol.strip(), "benchmark": benchmark.strip() or None}


class Batteries(LocalBatchHistory):
    """A bateria do "Iniciar Backtest" da Minha base: uma por vez, cancelável pela tela ou pela Atividade."""

    workflow = "plus-base-v2"

    def submit(self, ctx, body, on_finish=None, *, recovery_id=None, controls=None, review_only=False,
               expected_revision=None) -> dict:
        from mt5_extracao import timeframes
        from mt5_extracao.robots import catalog, runner, batch_review, budget
        body = body if isinstance(body, dict) else {}
        db = ctx.db
        if db is None:
            raise StudyError("base_indisponivel", ctx.db_error or "Base indisponível.", 503)
        keys = [str(k) for k in (body.get("series") or []) if isinstance(k, str)]
        inventory = {item["table"]: item for item in db.data_inventory() if item["rows"]}
        missing = [k for k in keys if k not in inventory]
        if missing and not recovery_id:
            raise StudyError("serie_ausente", f"Série(s) fora da base: {', '.join(missing[:5])}.", 404)
        series = [inventory[k] for k in dict.fromkeys(keys)] if not recovery_id else []
        if "coverage" in body and body["coverage"] != _jsonable([coverage(item) for item in series]):
            raise StudyError("cobertura_alterada", "A base mudou. Atualize a lista e revise as séries novamente.", 409)
        items = catalog.load_catalog(ctx.config, db, summary_runs=[])
        try:
            robots = [catalog.get_robot(items, str(key)) for key in dict.fromkeys(body.get("robots") or [])]
        except ValueError as error:
            raise StudyError("robo_ausente", str(error), 404)
        if (not series and not recovery_id) or not robots:
            raise StudyError("parametro_invalido", "Marque ao menos uma série e escolha ao menos um robô.", 400)
        mql5 = [r.name for r in robots if r.kind != catalog.PYTHON]
        if mql5:
            raise StudyError("tester_no_mt5_extracao", "Robôs MQL5 exigem o Strategy Tester. Confira no livro a correspondência do Expert DEMO para "
                                                       + ", ".join(mql5) + ".", 409)
        total = len(series) * len(robots)
        if total > MAX_BATTERY:
            raise StudyError("lote_grande", f"{total} testes pedidos; pela tela o limite é {MAX_BATTERY}.", 400)
        if recovery_id:
            history = budget.checkpoint(db, recovery_id)
            if not history or history["plan"].get("context", {}).get("workflow") != "plus-base-v2":
                raise StudyError("revisao_ausente", "Plano da bateria indisponível para retomada.", 409)
            context = history["plan"]["context"]
            self._check_runtime(context)
            if expected_revision is not None:
                from mt5_extracao.robots.batch_retry import revision
                if revision(history) != expected_revision or context["request"] != body:
                    raise StudyError("retomada_alterada", "A bateria mudou. Confira a última execução.", 409)
            directives = [e["directive"] for e in history["plan"]["jobs"]]
        else:
            matrix = []
            by_pair = {(it["symbol"], it["timeframe"]): it for it in inventory.values()}
            for item in series:
                for robot in robots:
                    target = timeframes.parse(item["timeframe"])
                    source = timeframes.parse(robot.backtest_source_timeframe) or target
                    actual = by_pair.get((item["symbol"], source.label))
                    matrix.append(dict(robot=robot.key, name=robot.name, symbol=item["symbol"],
                                       target=target.name, source=source.name, coverage=coverage(actual) if actual else None))
            matrix = _jsonable(matrix)
            try:
                from .backtests_view import _dates
                request = dict(series=keys, robots=[r.key for r in robots], date_from=body.get("date_from") or None,
                               date_to=body.get("date_to") or None, **batch_review.normalize(body))
                if "forward" in request:
                    raise ValueError("A confirmação cronológica exige o protocolo em Backtests.")
                start, end = _dates(body)
                if start and end and start > end:
                    raise ValueError("A data final deve ser igual ou posterior à inicial.")
                plan = batch_review.plan(ctx.config, db, matrix, request, start, end)
            except ValueError as exc:
                raise StudyError("revisao_invalida", str(exc)) from exc
            if review_only:
                return dict(**plan, matrix=matrix, quality=quality_summary(db), request=request)
            if ("review_id" in body or "coverage" in body or request["methods"] or request.get("gradients") or request["strategy_params"]
                    or "study_risk_pct" in request or "study_costs" in request or "study_clock" in request
                    or "parameter_grid" in request) and body.get("review_id") != plan["review_id"]:
                raise StudyError("revisao_alterada", "A bateria mudou. Revise a seleção e os contratos novamente.", 409)
            directives = list(batch_review.directives(plan))
            context = dict(batch_review.context(plan), workflow=self.workflow, request=request)
            if not directives:
                raise StudyError("sem_elegiveis", "Nenhuma combinação elegível. Revise os contratos e as séries.",
                                 422, counts=plan["counts"])
        index = {r.key: r for r in robots}
        jobs = [runner.Job(index[d["robot"]], d["symbol"], timeframes.parse(d["target"]).label, d.get("variant"))
                for d in directives]
        from datetime import datetime
        bounds = {k: datetime.fromisoformat(context[v]) if context.get(v) else None
                  for k, v in (("start", "begin"), ("end", "finish"))}
        with self._lock:
            if self._busy():
                raise StudyError("bateria_em_andamento", "Já há um lote em andamento. Confira Dados ou Backtests e aguarde ou cancele-o.", 409)
            job = {"job_id": secrets.token_hex(8), "state": "na_fila", "stage": "na_fila", "created": time.monotonic(),
                   "request": dict(body) if recovery_id else request, "excluded": len(context["exclusions"]),
                   "current": 0, "total": len(jobs), "lines": [], "result": None, "error": None, "results": [],
                   "exclusions": context["exclusions"], "requested": len(jobs)+len(context["exclusions"]),
                   "exploratory": {id(j):d["exploratory"] for j, d in zip(jobs, directives)}}
            from .backtest_resume import Resume
            limits = runner.limits_from_config(ctx.config)
            limits["max_workers"] = 1
            try:
                local_config = batch_review.research_config(ctx.config, context)
                db = batch_review.research_database(db,context)
            except ValueError as exc:
                raise StudyError("revisao_invalida", str(exc)) from exc
            batch = runner.BatchRunner(db, local_config, jobs, batch_id=recovery_id, compact=True,
                                       governor=runner.ResourceGovernor(**limits),
                                       prepare_options={"context": context, "directives": directives, **bounds},
                                       on_event=lambda event: self._event(ctx, job, event, on_finish))
            batch.budget.expected_revision = expected_revision
            batch.observe(ctx.backtest_monitor, "Minha base")
            batch.watch.excluded = job["excluded"]
            batch.watch.recovery = Resume(db, "base", job["request"], controls)
            job.update(runner=batch, batch_id=batch.batch_id)
            self._jobs[job["job_id"]] = job
            finished = [k for k, v in sorted(self._jobs.items(), key=lambda kv: kv[1]["created"])
                        if v["state"] not in ("na_fila", "executando")]
            for key in finished[:-MAX_JOBS]:
                self._jobs.pop(key, None)
            job["state"] = "executando"
            try:
                batch.start()
            except RuntimeError as exc:
                self._jobs.pop(job["job_id"], None)
                raise StudyError("executor_indisponivel", "Não foi possível iniciar a bateria. Confira os recursos.", 503) from exc
        return self.public(job)

    def _event(self, ctx, job, event, on_finish):
        from mt5_extracao.robots import runner, backtest
        kind = event["kind"]
        if kind == runner.STARTED:
            j = event["job"]
            job["stage"] = f"Executando {event['index']}/{event['total']}: {j.symbol} + {j.robot.name} " \
                           f"(CPU {event['cpu']:.0f}% · RAM {event['ram']:.0f}% · {event['workers']} em paralelo)"
        elif kind == runner.DONE:
            j, run = event["job"], event["run"]
            deferred = event.get("interrupted", False)
            if not deferred:
                job["current"] += 1
            head = f"{j.robot.name} {j.symbol} {j.timeframe}" + (f" · {j.variant}" if j.variant else "")
            reused = event.get("reused", False)
            outcome = "pendente" if deferred else "falha" if run is None else "reutilizado" if reused else "calculado"
            line = f"{head} · {outcome} · " + (event["error"] if run is None else f"{run['metrics']['trades']} operações")
            job["lines"].append(line)
            job["results"].append({"robot": j.robot.key, "symbol": j.symbol, "timeframe": j.timeframe,
                                   "error": event["error"] or "", "variant": j.variant,
                                   "exploratory": job["exploratory"][id(j)], "skipped": reused,
                                   "reuse_basis": "checkpoint" if reused else "", "interrupted": deferred,
                                   "status": "interrupted" if deferred else "failed" if run is None else "completed",
                                   "run": backtest.compact_run(run)})
        elif kind == runner.FINISHED:
            batch = job["runner"]
            try:
                self._finish(ctx, job, batch, event, on_finish)
            except Exception as exc:
                log.exception("Falha ao conferir a bateria encerrada")
                with self._lock:
                    job.update(state="erro", stage="erro", error={"state":"falha", "message":str(exc)},
                               elapsed_s=round(time.monotonic()-job["created"], 3))
            ctx.events.add("backtest", f"Bateria da Minha base {job['batch_id'][:12]} · {job['state']} "
                                       f"({job['current']} de {job['total']} processados)")

    def _finish(self, ctx, job, batch, event, on_finish):
        from mt5_extracao.robots.backtest import batch_counts
        budget = batch.budget
        summary, remaining = batch_counts(job["results"], event["total"])
        partial = bool(budget.reason or remaining)
        terminal = ("cancelado" if partial and budget.measurements.get("user_canceled")
                    else "erro" if batch.error and not partial else "interrompido" if partial
                    else "parcial" if event["failed"] and event["ok"] else "erro" if event["failed"]
                    else "concluido")
        result = _jsonable(dict(batch=job["results"], batch_id=job["batch_id"], summary=summary,
                                batch_status="interrupted" if partial else "failed" if event["failed"] else "completed",
                                exploratory=sum(bool(row["run"] and row["exploratory"]) for row in job["results"]),
                                resources=budget.measurements, exclusions=job["exclusions"], remaining=remaining,
                                retry=None, reason=batch.error or budget.reason or None))
        if budget.closed_here and (partial or event["failed"] or batch.error):
            saved = self._archive(ctx.db, budget.batch_id)
            if saved:
                result, terminal = saved["result"], saved["state"]
        elif budget.measurements.get("canceled_before_start"):
            result = self._canceled_before_start(budget, result)
        elif not budget.closed_here:
            terminal = "erro"
            result["reason"] = batch.error or budget.reason or "Confira o checkpoint antes de prosseguir."
            result["batch_status"] = "failed"
        error = None
        if terminal in ("cancelado", "interrompido", "erro"):
            error = {"state": terminal, "message": result.get("reason") or "Confira as linhas da bateria."}
        if on_finish is not None:
            on_finish()
        with self._lock:
            job.update(result=result, elapsed_s=round(time.monotonic()-job["created"], 3),
                       current=job["total"]-result["remaining"], error=error, stage=terminal, state=terminal)

    def cancel(self, job_id: str) -> Optional[dict]:
        job = self.get(job_id)
        if job is not None and job["state"] in ("na_fila", "executando"):
            job["canceled"] = True
            job["runner"].cancel()
        return job

    @staticmethod
    def public(job: dict, *, offset=0, limit=None) -> dict:
        data = LocalBatchHistory.public(job, offset=offset, limit=limit)
        if not limit and data.get("result"):
            # Manter o contrato da bateria sem paginação, inclusive para a Atividade.
            result = data["result"]
            s = result["summary"]
            data["result"] = dict(result, summary=dict(total=s["total"], ok=s["tested"]+s["skipped"],
                                                       failed=s["failed"], canceled=result["remaining"]))
        return data
