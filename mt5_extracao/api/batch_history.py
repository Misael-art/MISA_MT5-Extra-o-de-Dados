"""Estado, paginação e retomada de lotes locais do Plus, separados pela origem do pedido."""
import threading
from typing import Optional

from .studies import StudyError


class LocalBatchHistory:
    workflow: str

    def __init__(self, *, peer=None):
        self._lock = peer._lock if peer else threading.Lock()
        self._jobs: dict = {}
        # Os dois executores da mesma prévia dividem a admissão de trabalho local.
        self._queues = peer._queues if peer else []
        self._queues.append(self._jobs)

    @staticmethod
    def _check_runtime(context):
        """Confere o ambiente antes de admitir uma retomada manual ou automática."""
        from mt5_extracao.robots.backtest import execution_runtime
        if context.get("runtime") != execution_runtime():
            raise StudyError("ambiente_incompativel",
                             "O ambiente de cálculo do lote mudou ou não tem registro de versões. "
                             "Confira Python, pandas e NumPy. Use o ambiente original ou revise um novo lote.", 409)

    def _busy(self):
        # Conferir sob o mesmo bloqueio que insere o novo trabalho.
        return any(job["state"] in ("na_fila", "executando") for jobs in self._queues for job in jobs.values())

    def resume(self, ctx, batch_id, body, **callbacks):
        import re
        from mt5_extracao.robots import batch_retry, budget
        if (not re.fullmatch("[0-9a-f]{32}", batch_id) or not isinstance(body, dict)
                or set(body) != {"revision", "confirm"} or body["confirm"] is not True
                or not isinstance(body["revision"], str)):
            raise StudyError("retomada_invalida", "Confirme a retomada do plano original, sem ajustes.", 400)
        if ctx.db is None:
            raise StudyError("base_indisponivel", ctx.db_error or "Base indisponível.", 503)
        saved = budget.checkpoint(ctx.db, batch_id)
        offer = batch_retry.offer(saved, self.workflow)
        if not offer or body["revision"] != offer["revision"]:
            raise StudyError("retomada_alterada", "O lote mudou ou não aceita retomada. Confira a última execução.", 409)
        request = saved["plan"]["context"]["request"]
        return self.submit(ctx, request, recovery_id=batch_id, expected_revision=offer["revision"], **callbacks)

    @staticmethod
    def _screen(data, offset, limit, *, page_already_loaded=False):
        """Resumo específico para a tabela. O contrato anterior continua disponível sem os parâmetros de página."""
        if not limit:
            return data
        from collections import Counter
        from mt5_extracao.robots.saved_evidence import financial_status
        view = {k: v for k, v in data.items() if k not in ("lines", "request", "result")}
        view["lines"] = data.get("lines", [])[-8:]
        if not data.get("result"):
            return view
        record = data["result"]
        result = {k: v for k, v in record.items() if k not in ("batch", "exclusions")}
        result["exclusion_counts"] = dict(Counter(item.get("reason") or "other" for item in record.get("exclusions", [])))
        result["exclusion_examples"] = {}
        for item in record.get("exclusions", []):
            first = (item.get("reasons") or [{}])[0]
            result["exclusion_examples"].setdefault(item.get("reason") or "other", first.get("message") or "Outros")
        rows = record["batch"]
        if not page_already_loaded:
            offset = offset if offset < len(rows) else 0
            result.update(offset=offset, result_count=len(rows))
            rows = rows[offset:offset+limit]
        result.update(limit=limit, batch=[])
        for row in rows:
            compact = dict(row)
            run = row.get("run")
            if run:
                compact["financial_status"] = financial_status(
                    run["metrics"], run["source"], planned=row.get("exploratory", False))
                metrics = {k: run["metrics"].get(k) for k in
                           ("trades", "win_rate", "profit_factor", "profit_factor_status", "return_pct",
                            "max_drawdown_pct", "max_floating_drawdown_pct", "net_profit")}
                compact["run"] = dict(run_id=run["run_id"], source=run["source"], metrics=metrics)
            result["batch"].append(compact)
        return dict(view, result=result)

    def latest(self, db, *, offset=0, limit=None):
        with self._lock:
            if self._jobs:
                return self.public(max(self._jobs.values(), key=lambda j: j["created"]), offset=offset, limit=limit)
        from sqlalchemy import inspect, text
        import json

        if db is None or not inspect(db.engine).has_table("_robot_batch_queue"):
            return None
        batch_id = None
        with db.engine.connect() as conn:
            for identifier, payload in conn.execution_options(yield_per=8).execute(text(
                    "SELECT batch_id,plan_json FROM _robot_batch_queue ORDER BY updated_at DESC,batch_id DESC")):
                plan = json.loads(payload)
                ctx = plan.get("context") or {}
                if ctx.get("workflow") == self.workflow or (
                        self.workflow == "plus-batch-v2" and not ctx and len(plan["jobs"]) > 1 and
                        all(r["kind"] == "python" for r in plan["jobs"])):
                    batch_id = identifier
                    break
        if not batch_id:
            return None
        return self._archive(db, batch_id, offset=offset, limit=limit)

    def _canceled_before_start(self, budget, result):
        """Uma tentativa cancelada antes da posse não substitui o último progresso confirmado."""
        result.update(reason=budget.reason, retry=None)
        if budget.expected_revision:
            previous = self._archive(budget.db, budget.batch_id)
            saved = previous["result"] if previous else {}
            if (saved.get("retry") or {}).get("revision") == budget.expected_revision:
                for key in ("batch", "summary", "exploratory", "remaining", "retry"):
                    result[key] = saved[key]
        return result

    def _archive(self, db, batch_id, *, offset=0, limit=None):
        from mt5_extracao.cli import _jsonable
        from mt5_extracao.robots import budget, backtest, store
        saved = budget.checkpoint(db, batch_id)
        if not saved:
            return None
        workflow = (saved["plan"].get("context") or {}).get("workflow")
        if workflow != self.workflow and (workflow or self.workflow != "plus-batch-v2"):
            return None
        heads = {j["job_key"]: j for j in saved["jobs"]}
        items, failed, reused, interrupted, exploratory = [], 0, 0, 0, 0
        plan = saved["plan"]
        entries = [(entry, heads[entry["key"]]) for entry in plan["jobs"] if entry["key"] in heads]
        count = len(entries)
        start = offset if limit and offset < count else 0
        stop = start+limit if limit else count
        existing = store.available_runs(db, (head["run_id"] for _, head in entries if head["status"] == "completed"))
        shown = [head["run_id"] for _, head in entries[start:stop]
                 if head["status"] == "completed" and head["run_id"] in existing]
        by_id = {}
        for first in range(0, len(shown), 100):
            by_id.update({r["run_id"]: backtest.compact_run(r) for r in
                          store.load_run_summaries(db, run_ids=shown[first:first+100])})
        for i, (entry, head) in enumerate(entries):
            last = (head.get("history") or [{}])[-1]
            why = last.get("reason", "")
            exists = head["status"] == "completed" and head["run_id"] in existing
            if start <= i < stop and exists:
                exists = head["run_id"] in by_id
            if head["status"] == "completed" and not exists:
                why = "O resultado referenciado não está disponível."
            skipped = exists and why.startswith("reutilizado")
            limited = (entry.get("directive") or {}).get("exploratory", True)
            exploratory += int(bool(exists and limited))
            reused += int(skipped)
            if head["status"] in ("interrupted", "running"):
                interrupted += 1
            elif not exists:
                failed += 1
            if not start <= i < stop:
                continue
            run = by_id[head["run_id"]] if exists else None
            items.append(dict(robot=entry["robot"], symbol=entry["symbol"], timeframe=entry["timeframe"],
                              skipped=skipped, error=why if not run else "", run=run,
                              interrupted=head["status"] in ("interrupted", "running"),
                              reuse_basis=("checkpoint" if why.startswith("reutilizado do checkpoint")
                                           else "execution_identity" if skipped else ""),
                              exploratory=limited, variant=(entry.get("directive") or {}).get("variant")))
        total = len(plan["jobs"])
        remaining = total - count + interrupted
        status = saved["status"]
        state = ("cancelado" if status == "interrupted" and saved["measurements"].get("user_canceled")
                 else "interrompido" if remaining or status not in ("failed", "completed")
                 else "parcial" if failed and failed < total else "erro" if failed or status == "failed"
                 else "concluido")
        exclusions = (plan.get("context") or {}).get("exclusions", [])
        from mt5_extracao.process_owner import is_alive
        if status == "running" and saved["owner"] and is_alive(saved["owner"]):
            state = "outro_executor"
        from mt5_extracao.robots.batch_retry import offer
        data = _jsonable(dict(job_id=None, batch_id=batch_id, state=state, stage=state, archived=True, lines=[],
                              current=total-remaining, total=total, requested=total+len(exclusions), excluded=len(exclusions),
                              elapsed_s=saved["elapsed"], error=None, result=dict(
                                  batch=items, batch_id=batch_id, batch_status=status, reason=saved["reason"],
                                  resources=saved["measurements"], retry=offer(saved, self.workflow),
                                  remaining=remaining, exclusions=exclusions, exploratory=exploratory,
                                  summary=dict(total=total, tested=total-remaining-failed-reused,
                                               skipped=reused, failed=failed))))
        if limit:
            data["result"].update(result_count=count, offset=start)
        return self._screen(data, start, limit, page_already_loaded=True)

    def get(self, job_id: str) -> Optional[dict]:
        with self._lock:
            return self._jobs.get(job_id)

    def items(self) -> list:
        with self._lock:
            return list(self._jobs.values())

    @staticmethod
    def public(job: dict, *, offset=0, limit=None) -> dict:
        data = {k: job.get(k) for k in ("job_id", "state", "stage", "request", "batch_id", "current", "total",
                                        "elapsed_s", "error", "excluded", "requested")}
        data["lines"] = job["lines"][-8:] if limit else list(job["lines"])
        if data["state"] not in ("na_fila", "executando"):
            data["result"] = job["result"]
        return LocalBatchHistory._screen(data, offset, limit)
