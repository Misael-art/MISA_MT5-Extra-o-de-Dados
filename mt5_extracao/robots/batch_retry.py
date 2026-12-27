"""Retomada local do Plus. Nenhum comando desta rota admite um plano nativo ou um item novo."""
from hashlib import sha256
import json

from . import catalog


def revision(saved):
    """Identifica inclusive mudanças de dono, resultado e histórico no mesmo plano."""
    data = dict(batch=saved["batch_id"], plan=saved["plan"], owner=saved["owner"], state=saved["status"],
                updated=saved["updated_at"], elapsed=saved["elapsed"], reason=saved["reason"],
                measures=saved.get("measurements", {}), jobs=sorted(saved["jobs"], key=lambda j:j["job_key"]))
    return sha256(json.dumps(data, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
                             allow_nan=False).encode()).hexdigest()


def offer(saved, workflow="plus-batch-v2"):
    if not saved or saved["status"] not in ("failed", "interrupted") or saved["owner"]:
        return None
    plan = saved["plan"]
    ctx = plan.get("context") or {}
    if (workflow not in ("plus-batch-v2", "plus-base-v2") or ctx.get("workflow") != workflow
            or not isinstance(ctx.get("request"), dict)
            or not plan["jobs"] or any(row["kind"] != catalog.PYTHON or not row.get("directive")
                                        or not row.get("data_manifest_id") for row in plan["jobs"])):
        return None
    saved_keys = {job["job_key"]:job for job in saved["jobs"]}
    targets = {row["key"] for row in plan["jobs"]}
    if len(targets) != len(plan["jobs"]) or not set(saved_keys).issubset(targets):
        return None
    complete = sum(j["status"] == "completed" for j in saved_keys.values())
    failed = sum(j["status"] == "failed" for j in saved_keys.values())
    if complete == len(targets):
        return None
    return dict(revision=revision(saved), review=ctx["review_id"], begin=ctx["begin"], finish=ctx["finish"],
                preserve=complete, failed=failed, pending=len(targets)-complete-failed, total=len(targets),
                forward=bool(ctx.get("forward")))


def verify(db, saved, check, validate, reader):
    """Confere todas as fontes e todos os resumos já gravados antes da primeira admissão."""
    from mt5_extracao.analytics import datasets
    from . import eligibility, store

    by_key = {}
    known = {}
    for row in saved["plan"]["jobs"]:
        check()
        key = row["key"]
        stamp = row["data_manifest_id"]
        directive = row["directive"]
        if key in by_key or row["kind"] != catalog.PYTHON or not directive.get("fingerprint"):
            raise ValueError("A retomada exige os itens Python originais com a revisão de dados.")
        by_key[key] = row
        if stamp not in known:
            snapshot = (reader or datasets).load(db, stamp)
            manifest = snapshot.manifest
            known[stamp] = manifest["symbol"], manifest["timeframe"], eligibility.snapshot_content(snapshot)
        if known[stamp] != (row["symbol"], row.get("source_timeframe", row["timeframe"]), directive["fingerprint"]):
            raise ValueError("Série ou contrato divergente no plano. Recupere a revisão original antes de retomar.")

    jobs = saved["jobs"]
    seen = set()
    for start in range(0, len(jobs), 64):
        check()
        segment = jobs[start:start+64]
        records = {r["run_id"]:r for r in store.load_run_summaries(
            db, run_ids=[j["run_id"] for j in segment], with_trades=True)}
        for job in segment:
            entry = by_key.get(job["job_key"])
            run_id = job["run_id"]
            if not entry or run_id in seen:
                raise ValueError("O checkpoint contém itens alheios ou resultados repetidos.")
            seen.add(run_id)
            record = records.get(run_id)
            if record:
                validate(entry, record, saved["plan"].get("context"))
            elif job["status"] == "completed":
                raise ValueError("Resultado do checkpoint está ausente. Restaure o livro antes de retomar.")
