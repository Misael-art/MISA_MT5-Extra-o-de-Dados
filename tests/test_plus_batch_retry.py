"""Invariantes de retomada explícita do lote Python pela revisão, sem MT5."""
from threading import Event

import pytest
from sqlalchemy import text

from mt5_extracao.api.backtests_view import BacktestBatches
from mt5_extracao.robots import backtest, budget, store
from tests.test_mt5_plus_studies import env, _bars
from tests.test_plus_batch_review import BATCH, BODY, REVIEW, _review, _submit, wait


def _limited(env):
    client, ctx = env()
    ctx.config["ROBOTS"] = {"batch_max_jobs":"1"}
    request = dict(BODY, methods=["fixed_r", "session_v1"], strategy_params={"python:ema_atr":{"fast":11}},
                   method_values={"start": 15, "target_r": 1.8})
    review = _review(client, request)
    assert review["eligible"] == 3
    case = wait(client, _submit(client, review).json())
    assert case["state"] == "interrompido" and case["current"] == 1, case.get("error")
    assert case["result"]["summary"] == dict(total=3, tested=1, skipped=0, failed=0)
    assert case["result"]["remaining"] == 2
    token = case["result"]["retry"]
    assert (token["pending"], token["failed"], token["preserve"], token["review"]) == (2,0,1,review["review_id"])
    return client, ctx, case, BATCH+"/"+case["batch_id"]+"/resume", {"confirm":True, "revision":token["revision"]}


def test_retry_rechecks_the_original_full_variant_plan_even_when_the_screen_changes(env):
    _, _, case, path, body = _limited(env)
    client, ctx = env()
    archived = client.get(BATCH+"?limit=1").json()["latest"]
    assert archived["result"]["retry"] == case["result"]["retry"]
    assert archived["state"] == "interrompido" and archived["current"] == 1
    assert archived["result"]["summary"] == case["result"]["summary"]
    first, = store.load_runs(ctx.db)
    for change in ({"confirm":1}, {"confirm":False}, {"methods":[]}, {"date_to":"2026-11-01"}):
        assert client.post(path, json={**body, **change}).status_code == 400
    assert client.post(path, json=dict(body, revision="0"*64)).status_code == 409
    ctx.db.save_ohlcv_data("X","5 minutos",_bars(808))
    ctx.config["ROBOTS"] = {"batch_max_jobs":"3"}
    sent = client.post(path, json=body)
    assert sent.status_code == 202, sent.text
    final = wait(client, sent.json())
    assert final["state"] == "concluido" and final["batch_id"] == case["batch_id"], final.get("error")
    assert not final["result"].get("retry") and final["request"] == case["request"]
    assert client.post(path, json=body).status_code == 409
    view = BacktestBatches().latest(ctx.db)
    for job in (final, view):
        assert job["result"]["summary"] == dict(total=3, tested=2, skipped=1, failed=0)
        assert job["current"] == 3 and not job["result"]["remaining"]
        original, = [r for r in job["result"]["batch"] if r["skipped"]]
        assert original["reuse_basis"] == "checkpoint" and original["run"]["run_id"] == first["run_id"]
    all_runs = store.load_runs(ctx.db)
    assert len(all_runs) == 3 and all(r["params"]["fast"] == 11 and r["bars"] == 800 for r in all_runs)
    assert {r["data_manifest_id"] for r in all_runs} == {first["data_manifest_id"]}


@pytest.mark.parametrize("corruption", ["missing_book", "modified_summary", "source", "settings"])
def test_no_new_run_on_invalid_prior_or_new_configuration(env, corruption):
    client, ctx, case, path, body = _limited(env)
    ctx.config["ROBOTS"]["batch_max_jobs"] = "3"
    if corruption == "settings":
        ctx.config["STRATEGY"] = {"commission_per_lot":"12"}
    else:
        statements = {"missing_book":"DELETE FROM _robot_runs",
                      "modified_summary":"UPDATE _robot_runs SET bars=bars+1",
                      "source":"UPDATE _dataset_blocks SET payload_json='[1]'"}
        with ctx.db.engine.begin() as conn:
            conn.execute(text(statements[corruption]))
    frozen = budget.checkpoint(ctx.db, case["batch_id"])
    resp = client.post(path,json=body)
    assert resp.status_code == 202
    job = wait(client, resp.json())
    assert job["state"] == "erro" and job["error"]["message"] and not job["current"]
    assert len(store.load_runs(ctx.db)) == (0 if corruption == "missing_book" else 1)
    assert budget.checkpoint(ctx.db, case["batch_id"]) == frozen


def test_user_cancel_remains_pending_and_manual_retry_reuses_only_the_first(env, monkeypatch):
    client, ctx = env()
    start, release = Event(), Event()
    calculate = backtest.run_python

    def pause(db, config, robot, symbol, *args, **kwargs):
        if symbol == "Y":
            start.set()
            assert release.wait(30)
        return calculate(db, config, robot, symbol, *args, **kwargs)

    monkeypatch.setattr(backtest,"run_python",pause)
    plan = _review(client,dict(BODY,symbols=["X","Y","Z"]))
    job = _submit(client, plan).json()
    try:
        assert start.wait(30)
        assert client.delete(BATCH+"/"+job["job_id"]).status_code == 200
    finally:
        release.set()
    done = wait(client,job)
    for result in [done,BacktestBatches().latest(ctx.db)]:
        assert result["state"] == "cancelado" and result["current"] == 1
        assert result["result"]["summary"] == dict(total=3,tested=1,failed=0,skipped=0)
        assert result["result"]["remaining"] == result["result"]["retry"]["pending"] == 2
    monitor = ctx.backtest_monitor.snapshot()
    assert monitor["completed"] == 1 and monitor["interrupted"] == 2 and monitor["failed"] == 0
    path = BATCH+"/"+done["batch_id"]+"/resume"
    restart = client.post(path,json=dict(confirm=True,revision=done["result"]["retry"]["revision"]))
    final = wait(client,restart.json())
    assert final["state"] == "concluido" and final["result"]["summary"]["skipped"] == 1
    assert len(store.load_runs(ctx.db)) == 3


@pytest.mark.parametrize("reuse", [False,True])
def test_stopping_one_row_keeps_others_and_does_not_count_a_failure(env, monkeypatch, reuse):
    client, ctx = env()
    data = dict(BODY,symbols=["X","Y"])
    if reuse:
        completed = wait(client,_submit(client,_review(client,data)).json())
        assert completed["state"] == "concluido"
    original = budget.Budget.recovered
    registry = ctx.backtest_monitor
    stop = [True]

    def before(self,*args,**kwargs):
        if stop:
            stop.pop()
            current = registry.snapshot()
            registry.control(current["revision"],"stop",current["rows"][0]["id"])
        return original(self,*args,**kwargs)

    monkeypatch.setattr(budget.Budget,"recovered",before)
    plan = _review(client,dict(data,resume=reuse))
    case = wait(client,_submit(client,plan).json())
    for job in [case,BacktestBatches().latest(ctx.db)]:
        assert job["state"] == "interrompido" and job["current"] == 1
        assert job["result"]["remaining"] == 1
        assert job["result"]["summary"] == dict(total=2,tested=int(not reuse),skipped=int(reuse),failed=0)
        row, = [r for r in job["result"]["batch"] if r["interrupted"]]
        assert row["symbol"] == "X" and not row["run"]
    assert registry.snapshot()["interrupted"] == 1 and registry.snapshot()["completed"] == 1
    assert len(store.load_runs(ctx.db)) == (2 if reuse else 1)


def test_partial_technical_failure_retries_only_the_problematic_row_even_after_reopen(env, monkeypatch):
    client, ctx = env()
    original = backtest.run_python
    broken, calls = {"Y"}, []

    def controlled(db, config, robot, symbol, *a, **kw):
        calls.append(symbol)
        if symbol in broken:
            raise RuntimeError("Indisponível na primeira tentativa")
        return original(db,config,robot,symbol,*a,**kw)

    monkeypatch.setattr(backtest,"run_python",controlled)
    job = wait(client,_submit(client,_review(client,dict(BODY,symbols=["X","Y"]))).json())
    assert job["state"] == "parcial" and not job["result"]["remaining"]
    saved = job["result"]["retry"]
    assert (saved["preserve"],saved["failed"],saved["pending"]) == (1,1,0)
    broken.clear()
    client, ctx = env()
    path = BATCH+"/"+job["batch_id"]+"/resume"
    case = wait(client,client.post(path,json=dict(confirm=True,revision=saved["revision"])).json())
    assert case["state"] == "concluido" and case["result"]["summary"]["skipped"] == 1
    assert calls == ["X","Y","Y"] and len(store.load_runs(ctx.db)) == 2

def test_failure_between_commits_is_recoverable_and_preserves_the_finished_item(env, monkeypatch):
    from mt5_extracao import backtest_progress

    client, ctx = env()
    original = backtest_progress._Watch.finish

    def lost_connection(*a, **kw):
        original(*a, **kw)
        raise ConnectionError("monitor indisponível entre publicações")

    with monkeypatch.context() as tmp:
        tmp.setattr(backtest_progress._Watch, "finish", lost_connection)
        job = wait(client, _submit(client, _review(client, dict(BODY, symbols=["X","Y"]))).json())
    assert job["state"] == "erro" and "entre publicações" in job["error"]["message"]
    saved = budget.checkpoint(ctx.db, job["batch_id"])
    assert saved["status"] == "failed" and not saved["owner"]
    assert job["result"]["summary"] == dict(total=2, tested=1, skipped=0, failed=0)
    first, = store.load_runs(ctx.db)
    path = BATCH+"/"+job["batch_id"]+"/resume"
    data = dict(confirm=True, revision=job["result"]["retry"]["revision"])
    new = wait(client, client.post(path, json=data).json())
    assert new["state"] == "concluido" and new["result"]["summary"]["skipped"] == 1
    assert new["result"]["batch"][0]["run"]["run_id"] == first["run_id"]
    assert len(store.load_runs(ctx.db)) == 2


def retry_research(client, ctx):
    from tests.test_plus_forward import observed, REQUEST
    from mt5_extracao.experiments import forward_plan

    from unittest.mock import patch

    observed(ctx)
    ctx.config["ROBOTS"] = {"batch_max_jobs":"1"}
    blocked = client.post(REVIEW, json=REQUEST)
    assert blocked.status_code == 400 and "orçamento" in blocked.json()["message"]
    ctx.config["ROBOTS"]["batch_max_jobs"] = "6"
    plan = _review(client, REQUEST)
    assert plan["eligible"] == 2
    started, release = Event(), Event()
    original = budget.Budget.admit
    calls = []

    def pause_second(*args, **kwargs):
        calls.append(True)
        if len(calls) == 2:
            started.set()
            assert release.wait(30)
        return original(*args, **kwargs)

    with patch.object(budget.Budget, "admit", pause_second):
        response = _submit(client, plan)
        assert response.status_code == 202, response.text
        launched = response.json()
        try:
            for _ in range(300):
                if started.wait(.1):
                    break
                status = client.get(BATCH + "/" + launched["job_id"]).json()
                assert status["state"] in ("na_fila", "executando"), (status.get("error"), status.get("stage"))
            assert started.is_set()
            assert client.delete(BATCH + "/" + launched["job_id"]).status_code == 200
        finally:
            release.set()
        job = wait(client, launched)
    assert job["state"] == "cancelado" and job["result"]["retry"]["forward"]
    before = budget.checkpoint(ctx.db, job["batch_id"])["plan"]
    pid = before["context"]["protocol_id"]
    frozen = forward_plan.protocol(ctx.db, pid)
    first, = store.load_runs(ctx.db)
    path = BATCH+"/"+job["batch_id"]+"/resume"
    data = dict(confirm=True, revision=job["result"]["retry"]["revision"])
    resumed = client.post(path, json=data)
    assert resumed.status_code == 202, resumed.text
    result = wait(client, resumed.json())
    assert result["state"] == "concluido", result.get("error")
    assert result["result"]["summary"] == dict(total=2, tested=1, skipped=1, failed=0)
    assert budget.checkpoint(ctx.db, result["batch_id"])["plan"] == before
    assert forward_plan.protocol(ctx.db, pid) == frozen
    items = client.get("/api/backtests/book").json()["items"]
    assert len(items) == 2 and all(item["protocol"] == pid for item in items)
    assert all(item["data_end"].startswith(REQUEST["date_to"]) for item in items)
    assert result["result"]["batch"][0]["run"]["run_id"] == first["run_id"]
    with ctx.db.engine.connect() as conn:
        assert conn.execute(text("SELECT COUNT(*) FROM _experiment_events WHERE kind='data_access'")).scalar() == 1
        assert conn.execute(text("SELECT COUNT(*) FROM _experiment_protocols")).scalar() == 1


def test_pending_request_expires_on_budget_change_even_before_claim(env):
    client, ctx, case, path, body = _limited(env)
    with ctx.db.engine.begin() as conn:
        conn.execute(text("UPDATE _robot_batch_queue SET elapsed=elapsed+1 WHERE batch_id=:b"), {"b":case["batch_id"]})
    reply = client.post(path,json=body)
    assert reply.status_code == 409
    assert len(store.load_runs(ctx.db)) == 1


def test_revision_is_checked_again_after_loading_all_snapshots(env, monkeypatch):
    from mt5_extracao.robots import batch_retry
    client, ctx, case, path, body = _limited(env)
    ctx.config["ROBOTS"]["batch_max_jobs"] = "3"
    original = batch_retry.verify

    def changed(db,saved,*args,**kwargs):
        original(db,saved,*args,**kwargs)
        # Emula a passagem de um concorrente entre a validação e a reserva do executor.
        with db.engine.begin() as conn:
            conn.execute(text("UPDATE _robot_batch_queue SET status='failed' WHERE batch_id=:b"), {"b":saved["batch_id"]})

    monkeypatch.setattr(batch_retry,"verify",changed)
    job = wait(client, client.post(path,json=body).json())
    assert job["state"] == "erro" and "fila mudou" in job["error"]["message"]
    saved = budget.checkpoint(ctx.db, case["batch_id"])
    assert saved["status"] == "failed" and not saved["owner"]
    assert len(store.load_runs(ctx.db)) == 1


def test_retry_of_strict_research_neither_reserves_again_nor_consumes_validation_or_holdout(env):
    retry_research(*env())
