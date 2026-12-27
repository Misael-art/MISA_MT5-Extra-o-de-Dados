"""Pedidos de Dados e Backtests preservam a mesma contabilidade e a mesma revisão."""
from threading import Event
import time

import pytest
from sqlalchemy import text

from mt5_extracao import backtest_progress
from mt5_extracao.api.base_view import Batteries
from mt5_extracao.api.backtests_view import BacktestBatches
from mt5_extracao.robots import backtest, budget, store
from tests.test_mt5_plus_studies import _bars, env
from tests.test_plus_batch_review import BATCH, BODY, _review, _submit

URL = "/api/data/battery"


def _plan(client, db, symbols="XY"):
    tables = {r["symbol"]:r["table"] for r in db.data_inventory() if r["timeframe"] == "5 minutos"}
    body = dict(robots=["python:ema_atr"], series=[tables[s] for s in symbols])
    response = client.post(URL+"-review", json=body)
    assert response.status_code == 200, response.text
    return dict(body, review_id=response.json()["review_id"])


def _wait(client, response, url=URL):
    assert response.status_code == 202, response.text
    path = url+"/"+response.json()["job_id"]+"?limit=50"
    deadline = time.monotonic()+60
    while time.monotonic() < deadline:
        job = client.get(path).json()
        if job["state"] not in ("na_fila", "executando"):
            return job
        time.sleep(.05)
    raise AssertionError(job.get("stage"))


def recover_battery(client, ctx):
    ctx.config["ROBOTS"] = {"batch_max_jobs":"1"}
    body = _plan(client, ctx.db)
    first = _wait(client, client.post(URL, json=body))
    assert first["state"] == "interrompido" and first["current"] == 1, first.get("error")
    result = first["result"]
    assert result["remaining"] == 1 and result["summary"] == dict(total=2, tested=1, skipped=0, failed=0)
    assert result["resources"]["timing"]["calculated_bars"] == 800
    old = client.get(URL+"/"+first["job_id"]).json()["result"]
    assert old["summary"] == {"total":2, "ok":1, "failed":0, "canceled":1}
    assert client.get(BATCH).json()["latest"] is None
    base = Batteries().latest(ctx.db, limit=1)
    assert base["result"]["summary"] == result["summary"]
    assert base["result"]["retry"] == result["retry"]
    assert BacktestBatches().latest(ctx.db) is None
    token = result["retry"]
    assert token["preserve"] == 1 and token["review"] == body["review_id"]
    retry = dict(revision=token["revision"], confirm=True)
    suffix = "/"+base["batch_id"]+"/resume"
    assert client.post(BATCH+suffix, json=retry).status_code == 409
    assert client.post(URL+suffix, json=dict(retry, confirm=1)).status_code == 400
    assert client.post(URL+suffix, json=dict(retry, revision="0"*64)).status_code == 409
    assert client.post(URL+suffix, json=dict(retry, robots=body["robots"])).status_code == 400
    assert ctx.db.save_ohlcv_data("Y", "5 minutos", _bars(890, drift=3.))
    ctx.config["ROBOTS"]["batch_max_jobs"] = "2"
    final = _wait(client, client.post(URL+suffix, json=retry))
    assert final["batch_id"] == first["batch_id"]
    assert final["state"] == "concluido", final.get("error")
    assert final["result"]["summary"] == {"total":2, "tested":1, "skipped":1, "failed":0}
    assert final["result"]["remaining"] == 0 and not final["result"]["retry"]
    assert final["result"]["resources"]["timing"]["calculated_bars"] == 600
    assert client.post(URL+suffix, json=retry).status_code == 409
    assert not client.get(URL+"?limit=0").is_success
    rows = store.load_runs(ctx.db)
    assert {r["symbol"]:r["bars"] for r in rows} == {"X":800,"Y":600}
    ids = set()
    for offset in (0, 1):
        saved = Batteries().latest(ctx.db, limit=1, offset=offset)["result"]
        live = client.get(URL, params=dict(limit=1, offset=offset)).json()["latest"]["result"]
        assert saved["summary"] == live["summary"] == final["result"]["summary"]
        for view in (saved, live):
            assert view["result_count"] == 2 and view["offset"] == offset
            row, = view["batch"]
            assert not set(row["run"]) & {"trades", "equity", "params"}
            assert row["skipped"] is (row["symbol"] == "X")
        assert saved["batch"][0]["run"] == live["batch"][0]["run"]
        ids.add(row["run"]["run_id"])
    assert ids == {r["run_id"] for r in rows}
    assert result["batch"][0]["run"]["run_id"] in ids


def test_data_retry_keeps_hashes_without_rescanning_or_duplicating(env):
    recover_battery(*env())


@pytest.mark.parametrize("via_data", [True, False])
def test_resume_one_line_out_of_order_and_prevent_parallel_queues(env, monkeypatch, via_data):
    client, ctx = env()
    registry = ctx.backtest_monitor
    waiting, second = Event(), Event()
    started = backtest_progress._Watch.prepared
    choose = backtest_progress._Watch.next_ready
    calculate = backtest.run_python
    calls = []

    def pause(self, guard):
        started(self, guard)
        registry.control(registry.snapshot()["revision"], "pause", None)

    def choosing(self, keys):
        waiting.set()
        return choose(self, keys)

    def execute(db, config, robot, symbol, *args, **kwargs):
        calls.append(symbol)
        if symbol == "Y":
            second.set()
        return calculate(db, config, robot, symbol, *args, **kwargs)

    monkeypatch.setattr(backtest_progress._Watch, "prepared", pause)
    monkeypatch.setattr(backtest_progress._Watch, "next_ready", choosing)
    monkeypatch.setattr(backtest, "run_python", execute)
    # A revisão inclui o código Python carregado. Instalar a sonda antes de assinar.
    data = _plan(client, ctx.db)
    batch = _review(client, dict(BODY, symbols=["X", "Y"]))
    response = client.post(URL, json=data) if via_data else _submit(client, batch)
    assert response.status_code == 202, response.text
    try:
        assert waiting.wait(20)
        snap = registry.snapshot()
        assert snap["paused"] == 2 and not calls
        refused = _submit(client, batch) if via_data else client.post(URL, json=data)
        assert refused.status_code == 409, refused.text
        registry.control(snap["revision"], "resume", snap["rows"][1]["id"])
        assert second.wait(15)
        assert calls == ["Y"]
        snap = registry.snapshot()
        registry.control(snap["revision"], "stop", snap["rows"][0]["id"])
    finally:
        current = registry.snapshot()
        if current["paused"]:
            registry.control(current["revision"], "resume", None)
    job = _wait(client, response, URL if via_data else BATCH)
    assert job["state"] == "interrompido" and calls == ["Y"]
    assert job["result"]["summary"] == dict(total=2, tested=1, skipped=0, failed=0)
    assert job["result"]["retry"]["pending"] == 1
    assert registry.snapshot()["interrupted"] == 1 and registry.snapshot()["failed"] == 0
    assert not client.get(BATCH if via_data else URL).json()["latest"]


def test_canceled_battery_resumes_and_keeps_book(env, monkeypatch):
    client, ctx = env()
    active, proceed = Event(), Event()
    original = backtest.run_python

    def calculate(db, config, robot, symbol, *args, **kwargs):
        if symbol == "Y":
            active.set()
            assert proceed.wait(20)
        return original(db, config, robot, symbol, *args, **kwargs)

    monkeypatch.setattr(backtest, "run_python", calculate)
    response = client.post(URL, json=_plan(client, ctx.db, "XYZ"))
    try:
        assert active.wait(20)
        assert client.delete(URL+"/"+response.json()["job_id"]).status_code == 200
    finally:
        proceed.set()
    state = _wait(client,response)
    for row in (state, Batteries().latest(ctx.db)):
        assert row["state"] == "cancelado" and row["current"] == 1
        assert row["result"]["summary"] == dict(total=3, tested=1, skipped=0, failed=0)
        assert row["result"]["remaining"] == 2
    url = URL+"/"+state["batch_id"]+"/resume"
    payload = dict(confirm=True, revision=state["result"]["retry"]["revision"])
    done = _wait(client,client.post(url,json=payload))
    assert done["result"]["summary"] == dict(total=3, tested=2, skipped=1, failed=0)
    assert len(store.load_runs(ctx.db)) == 3


def test_technical_failure_keeps_reason_and_rejects_missing_receipt(env, monkeypatch):
    client, ctx = env()
    run = backtest.run_python

    def fail(db, config, robot, symbol, *args, **kwargs):
        if symbol == "X":
            raise ValueError("falha técnica controlada")
        return run(db, config, robot, symbol, *args, **kwargs)

    monkeypatch.setattr(backtest, "run_python", fail)
    item = _wait(client, client.post(URL, json=_plan(client, ctx.db)))
    result = item["result"]
    assert item["state"] == "parcial" and result["remaining"] == 0
    assert result["summary"]["failed"] == 1 and result["retry"]["failed"] == 1
    assert "falha técnica controlada" in result["batch"][0]["error"]
    before = budget.checkpoint(ctx.db, item["batch_id"])
    with ctx.db.engine.begin() as conn:
        conn.execute(text("DELETE FROM _robot_runs"))
    retry = dict(confirm=True, revision=result["retry"]["revision"])
    again = _wait(client, client.post(URL+"/"+item["batch_id"]+"/resume", json=retry))
    assert again["state"] == "erro"
    assert not store.load_runs(ctx.db)
    original = budget.checkpoint(ctx.db, item["batch_id"])
    assert original["status"] == "failed"
    assert original["jobs"] == before["jobs"]


def test_thread_refusal_releases_the_slot_in_both_directions(env, monkeypatch):
    from threading import Thread
    client, ctx = env()
    data = _plan(client, ctx.db)
    plan = _review(client, BODY)
    start = Thread.start

    def refuse(self):
        if self.name.startswith("mt5p-lote-") or self.name == "mt5x-backtests":
            raise RuntimeError("recursos indisponíveis")
        start(self)

    with monkeypatch.context() as stub:
        stub.setattr(Thread, "start", refuse)
        assert client.post(URL, json=data).status_code == 503
        assert _submit(client, plan).status_code == 503
    assert not client.get(URL).json()["latest"] and not client.get(BATCH).json()["latest"]
    assert _wait(client, client.post(URL, json=data))["state"] == "concluido"

@pytest.mark.parametrize("url", [URL, BATCH])
@pytest.mark.parametrize("retry", [False, True])
def test_cancel_before_claim_preserves_the_previous_book(env, monkeypatch, url, retry):
    client, ctx = env()
    ctx.config["ROBOTS"] = {"batch_max_jobs": "1"}
    body = _plan(client, ctx.db) if url == URL else _review(client, dict(BODY, symbols=["X", "Y"]))

    def start():
        return client.post(URL, json=body) if url == URL else _submit(client, body)

    if retry:
        initial = _wait(client, start(), url)
        checkpoint = budget.checkpoint(ctx.db, initial["batch_id"])
        offer = initial["result"]["retry"]
        assert offer["preserve"] == offer["pending"] == 1
    entered, go = Event(), Event()
    original = budget.Budget.prepare

    def hold(self, *args, **kwargs):
        entered.set()
        assert go.wait(20)
        return original(self, *args, **kwargs)

    monkeypatch.setattr(budget.Budget, "prepare", hold)
    response = (client.post(url+"/"+initial["batch_id"]+"/resume", json=dict(confirm=True, revision=offer["revision"]))
                if retry else start())
    try:
        assert response.status_code == 202, response.text
        assert entered.wait(20)
        assert client.delete(url+"/"+response.json()["job_id"]).status_code == 200
    finally:
        go.set()
    job = _wait(client, response, url)
    result = job["result"]
    assert job["state"] == "cancelado" and job["current"] == int(retry)
    assert result["resources"]["canceled_before_start"] and "durante o preparo" in result["reason"]
    assert result["remaining"] == 2-int(retry) and result["summary"]["failed"] == 0
    assert len(store.load_runs(ctx.db)) == int(retry)
    if retry:
        assert result["retry"] == offer
        assert result["summary"] == initial["result"]["summary"]
        assert result["batch"][0]["run"]["run_id"] == initial["result"]["batch"][0]["run"]["run_id"]
        assert budget.checkpoint(ctx.db, initial["batch_id"]) == checkpoint
    else:
        assert not result["retry"] and not budget.checkpoint(ctx.db, job["batch_id"])
