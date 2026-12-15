"""Observação da fila e dos livros de ensaio, sem lançar estratégias."""
from types import SimpleNamespace

from mt5_extracao.backtest_progress import Registry, current


def sample(pnl, t, size=1):
    return SimpleNamespace(pnl=pnl, exit_time=t, volume=size)


def test_concurrent_rows_totals_estimate_and_partial_failure():
    clock = [10]
    registry = Registry(now=lambda: clock[0])
    keys = [("QA", "EURUSD", tf) for tf in ("M1", "M2", "M3", "M4")]
    a,b,c,d = keys
    w = registry.add("Lote", keys)
    assert registry.snapshot()["running"] == 0 and registry.snapshot()["eta"] is None
    with w.track(a):
        assert current() is not None
        current().begin(1000, 200)
        current().opened(2)
        current().closed(sample(-5, "10:10"))
        current().closed(sample(8, "10:11"))
        clock[0] += 4
        current().advance(50)
        with w.track(b):
            data = registry.snapshot()
            assert data["running"] == 2 and data["total"] == 4
            row = data["rows"][0]
            assert row["percent"] == 25 and row["eta"] == 12
            assert row["pf"] == 1.6 and row["wins"] == 1 and row["volume"] == 2
            assert row["balance"] == 1003 and row["dd"] == .005
            assert row["worst"] == -5 and row["best_time"] == "10:11" and row["hit"] == .5
            assert data["rows"][1]["percent"] is None
        w.finish(b, None)
    assert current() is None
    w.finish(a, {"metrics": {"trades": 2, "net_profit": 3}})
    w.finish(c, {"metrics": {"trades": 0}}, reused=True)
    w.end()
    data = registry.snapshot()
    assert data["completed"] == 2 and data["failed"] == 1 and data["reused"] == 1
    assert data["percent"] == 75 and data["running"] == 0 and not data["active"]
    assert data["rows"][3]["state"] == "interrompido" and data["eta"] is None


def test_monitor_recovered_metrics_no_synthetic_profit_factor_and_multiple_jobs():
    r = Registry()
    key = ("A", "EURUSD", "M1")
    a = r.add("Bateria", [key])
    b = r.add("Lote", [key])
    a.finish(key, {"metrics":{"trades":1,"win_rate":1,"profit_factor_status":"no_losses","net_profit":1}}, reused=True)
    a.end()
    assert next(x for x in r.snapshot()["rows"] if x["state"]=="reutilizado")["pf"] is None
    with b.track(key):
        assert r.snapshot()["running"] == 1
    b.finish(key, None, interrupted=True)
    b.end()
    assert not r.snapshot()["active"]
    r.add("Nova", [key])
    assert r.snapshot()["total"] == 1


def test_runner_uses_checkpoint_and_observes_only_dispatched_workers():
    from mt5_extracao.robots import runner

    jobs = [runner.Job(SimpleNamespace(key="QA", name="QA", kind="python"), "A", tf) for tf in ("M1", "M2")]
    record = {"metrics": {"trades": 1, "net_profit": 7, "initial_equity": 100, "profit_factor_status": "no_losses"},
              "trades": [["12:00", 7, 3]]}
    budget = SimpleNamespace(batch_id="QA", reason="", prepare=lambda jobs: [{"key": tf} for _, _, tf in jobs],
                             recovered=lambda key: record if key == "M1" else None, admit=lambda key: None,
                             finish=lambda failed: None)
    governor = SimpleNamespace(limit=1, max_workers=1, read=lambda: (1, 1))
    registry = Registry()

    def fake(db, config, job):
        assert job.timeframe == "M2"
        assert registry.snapshot()["running"] == 1 and registry.snapshot()["reused"] == 1
        current().begin(100, 100)
        current().advance(99)
        current().opened(3)
        current().closed(sample(7, "12:00", 3))
        return record

    batch = runner.BatchRunner(None, None, jobs, run=fake, governor=governor, budget=budget)
    batch.observe(registry, "Campanha")
    batch.start()
    assert batch.join(5)
    data = registry.snapshot()
    assert not data["active"] and data["completed"] == 2 and data["reused"] == 1
    assert all(r["volume"] == 3 and r["balance"] == 107 and r["wins"] == 1 for r in data["rows"])


def test_batch_stream_uses_each_result_once(monkeypatch):
    from mt5_extracao.robots import backtest, catalog

    registry = Registry()
    keys = [("QA", name, "M1") for name in ("X", "Y")]
    watch = registry.add("Lote", keys)
    budget = SimpleNamespace(prepare=lambda jobs, **kw: [{"key": symbol} for _, symbol, tf in jobs],
                             check=lambda: None, admit=lambda key: None, finish=lambda failed: None,
                             remember=lambda key, run: None,
                             recovered=lambda key: {"metrics": {"trades": 0}} if key == "X" else None)

    def fake(*args, **kwargs):
        current().begin(1000, 200)
        current().advance(200)
        assert registry.snapshot()["rows"][1]["percent"] < 100
        return {"metrics": {"trades": 0}}

    def update(item):
        watch.finish((item["robot"], item["symbol"], item["timeframe"]), item["run"], reused=item["skipped"])

    monkeypatch.setattr(backtest, "run_python", fake)
    result = backtest.run_batch(None, None, [SimpleNamespace(key="QA", kind=catalog.PYTHON)],
                                ["X", "Y"], [SimpleNamespace(name="M1")], progress=update, budget=budget, watch=watch)
    watch.end()
    assert len(result) == 2 and current() is None
    assert registry.snapshot()["reused"] == 1 and registry.snapshot()["completed"] == 2


def test_controls_scoped_pause_resume_stop_and_stale_action():
    import threading
    import pytest
    from mt5_extracao.backtest_progress import Stopped
    registry = Registry()
    a, b = ("A", "EURUSD", "H1"), ("B", "EURUSD", "M5")
    w = registry.add("Lote", [a, b])
    row = registry.snapshot()["rows"][0]["id"]
    rev = registry.snapshot()["revision"]
    registry.control(rev, "pause", row)
    with pytest.raises(ValueError):
        registry.control(rev, "resume", row)
    entered, completed = threading.Event(), threading.Event()

    def work():
        entered.set()
        with w.track(a):
            current().begin(100, 100)
            current().advance(25)
        completed.set()

    worker = threading.Thread(target=work, daemon=True)
    worker.start()
    assert entered.wait(2)
    with w.track(b):
        current().begin(100, 100)
        current().advance(40)
        assert registry.snapshot()["paused"] == 1 and not completed.is_set()
        registry.control(registry.snapshot()["revision"], "resume", row)
        assert completed.wait(3)
        registry.control(registry.snapshot()["revision"], "stop", registry.snapshot()["rows"][1]["id"])
        with pytest.raises(Stopped):
            current().advance(60)
    worker.join(2)
    w.finish(a, {"metrics":{"trades":0}})
    w.finish(b, None)
    w.end()
    data = registry.snapshot()
    assert data["completed"] == 1 and data["interrupted"] == 1 and data["failed"] == 0
    assert data["percent"] < 100 and not data["active"]
    new = registry.add("Lote", [a])
    with pytest.raises(ValueError):
        registry.control(registry.snapshot()["revision"], "stop", row)
    registry.control(registry.snapshot()["revision"], "pause", None)
    assert registry.snapshot()["paused"] == 1
    registry.control(registry.snapshot()["revision"], "resume", None)
    assert registry.snapshot()["paused"] == 0
    new.end()


def test_recovery_after_owner_exit_keeps_pauses_and_checks_claim(tmp_path, monkeypatch):
    import json
    from sqlalchemy import create_engine, text
    from mt5_extracao.api.backtest_resume import Recovery, Resume
    from mt5_extracao.robots import budget, catalog
    from mt5_extracao import process_owner

    db = SimpleNamespace(engine=create_engine("sqlite:///" + str(tmp_path / "owned.db")))
    budget.ensure_schema(db)
    key = ("python:ema_atr", "EURUSD", "H1")
    owner = json.dumps({"pid": 101})
    plan = dict(signature="f"*64, jobs=[{"key": budget.job_key(*key), "kind": catalog.PYTHON}])
    with db.engine.begin() as conn:
        conn.execute(text("INSERT INTO _robot_batch_queue "
                          "(batch_id,plan_json,owner_json,status,reason,elapsed,updated_at) "
                          "VALUES ('id',:plan,:owner,'running','',0,'2026-01-01')"),
                     dict(plan=json.dumps(plan), owner=owner))
    r = Registry()
    watch = r.add("Lote", [key])
    watch.recovery = Resume(db, "batch", {"robots": ["python:ema_atr"]})
    guard = SimpleNamespace(_claimed=True, _owner_json=owner, _plan=plan, batch_id="id")
    watch.prepared(guard)
    r.control(r.snapshot()["revision"], "pause", None)
    ctx, seen = SimpleNamespace(db=db), []
    handlers = {"batch": lambda body, bid, modes: seen.append((body, bid, modes))}
    service = Recovery()
    monkeypatch.setattr(process_owner, "is_alive", lambda identity: True)
    assert service.recover(ctx, handlers)["resumed"] == 0
    monkeypatch.setattr(process_owner, "is_alive", lambda identity: False)
    assert service.recover(ctx, handlers)["resumed"] == 1
    assert seen == [({"robots": ["python:ema_atr"]}, "id", {budget.job_key(*key): "pause"})]
    assert service.recover(ctx, handlers)["resumed"] == 0
    watch.end()
    assert Recovery().recover(ctx, handlers)["resumed"] == 0
    db.engine.dispose()
