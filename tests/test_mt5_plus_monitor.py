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
