"""Medição e retomada de uma grade local. Sem terminal ou rede."""
import json
from types import SimpleNamespace

import pandas as pd
import pytest
from sqlalchemy import text

from mt5_extracao.analytics import datasets
from mt5_extracao.api.backtests_view import BacktestBatches
from mt5_extracao.robots import backtest, budget, catalog, store
from mt5_extracao.robots.timings import Timings, phase
from mt5_extracao.timeframes import Timeframe
from mt5_extracao.trade_analytics import ledger
from mt5_extracao.trade_analytics.trajectories import store as observations
from tests.test_batch_budget import local, sample
from tests.test_mt5_plus_studies import env
from tests.test_plus_batch_review import _review, _submit, wait, BODY


def test_per_attempt_nested_time(monkeypatch):
    from mt5_extracao.robots import timings
    sequence = iter([0, 2, 3, 7, 12, 15])
    monkeypatch.setattr(timings, "perf_counter_ns", lambda: next(sequence)*10**9)
    clock = Timings()
    with phase("one"):
        with phase("part"):
            pass
    clock.bars = 30
    data = clock.finish()
    assert data["seconds"] == 15 and data["bars_per_second"] == 2
    assert [data["phases"][k]["seconds"] for k in ("one", "part", "coordination")] == [6, 4, 5]
    with phase("outside"):
        pass


def test_preserves_all_timestamp_precisions_and_sparse_cashflows():
    s = pd.Series([100., 101.125, -0.], pd.date_range("2025-01-01 23:59:59.001", periods=3, freq="ns"))
    cash = pd.Series([0., -1.5, 0.], pd.date_range("2025-02-05", periods=3, tz="UTC"))
    value = SimpleNamespace(account_balance=s, floating_equity=s/3, performance_equity=cash, account_cashflows=cash)
    expected = {k:[[str(t),float(v)] for t,v in series.items() if k != "account_cashflows" or v != 0]
                for k, series in vars(value).items()}
    assert json.dumps(backtest._curves(value)) == json.dumps(expected)


def test_reader_rechecks_storage_and_does_not_share_mutable_views(local, monkeypatch):
    db, _ = local
    snap = datasets.capture(db, "QA", "H1")
    key = snap.manifest_id
    reader = datasets.BatchReader(db)
    reader.remember(snap)
    other = datasets.BatchReader(db, limit=1)
    other.remember(snap)
    assert not other._items
    monkeypatch.setattr(datasets, "_validated", lambda *a: pytest.fail("Bloco já decodificado"))
    first = reader.load(db, key)
    price = float(first.bars.close.iloc[0])
    modified = first.bars
    modified.iloc[0,modified.columns.get_loc("close")] = 1000
    assert float(reader.load(db, key).bars.close.iloc[0]) == price != 1000
    with pytest.raises(ValueError, match="outra base"):
        reader.load(None, key)
    with db.engine.begin() as conn:
        conn.execute(text("UPDATE _dataset_blocks SET payload_json='{}' WHERE block_id=:d"),
                     {"d":first.manifest["frames"]["bars"][0]})
    with pytest.raises(ValueError, match="integridade"):
        reader.load(db, key)


def atomic_case(db, monkeypatch):
    robot = next(r for r in catalog.python_robots() if r.key == "python:ema_atr")

    def run(guard):
        return backtest.run_batch(db, None, [robot], ["QA"], [Timeframe.H1], batch_id=guard.batch_id,
                                  budget=guard, compact=True)[0]

    first = budget.Budget(db, sample=sample)

    def interrupted(*args, **kwargs):
        raise budget.Interrupted("interrupção durante a publicação do livro")

    with monkeypatch.context() as patch:
        patch.setattr(observations, "save", interrupted)
        result = run(first)
        assert result["status"] == "interrupted"
        assert not store.load_runs(db)
        assert not ledger.runs(db)
        with db.engine.connect() as conn:
            assert conn.execute(text("SELECT count(*) FROM _dataset_references")).scalar_one() == 0
    saved = budget.checkpoint(db, first.batch_id)
    assert saved["status"] == saved["jobs"][0]["status"] == "interrupted"
    assert "interrupção durante a publicação" in saved["reason"]
    key = saved["jobs"][0]["run_id"]
    second = run(budget.Budget(db, sample=sample, batch_id=first.batch_id))
    assert second["run"] and second["run"]["run_id"] == key and not second["skipped"]
    assert len(store.load_runs(db)) == 1
    assert observations.load(db, key)["run_id"] == key
    with monkeypatch.context() as patch:
        patch.setattr(store, "load_runs", lambda *a, **k: pytest.fail("Leitura indevida de curvas"))
        third = run(budget.Budget(db, sample=sample, batch_id=first.batch_id))
        assert third["skipped"] and third["reuse_basis"] == "checkpoint"
        assert third["run"]["run_id"] == key
    assert len(store.load_runs(db)) == 1
    with db.engine.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM "+observations.TABLE)).scalar_one() == 1
        assert conn.execute(text("SELECT count(*) FROM _dataset_references")).scalar_one() == 1


def test_atomic_interruption_and_resume(local, monkeypatch):
    atomic_case(local[0], monkeypatch)


def test_api_metrics_and_identity_reuse_without_curves(env, monkeypatch):
    client, ctx = env()
    body = dict(BODY, robots=["python:ema_atr", "python:bb_rsi"])
    one = wait(client, _submit(client,_review(client,body)).json())
    assert one["state"] == "concluido" and one["total"] == 2
    data = one["result"]["resources"]["timing"]
    assert data["calculated_bars"] == 1600
    assert data["phases"]["capture"]["calls"] == 1
    assert data["phases"]["ledger"]["calls"] == data["phases"]["calculate"]["calls"] == 2
    assert sum(x["seconds"] for x in data["phases"].values()) == pytest.approx(data["seconds"])
    assert data == BacktestBatches().latest(ctx.db)["result"]["resources"]["timing"]
    monkeypatch.setattr(store, "load_runs", lambda *a, **k: pytest.fail("Leitura de curvas"))
    url = "/api/backtests/batches"
    page = client.get(url+"/"+one["job_id"]+"?offset=1&limit=1").json()
    assert page == client.get(url+"?offset=1&limit=1").json()["latest"]
    final = page["result"]
    assert "request" not in page and "execution_identity" not in json.dumps(page)
    assert final["offset"] == 1 and final["result_count"] == 2 and final["summary"] == one["result"]["summary"]
    assert len(final["batch"]) == 1 and final["batch"][0]["run"]["run_id"] == one["result"]["batch"][1]["run"]["run_id"]
    assert client.get(url+"?limit=999").status_code in (400, 422)
    assert client.get(url+"?offset=88&limit=1").json()["latest"]["result"]["offset"] == 0
    reopened = BacktestBatches().latest(ctx.db, offset=1, limit=1)
    assert reopened["archived"] and reopened["result"]["batch"][0]["run"] == final["batch"][0]["run"]
    assert reopened["result"]["summary"] == final["summary"]
    two = wait(client, _submit(client,_review(client,dict(body,resume=True))).json())
    assert two["state"] == "concluido" and two["result"]["summary"]["skipped"] == 2
    assert two["result"]["resources"]["timing"]["calculated_bars"] == 0
    assert [i["run"]["run_id"] for i in two["result"]["batch"]] == [i["run"]["run_id"] for i in one["result"]["batch"]]
    assert "account_balance" not in json.dumps(two)
    for row in two["result"]["batch"]:
        assert row["run"]["metrics"]["execution_identity"]["cache_eligible"]


def test_paged_monitor_controls_target_and_totals(env):
    client, ctx = env()
    keys = [("a", "S"+str(i), "M1") for i in range(101)]
    watch = ctx.backtest_monitor.add("Grade", keys)
    url = "/api/backtests/monitor"
    try:
        watch.finish(keys[0], {"metrics": {"trades":0}})
        with watch.track(keys[-1]):
            full = client.get(url).json()
            assert len(full["rows"]) == full["total"] == 101
            tail = client.get(url+"?offset=100&limit=50").json()
            assert tail["running_index"] == 100 and tail["rows"] == full["rows"][-1:]
            assert tail["completed"] == 1 and tail["total"] == 101 and tail["pending"] == 99
            assert client.get(url+"?offset=999&limit=10").json()["offset"] == 0
            assert client.get(url+"?limit=101").status_code in (400,422)
            page = client.get(url+"?offset=50&limit=50").json()
            cmd = dict(action="pause", revision=tail["revision"], target=page["rows"][0]["id"])
            paused = client.post(url+"?offset=50&limit=50",json=cmd).json()
            assert paused["paused"] == 1 and paused["rows"][0]["paused"]
            assert len(paused["rows"]) == 50 and not client.get(url+"?details=false").json()["rows"]
    finally:
        watch.end()


@pytest.mark.parametrize("side", ["before", "after"])
def test_fresh_process_recovers_one_book_across_commit(local, side):
    """O escritor encerra só o processo filho. Não há tratamento de erro ou finally na saída."""
    import subprocess
    import sys
    from pathlib import Path
    from uuid import uuid4
    from tests.market_data import sine

    db, robot = local
    db.save_ohlcv_data("CRASH", "1 hora", sine(600, period=38, spread=1, freq="h"))
    batch_id = uuid4().hex
    child = """
import os
import sys
from mt5_extracao.database_manager import DatabaseManager
from mt5_extracao.robots import backtest, budget, catalog, store
from mt5_extracao.timeframes import Timeframe
from tests.test_batch_budget import sample

path, batch_id, side = sys.argv[1:]
db = DatabaseManager(db_path=path)
robot = next(r for r in catalog.python_robots() if r.key == "python:ema_atr")
guard = budget.Budget(db, batch_id=batch_id, sample=sample)
original_mark = budget.JobBudget.result
original_writer = store._save_run

def mark(self, state, reason="", conn=None):
    original_mark(self, state, reason, conn)
    if side == "before" and state == "completed" and conn is not None and conn.in_transaction():
        os._exit(81)

def write(*args, **kwargs):
    original_writer(*args, **kwargs)
    if side == "after":
        os._exit(82)

budget.JobBudget.result = mark
store._save_run = write
backtest.run_batch(db, None, [robot], ["CRASH"], [Timeframe.H1], batch_id=batch_id, budget=guard, compact=True)
raise AssertionError("O ponto de interrupção não foi alcançado")
"""
    db.engine.dispose()
    writer = subprocess.run([sys.executable, "-c", child, str(db.db_path), batch_id, side],
                            cwd=Path(__file__).resolve().parents[1], timeout=60)
    committed = side == "after"
    assert writer.returncode == (82 if committed else 81)
    prior = budget.checkpoint(db, batch_id)
    assert prior["status"] == "running"
    assert prior["jobs"][0]["status"] == ("completed" if committed else "running")
    key = prior["jobs"][0]["run_id"]
    assert len(store.load_runs(db)) == len(ledger.runs(db)) == int(committed)
    guard = budget.Budget(db, batch_id=batch_id, sample=sample)
    item, = backtest.run_batch(db, None, [robot], ["CRASH"], [Timeframe.H1], batch_id=batch_id,
                               budget=guard, compact=True)
    assert item["skipped"] == committed
    assert item["run"]["run_id"] == key and observations.load(db, key)["run_id"] == key
    assert budget.checkpoint(db, batch_id)["status"] == "completed"
    assert len(store.load_runs(db)) == len(ledger.runs(db)) == 1
    book, = ledger.runs(db)
    assert book["trades"] > 0 and book["trades"] == item["run"]["metrics"]["trades"]
    with db.engine.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM _dataset_references")).scalar_one() == 1


def test_exact_index_reads_only_one_summary_and_rejects_changed_operations(local, monkeypatch):
    from sqlalchemy import inspect
    db, robot = local
    case = budget.Budget(db, sample=sample)

    def run(guard):
        item, = backtest.run_batch(db, None, [robot], ["QA"], [Timeframe.H1], batch_id=guard.batch_id,
                                   budget=guard, compact=True)
        return item

    row = run(case)["run"]
    assert "_robot_runs_execution" in {index["name"] for index in inspect(db.engine).get_indexes("_robot_runs")}
    with db.engine.begin() as conn:
        # Legados da mesma tripla não têm a prova nem devem ser decodificados.
        conn.execute(text("INSERT INTO _robot_runs (run_id,robot_key,source,symbol,timeframe,metrics_json,created_at) "
                          "SELECT :id, robot_key,source,symbol,timeframe,metrics_json,created_at FROM _robot_runs "
                          "WHERE run_id=:prior"), [{"id":f"other-{n}", "prior":row["run_id"]} for n in range(120)])
    loaded, original = [], store._read_metrics

    def count(data, trades):
        loaded.append(data["run_id"])
        return original(data, trades)

    def reuse():
        return backtest.already_tested(db, robot, "QA", "H1", None, "", batch_reader=datasets.BatchReader(db),
                                       data_manifest_id=row["data_manifest_id"])

    monkeypatch.setattr(store, "_read_metrics", count)
    assert reuse()["run_id"] == row["run_id"]
    assert loaded == [row["run_id"]]
    with db.engine.begin() as conn:
        conn.execute(text("UPDATE _robot_runs SET trades_json=:trades WHERE run_id=:key"),
                     {"trades": '[["2025-12-12 10:00:00",123.0,0.01]]', "key":row["run_id"]})
    assert reuse() is None
    rejected = run(budget.Budget(db, sample=sample, batch_id=case.batch_id))
    assert not rejected["skipped"] and not rejected["run"] and "alterado" in rejected["error"]
    assert budget.checkpoint(db, case.batch_id)["status"] == "failed"


def test_terminal_state_only_published_after_monitor_and_duration(env, monkeypatch):
    import threading
    from mt5_extracao.backtest_progress import _Watch
    client, _ = env()
    release, closing = threading.Event(), threading.Event()
    original = _Watch.end

    def barrier(self):
        closing.set()
        assert release.wait(30)
        original(self)

    monkeypatch.setattr(_Watch, "end", barrier)
    job = _submit(client, _review(client, BODY)).json()
    try:
        assert closing.wait(30)
        snapshot = client.get("/api/backtests/batches/" + job["job_id"]).json()
        assert snapshot["state"] == "executando" and "result" not in snapshot
        assert client.get("/api/backtests/monitor").json()["active"]
    finally:
        release.set()
    done = wait(client, job)
    assert done["state"] == done["stage"] == "concluido"
    assert done["elapsed_s"] >= done["result"]["resources"]["timing"]["seconds"] - .001
    assert not client.get("/api/backtests/monitor").json()["active"]
