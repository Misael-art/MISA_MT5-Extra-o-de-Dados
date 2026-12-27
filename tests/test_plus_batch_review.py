"""Planejamento de backtest. Preços artificiais, sem acesso à instância do proprietário."""
import time

import pytest
from sqlalchemy import inspect, text

from mt5_extracao.strategies import BACKTEST_REGISTRY
from mt5_extracao.analytics import datasets
from mt5_extracao.robots import eligibility, budget
from mt5_extracao import timeframes
from tests.test_mt5_plus_studies import env, _bars

BATCH = "/api/backtests/batches"
REVIEW = "/api/backtests/review"
BODY = dict(robots=["python:ema_atr"], symbols=["X"], timeframes=["M5"])


def wait(client, job):
    deadline = time.monotonic()+90
    while job["state"] in ("na_fila", "executando"):
        assert time.monotonic() < deadline
        time.sleep(.05)
        job = client.get(BATCH+"/"+job["job_id"]).json()
    return job


def _review(client, body):
    result = client.post(REVIEW, json=body)
    assert result.status_code == 200, result.text
    return result.json()


def _submit(client, review):
    return client.post(BATCH, json={**review["request"], "matrix": review["matrix"], "review_id": review["review_id"]})


def test_72_no_contract_zero_financial_jobs_and_168_exclusive_reasons(env):
    client, ctx = env()
    db = ctx.db
    for symbol, label, size, freq in (("A", "1 minuto", 1250, "min"), ("B", "5 minutos", 800, "5min"),
                                      ("A", "15 minutos", 800, "15min"), ("B", "1 hora", 241, "h")):
        assert db.save_ohlcv_data(symbol, label, _bars(size, freq))
    tables = set(inspect(db.engine).get_table_names())
    body = dict(robots=["python:"+key for key in BACKTEST_REGISTRY], symbols=["A", "B"],
                timeframes=["M1", "M3", "M5"])
    plan = _review(client, body)
    assert plan["counts"] == dict(target=2, missing=46, volume=2, contract_required=8, contract=14)
    assert plan["eligible"] == 0 and plan["excluded"] == 72
    assert _submit(client, plan).status_code == 422
    all_targets = ["M1", "M5", "M15", "H1", "M30", "M10", "M3"]
    expanded = _review(client, {**body, "timeframes": all_targets})
    assert expanded["counts"] == dict(target=2, missing=116, sample=10, volume=3, contract_required=15,
                                      resolution=1, contract=21)
    assert sum(expanded["counts"].values()) == 168 and not expanded["eligible"]
    missing = [r for r in expanded["details"] if r["missing"]]
    assert len(missing) == 117
    assert all(not r["derive_from"] for r in missing if r["symbol"] == "B" and r["source"] == "M1")
    assert all(r["derive_from"] == "M1" for r in missing if r["symbol"] == "A" and r["source"] == "M5")
    assert set(inspect(db.engine).get_table_names()) == tables


def test_freeze_same_rows_with_changed_price_or_spec_is_rejected(env):
    client, ctx = env()
    plan = _review(client, BODY)
    assert plan["eligible"] == 1 and plan["details"][0]["exploratory"]
    strict = _review(client, dict(BODY, strict=True))
    assert strict["eligible"] == 0 and strict["counts"] == {"evidence": 1}
    table = plan["matrix"][0]["coverage"]["key"]
    with ctx.db.engine.begin() as conn:
        conn.execute(text(f'UPDATE "{table}" SET high=high+.1'))
    assert _submit(client, plan).status_code == 409
    second = _review(client, BODY)
    assert plan["matrix"] == second["matrix"] and plan["review_id"] != second["review_id"]
    ctx.db.save_symbol_spec("X", dict(ctx.db.get_symbol_spec("X"), tick_value=2.))
    assert _submit(client, second).status_code == 409
    assert not inspect(ctx.db.engine).has_table("_robot_batch_jobs")


def test_review_frozen_fingerprint_and_compact_queue(env):
    client, ctx = env()
    review = _review(client, dict(BODY, symbols=["X", "Y"], timeframes=["M5", "M15"]))
    assert review["counts"] == {"eligible": 2, "missing": 1, "sample": 1}
    answer = _submit(client, review)
    assert answer.status_code == 202, answer.text
    job = wait(client, answer.json())
    assert job["state"] == "concluido", job
    assert job["total"] == job["current"] == 2 and job["requested"] == 4
    assert job["result"]["exploratory"] == 2 and job["excluded"] == 2
    saved = budget.checkpoint(ctx.db, job["batch_id"])
    assert len(saved["jobs"]) == 2 and saved["status"] == "completed"
    for result in job["result"]["batch"]:
        assert not set(result["run"]) & {"account_balance", "floating_equity", "performance_equity", "trades"}
        assert result["run"]["metrics"]["financial_evidence"]["state"] == "exploratory"
    first = saved["plan"]["jobs"][0]
    snap = datasets.load(ctx.db, first["data_manifest_id"])
    assert first["directive"]["fingerprint"] == eligibility.snapshot_content(snap)


def test_common_window_and_explicit_volume(env):
    client, ctx = env()
    plan = _review(client, dict(BODY, symbols=["X", "Y"], period_mode="common"))
    assert plan["eligible"] == 2 and plan["trade_from"] and plan["finish"]
    assert {r["window"]["rows"] for r in plan["details"]} == {599}
    plan = _review(client, dict(BODY, robots=["python:vwap_bands"], vwap="both"))
    assert plan["counts"] == {"volume": 1, "eligible": 1}
    assert sorted(r["volume"] for r in plan["details"]) == ["real", "ticks"]
    outcome = _submit(client, plan)
    assert outcome.status_code == 202, outcome.text
    job = wait(client, outcome.json())
    assert job["state"] == "concluido" and job["total"] == 1
    run = job["result"]["batch"][0]["run"]
    assert run["params"]["volume_source"] == 1


def test_change_between_submit_and_capture_does_not_run(env, monkeypatch):
    client, ctx = env()
    old = datasets.capture
    plan = _review(client, BODY)

    def capture(*args, **kwargs):
        ctx.db.save_symbol_spec("X", {**ctx.db.get_symbol_spec("X"), "spread": 10})
        return old(*args, **kwargs)
    monkeypatch.setattr(datasets, "capture", capture)
    response = _submit(client, plan)
    job = wait(client, response.json())
    assert job["state"] == "erro" and "revisão" in job["error"]["message"]
    assert not inspect(ctx.db.engine).has_table("_robot_runs")


def test_technical_failure_stays_partial_after_restart(env, monkeypatch):
    from mt5_extracao.robots import backtest
    client, ctx = env()
    calculate = backtest.run_python

    def fail_one(db, config, robot, symbol, *args, **kwargs):
        if symbol == "Y":
            raise RuntimeError("Falha técnica de teste")
        return calculate(db, config, robot, symbol, *args, **kwargs)

    monkeypatch.setattr(backtest, "run_python", fail_one)
    plan = _review(client, dict(BODY, symbols=["X", "Y"], timeframes=["M5", "M15"]))
    job = wait(client, _submit(client, plan).json())
    again, _ = env()
    archived = again.get(BATCH).json()["latest"]
    assert archived["archived"] and archived["batch_id"] == job["batch_id"]
    for j in (job, archived):
        assert j["state"] == "parcial" and j["current"] == j["total"] == 2
        assert j["excluded"] == 2 and j["requested"] == 4
        assert j["result"]["summary"] == dict(total=2, failed=1, tested=1, skipped=0)
        assert "Falha técnica de teste" in next(r["error"] for r in j["result"]["batch"] if r["symbol"] == "Y")


def test_period_applies_to_chart_study_and_batch(env):
    from mt5_extracao.api import studies
    client, ctx = env()
    period = dict(date_from="2025-01-07", date_to="2025-01-07")
    common = dict(symbol="X", timeframe="M5", **period)
    chart = client.get("/api/chart/bars", params=dict(common, source="base"))
    assert chart.status_code == 200, chart.text
    assert len(chart.json()["bars"]) == 288
    assert client.get("/api/chart/bars", params=common).status_code == 400
    request = studies.validate_request(dict(common, features=["momentum.rsi_14"], bars=500))
    window = studies.plan_window(ctx.db, request)
    assert window["start"] == "2025-01-07T00:00:00" and window["end"] == "2025-01-07T23:55:00"
    plan = _review(client, dict(BODY, period_mode="custom", **period))
    assert plan["details"][0]["window"]["rows"] == 288


def test_derived_series_excludes_partial_hours_and_preserves_native(env):
    from mt5_extracao.resample import resample_symbol, origins
    client, ctx = env()
    db = ctx.db
    m5, m15, h1 = (timeframes.parse(tf) for tf in ("M5", "M15", "H1"))
    with pytest.raises(ValueError, match="preservada"):
        resample_symbol(db, "X", m5, [h1, m15], complete_only=True)
    assert not db.find_table_for_symbol("X", h1.label)
    assert len(db.load_ohlcv("X", m15.label)) == 12
    result = resample_symbol(db, "X", m5, [h1], complete_only=True)
    assert result[0]["bars"] == 66 and origins(db)[("X", "H1")] == "M5"
    assert len(db.load_ohlcv("X", h1.label)) == 66
