"""Ensaios congelados, sessões dependentes e projeção histórica na matriz do Plus."""
from dataclasses import replace

import numpy as np
import pytest
from sqlalchemy import text

from mt5_extracao import timeframes
from mt5_extracao.experiments import frozen, run_validation
from mt5_extracao.robots import matrix, store
from mt5_extracao.strategies import research, session_statistics as stats, validation, verdicts
from tests.test_mt5_plus_studies import _bars, env
from tests.test_plus_batch_review import BODY, _review, _submit, wait


def samples(client, ctx, **changes):
    plan = _review(client, dict(BODY, **changes))
    result = wait(client, _submit(client, plan).json())
    assert result["state"] == "concluido", result.get("lines")
    return store.load_runs(ctx.db)


def test_reproduction_is_content_addressed_and_never_promotes_history(env):
    client, ctx = env()
    rows = samples(client, ctx, methods=["fixed_r", "session_v1"])
    assert len(rows) == 3
    db = ctx.db
    for row in rows:
        t = frozen.load(db, row["run_id"])
        assert t.subject == frozen.subject(row)
        assert frozen.subject(store.load_run_summaries(db, run_id=row["run_id"])[0]) == t.subject
        assert (t.reproduce(db).metrics["net_profit"] == row["metrics"]["net_profit"])
    key = rows[0]["run_id"]
    item = run_validation.diagnose(db, ctx.config, key)
    payload = item["payload"]
    assert item["run_id"] == key and not payload["approved"] and not payload["activation_authorized"]
    assert payload["statistics"]["baseline"]["block"]["family"] == 3
    assert payload["statistics"]["adverse_settings"]["slippage_points"] > 0
    assert run_validation.diagnose(db, ctx.config, key) == item
    assert verdicts.latest(db, run_id=key) == [item]
    assert not verdicts.latest(db, run_id=rows[-1]["run_id"])
    assert len(store.load_runs(db)) == 3
    cell = next(c for c in matrix.build(db, ctx.config)["cells"] if c["run_id"] == key)
    assert cell["verdict_id"] == item["id"] and cell["status"] != matrix.APPROVED
    assert "diagnóstico" in cell["verdict"]
    with db.engine.begin() as conn:
        conn.execute(text("UPDATE _strategy_verdicts SET subject='trocado' WHERE id=:key"), dict(key=item["id"]))
    with pytest.raises(ValueError, match="alterado"):
        verdicts.get(db, item["id"])


def test_ledger_and_recorded_curve_are_verified_by_reexecution(env):
    client, ctx = env()
    db = ctx.db
    row = samples(client, ctx)[0]
    trial = frozen.load(db, row["run_id"])
    assert trial.reproduce(db).trades
    trial.record["account_balance"][-1][1] += 100
    with pytest.raises(ValueError, match="Curva"):
        trial.reproduce(db)
    with db.engine.begin() as conn:
        conn.execute(text("UPDATE _trade_ledger SET volume=volume+1 WHERE seq=0"))
    with pytest.raises(ValueError, match="volume"):
        run_validation.diagnose(db, ctx.config, row["run_id"])
    assert not verdicts.latest(db)


def test_super_atr_screen_and_run_share_the_two_clocks(env):
    client, ctx = env()
    db = ctx.db
    tf = timeframes.parse("M5")
    db.save_ohlcv_data("M", timeframes.parse("M1").label, _bars(2000, "1min"))
    db.save_symbol_spec("M", dict(point=.01, digits=2, tick_size=.01, tick_value=1., volume_min=.01,
                        volume_step=.01, volume_max=100., contract_size=100., spread=1., currency_profit="BRL"),
                        source="synthetic_test")
    options = client.get("/api/validation/options?timeframe=M5").json()
    assert "M" in options["symbols"]
    assert len(options["strategies"]) == 12
    assert "M" not in research.symbols_with_data(db, tf)
    rows = samples(client, ctx, symbols=["M"], robots=["python:super_atr_cross"], methods=["exit_only"])
    assert len(rows) == 2
    for row in rows:
        frozen.load(db, row["run_id"]).reproduce(db)
    results, missing = research.run_validation(db, ["M"], tf, ["super_atr_cross"], ctx.config)
    assert not missing and len(results) == 1
    v = results[0]
    assert v.get("evidence"), v
    assert v["evidence"]["source"] == "M1" and v["evidence"]["timeframe"] == "M5"
    assert v["params"]["volume"] == .01 and v["params"]["timeframe_maior"] == "M5"
    assert {it["value"] for it in v["robustness"]["variants"]} == {"exit_only", "persistent"}
    assert not v["activation_authorized"]
    html = client.get("/api/validation/report.html?timeframe=M5")
    assert html.status_code == 200 and "Super ATR" in html.text and "<b>M</b>" in html.text
    a = verdicts.latest(db, symbol="M", tf="M5", kind="screen")
    assert len(a) == 1
    validation.save_validation(db, "M", "M5", dict(v, status="outra avaliação"))
    b = verdicts.latest(db, symbol="M", tf="M5", kind="screen")
    assert len(b) == 2 and a[0] in b
    assert all(it["run_id"] is None for it in b)
    assert all(c["status"] != matrix.APPROVED for c in matrix.build(db, ctx.config)["cells"])


def test_blocks_are_reproducible_adjusted_and_cancelable():
    p = stats.Protocol(draws=500)
    x = np.tile([.03, .01, .01, -.01, .001, 0, -.02, .01, .02, .01], 7)
    proof = stats.bootstrap(x, p)
    assert proof == stats.bootstrap(x, p)
    assert proof["dd_p95"] >= .02 and proof["ci"][0] > 0
    assert proof["p_adjusted"] == proof["p_one_sided"]
    family = stats.bootstrap(x, replace(p, family=500))
    assert family["p_adjusted"] == min(1, 500 * proof["p_one_sided"])
    assert family["p_adjusted"] > p.alpha and family["ci"] == proof["ci"]
    assert stats.bootstrap(x[:20], p)["p_adjusted"] is None
    assert stats.bootstrap([.02, -1] * 25, p)["p_adjusted"] is None
    with pytest.raises(ValueError):
        stats.bootstrap([np.inf], p)
    with pytest.raises(ValueError):
        stats.Protocol(block_length=50)
    with pytest.raises(InterruptedError):
        stats.bootstrap(x, p, check=lambda: (_ for _ in ()).throw(InterruptedError()))

def evaluate(client, action, **params):
    import time
    path = "/api/validation/jobs"
    response = client.post(path, json=dict(action=action, **params))
    assert response.status_code == 202, response.text
    job = response.json()
    deadline = time.monotonic() + 60
    while job["state"] in ("na_fila", "executando") and time.monotonic() < deadline:
        time.sleep(.04)
        job = client.get(path + "/" + job["job_id"]).json()
    return job


def test_register_then_diagnose_and_reopen_in_the_same_book(env):
    client, ctx = env()
    from tests.test_mt5_plus_individual import STRATEGY, REQUEST
    assert client.post("/api/validation/jobs", json={"action": "diagnose"}).status_code == 422
    data = client.post(STRATEGY, json=REQUEST).json()
    assert not store.load_run_summaries(ctx.db)
    ident = data["view"]["individual_id"]
    first = evaluate(client, "register_strategy", individual_id=ident)
    assert first["state"] == "concluido", first
    again = evaluate(client, "register_strategy", individual_id=ident)
    assert first["result"] == again["result"]
    run, = store.load_runs(ctx.db)
    assert data["view"]["execution_receipt"] == run["metrics"]["execution_receipt"]
    assert first["result"]["run_id"] == run["run_id"]
    confirm = evaluate(client, "diagnose", run_id=run["run_id"])
    assert confirm["state"] == "concluido", confirm
    new, _ = env()
    book = new.get("/api/backtests/book/" + run["run_id"]).json()
    assert book["evidence"] == [confirm["result"]]
    assert book["subject"] == confirm["result"]["subject"]


def test_no_publication_if_canonical_individual_receipt_changes(env):
    import json
    client, ctx = env()
    from tests.test_mt5_plus_individual import STRATEGY, REQUEST
    data = client.post(STRATEGY, json=REQUEST).json()
    ident = data["view"]["individual_id"]
    data["view"]["execution_receipt"]["signals"] = "trocado"
    with ctx.db.engine.begin() as conn:
        conn.execute(text("UPDATE _plus_individual_results SET result_json=:v WHERE id=:k"),
                     dict(k=ident, v=json.dumps(data)))
    job = evaluate(client, "register_strategy", individual_id=ident)
    assert job["state"] == "erro" and "não reproduz" in job["error"]["message"], job
    assert not store.load_run_summaries(ctx.db)


def test_session_criteria_require_both_sides_and_count_quiet_days():
    from types import SimpleNamespace
    import pandas as pd

    # Série construída para controlar a aritmética, sem classificar um ativo.
    times = pd.date_range("2025-01-01", periods=60, freq="D")
    values = np.tile([.01, -.001, .004, 0., .005, .003], 10)
    curve = pd.Series(100. * np.cumprod(1.+values), index=times)
    trades = [SimpleNamespace(direction=direction, entry_time=stamp)
              for stamp in times[values != 0] for direction in (1, -1)]
    benchmark = SimpleNamespace(config=SimpleNamespace(initial_equity=100.), trades=trades,
                                metrics=dict(max_floating_drawdown_pct=.001, net_profit=curve.iloc[-1]-100.,
                                             profit_factor=2., trades=len(trades)), floating_equity=curve)
    report = stats.summary(benchmark, stats.Protocol())
    assert report["passed"] and report["sessions"] == 60 and report["active_sessions"] == 50
    assert report["by_side"] == dict(long=50, short=50)
    np.testing.assert_allclose(stats.daily_returns(benchmark), values, atol=1e-14)
    for trade in trades:
        trade.direction = 1
    wrong = stats.summary(benchmark, stats.Protocol())
    assert not wrong["passed"] and not wrong["checks"]["minimum_short"]
    benchmark.metrics["max_floating_drawdown_pct"] = .5
    assert not stats.summary(benchmark, stats.Protocol())["checks"]["drawdown"]
