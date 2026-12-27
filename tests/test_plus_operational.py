"""O método anunciado na revisão é o que entra no orçamento, no livro e na retomada."""
import time
import pytest

from mt5_extracao import timeframes
from mt5_extracao.composition import BaseAdapter
from mt5_extracao.robots import budget, operational, store
from mt5_extracao.strategies import BACKTEST_REGISTRY, get_strategy
from mt5_extracao.strategies.backtester import BacktestConfig, SymbolSpec
from tests.test_mt5_plus_studies import env, _bars
from tests.test_plus_batch_review import BODY, BATCH, REVIEW, _review, _submit, wait


def test_each_change_is_independent_and_compatible(env):
    client, ctx = env()
    all_robots = ["python:"+key for key in BACKTEST_REGISTRY]
    plan = _review(client, dict(BODY, robots=all_robots, methods="all"))
    methods = client.get("/api/backtests/options").json()["operational"]["methods"]
    assert len(methods) == 13 and len(all_robots) == plan["base_count"] == 12
    assert len(plan["details"]) + len(plan["method_exclusions"]) == 14 * len(all_robots)
    assert sum(row["method_id"] == "reference" for row in plan["details"]) == 12
    assert {row["method_id"] for row in plan["details"]} == {"reference", *(m["id"] for m in methods)}
    for row in plan["details"]:
        assert all(row["method"][k] for k in ("Compra", "Venda", "Execução", "Stop", "Alvo", "Parcial", "Saída", "Lote"))
        if row["method_id"] == "reference":
            assert row["composition"] is None
        elif row["robot"] == "python:super_atr_cross":
            assert row["params"]["confirmation"] in ("persistent", "exit_only")
            assert row["source"] == "M1" and row["target"] == "M5"
        else:
            data = row["composition"]
            assert row["robot"] != "python:pullback"
            assert data["entry"]["mode"] == "market_next_open"
            assert 1 == sum(data[k]["mode"] not in ("strategy_default", "disabled")
                            for k in ("profit_exit", "protection", "conditional_policy", "partial_exit_plan")) + len(data["filters"])
            assert data["strategy"]["params"] == row["params"]
            assert BaseAdapter(data).rules().signal_only_lots is None
    assert any("idêntica" in r["reason"] for r in plan["method_exclusions"])
    assert all(r["method_id"] != "stop_points" for r in plan["details"] if r["robot"] == "python:madrid")


def test_variants_execute_and_are_reused_only_if_identical(env):
    client, ctx = env()
    options = dict(BODY, methods=["fixed_r", "session_v1"], strategy_params={"python:ema_atr": {"fast": 11}},
                   method_values={"target_r": 1.8, "start": 15})
    assert client.post(BATCH, json=options).status_code == 409
    plan = _review(client, options)
    assert plan["eligible"] == 3
    changed = dict(plan["request"], review_id=plan["review_id"], method_values={"target_r": 1.9})
    assert client.post(BATCH, json=changed).status_code == 409
    answer = _submit(client, plan)
    result = wait(client, answer.json())
    assert result["state"] == "concluido", result.get("lines")
    entries = budget.checkpoint(ctx.db, result["batch_id"])["plan"]["jobs"]
    assert len({entry["key"] for entry in entries}) == 3
    assert len({entry["data_manifest_id"] for entry in entries}) == 1
    runs = store.load_runs(ctx.db)
    assert len(runs) == 3
    assert len({r["metrics"]["execution_identity"]["digest"] for r in runs}) == 3
    assert len({r["metrics"]["execution_receipt"]["signals"] for r in runs}) == 1
    for r in runs:
        page = client.get("/api/backtests/book/" + r["run_id"])
        assert page.status_code == 200
        book = page.json()
        assert not book["issues"], book["issues"]
        assert book["receipt"] == r["metrics"]["execution_receipt"]
        assert book["total_vetoes"] == sum(r["metrics"]["entry_vetoes"].values())
        assert all("EMA(11)" in t["entry_reason"] for t in book["trades"])
    assert all("EMA(11)" in r["metrics"]["method"]["Compra"] for r in runs)
    assert sum("1.8 ×" in r["metrics"]["method"]["Alvo"] for r in runs) == 1
    assert sum("session_v1" in r["metrics"]["method"] for r in runs) == 1
    plan = _review(client, dict(options, resume=True))
    second = wait(client, _submit(client, plan).json())
    assert all(r["skipped"] for r in second["result"]["batch"])
    assert len(store.load_runs(ctx.db)) == 3


def test_battery_freezes_selected_range_and_method(env):
    client, ctx = env()
    key = next(r["table"] for r in ctx.db.data_inventory() if r["symbol"] == "X" and r["rows"] == 800)
    body = dict(robots=BODY["robots"], series=[key], date_from="2025-01-07",
                methods=["target_points"], method_values={"target_points": 50})
    reviewed = client.post("/api/data/battery-review", json=body)
    assert reviewed.status_code == 200, reviewed.text
    plan = reviewed.json()
    assert plan["eligible"] == 2
    res = client.post("/api/data/battery", json=dict(body, review_id=plan["review_id"]))
    assert res.status_code == 202, res.text
    job = res.json()
    deadline = time.monotonic() + 60
    while job["state"] in ("na_fila", "executando"):
        assert time.monotonic() < deadline
        time.sleep(.1)
        job = client.get("/api/data/battery/"+job["job_id"]).json()
    assert job["state"] == "concluido", job.get("lines")
    assert len({r["variant"] for r in job["result"]["batch"]}) == 2
    saved = store.load_runs(ctx.db)
    assert len(saved) == 2 and all(r["data_start"].startswith("2025-01-07") for r in saved)
    assert sum(r["metrics"].get("composition", {}).get("profit_exit", {}).get("params") ==
               {"target_points": 50} for r in saved) == 1


@pytest.mark.parametrize("key", list(BACKTEST_REGISTRY))
def test_all_comparisons_run_in_the_same_engine(key):
    body = operational.normalize(dict(methods="all"))
    robot = get_strategy(key)
    spec = SymbolSpec(symbol="A", point=.01, tick_size=.01, tick_value=1., volume_min=.01, volume_step=.01)
    data = _bars(410)
    data["real_volume"] = data["tick_volume"]
    for variant in operational.variants(robot, None, "A", timeframes.Timeframe.M5, BacktestConfig(), body, []):
        if not variant.composition:
            continue
        adapter = BaseAdapter(variant.composition)
        result = adapter.run(data, spec, timeframe="M5", observation_timeframe="M5", time_basis="broker")
        assert result.metrics["entry_attempts"] <= result.metrics["entry_signals"]
        assert result.config.risk_per_trade == .01


@pytest.mark.parametrize("bad", [dict(methods=["limit"]), dict(methods="stop"), dict(method_values={"horizon": 3}),
                                  dict(methods=["session_v1"], method_values={"start": True}),
                                  dict(methods=["temporal_atr_v1"], method_values={"horizon": 3, "idle": 4}),
                                  dict(robots=["python:ema_atr"], strategy_params={"python:ema_atr": {"fast": -1}})])
def test_unsupported_or_ill_typed_methods_do_not_default(bad):
    with pytest.raises(ValueError):
        operational.normalize(bad)
