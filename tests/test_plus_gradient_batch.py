"""Fila real de pesquisa, com fonte SQLite local e sem acesso ao terminal."""
from dataclasses import replace

import pytest

from mt5_extracao.composition import BaseAdapter, Composition, base_composition
from mt5_extracao.composition import ultra_gradients as grid
from mt5_extracao.experiments import frozen
from mt5_extracao.robots import operational, store, budget
from mt5_extracao.strategies import BACKTEST_REGISTRY
from mt5_extracao.strategies.backtester import BacktestConfig, SymbolSpec
from mt5_extracao.trade_analytics.execution import runner
from tests.market_data import random_walk
from tests.test_mt5_plus_studies import env
from tests.test_plus_batch_review import BATCH, BODY, _review, _submit, wait

SPEC = SymbolSpec(symbol="X", point=.01, tick_size=.01, tick_value=1., volume_min=.01,
                  volume_max=1000., volume_step=.01)
CONFIG = BacktestConfig(initial_equity=100000., risk_per_trade=.004, commission_per_lot=1.,
                        slippage_points=1.)


def value(mode, key="ema_atr", **changes):
    plan = grid.plan(mode, 2, 200 if mode in grid.ATR else 5, target_milli_r=2000 if mode == grid.MODES[3] else 0)
    data = base_composition(key, symbol="X", timeframe="M5", risk_fraction=.004, gradient=plan).to_dict()
    return dict(data, **changes)


@pytest.mark.parametrize("mode", grid.MODES)
def test_ohlc_reserves_every_leg_and_reconciles_realized_net(mode):
    bars = random_walk(1200, seed=43, vol=.6, freq="5min", spread=1)
    data = value(mode)
    adapter = BaseAdapter(data)
    result = adapter.run(bars, SPEC, CONFIG, timeframe="M5", observation_timeframe="M5")
    assert result.trades and result.metrics["gradient"]["additions"] > 0, result.metrics["entry_vetoes"]
    assert result.metrics["gradient"]["cycles"] == len(result.trades)
    assert result.trajectory["gradient"] == data["bar_policy"]["gradient"]
    assert len(result.trajectory["gradient_cycles"]) == len(result.trades)
    for cycle, trade in zip(result.trajectory["gradient_cycles"], result.trades):
        assert 0 < cycle["reserved_loss"] <= trade.equity_before * .004 + 1.e-8
        assert cycle["peak_positions"] <= data["bar_policy"]["position_limit"]
        assert trade.volume == cycle["peak_lots"]
    expected = CONFIG.initial_equity + sum(t.pnl for t in result.trades)
    assert result.floating_equity.iloc[-1] == pytest.approx(expected)
    assert result.account_balance.iloc[-1] == pytest.approx(expected)


def test_no_ghost_singleton_when_entire_ladder_would_breach_budget_or_stop():
    bars = random_walk(1200, seed=43, vol=.6, freq="5min", spread=1)
    data = value(grid.MODES[0])
    data["sizing"]["params"]["risk_fraction"] = .000000001
    result = BaseAdapter(data).run(bars, SPEC, CONFIG, timeframe="M5")
    assert result.metrics["entry_vetoes"]["gradient_budget"] > 0
    assert not result.trades
    data = value(grid.MODES[0], protection=dict(mode="fixed_points", params=dict(stop_points=10)))
    result = BaseAdapter(data).run(bars, SPEC, CONFIG, timeframe="M5")
    assert not result.trades and result.metrics["entry_vetoes"]["gradient_level"] > 0
    with pytest.raises(ValueError, match="contrato"):
        BaseAdapter(data).run(bars, replace(SPEC, known=False), CONFIG, timeframe="M5")


def test_full_size_cap_resizes_the_whole_vector_while_fixed_size_cannot_grow():
    data = value(grid.MODES[5])
    data["bar_policy"]["max_lots"] = .10
    bars = random_walk(1200, seed=43, vol=.6, freq="5min", spread=1)
    result = BaseAdapter(data).run(bars, SPEC, CONFIG, timeframe="M5")
    assert result.trades and max(t.volume for t in result.trades) <= .10
    data["sizing"]["mode"] = "fixed_volume"
    data["sizing"]["params"]["volume"] = .05
    blocked = BaseAdapter(data).run(bars, SPEC, CONFIG, timeframe="M5")
    assert not blocked.trades and blocked.metrics["entry_vetoes"]["gradient_fixed_volume"] > 0


def test_review_with_all_experts_preserves_gradient_identity_even_if_a_series_is_missing(env):
    client, _ = env()
    all_robots = ["python:" + key for key in BACKTEST_REGISTRY]
    report = _review(client, dict(BODY, robots=all_robots, gradients="all"))
    assert len(report["details"]) == 7 * len(all_robots), report["method_exclusions"]
    for key in all_robots:
        variants = [r for r in report["details"] if r["robot"] == key and r["method_id"] != "reference"]
        assert {v["method_id"] for v in variants} == set(grid.MODES)
        for item in variants:
            data = item["composition"]
            assert item["method"]["Gradiente"].startswith(grid.LABELS[item["method_id"]])
            assert data["bar_policy"]["gradient"]["mode"] == item["method_id"]
            assert BaseAdapter(data).rules().signal_only_lots is None


def fractional_contract(ctx):
    ctx.db.save_symbol_spec("X", dict(point=.01, digits=2, tick_size=.01, tick_value=1.,
        volume_min=.01, volume_step=.01, volume_max=100., contract_size=100.,
        spread=1., currency_profit="BRL"), source="synthetic_test")


def test_integer_contract_rejects_reserving_five_lots_over_budget(env):
    client, ctx = env()
    plan = _review(client, dict(BODY, gradients=[grid.MODES[5]], study_risk_pct=.4))
    work = wait(client, _submit(client, plan).json())
    assert work["state"] == "concluido"
    metrics, = [r["metrics"] for r in store.load_runs(ctx.db) if r["metrics"].get("gradient")]
    assert metrics["gradient"]["cycles"] == 0 and metrics["entry_vetoes"]["gradient_budget"] > 0


def test_queue_review_reproduction_book_and_checkpoint_of_six_gradients(env):
    client, ctx = env()
    fractional_contract(ctx)
    options = dict(BODY, gradients="all", study_risk_pct=.4)
    assert client.post(BATCH, json=options).status_code == 409
    plan = _review(client, options)
    assert plan["eligible"] == 7, plan["counts"]
    tamper = {**plan["request"], "matrix":plan["matrix"], "review_id":plan["review_id"]}
    tamper["gradient_values"] = dict(tamper["gradient_values"], gradiente_fixo={"niveis":1})
    assert client.post(BATCH, json=tamper).status_code == 409
    submitted = _submit(client, plan)
    assert submitted.status_code in (200, 202), submitted.text
    work = wait(client, submitted.json())
    assert work["state"] == "concluido", work.get("lines")
    jobs = budget.checkpoint(ctx.db, work["batch_id"])["plan"]["jobs"]
    assert len({j["key"] for j in jobs}) == 7 and len({j["data_manifest_id"] for j in jobs}) == 1
    rows = store.load_runs(ctx.db)
    assert len(rows) == 7 and len({r["metrics"]["execution_identity"]["digest"] for r in rows}) == 7
    selected = set()
    for row in rows:
        metrics, run = row["metrics"], row["run_id"]
        if "gradient" not in metrics:
            continue
        g = metrics["gradient"]
        assert g["cycles"] > 0 and g["additions"] > 0, (g, metrics["entry_vetoes"])
        selected.add(g["mode"])
        book = client.get("/api/backtests/book/" + run).json()
        assert book["subject"] and not book["issues"] and book["gradient"] == g, book.get("issues")
        assert all(r["gradient"]["peak_lots"] == r["volume"] for r in book["trades"])
        assert book["receipt"] == metrics["execution_receipt"]
        bound = frozen.load(ctx.db, run, expected_subject=book["subject"]).reproduce(ctx.db)
        assert bound.metrics["gradient"] == g
        comparison = runner.compare(ctx.db, None, run, ["ponto_fixo", "gradiente_fixo"])
        base = comparison["ponto_fixo"]["result"]
        assert base.adds == g["additions"] and base.max_volume == g["peak_lots"]
    assert selected == set(grid.MODES)
    resumed = wait(client, _submit(client, _review(client, dict(options, resume=True))).json())
    assert all(r["skipped"] for r in resumed["result"]["batch"])
    assert len(store.load_runs(ctx.db)) == 7


def test_combine_is_explicit_and_each_variant_carries_a_frozen_policy(env):
    client, _ = env()
    request = dict(BODY, gradients="all", methods=["partial_r", "temporal_v1", "stepped_points_v1"])
    plan = _review(client, dict(request, combine_gradients=True))
    cross = [r for r in plan["details"] if "+" in r["method_id"]]
    assert len(cross) == 6 * 3, plan["method_exclusions"]
    assert all(r["eligible"] and r["composition"]["bar_policy"]["gradient"] for r in cross)
    assert not any("+" in r["method_id"] for r in _review(client, request)["details"])


@pytest.mark.parametrize("body", [dict(gradients=["x"]), dict(gradients=True), dict(gradients="all", combine_gradients=True),
                                  dict(gradients=[grid.MODES[4]] * 2), dict(gradient_values={grid.MODES[1]:{}}),
                                  dict(gradients="all", gradient_values={grid.MODES[1]:{"k_atr":True}})])
def test_invalid_requests_never_revert_to_default(body):
    with pytest.raises(ValueError):
        operational.normalize(body)


def test_tampered_bar_policy_cannot_pass_as_a_single_position():
    data = value(grid.MODES[5])
    data["bar_policy"]["position_limit"] = 1
    with pytest.raises(ValueError, match="position_limit"):
        Composition(data)
    data["bar_policy"]["position_limit"] = 5
    data["bar_policy"]["gradient"]["weights"][-1] += 1
    with pytest.raises(ValueError, match="gradient"):
        Composition(data)
