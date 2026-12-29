"""Compatibilidade e causalidade das regras de pesquisa com cesta e fonte congelada."""
from dataclasses import replace

import pytest

from mt5_extracao.composition import BaseAdapter, Composition
from mt5_extracao.composition import gradient_options as editor, ultra_gradients as grid
from mt5_extracao.composition.registry import MODULE_PARAMETERS, FILTER_PARAMETERS
from mt5_extracao.experiments import frozen
from mt5_extracao.robots import operational, store
from mt5_extracao.strategies.backtester import run_backtest
from mt5_extracao.trade_analytics.execution import runner
from tests.market_data import random_walk
from tests.test_backtester import bars, Manual
from tests.test_mt5_plus_studies import env
from tests.test_plus_batch_review import BODY, _review, _submit, wait
from tests.test_plus_gradient_batch import CONFIG, SPEC, value, fractional_contract


def choice(slot, mode, **overrides):
    return dict(mode=mode, params=dict(editor.defaults(slot, mode), **overrides))


def profile(**options):
    return {key: choice(key, val) if isinstance(val, str) else val for key, val in options.items()}


def operation(mode=grid.MODES[0], **opts):
    return editor.apply(value(mode), editor.normalize(profile(**opts)))


def play(rows, *, side=1, slip=0, mode=grid.MODES[0], start="2024-01-01", atr=50, **opts):
    data = operation(mode, **dict(dict(protection="fixed_points", profit_exit="fixed_r",
                                      partial_exit_plan="disabled"), **opts))
    adapter = BaseAdapter(data)
    series = bars([(1000, 1001, 999, 1000), *rows], freq="5min", start=start)
    sig = Manual(**({"long": [0]} if side == 1 else {"short": [0]}),
                 stop={0:1000 - side * 100}).gerar_sinais(series)
    sig["atr"] = atr
    spec = replace(SPEC, point=1., tick_size=1.)
    cfg = replace(CONFIG, slippage_points=slip, commission_per_lot=0)
    return run_backtest(series, adapter.strategy(), spec, adapter.backtest_config(cfg), signals=sig,
                        exit_rules_override=adapter.rules(), operation=data, observation_timeframe="M5")


def test_catalog_exactly_covers_registered_modules_and_keeps_risk_immutable():
    assert set(editor.LABELS) == set(MODULE_PARAMETERS) | {"filters"}
    for key, methods in {**MODULE_PARAMETERS, "filters": FILTER_PARAMETERS}.items():
        assert set(methods) == set(editor.LABELS[key])
    for slot, methods in editor.catalog().items():
        for item in methods:
            assert item["label"] and "risk_fraction" not in item["params"]
            assert item["params"] == editor.defaults(slot, item["mode"])
    with pytest.raises(ValueError):
        editor.normalize({"sizing": choice("sizing", "fixed_volume", risk_fraction=1.)})


@pytest.mark.parametrize("mode", grid.MODES)
@pytest.mark.parametrize(("slot", "rule"), [(s, m) for s, vv in editor.LABELS.items() for m in vv])
def test_each_registered_method_runs_with_every_gradient(mode, slot, rule):
    f = choice(slot, rule)
    data = operation(mode, **{slot: [f] if slot == "filters" else f})
    bars_ = random_walk(650, seed=43, vol=.6, freq="5min", spread=1)
    result = BaseAdapter(data).run(bars_, SPEC, CONFIG, timeframe="M5", time_basis="broker",
                                   observation_timeframe="M5")
    assert result.trades, (slot, rule, mode, result.metrics["entry_vetoes"])
    assert len(result.trades) == result.metrics["gradient"]["cycles"]
    assert result.metrics["gradient"]["mode"] == mode
    assert result.trajectory["order_policy"] == data["entry"]
    assert result.floating_equity.iloc[-1] == pytest.approx(CONFIG.initial_equity + sum(t.pnl for t in result.trades))


@pytest.mark.parametrize("side", [1, -1])
@pytest.mark.parametrize(("entry", "delta", "delay"), [
    ("market_next_open", 0, 1), ("limit", -20, 1), ("stop", 20, 1), ("stop_limit", 10, 2),
])
def test_orders_are_mirrored_and_stop_limit_never_fills_on_trigger_bar(entry, delta, delay, side):
    rows = [(1000, 1040, 960, 1000), (1000 + side * 20, 1040, 960, 1000)]
    result = play(rows, side=side, entry=entry)
    trade, = result.trades
    assert trade.entry_price == 1000 + side * delta
    assert trade.entry_time.minute == delay * 5
    if entry != "market_next_open":
        assert result.trajectory["records"][0]["phase"] == "intrabar"


@pytest.mark.parametrize("side", [1, -1])
def test_pending_limit_wont_pay_through_the_limit_or_accept_a_high_from_before_entry(side):
    extremes = (1300, 975) if side > 0 else (1025, 700)
    result = play([(1000, *extremes, 1000)], side=side, slip=3, entry="limit")
    trade, = result.trades
    assert trade.entry_price == 1000 - side * 20
    assert trade.exit_reason == "fim dos dados"
    assert result.metrics["gradient"]["additions"] == 0
    missed = play([(1000, 1001, 999, 1000), (1000, *extremes, 1000)], entry="limit", side=side)
    assert not missed.trades and missed.metrics["entry_vetoes"] == {"pending_expired": 1}


@pytest.mark.parametrize("side", [1, -1])
def test_planned_and_actual_r_are_distinct_and_use_closed_atr(side):
    def trade(mode):
        return play([(1000, 1010, 990, 1000)], side=side, slip=2, profit_exit=mode).trades[0]
    assert trade("planned_r_v1").target_price == 1000 + side * 196
    assert trade("postfill_r_v1").target_price == 1000 + side * 202
    assert trade("dynamic_atr_v1").target_price == 1000 + side * 102
    assert trade("signal_exit").target_price is None
    managed = choice("protection", "managed_v1", stop_mode=1, stop_points=0, stop_atr=1.5)
    a = play([(1000,1001,999,1000)], side=side, protection=managed)
    assert a.trades[0].stop_price == 1000 - side * 75


@pytest.mark.parametrize(("kind", "n"), [("staged_fraction",2), ("staged_lots",2), ("fixed_r",1), ("disabled",0)])
def test_reductions_apply_to_the_complete_basket_and_reconcile(kind,n):
    result = play([(1000, 1001, 989, 995), (995, 1120, 995, 1100)], partial_exit_plan=kind)
    stats = result.metrics["gradient"]
    assert stats["additions"] == 2 and stats["partials"] == n
    assert result.trades[0].pnl > 0
    assert result.floating_equity.iloc[-1] == pytest.approx(CONFIG.initial_equity + result.trades[0].pnl)
    if kind == "staged_lots":
        assert [r["fill_volume"] for r in result.trajectory["records"] if r["kind"] == "partial"] == [.01, .01]


def test_an_impossible_stage_cannot_protect_the_position_or_create_a_credit():
    result = play([(1000, 1110, 999, 1100), (995, 1000, 890, 900)],
                  sizing="fixed_volume", partial_exit_plan="fixed_r")
    stats = result.metrics["gradient"]
    assert stats["partial_vetoes"] and not stats["partials"]
    assert result.trades[0].exit_reason == "stop"


@pytest.mark.parametrize(("protection", "price"), [
    ("break_even", 1000), ("trailing_points", 1080), ("trailing_atr", 1000),
    ("signal_guard", 998), ("stepped_points_v1", 1080),
])
def test_price_protection_activates_on_next_observation(protection, price):
    result = play([(1000, 1100, 999, 1100), (1100, 1105, 980, 990)], protection=protection)
    trade, = result.trades
    assert trade.bars == 2 and trade.exit_price == price
    assert trade.exit_reason in ("stop móvel", "stop no zero a zero")


def test_timeframe_expiry_and_session_close_do_not_borrow_the_next_candle():
    five = choice("profit_exit", "time_exit", minutes=5)
    result = play([(1000, 1002, 998, 1000), (1020, 1030, 980, 995)], profit_exit=five)
    assert result.trades[0].exit_price == 1020 and result.trades[0].bars == 2
    day = play([(1000,1001,999,1000), (1100,1101,1099,1100)], start="2024-01-01 23:50",
               profit_exit="session_exit")
    assert day.trades[0].exit_reason == "fim do dia" and day.trades[0].exit_price == 1000


def test_reject_conflicting_or_unreachable_policies():
    with pytest.raises(ValueError):
        Composition(operation(profit_exit="time_exit", conditional_policy="temporal_v1"))
    with pytest.raises(ValueError):
        Composition(operation(profit_exit=choice("profit_exit", "fixed_r", target_r=.5),
                              partial_exit_plan="staged_lots"))
    with pytest.raises(ValueError):
        operational.normalize(dict(gradients="all", combine_gradients=True, methods=["partial_r"],
                                   gradient_profile=profile(entry="limit")))


@pytest.mark.parametrize("entry", ["limit", "stop", "stop_limit"])
def test_frozen_queue_and_comparator_use_the_selected_pending_order(env, entry):
    client, ctx = env()
    fractional_contract(ctx)
    rules = profile(entry=choice("entry", entry, distance_points=2, **({"return_points":1} if entry == "stop_limit" else {})),
                    profit_exit="postfill_r_v1", partial_exit_plan="staged_fraction",
                    protection="managed_v1", orientation="inverted")
    plan = _review(client, dict(BODY, gradients="all", gradient_profile=rules, study_risk_pct=.4))
    assert plan["eligible"] == 7, plan["method_exclusions"]
    work = wait(client, _submit(client, plan).json())
    assert work["state"] == "concluido", work.get("lines")
    modes = set()
    for row in store.load_runs(ctx.db):
        metrics, run = row["metrics"], row["run_id"]
        if "gradient" not in metrics:
            continue
        book = client.get("/api/backtests/book/" + run).json()
        assert not book["issues"], book["issues"]
        bound = frozen.load(ctx.db, run, expected_subject=book["subject"]).reproduce(ctx.db)
        assert bound.trajectory["order_policy"] == rules["entry"]
        g = bound.metrics["gradient"]
        assert g["cycles"] > 0
        modes.add(g["mode"])
        base = runner.compare(ctx.db, None, run, ["ponto_fixo"])["ponto_fixo"]["result"]
        assert base.adds == g["additions"] and base.max_volume == g["peak_lots"]
    assert modes == set(grid.MODES)


def test_entry_interval_is_censored_until_confirmation_and_never_fakes_an_instant():
    from mt5_extracao.trade_analytics.trajectories import cycles
    from mt5_extracao.trade_analytics.trajectories.clocks import Clock
    result = play([(1000, 1001, 975, 985)], entry="limit")
    payload = result.trajectory
    opts = dict(run_id="r", source="python", clock=Clock("utc"))
    pending, = cycles.summarize(payload, **opts, as_of="2024-01-01 00:06")
    assert pending["status"] == "not_started" and not pending["points"]
    complete, = cycles.summarize(payload, **opts)
    assert complete["age_min"] is None
    assert (complete["age_lower_min"], complete["age_upper_min"]) == (0., 5.)
    for changes in ({"gradient":{}}, {"order_policy":choice("entry","market_next_open")},
                    {"order_policy":{"mode":"limit", "params":{}}}):
        with pytest.raises(ValueError):
            cycles.summarize({**payload, **changes}, **opts)


@pytest.mark.parametrize("mode", grid.MODES)
def test_explicit_ultra_schedule_survives_the_same_editor_in_batch_and_comparator(mode):
    from mt5_extracao.trade_analytics.execution import modes
    params = dict(niveis=2, alvo_r=1.5, parcial_r=.505, parcial_pct=37.5)
    intent = operational.normalize(dict(gradients=[mode], gradient_values={mode:params}))
    values = intent["gradient_values"][mode]
    plan = modes.gradient(mode, values)
    assert plan["partial"] == {"trigger_milli_r":505,"fraction_bp":3750}
    assert plan["target_milli_r"]==1500
    from mt5_extracao.trade_analytics.execution.engine import ExitPolicy
    assert modes.MODES[mode].policy(ExitPolicy(),values).gradient_plan()==plan
    for invalid in (dict(alvo_r=0),dict(parcial_r=1.5),dict(parcial_pct=100),
                    dict(parcial_r=.0002),dict(parcial_pct=0)):
        with pytest.raises(ValueError):
            modes.gradient(mode,{**values, **invalid})


def test_ultra_threshold_requires_an_add_and_never_rounds_a_partial_down_to_an_earlier_tick():
    from mt5_extracao.composition import base_composition
    plan = grid.plan(grid.MODES[0], 1, 2, target_milli_r=2000,
                     partial=dict(trigger_milli_r=505, fraction_bp=5000))
    data = base_composition("ema_atr", symbol="X", timeframe="M5", risk_fraction=.004,
                            gradient=plan).to_dict()
    data["protection"] = choice("protection", "fixed_points", stop_points=100)
    adapter = BaseAdapter(data)
    df = bars([(1000,1000,1000,1000),(1000,1080,1000,1020),(1020,1020,998,999),
               (999,1049,999,1049),(1049,1050,1049,1050)],freq="5min")
    signals = Manual(long=[0],stop={0:900}).gerar_sinais(df)
    spec=replace(SPEC, point=1., tick_size=1.)
    cfg=replace(CONFIG, slippage_points=0, commission_per_lot=0)
    result = run_backtest(df, adapter.strategy(),spec,cfg,signals=signals,exit_rules_override=adapter.rules(),
                          operation=data,observation_timeframe="M5")
    partial, = [e for e in result.trajectory["records"] if e["kind"]=="partial"]
    assert partial["fill_price"] == 1050 and partial["bar_index"] == 4


@pytest.mark.parametrize("mode", grid.MODES)
@pytest.mark.parametrize("side", [1, -1])
def test_cross_method_ledger_is_conserved_with_pending_partial_and_protection(mode, side):
    from tests.qa_gradient_matrix import exercise
    exercise(dict(mode=mode, side=side, entry="stop_limit", profit_exit="fixed_r",
                  partial_exit_plan="staged_fraction", protection="break_even"))


def test_all_tester_basis_points_round_trip_without_raising_the_account_ceiling():
    from configparser import ConfigParser
    from decimal import Decimal
    from mt5_extracao.robots.batch_review import research_config
    config = ConfigParser()
    config["STRATEGY"] = {"risk_per_trade": "0.005"}
    for bp in range(1, 51):
        settings = research_config(config, {"study_risk_pct": bp / 100})
        stored = settings["STRATEGY"]["risk_per_trade"]
        assert Decimal(str(float(stored))) * 10000 == bp
    config["STRATEGY"]["risk_per_trade"] = "0.0007"
    assert Decimal(research_config(config, {"study_risk_pct": .07})["STRATEGY"]["risk_per_trade"]) == Decimal(".0007")
    with pytest.raises(ValueError):
        research_config(config, {"study_risk_pct": .070001})


def test_review_validates_entire_weighted_vector_and_all_returns_before_submission(env):
    from mt5_extracao.robots.eligibility import _gradient_volumes
    client, _ = env()
    mode = "gradiente_vetor"
    values = dict(niveis=2, peso_0=1, peso_1=2, peso_2=3, teto_lotes=5.)
    report = _review(client, dict(BODY, gradients=[mode], gradient_values={mode:values}))
    row, = [v for v in report["details"] if v["method_id"] == mode]
    assert not row["eligible"] and "pelo menos 6" in str(row)
    values.update(teto_lotes=6.)
    report = _review(client, dict(BODY, gradients=[mode], gradient_values={mode:values}))
    assert report["eligible"] == 2
    plan = grid.plan("gradiente_reposicao", 2, 5, weights=[2, 1, 3])
    _gradient_volumes(plan, SPEC, .10, .02)
    with pytest.raises(ValueError, match="Teto"):
        _gradient_volumes(plan, SPEC, .09, .02)
    with pytest.raises(ValueError, match="pesos"):
        _gradient_volumes(plan, SPEC, 1, .03)
    with pytest.raises(ValueError, match="pesos"):
        _gradient_volumes(plan, replace(SPEC, volume_max=.02), 1, None)


def test_exact_basket_quantity_is_fifo_and_checks_residual_minimum_for_every_leg():
    from mt5_extracao.composition.partials import basket_lots
    # 1,4 × 3 gera um resíduo em ponto flutuante. A cesta tem 420 passos.
    assert basket_lots([1.4]*3, .01, .01, .01) == [.01, 0, 0]
    # Retirar 5 da primeira deixaria 4 sem alocação possível nas demais.
    assert basket_lots([8, 6, 6], 9, 3, 1) == [3, 3, 3]
    assert basket_lots([9, 6, 6], 9, 3, 1) == [6, 3, 0]
    with pytest.raises(ValueError):
        basket_lots([1.4]*3, .015, .01, .01)
    with pytest.raises(ValueError):
        basket_lots([5, 5], 3, 3, 1)
