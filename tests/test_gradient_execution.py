"""Contraprovas de preço, exposição e causalidade para os seis Gradientes."""
from dataclasses import replace

import pandas as pd
import pytest

from mt5_extracao.composition import ultra_gradients as grids
from mt5_extracao.strategies.backtester import BacktestConfig, SymbolSpec
from mt5_extracao.strategies.temporal import TemporalPolicy
from mt5_extracao.trade_analytics.execution import engine, modes

SPEC = SymbolSpec(symbol="X", point=1, tick_size=1, tick_value=1)
CFG = BacktestConfig(swap=False)
FIXED, ATR, PYRAMID, VECTOR, ANCHOR, REPLACE = grids.MODES


def replay(mode, path, *, direction=1, volume=4, levels=2, policy=None, atr=2., cfg=CFG, target=None,
           weights=None, custom=None, spread=0, stop=90):
    side = direction
    closes = [100 + x * side for x in [0, 0, *path]]
    opened = [closes[0]] + closes[:-1]
    bars = pd.DataFrame(dict(time=pd.date_range("2026-01-05 10:00", periods=len(closes), freq="min"),
                             open=opened, close=closes, spread=spread,
                             high=[max(a, b) for a, b in zip(opened, closes)],
                             low=[min(a, b) for a, b in zip(opened, closes)]))
    if custom:
        custom(bars)
    rows = pd.DataFrame([dict(direction=side, entry_price=100., stop_price=stop if side > 0 else 200 - stop,
                              target_price=target, volume=volume, entry_time=bars.time.iloc[1],
                              exit_time=bars.time.iloc[-1], exit_reason="fim dos dados", seq=9)])
    plan = grids.plan(mode, levels, 1000 if mode in grids.ATR else 2, weights=weights,
                      target_milli_r=1000 if mode == VECTOR else 0)
    rules = replace(policy or engine.ExitPolicy(), gradient=plan)
    return engine.simulate(rows, bars, SPEC, cfg, rules, pd.Series([atr] + [50.] * (len(bars) - 1)),
                           execution_timeframe="M1", observation_timeframe="M1")


def fills(result, kind):
    return [r for r in result.trajectory["records"] if r["kind"] == kind]


@pytest.mark.parametrize("direction", [1, -1])
@pytest.mark.parametrize("mode,path,prices", [
    (FIXED, [-4, 0], [-2, -4]),
    (ATR, [-4, 0], [-2, -4]),
    (PYRAMID, [4, 1], [2, 4]),
    (VECTOR, [-4, 12], [-2, -4]),
    (ANCHOR, [4, 0], [2, 0]),
    (REPLACE, [4, 0, 4, 0], [2, 4, 2, 0]),
])
def test_six_modes_use_one_root_and_real_fills(direction, mode, path, prices):
    result = replay(mode, path, direction=direction)
    assert result.skipped == result.approximate == 0 and len(result.trades) == 1
    assert result.adds == len(prices)
    assert [r["fill_price"] for r in fills(result, "add")] == [100 + d * direction for d in prices]
    assert result.max_volume == 4 * (1 + len(prices))
    assert result.metrics["gradient"]["peak_positions"] == 1 + len(prices)
    assert all(r["source_seq"] == 9 and r["cycle_seq"] == 0 for r in result.trajectory["records"])
    if mode == PYRAMID:
        assert result.trades[0].exit_price == 100 + 2 * direction
        assert result.trades[0].exit_reason == "stop móvel"
    if mode == ANCHOR:
        assert result.metrics["gradient"]["anchor_moves"] == 1
    if mode == VECTOR:
        assert result.trades[0].exit_price == 100 + direction * 8
        assert result.trades[0].pnl == 120


@pytest.mark.parametrize("d", [-1, 1])
def test_vector_rounds_towards_the_more_demanding_target(d):
    result = replay(VECTOR, [-4, 11], direction=d, volume=1, weights=[1, 2, 3])
    assert result.trades[0].volume == 6
    assert result.trades[0].exit_price == 100 + d * 8
    assert result.trades[0].pnl == 64


def test_replacements_do_not_anticipate_the_order_of_extremes():
    result = replay(REPLACE, [4])
    assert result.adds == 2
    assert all(r["bar_index"] == 2 for r in fills(result, "add"))
    result = replay(REPLACE, [4, 0])
    assert [r["bar_index"] for r in fills(result, "add")] == [2, 2, 3, 3]


@pytest.mark.parametrize("d", [-1, 1])
@pytest.mark.parametrize("advance,gap,expected", [
    (4, 1, [2, 4, 1, 0]),  # Um retorno já na abertura e outro somente na mínima/máxima.
    (2, 5, [2, 5, 0]),     # Nova stop na abertura, retorno da primeira stop depois.
])
def test_replacement_gaps_precede_intrabar_returns_on_both_sides(d, advance, gap, expected):
    def gap_open(bars):
        start = 100 + gap * d
        bars.loc[3, ["open", "high", "low", "close"]] = [start, max(100, start), min(100, start), 100]

    result = replay(REPLACE, [advance, 0], direction=d, custom=gap_open)
    additions = fills(result, "add")
    assert [r["fill_price"] for r in additions] == [100 + d * x for x in expected]
    assert [r["phase"] for r in additions[-2:]] == ["open", "intrabar"]
    known = [r["available_at"] for r in result.trajectory["records"]]
    assert known == sorted(known)


def test_missing_atr_never_becomes_a_fixed_grid():
    result = replay(ANCHOR, [-5, 2], atr=float("nan"))
    assert result.capped == 2 and not result.adds
    assert result.metrics["gradient"]["vetoes"] == {"gradient_atr": 1}


def test_open_stop_gap_vetoes_all_fills_and_forward_does_not_assume_high_first():
    def gap(bars):
        bars.loc[2, ["open", "high", "low", "close"]] = [85., 115., 82., 100.]
    result = replay(FIXED, [0], custom=gap)
    assert result.adds == 0 and result.trades[0].exit_price == 85
    def conflict(bars):
        bars.loc[2, ["high", "low"]] = [115., 85.]
    result = replay(PYRAMID, [0], custom=conflict)
    assert not result.adds and result.trades[0].exit_reason == "stop"
    assert replay(FIXED, [0], custom=conflict).adds == 2


def test_bid_touch_cannot_fill_a_buy_at_a_price_never_quoted_on_ask():
    assert replay(FIXED, [-2], spread=1).adds == 0
    assert replay(FIXED, [-3], spread=1).adds == 1


@pytest.mark.parametrize("mode", grids.MODES)
def test_partial_and_temporal_keep_their_scope_with_every_grid(mode):
    policy = engine.ExitPolicy(partial_r=.5, partial_fraction=.5, breakeven_after_partial=False,
                               temporal=TemporalPolicy(max_seconds=180))
    path = [2, 9, 8] if mode in grids.FORWARD else [-2, 7, 8]
    result = replay(mode, path, policy=policy, cfg=replace(CFG, commission_per_lot=.5))
    assert result.adds and result.trades[0].exit_reason == "prazo absoluto"
    partial, = fills(result, "partial")
    assert partial["volume_open"] == partial["fill_volume"] == result.max_volume / 2
    assert result.trajectory["temporal_decisions"][-1]["event"] == "execution"
    gross = sum((r["fill_price"] * r["fill_volume"]) * (1 if r["kind"] in ("partial", "exit") else -1)
                for r in result.trajectory["records"] if r["fill_price"] is not None)
    assert result.trades[0].pnl == pytest.approx(gross - result.max_volume)
    assert result.account_balance.iloc[-1] == result.floating_equity.iloc[-1] == CFG.initial_equity + result.trades[0].pnl


def test_cannot_move_stop_or_cancel_additions_without_a_partial_fill():
    policy = engine.ExitPolicy(partial_r=.5, partial_fraction=.5)
    result = replay(FIXED, [-2, 5, -4, -12], volume=1, policy=policy)
    assert not fills(result, "partial")
    assert result.metrics["gradient"]["partial_vetoes"] == 1
    assert result.trades[0].exit_price == 90 and result.adds == 2


def test_registry_and_plan_have_one_identity_and_fail_closed():
    assert tuple(k for k in modes.MODES if k.startswith("gradiente_")) == grids.MODES
    for k in grids.MODES:
        mode = modes.MODES[k]
        assert mode.policy(engine.ExitPolicy()).gradient_plan()["mode"] == k
        for wrong in (0, 1.2, True, 5):
            with pytest.raises(ValueError):
                mode.policy(engine.ExitPolicy(), {"niveis": wrong})
    with pytest.raises(ValueError):
        modes.MODES[ATR].policy(engine.ExitPolicy(), {"k_atr": .0001})
    with pytest.raises(ValueError):
        modes.MODES[VECTOR].policy(engine.ExitPolicy(), {"peso_1": 0})
