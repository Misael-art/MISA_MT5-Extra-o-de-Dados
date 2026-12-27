"""A mesma cotação não pode cair em lados distintos de um nível da grade."""
from dataclasses import replace
import math

import numpy as np
import pandas as pd
import pytest

from mt5_extracao.strategies import ExitRules
from mt5_extracao.strategies.backtester import BacktestConfig, execution_quotes, run_backtest
from mt5_extracao.strategies.temporal import TemporalPolicy
from mt5_extracao.trade_analytics.execution import engine
from tests.test_backtest_contract import contract
from tests.test_backtester import Manual, bars
from tests.test_trade_resim import _ledger_rows


def market():
    spec = contract()
    return replace(spec, execution_profile=dict(spec.execution_profile, stops_level=0, freeze_level=0))


def strategy(d, stop, target=None, rules=None):
    side = {"long" if d > 0 else "short": [0]}
    return Manual(**side, stop={0: stop}, target={0: target} if target else {}, rules=rules)


def simulate(data, robot):
    spec = market()
    cfg = BacktestConfig(initial_equity=100_000)
    original = data.copy()
    result = run_backtest(data, robot, spec, cfg, observation_timeframe="M1")
    trade, = result.trades
    policy = engine.ExitPolicy.from_rules(robot.exit_rules())
    replay = engine.simulate(_ledger_rows(result.trades), data, spec, cfg, policy,
                             execution_timeframe="M1", observation_timeframe="M1")
    other, = replay.trades
    assert (other.exit_time, other.exit_price, other.exit_reason, other.pnl) == (
        trade.exit_time, trade.exit_price, trade.exit_reason, trade.pnl)
    assert data.equals(original)
    return trade


@pytest.mark.parametrize("d,bid,stop", [
    (-1, 1.11421, 1.11440),  # soma binária imediatamente abaixo do ASK
    (1, math.nextafter(1.11421, math.inf), 1.11421),
])
@pytest.mark.parametrize("distance", [0, 1, -1])
def test_stop_requires_a_positive_distance_from_liquidation(d, bid, stop, distance):
    # O sinal é válido no fechamento. A recusa, se houver, só ocorre na abertura seguinte.
    previous = 1.11461 if d > 0 else 1.11401
    data = bars([[previous] * 4, [bid] * 4, [bid] * 4], freq="min", spread=19)
    result = run_backtest(data, strategy(d, stop - d * distance * .00001), market(),
                          BacktestConfig(initial_equity=100_000), observation_timeframe="M1")
    if distance == 1:
        trade, = result.trades
        assert trade.stop_price == round(stop - d * .00001, 5)
        assert not result.metrics["entry_vetoes"]
    else:
        assert not result.trades
        assert result.metrics["entry_vetoes"] == {"invalid_stop": 1}
        assert result.metrics["entry_veto_examples"][0]["close_side"] == stop


@pytest.mark.parametrize("d,goal,opening,extreme,spread", [
    (-1, False, 1.11380, 1.11421, 19),
    (-1, True, 1.11480, 1.11410, 5),
    (1, False, 1.11480, math.nextafter(1.11440, math.inf), 19),
    (1, True, 1.11380, math.nextafter(1.11415, -math.inf), 5),
])
@pytest.mark.parametrize("ticks_before", [0, 1])
def test_first_reachable_tick_is_used_in_both_engines(d, goal, opening, extreme, spread, ticks_before):
    level = 1.11415 if goal else 1.11440
    stop = (1.11000 if d > 0 else 1.12000) if goal else level
    peak = extreme + (d if not goal else -d) * ticks_before * .00001
    trade_bar = [opening, max(opening, peak), min(opening, peak), opening]
    data = bars([[opening] * 4, trade_bar, [opening] * 4], freq="min", spread=spread)
    trade = simulate(data, strategy(d, stop, level if goal else None))
    if ticks_before:
        assert trade.exit_reason == "fim dos dados" and trade.exit_time == data.time.iloc[2]
    else:
        assert trade.exit_reason == ("alvo" if goal else "stop")
        assert trade.exit_price == level and trade.exit_time == data.time.iloc[1]


def test_same_bar_stop_still_precedes_target_at_ask_equality():
    data = bars([[1.11380] * 4, [1.11380, 1.11421, 1.11100, 1.11380]], freq="min", spread=19)
    trade = simulate(data, strategy(-1, 1.11440, 1.11200))
    assert trade.exit_price == 1.11440 and trade.exit_reason == "stop"


def test_gap_at_the_stop_precedes_temporal_order():
    data = bars([[1.11380] * 4] * 2 + [[1.11421] * 4], freq="min", spread=19)
    trade = simulate(data, strategy(-1, 1.11440, rules=ExitRules(temporal=TemporalPolicy(max_seconds=60))))
    assert trade.exit_time == data.time.iloc[2] and trade.exit_reason == "stop"
    assert trade.exit_price == 1.11440


@pytest.mark.parametrize("d", [-1, 1])
def test_daily_gap_uses_the_quote_at_the_stop_before_a_delayed_exit(d):
    level = 1.11440
    opening = 1.11421 if d < 0 else math.nextafter(level, math.inf)
    prior = 1.11380 if d < 0 else 1.11480
    data = bars([[prior] * 4, [prior] * 4, [opening] * 4], start="2025-01-06 20:00", freq="min", spread=19)
    data.loc[2, "time"] += pd.Timedelta(days=1)
    trade = simulate(data, strategy(d, level, rules=ExitRules(eod_exit=True)))
    assert trade.exit_time == data.time.iloc[2]
    assert trade.exit_reason == "stop" and trade.exit_price == level


@pytest.mark.parametrize("tick,base", [
    (.00001, 1.11440), (.25, 21.25), (.05, 33.45), (.000001, 72.124145),
    (.00000001, 1234.12345678), (.03, 1.23),
])
@pytest.mark.parametrize("fraction", [.25, .001])
def test_quote_noise_is_removed_without_rounding_fractional_spreads(tick, base, fraction):
    spec = replace(market(), tick_size=tick)
    quote = math.nextafter(base, math.inf)
    data = bars([[quote] * 4, [base] * 4], freq="min")
    spread = np.array([0., fraction * tick])
    raw = data.copy()
    bid, high, low, close, ask, ask_high, ask_low, ask_close = execution_quotes(
        data, spec, spread, spread, spread)
    for field in (bid, high, low, close):
        assert field.tolist() == [base, base]
    for field in (ask, ask_high, ask_low, ask_close):
        assert field.tolist() == [base, base + fraction * tick]
    assert data.equals(raw)


def test_hourly_spread_at_the_open_may_differ_from_a_bar_touch():
    data = bars([[1.11380] * 4] * 3, start="2025-01-07 08:59", freq="min", spread=1)
    data.loc[1, "open"] = data.loc[1, "high"] = 1.11421
    spec = replace(market(), spread_by_hour=(1.,) * 24, spread_at_open=(19.,) * 24)
    result = run_backtest(data, strategy(-1, 1.11440), spec, BacktestConfig(real_spread=True))
    assert not result.trades
    assert result.metrics["entry_vetoes"] == {"invalid_stop": 1}
    assert result.metrics["entry_veto_examples"][0]["close_side"] == 1.11440
