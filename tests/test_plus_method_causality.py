"""As confirmações não podem mudar com cotações ainda não observadas."""
import numpy as np
import pandas as pd
import pytest

from mt5_extracao.strategies import ExitRules, get_strategy, super_atr_cross
from mt5_extracao.strategies.backtester import run_backtest
from mt5_extracao.timeframes import Timeframe
from tests.market_data import random_walk
from tests.test_backtester import bars, Manual, SPEC, CFG


def test_lost_close_does_not_backdate_exit_and_expires_pending_entry():
    frame = bars([[100, 101, 99, 100]] * 3 + [[95, 96, 94, 95]], start="2026-01-08 17:57", freq="min")
    frame.loc[3, "time"] = pd.Timestamp("2026-01-09 09:00")
    strategy = Manual(long=[0, 1], stop={0: 90, 1: 90}, rules=ExitRules(eod_exit=True))
    result = run_backtest(frame, strategy, SPEC, CFG, decision_timeframe="M1")
    trade, = result.trades
    assert trade.exit_price == 95 and trade.exit_time == frame.time[3]
    assert result.metrics["delayed_day_exits"] == 1
    assert result.metrics["entry_signals"] == 2 and result.metrics["entry_attempts"] == 1
    strategy = Manual(long=[2], stop={2: 90}, rules=ExitRules(eod_exit=True))
    expired = run_backtest(frame, strategy, SPEC, CFG, decision_timeframe="M1")
    assert not expired.trades and expired.metrics["entry_vetoes"] == {"expired_day": 1}
    strategy = Manual(long=[0], stop={0: 90}, rules=ExitRules(eod_exit=True))
    frame["time"] = pd.date_range("2026-01-08 23:57", periods=4, freq="min")
    for data in (frame.iloc[:3], frame):
        trade, = run_backtest(data, strategy, SPEC, CFG, decision_timeframe="M1").trades
        assert trade.exit_time == frame.time[2] and trade.exit_reason == "fim do dia"


def test_no_range_levels_before_completion_or_with_missing_opening_bar():
    data = bars([[100, 101, 99, 100]] * 29 + [[100, 105, 98, 100], [100, 110, 99, 108]], freq="min")
    data.attrs["bar_minutes"] = 1
    strategy = get_strategy("orb")
    full = strategy.gerar_sinais(data)
    for count in (1, 5, 23, 29, 30):
        prefix = strategy.gerar_sinais(data[:count])
        pd.testing.assert_frame_equal(prefix, full.iloc[:count])
        assert prefix.stop_long.isna().all() and prefix.target_long.isna().all()
    assert full.entry_long[30] and full.stop_long[30] == 98
    assert not strategy.gerar_sinais(data.drop(index=12)).entry_long.any()


def test_confirmation_only_closes_immediately_if_selected(monkeypatch):
    sample = bars([[101, 102, 100, 101]] * 240, freq="min")
    delta = np.full(len(sample), -1.)
    delta[12:32] = 1.
    delta[52:56] = 1.
    delta[56:60] = 0.
    delta[60:70] = 1.
    delta[70] = np.nan
    delta[100:104] = 1.
    sample = sample.drop(index=103)
    def levels(data, tf, cutoffs):
        return delta[data.index] if tf.minutes == 3 else np.zeros(len(data))
    monkeypatch.setattr(super_atr_cross, "closed_levels", levels)
    for mode in ("immediate", "persistent", "exit_only"):
        robot = get_strategy("super_atr_cross", confirmation=mode)
        robot, source = robot.for_backtest(Timeframe.M10)
        assert source is Timeframe.M1
        out = robot.gerar_sinais(sample)
        assert out.index[out.entry_long].tolist() == ([12, 52, 100] if mode == "immediate" else [19])
        assert out.index[out.entry_short].tolist() == ([32] if mode == "immediate" else [39])
        assert out.index[out.exit_short].tolist() == ([19] if mode == "persistent" else [12, 52, 100])
        assert out.index[out.exit_long].tolist() == ([39] if mode == "persistent" else [32])
    with pytest.raises(ValueError, match="cruzamento"):
        get_strategy("super_atr_cross", confirmation="maybe")


@pytest.mark.parametrize("mode", ["immediate", "persistent", "exit_only"])
@pytest.mark.parametrize("major", ["M3", "M5", "M10", "M15", "M30", "H1"])
def test_truncated_uneven_timeframes(mode, major):
    robot = get_strategy("super_atr_cross", confirmation=mode, timeframe_maior=major)
    data = random_walk(633, vol=.001, start_price=1.1, freq="1min", wick=.0001)
    full = robot.gerar_sinais(data)
    for cutoff in (241, 358, 419, 420):
        pd.testing.assert_frame_equal(full[:cutoff], robot.gerar_sinais(data[:cutoff]))

@pytest.mark.parametrize("side", (1, -1))
def test_price_target_precedes_a_later_or_equal_partial(side):
    data = bars([[100, 101, 99, 100], [100, 121, 99, 104] if side > 0 else [100, 101, 79, 96]], freq="min")
    for trigger in (1., 2.):
        rules = ExitRules(partial_r=trigger, target_r=1.)
        method = Manual(long=[0] if side > 0 else [], short=[0] if side < 0 else [],
                        stop={0: 100-10*side}, rules=rules)
        r = run_backtest(data, method, SPEC, CFG, observation_timeframe="M1")
        assert r.trades[0].pnl == 100
        assert [event["fill_volume"] for event in r.trajectory["records"] if event["fill_volume"]] == [10, 10]


def test_atr_evicts_closed_positions_and_matches_the_original_formula():
    from mt5_extracao.strategies import indicators, temporal_atr
    data = random_walk(2100, freq="1min", seed=17)
    policy = temporal_atr.AtrTemporalPolicy(max_seconds=36000, atr_base_seconds=30000, atr_min_seconds=40)
    context = temporal_atr.observations(policy, data)
    for opened in (250, 320, 575, 1000, 1547):
        start = opened - temporal_atr.ATR_SEED_BARS
        reference = indicators.atr(data.iloc[start:], temporal_atr.ATR_PERIOD)
        for step in (0, 1, 15, 16, 37, 240):
            _, meta = temporal_atr.decide(policy, 60000 * step, 0, context, opened + step,
                                         direction=1, opened_index=opened)
            assert meta["atr_baseline"] == reference.iloc[249]
            assert meta["atr_current"] == reference.iloc[250+step]
            cache = context["atr_positions"]
            assert list(cache) == [opened]
            assert len(cache[opened][1]) <= 250 + max(16, 2*(step+1))
