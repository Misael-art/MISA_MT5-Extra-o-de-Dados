import json

import pandas as pd
import pytest

from mt5_extracao.laboratory import multimarket_study, strategy_board
from mt5_extracao.robots.panel_server import PanelApp
from tests.test_campaign_presets import _publish, _trades
from tests.test_robots_batch import env  # noqa: F401


def test_cost_uses_the_previous_complete_bar_and_requires_point_for_price_ratios():
    times = pd.date_range("2026-10-01 12:00", periods=23, freq="min")
    m1 = pd.DataFrame({"open": 10., "high": 11., "low": 9., "close": 10., "spread": 2., "tick_volume": 25},
                      index=times).drop(times[21])
    m1.loc[times[20], "spread"] = 100
    trades = pd.DataFrame({"entry_time": [times[20] + pd.Timedelta(seconds=35), times[22]],
                           "entry_price": [10., 10.], "stop_price": [8., 8.], "direction": [1, 1],
                           "run_id": ["a", "a"]})
    members = [{"run_id": "a", "timeframe": "M1"}]
    result = multimarket_study._contexts(m1, trades, members, .1)
    assert result.spread_points.iloc[0] == 2
    assert result.spread_stop.iloc[0] == pytest.approx(.1) and result.spread_atr.iloc[0] == pytest.approx(.1)
    assert pd.isna(result.spread_points.iloc[1])
    unavailable = multimarket_study._contexts(m1, trades, members, None)
    assert "spread_atr" not in unavailable and "spread_stop" not in unavailable


def test_study_reuses_the_board_and_keeps_the_reserve_out(env, monkeypatch):
    days = ("2026-08-10", "2026-09-14", "2026-09-21")
    _publish(env, [("mql5:hdk_donchian", "M1", _trades(days, 8, (-5, 20)), {}),
                   ("mql5:hdk_emaatr", "M1", _trades(days, 8, (-3, 10)), {})])
    entry = strategy_board.compute(env.db, env.config, "EURUSD")
    panel = PanelApp(env.db, env.config)
    monkeypatch.setattr(panel, "_board_snapshot", lambda _: (entry, ["EURUSD"], False))
    result = panel.multimarket("EURUSD", "mql5:hdk_emaatr")
    assert json.loads(json.dumps(result, allow_nan=False))["study_sha256"] == entry["report"]["sha256"]
    assert set(result["phase"]) == {"search", "validation"}
    for phase in result["phase"].values():
        assert phase["n"] == 4 and phase["exposure"]["overlapping_entries"] == 2
        assert phase["regimes"] == [{"label": "Sem contexto", "n": 4, "net": 22.0}]
        assert phase["costs"] == {}
    assert result["marginal"]["status"] == "no_experimental_additions"
    assert not result["activation_authorized"]


def test_pattern_retest_uses_the_prior_frozen_channel_and_requires_consecutive_bars():
    index = pd.date_range("2026-08-17 11:00", periods=39, freq="min").append(
        pd.DatetimeIndex([pd.Timestamp("2026-08-17 12:00")]))
    frame = pd.DataFrame({"open": 100., "high": 102., "low": 98., "close": 100.}, index=index)
    frame.loc[index[36:40], ["open", "high", "low", "close"]] = [
        [101., 106., 101., 105.], [102., 105., 101., 103.], [105., 111., 105., 110.], [103., 107., 101., 102.],
    ]
    data = multimarket_study._regimes(frame, "1min")
    assert bool(data.loc[index[37], "reteste com continuação"])
    assert not data.loc[index[-1], list(multimarket_study.PATTERNS)].any()
