import json
from types import SimpleNamespace

import pandas as pd
import pytest

from mt5_extracao.experiments.schema import digest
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

    exported = multimarket_study.build(env.db, entry, "mql5:hdk_emaatr", lambda _: None, include_observations=True)
    assert exported.pop("sha256") == digest(exported)
    observations = exported["observations"]
    assert len(observations) == sum(phase["n"] for phase in result["phase"].values())
    assert {row["stage"] for row in observations} == {"search", "validation"}
    assert all(row["available_at"] is None and row["covered"] == [] for row in observations)


def test_cli_exports_the_selected_matrix_and_refuses_to_overwrite(env, monkeypatch, tmp_path, capsys):
    from mt5_extracao import cli

    days = ("2026-08-10", "2026-09-14", "2026-09-21")
    _publish(env, [("mql5:hdk_donchian", "M1", _trades(days, 8, (-5, 20)), {}),
                   ("mql5:hdk_emaatr", "M1", _trades(days, 8, (-3, 10)), {})])
    entry = strategy_board.compute(env.db, env.config, "EURUSD")
    calls = []

    def compute(db, config, symbol, *, matrix_id=None):
        calls.append((symbol, matrix_id))
        return entry

    monkeypatch.setattr(strategy_board, "compute", compute)
    context = SimpleNamespace(db=env.db, config=env.config)
    monkeypatch.setattr(cli, "Context", lambda _: context)
    path = tmp_path / "contexto.json"
    args = ["--json", "laboratory", "multimarket-study", "--symbol", "EURUSD", "--matrix", "frozen", "--out", str(path)]
    assert cli.main(args) == cli.EXIT_OK
    result = json.loads(capsys.readouterr().out)["data"]
    assert calls == [("EURUSD", "frozen")] and result["observations"] > 0
    contents = path.read_bytes()
    document = json.loads(contents)
    assert document["sha256"] == result["study_sha256"]
    assert cli.main(args) != cli.EXIT_OK and path.read_bytes() == contents


def test_pattern_retest_uses_the_prior_frozen_channel_and_requires_consecutive_bars():
    index = pd.date_range("2026-08-17 11:00", periods=39, freq="min").append(
        pd.DatetimeIndex([pd.Timestamp("2026-08-17 12:00")]))
    frame = pd.DataFrame({"open": 100., "high": 102., "low": 98., "close": 100.}, index=index)
    frame.loc[index[36:40], ["open", "high", "low", "close"]] = [
        [101., 106., 101., 105.], [102., 105., 101., 103.], [105., 111., 105., 110.], [103., 107., 101., 102.],
    ]
    data = multimarket_study._regimes(frame, "1min")
    assert bool(data.loc[index[37], "reteste com continuação"])
    # O preço continua acima do nível rompido mesmo já estando abaixo da nova banda.
    assert not data.loc[index[37], "retorno ao canal"]
    assert bool(data.loc[index[37], multimarket_study.PATTERN_COVERAGE["retorno ao canal"]])
    falling = frame.copy()
    falling.loc[index[37], "close"] = 101
    altered = multimarket_study._regimes(falling, "1min")
    assert bool(altered.loc[index[37], "retorno ao canal"])
    assert not altered.loc[index[37], "reteste com continuação"]
    assert not data.loc[index[-1], list(multimarket_study.PATTERNS)].any()
    assert not data.loc[index[-1], list(multimarket_study.PATTERN_COVERAGE.values())].any()


def test_context_rejects_duplicate_slots_and_invalid_prices_independently_of_volume():
    index = pd.DatetimeIndex(pd.to_datetime([
        "2026-08-17 11:00", "2026-08-17 11:00", "2026-08-17 11:02",
        "2026-08-17 11:03", "2026-08-17 11:04", "2026-08-17 11:05",
        "2026-08-17 11:06", "2026-08-17 11:07", "2026-08-17 11:08",
    ]))
    frame = pd.DataFrame({"open": 100., "high": 102., "low": 98., "close": 100.}, index=index)
    frame.loc[index[-1], "low"] = float("nan")
    bars = multimarket_study._qualified_bars(multimarket_study._qualified_m1(frame), "3min")
    assert list(bars.index) == [index[3]]


def test_relative_volume_has_independent_sources_and_a_closed_candle_timestamp():
    starts = pd.date_range("2026-08-01 09:00", periods=6, freq="D")
    index = pd.DatetimeIndex([start + pd.Timedelta(minutes=offset) for start in starts for offset in range(3)])
    frame = pd.DataFrame({"open": 100., "high": 102., "low": 98., "close": 100.,
                          "tick_volume": 2., "real_volume": 5.}, index=index)
    frame.loc[index[-3:], "tick_volume"] = 6
    frame.loc[index[-3:], "real_volume"] = 10
    fourth = starts[3] + pd.Timedelta(minutes=3)
    sixth = starts[-1] + pd.Timedelta(minutes=3)
    entries = pd.DataFrame({"entry_time": [fourth, sixth, sixth + pd.Timedelta(minutes=3)],
                            "run_id": ["a"] * 3, "seq": [1, 2, 3], "segment": ["search"] * 3})
    trades = multimarket_study._contexts(frame, entries, [{"run_id": "a", "timeframe": "M3"}], None)
    assert pd.isna(trades.tick_volume.iloc[0]) and pd.isna(trades.tick_volume.iloc[2])
    assert trades.loc[1, "tick_volume"] == 3 and trades.loc[1, "real_volume"] == 2
    row = multimarket_study._observation_records(trades)[1]
    assert row["available_at"] == row["entry_at"] == sixth.isoformat()
    assert row["relative_activity"] == {"tick_volume": 3., "real_volume": 2.}
    assert row["timeframe"] == "M3"
