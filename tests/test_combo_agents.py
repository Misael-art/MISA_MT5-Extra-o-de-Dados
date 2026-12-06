"""AGT-REG-01, AGT-CUSTO-01, AGT-FALHO-01, AGT-PREG-01 e AGT-SAIDA-01 sem MT5 real."""
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from mt5_extracao import combo_book, instrument_dossier
from mt5_extracao.database_manager import DatabaseManager
from mt5_extracao.laboratory import ultra, ultra_catalog, ultra_evidence
from mt5_extracao.robots import agent_profile
from mt5_extracao.strategies import get_strategy
from tests.market_data import ohlc_from_close


def _ohlc(rows, start="2024-06-03 10:00"):
    return pd.DataFrame({
        "time": pd.date_range(start, periods=len(rows), freq="5min"),
        "open": [row[2] for row in rows], "high": [row[0] for row in rows],
        "low": [row[1] for row in rows], "close": [row[2] for row in rows],
    })


def _flat(close, high, low, n=20):
    return _ohlc([(high, low, close)] * n)


def test_regime_arms_one_family_on_closed_bars():
    limits = combo_book.DECLARED_REGIME
    trend = _ohlc([(100 + i + 0.01, 100 + i - 0.01, 100 + i) for i in range(20)])
    lateral = _ohlc([(100.01, 99.99, 100) if i % 2 == 0 else (110.01, 109.99, 110) for i in range(18)]
                    + [(100.01, 99.99, 100), (100.01, 99.99, 100)])
    quiet = _flat(100, 100.02, 99.99)
    assert combo_book.classify_regime(trend, **limits) == "tendência"
    assert combo_book.classify_regime(lateral, **limits) == "lateral"
    assert combo_book.classify_regime(quiet, **limits) == "compressão"
    trend_keys = combo_book.eligible(trend, **limits)
    range_keys = combo_book.eligible(lateral, **limits)
    squeeze_keys = combo_book.eligible(quiet, **limits)
    assert trend_keys == frozenset(combo_book.TREND)
    assert range_keys.isdisjoint(trend_keys)
    assert range_keys == frozenset(combo_book.RANGE)
    assert squeeze_keys == frozenset(combo_book.COMPRESSION) == {"squeeze"}
    assert combo_book.armed_keys("outra") == frozenset()
    with pytest.raises(ValueError, match="Janela incompleta"):
        combo_book.classify_regime(trend.iloc[:5], **limits)
    armed = pd.DataFrame({"entry_long": [True], "entry_short": [False]})
    blocked = combo_book.disarm(armed, allowed=False)
    assert not blocked["entry_long"].any() and armed["entry_long"].iloc[0]


def test_cost_gate_uses_declared_clock_and_refuses_missing_spread():
    hours = [None] * 24
    hours[9] = 5.0
    hours[12] = 1.0
    clock = {"time_basis": "broker", "offset_state": "declared", "broker_utc_offset": -3}
    blocked = combo_book.judge_cost(hours, hour_utc=12, clock=clock, stop=3)
    assert (blocked.hour, blocked.basis, blocked.allow) == (9, "broker", False)
    assert blocked.reason == combo_book.CONSUMES_STOP
    hours[9] = 1.0
    allowed = combo_book.judge_cost(hours, hour_utc=12, clock=clock, stop=3)
    assert (allowed.hour, allowed.basis, allowed.allow, allowed.reason) == (9, "broker", True, "")
    utc = combo_book.judge_cost(hours, hour_utc=12, clock={"time_basis": "broker", "offset_state": "estimated",
                                                           "broker_utc_offset": -3}, stop=3)
    assert (utc.hour, utc.basis, utc.allow) == (12, "UTC", True)
    bare = combo_book.judge_cost([None] * 24, hour_utc=12, clock=clock, stop=3)
    assert bare.allow is False and bare.reason == combo_book.NO_SPREAD
    assert combo_book.judge_cost(None, hour_utc=12, clock=None, stop=3).reason == combo_book.NO_SPREAD
    hours[9] = 3.0
    assert combo_book.judge_cost(hours, hour_utc=12, clock=clock, stop=3).allow is False


def test_failed_breakout_enters_on_return_and_existing_breakouts_remain():
    rows = [(10, 9, 9.5)] * 3
    rows += [(11.2, 10.5, 11), (12.0, 11.0, 11.5), (11.5, 9.5, 10)]
    sig = get_strategy("failed_breakout", entry_period=3).gerar_sinais(_ohlc(rows))
    assert not sig["entry_long"].any()
    assert list(sig.index[sig["entry_short"]]) == [5]
    assert sig.loc[5, "stop_short"] == 12
    down = [(10, 9, 9.5)] * 3 + [(9.5, 8.8, 8.9), (9.2, 8.0, 8.5), (10.2, 9.2, 9.5)]
    long_sig = get_strategy("failed_breakout", entry_period=3).gerar_sinais(_ohlc(down))
    assert list(long_sig.index[long_sig["entry_long"]]) == [5]
    assert long_sig.loc[5, "stop_long"] == 8.0

    warm = _ohlc([(100.5, 99.5, 100)] * 20, start="2024-06-03 09:00")
    day = _ohlc([(101, 99, 100)] * 6 + [(104, 102, 103), (105, 103, 104), (102, 99.5, 100)],
                start="2024-06-04 09:00")
    frame = pd.concat([warm, day], ignore_index=True)
    failed = get_strategy("failed_breakout", entry_period=500, range_minutes=30).gerar_sinais(frame)
    orb = get_strategy("orb", range_minutes=30, min_range_atr=0).gerar_sinais(frame)
    assert not failed["entry_short"].iloc[20:28].any() and not failed["entry_long"].iloc[20:28].any()
    assert failed.loc[28, "entry_short"] and failed.loc[28, "stop_short"] == 105
    assert not failed.loc[28, "entry_long"]
    assert orb.loc[26, "entry_long"] and not orb.loc[26, "entry_short"]

    up = ohlc_from_close(np.concatenate([np.full(250, 100.0) + np.sin(np.arange(250)),
                                         100 + np.cumsum(np.full(200, 0.8))]))
    assert get_strategy("donchian").gerar_sinais(up)["entry_long"].iloc[250:].any()
    calm = 100 + 0.05 * np.sin(np.arange(200))
    breakout = calm[-1] + np.cumsum(np.full(40, 0.6))
    squeeze_bars = ohlc_from_close(np.concatenate([np.full(100, 100.0) + np.sin(np.arange(100)) * 3,
                                                   calm, breakout]), wick=0.3)
    assert get_strategy("squeeze").gerar_sinais(squeeze_bars)["entry_long"].iloc[300:].any()


def test_catalog_hides_failed_breakout_until_the_exact_triad_exists():
    catalog = ultra_catalog.catalog()
    row = next(item for item in catalog["strategies"] if item["key"] == "failed_breakout")
    assert not catalog["unmapped"]
    assert row["market_triad"] == "sem evidência" and row["name_list_grants_support"] is False
    assert row["full_reference_execution"] is False
    assert not ultra_catalog.physical_signal_supported("failed_breakout")
    assert "failed_breakout" not in ultra.SIGNALS
    assert ultra.SIGNALS == ("donchian", "s09_reference", "pattern_definition")
    assert ultra.capabilities()["management"] == ["fixed_stop_target", "breakeven"]
    assert "combo_book" not in Path(ultra.__file__).read_text(encoding="utf-8")
    seeded = ultra_evidence.evidence_for(
        "failed_breakout", "fita-sintetica", "M1", account_mode="hedging", cost="gestao_fixa_sintetica")
    assert seeded["state"] == "sem evidência"
    donchian = ultra_evidence.evidence_for(
        "donchian", "fita-sintetica", "M1", account_mode="hedging", cost="gestao_fixa_sintetica")
    assert donchian["state"] == "evidência"
    with pytest.raises(ValueError, match="Ultra sem evidência da tríade"):
        ultra_evidence.export_name("failed_breakout", "EURUSD", "M1")
    with pytest.raises(ValueError, match="Ultra sem evidência da tríade"):
        ultra_evidence.export_name("agt_saida", "EURUSD", "M1")


def test_symbol_session_phases_and_time_exit_do_not_choose_a_direction(tmp_path):
    db = DatabaseManager(db_path=str(tmp_path / "combo.db"))
    instrument_dossier.save(db, "COM", session_start="08:00", session_end="17:00")
    phase, window = combo_book.session_phase(db, "COM", "2024-01-02 08:15", **combo_book.DECLARED_PHASE)
    assert window == ("08:00", "17:00")
    assert phase.phase == "impulso" and phase.allow_entry and phase.direction is None
    midday, _ = combo_book.session_phase(db, "COM", "2024-01-02 12:00", **combo_book.DECLARED_PHASE)
    assert midday.phase == "miolo" and not midday.allow_entry and not midday.flatten
    close, _ = combo_book.session_phase(db, "COM", "2024-01-02 16:45", **combo_book.DECLARED_PHASE)
    assert close.phase == "zeragem" and close.flatten and not close.allow_entry and close.direction is None
    outside, _ = combo_book.session_phase(db, "COM", "2024-01-02 17:30", **combo_book.DECLARED_PHASE)
    assert outside.phase == "fora" and not outside.allow_entry
    fallback, fallback_window = combo_book.session_phase(db, "SEM", "2024-01-02 08:15", **combo_book.DECLARED_PHASE)
    assert fallback_window == ("09:00", "18:30") and fallback.phase == "fora"
    assert combo_book.session_end_for(db, "SEM") == "18:30"

    hold = combo_book.judge_exit(bars_in_trade=5, max_bars=5, bar_time="2024-01-02 18:30",
                                 session_end="18:30", daily_loss_pct=2.9, daily_loss_cap=3)
    assert hold.reasons == () and hold.direction is None and not hold.flatten
    timed = combo_book.judge_exit(bars_in_trade=6, max_bars=5, bar_time="2024-01-02 12:00",
                                  session_end=combo_book.session_end_for(db, "SEM"),
                                  daily_loss_pct=0, daily_loss_cap=3)
    assert timed.reasons == ("time_exit",) and timed.direction is None
    session = combo_book.judge_exit(bars_in_trade=1, max_bars=10, bar_time="2024-01-02 18:31",
                                    session_end="18:30", daily_loss_pct=0, daily_loss_cap=3)
    assert session.reasons == ("session_exit",) and session.flatten and session.direction is None
    loss = combo_book.judge_exit(bars_in_trade=1, max_bars=10, bar_time="2024-01-02 12:00",
                                 session_end="18:30", daily_loss_pct=3, daily_loss_cap=3)
    assert loss.reasons == ("daily_loss",) and loss.direction is None
    assert combo_book.exit_declaration() == {"exits": ["time_exit", "session_exit"], "entries": []}

    class Robot:
        manifest = {"contract": 2, "profile": {"engine": "mt5x_combo", "entries": [],
                    "exits": ["time_exit", "session_exit"], "filters": [], "adapter": ""}}

    assert agent_profile.ready(Robot()) is False


def test_new_modules_do_not_send_orders_or_rewrite_existing_signals():
    root = Path(__file__).parents[1] / "mt5_extracao"
    for name in ("combo_book.py", "strategies/failed_breakout.py"):
        text = (root / name).read_text(encoding="utf-8")
        assert "order_send" not in text and "OrderSend" not in text
    bars = ohlc_from_close(np.linspace(100, 110, 80))
    before = get_strategy("donchian").gerar_sinais(bars)
    combo_book.judge_cost([1.0] * 24, hour_utc=12, clock=None, stop=2)
    after = get_strategy("donchian").gerar_sinais(bars)
    pd.testing.assert_frame_equal(before, after)
