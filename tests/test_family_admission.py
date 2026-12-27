"""EST-LAB-01: a contagem da família descreve a barra e não recusa entrada."""
import numpy as np
import pandas as pd
import pytest

from mt5_extracao import combo_book


def _ohlc(rows):
    return pd.DataFrame({
        "time": pd.date_range("2024-06-03 10:00", periods=len(rows), freq="5min"),
        "open": [row[2] for row in rows], "high": [row[0] for row in rows],
        "low": [row[1] for row in rows], "close": [row[2] for row in rows],
    })


def _trend():
    return _ohlc([(100 + i + 0.01, 100 + i - 0.01, 100 + i) for i in range(20)])


def _signal(long, short):
    return pd.DataFrame({"entry_long": [False, long], "entry_short": [False, short]})


def test_count_follows_declared_family_order_and_leaves_signals_unchanged():
    signals = {
        "pullback": _signal(False, True),
        "ema_atr": _signal(True, False),
        "donchian": _signal(True, False),
        "madrid": _signal(False, False),
        "orb": _signal(True, True),
        "failed_breakout": _signal(True, False),
    }
    before = {key: frame.copy() for key, frame in signals.items()}
    count = combo_book.family_admission(_trend(), signals, **combo_book.DECLARED_REGIME)
    assert count.regime == "tendência"
    assert count.armed == combo_book.TREND
    assert count.long_keys == ("donchian", "ema_atr")
    assert count.short_keys == ("pullback",)
    assert count.long_count == 2 and count.short_count == 1
    assert count.opened_together is None
    for key, frame in signals.items():
        pd.testing.assert_frame_equal(frame, before[key])


def test_book_measures_are_copied_and_do_not_drop_requests():
    signals = {"squeeze": _signal(True, False), "donchian": _signal(True, True)}
    quiet = _ohlc([(100.02, 99.99, 100)] * 20)
    count = combo_book.family_admission(
        quiet, signals, **combo_book.DECLARED_REGIME,
        book={"opened_together": 4, "max_open_positions": 6, "blocked_by_cap": 2})
    assert count.regime == "compressão"
    assert count.long_keys == ("squeeze",) and count.short_keys == ()
    assert count.opened_together == 4
    assert count.max_open_positions == 6
    assert count.blocked_by_cap == 2
    assert bool(signals["donchian"]["entry_long"].iloc[-1])


def test_incomplete_window_and_bad_book_stay_visible():
    with pytest.raises(ValueError, match="Janela incompleta"):
        combo_book.family_admission(_trend().iloc[:5], {}, **combo_book.DECLARED_REGIME)
    with pytest.raises(ValueError, match="Bloqueio por teto"):
        combo_book.family_admission(
            _trend(), {}, **combo_book.DECLARED_REGIME,
            book={"opened_together": 0, "max_open_positions": 0, "blocked_by_cap": -1})


def test_count_does_not_send_orders():
    source = (combo_book.__file__)
    text = open(source, encoding="utf-8").read()
    assert "order_send" not in text and "OrderSend" not in text


@pytest.mark.parametrize("dtype", [object, bool, "boolean"])
@pytest.mark.parametrize("buy", [True, False])
def test_last_bar_uses_only_real_booleans(dtype, buy):
    frame = pd.DataFrame(
        {"entry_long": [not buy, buy], "entry_short": [buy, not buy]}, dtype=dtype)
    before = frame.copy()
    count = combo_book.family_admission(
        _trend(), {"ema_atr": frame}, **combo_book.DECLARED_REGIME)
    assert count.long_keys == (("ema_atr",) if buy else ())
    assert count.short_keys == (() if buy else ("ema_atr",))
    pd.testing.assert_frame_equal(frame, before)


@pytest.mark.parametrize("column", ["entry_long", "entry_short"])
@pytest.mark.parametrize("invalid", [
    0, 1, "False", None, float("nan"), pd.NA, type("bool_", (), {})(),
])
def test_invalid_flag_is_never_treated_as_a_direction(column, invalid):
    frame = pd.DataFrame(
        {"entry_long": [np.bool_(False)], "entry_short": [np.bool_(True)]}, dtype=object)
    frame.at[0, column] = invalid
    with pytest.raises(ValueError, match="entrada de madrid"):
        combo_book.family_admission(
            _trend(), {"madrid": frame}, **combo_book.DECLARED_REGIME)
