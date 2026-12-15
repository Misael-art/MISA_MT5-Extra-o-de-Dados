import numpy as np
import pandas as pd
import pytest

from mt5_extracao import timeframes
from mt5_extracao.strategies import get_strategy
from mt5_extracao.strategies.backtester import BacktestConfig, SymbolSpec, run_backtest
from mt5_extracao.strategies.super_atr_cross import PAIRS, closed_levels, resolve_backtest
from tests.market_data import random_walk
from tests.test_mt5_plus_studies import _bars, env  # noqa: F401


def test_requested_pairs_and_synthetic_m1_input():
    actual = {tf.minutes: lower.minutes for tf, lower in PAIRS.items()}
    assert actual == {60: 20, 30: 10, 15: 5, 10: 3, 5: 2, 3: 1}
    strategy, tf = resolve_backtest(get_strategy("super_atr_cross"), timeframes.Timeframe.M10)
    assert tf == timeframes.Timeframe.M1 and strategy.major == timeframes.Timeframe.M10
    with pytest.raises(ValueError, match="Escolha H1"):
        resolve_backtest(get_strategy("super_atr_cross"), timeframes.Timeframe.H4)
    m1 = _bars(32, "1min").drop(index=3).reset_index(drop=True)
    closes = m1["time"] + pd.Timedelta(minutes=1)
    line = closed_levels(m1, timeframes.Timeframe.M3, closes)
    assert np.isnan(line[closes.dt.minute.isin([6, 7, 8])]).all()


def test_equality_gap_and_opposite_signal(monkeypatch):
    from mt5_extracao.strategies import super_atr_cross
    m1 = _bars(300, "1min").drop(index=201).reset_index(drop=True)
    fast = np.full(len(m1), -1.0)
    fast[10:12] = 0
    fast[12:18] = 1
    fast[18:22] = 0
    fast[22:100] = -1
    fast[200:] = 1
    fast[199] = np.nan
    slow = np.zeros(len(m1))
    monkeypatch.setattr(super_atr_cross, "closed_levels", lambda _, tf, cut: fast if tf.minutes == 3 else slow)
    strategy = get_strategy("super_atr_cross", timeframe_maior="M10")
    data = strategy.gerar_sinais(m1)
    assert data.index[data.entry_long].tolist() == [12]
    assert data.index[data.entry_short].tolist() == [22]
    assert data.entry_long.equals(data.exit_short) and data.entry_short.equals(data.exit_long)

    spec = SymbolSpec(point=.00001, tick_value=1, volume_min=.01, volume_step=.01, spread_points=20)
    result = run_backtest(m1, strategy, spec, BacktestConfig(commission_per_lot=3.5, slippage_points=1))
    buy, sell = result.trades
    assert buy.direction == 1 and sell.direction == -1
    assert buy.entry_time == m1.time.iloc[13]
    assert buy.exit_time == sell.entry_time == m1.time.iloc[23]
    assert buy.exit_reason == "sinal de saída" and sell.exit_reason == "fim dos dados"
    assert buy.r_multiple is None and sell.stop_price is None and buy.volume == sell.volume == .01
    assert result.metrics["total_r"] is None and result.metrics["position_sizing"] == "fixed_lots"


def test_causal_signal_is_unchanged_when_future_bars_are_hidden():
    strategy = get_strategy("super_atr_cross", timeframe_maior="M15")
    m1 = random_walk(1200, vol=.001, start_price=1.1, freq="1min", wick=.0001)
    complete = strategy.gerar_sinais(m1)
    partial = strategy.gerar_sinais(m1.iloc[:570])
    pd.testing.assert_frame_equal(complete.iloc[:570], partial)
    assert complete.entry_long.any() and complete.entry_short.any()


def test_catalog_and_plus_backtest_work_from_m1_only(env):
    client, ctx = env()
    ctx.db.save_ohlcv_data("EURUSD", timeframes.Timeframe.M1.label, random_walk(520, vol=.001, start_price=1.1, freq="1min", wick=.0001))
    ctx.db.save_symbol_spec("EURUSD", dict(point=.00001, digits=5, tick_size=.00001, tick_value=1,
        volume_min=.01, volume_step=.01, volume_max=100, contract_size=100000, currency_profit="USD", spread=10))
    catalog = client.get("/api/backtests/strategies").json()
    info = next(s for s in catalog["items"] if s["key"] == "super_atr_cross")
    assert info["source_timeframe"] == "M1" and "M10" in info["timeframes"]
    res = client.post("/api/backtests/strategy", json={"strategy": info["key"], "symbol": "EURUSD", "timeframe": "M10"})
    assert res.status_code == 200, res.text
    assert res.json()["metrics"]["source_timeframe"] == "M1"
    assert res.json()["metrics"]["fixed_lots"] == .01

    saved = client.post("/api/robots/python:super_atr_cross/backtest",
                        json={"symbol": "EURUSD", "timeframe": "M10", "period": "Tudo"})
    assert saved.status_code == 200, saved.text
    run = saved.json()["run"]
    assert run["timeframe"] == "M10"
    assert run["metrics"]["trades"] == res.json()["metrics"]["trades"]
    assert run["metrics"]["risk_per_trade"] is None
    assert run["metrics"]["source_timeframe"] == "M1"
    assert run["metrics"]["data_manifest_id"]
    from mt5_extracao.trade_analytics import ledger
    from mt5_extracao.trade_analytics.trajectories import store
    assert run["metrics"]["trades"] > 0
    trades = ledger.load(ctx.db, run_id=run["run_id"])
    assert len(trades) == run["metrics"]["trades"] and set(trades.timeframe) == {"M1"}
    assert store.load(ctx.db, run["run_id"])


def test_live_route_reads_only_the_connected_terminal_and_respects_session(env, monkeypatch):
    client, ctx = env()
    route = "/api/robots/super-atr/signals?symbol=EURUSD&timeframe=M15"
    assert client.get(route).json()["state"] == "terminal_indisponivel"
    bars = random_walk(520, vol=.001, start_price=1.1, freq="1min", wick=.0001)

    def rates(symbol, timeframe, count):
        assert symbol == "EURUSD" and timeframe == timeframes.Timeframe.M1.mt5
        return bars.tail(count)

    monkeypatch.setattr(ctx.gateway, "account_identity", lambda: (1, "Demo"))
    monkeypatch.setattr(ctx.gateway, "rates", rates)
    monkeypatch.setattr(ctx, "_db", None)
    data = client.get(route).json()
    assert data["source"] == "terminal" and data["events"] and data["minor"] == "M5"
    assert client.get(route.replace("M15", "H4")).status_code == 400
    client.headers.clear()
    assert client.get(route).status_code == 403


@pytest.mark.parametrize("major,minor", list(PAIRS.items()), ids=[tf.name for tf in PAIRS])
def test_each_super_atr_pair_uses_independent_closed_grids_and_next_m1(major, minor):
    from mt5_extracao.strategies.super_atr_cross import levels
    m1 = random_walk(4320, vol=.001, start_price=1.1, freq="1min", wick=.0001)
    strategy = get_strategy("super_atr_cross", timeframe_maior=major.name)
    cutoffs = m1.time + pd.Timedelta(minutes=1)
    # Cada grade tem origem no M1. A incomensurabilidade de M10/M3 e M5/M2 é intencional.
    for period in (major, minor):
        span = f"{period.minutes}min"
        grouped = m1.set_index("time").resample(span, label="right", closed="left")
        bars = grouped.agg({"open": "first", "high": "max", "low": "min", "close": "last"})
        expected = pd.Series(levels(bars), index=bars.index).reindex(pd.DatetimeIndex(cutoffs).floor(span))
        np.testing.assert_allclose(closed_levels(m1, period, cutoffs), expected.to_numpy(), rtol=0, atol=0)
    signals = strategy.gerar_sinais(m1)
    edges = signals.index[signals.entry_long | signals.entry_short]
    assert signals.entry_long.any() and signals.entry_short.any()
    assert signals.exit_long.equals(signals.entry_short) and signals.exit_short.equals(signals.entry_long)
    first = next(n for n in edges if n >= 180)
    pd.testing.assert_frame_equal(signals.iloc[:first + 1], strategy.gerar_sinais(m1.iloc[:first + 1]))
    spec = SymbolSpec(point=.00001, tick_value=1, volume_min=.01, volume_step=.01, spread_points=20)
    result = run_backtest(m1, strategy, spec, BacktestConfig(commission_per_lot=3.5, slippage_points=1))
    assert [t.entry_time for t in result.trades] == [m1.time.iloc[n + 1] for n in edges if n + 1 < len(m1)]
    assert all(prev.exit_time == nxt.entry_time and prev.direction == -nxt.direction
               for prev, nxt in zip(result.trades, result.trades[1:]))
