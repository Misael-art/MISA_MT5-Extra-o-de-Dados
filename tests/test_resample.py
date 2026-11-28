"""T11.1: montar um timeframe maior a partir de uma base menor, com as regras conferidas contra o MT5."""
import pandas as pd
import pytest

from mt5_extracao import cli, resample
from mt5_extracao.database_manager import DatabaseManager
from mt5_extracao.timeframes import Timeframe, parse_local


def m1_bars(n=30, start="2026-09-14 09:00:00"):
    times = pd.date_range(start, periods=n, freq="1min")
    close = [100.0 + i for i in range(n)]
    return pd.DataFrame({"time": times, "open": [c - 0.5 for c in close], "high": [c + 1 for c in close],
                         "low": [c - 1 for c in close], "close": close, "tick_volume": [10 + i for i in range(n)],
                         "spread": [5 + (i % 4) for i in range(n)], "real_volume": [i for i in range(n)]})


@pytest.fixture
def db(tmp_path):
    return DatabaseManager(db_type="sqlite", db_path=str(tmp_path / "db.sqlite"))


def test_bars_follow_the_rules_measured_on_metatrader():
    built = resample.resample_bars(m1_bars(), Timeframe.M1, Timeframe.M5)
    assert len(built) == 6 and list(built["time"].dt.strftime("%H:%M")) == ["09:00", "09:05", "09:10", "09:15", "09:20",
                                                                            "09:25"]
    first = built.iloc[0]
    assert (first["open"], first["high"], first["low"], first["close"]) == (99.5, 105.0, 99.0, 104.0)
    assert first["tick_volume"] == 10 + 11 + 12 + 13 + 14 and first["real_volume"] == 0 + 1 + 2 + 3 + 4
    assert first["spread"] == 5 and built.iloc[1]["spread"] == 5        # o MENOR spread das barras que a formam
    assert list(built.columns) == list(resample.COLUMNS)


def test_gaps_and_partial_bars_are_kept_like_metatrader_does():
    bars = m1_bars(12).drop(index=[2, 3, 4, 5, 6, 7])         # mercado parado de 09:02 a 09:07
    built = resample.resample_bars(bars, Timeframe.M1, Timeframe.M5)
    assert list(built["time"].dt.strftime("%H:%M")) == ["09:00", "09:05", "09:10"]
    assert built.iloc[0]["close"] == 101.0 and built.iloc[1]["open"] == 107.5       # barras com menos minutos
    unordered = m1_bars(10).sample(frac=1, random_state=3)
    assert resample.resample_bars(unordered, Timeframe.M1, Timeframe.M5).equals(
        resample.resample_bars(m1_bars(10), Timeframe.M1, Timeframe.M5))
    hourly = resample.resample_bars(m1_bars(150, "2026-09-14 22:30:00"), Timeframe.M1, Timeframe.H1)
    assert list(hourly["time"].dt.strftime("%d %H:%M")) == ["14 22:00", "14 23:00", "15 00:00"]
    daily = resample.resample_bars(m1_bars(150, "2026-09-14 22:30:00"), Timeframe.M1, Timeframe.D1)
    assert list(daily["time"].dt.strftime("%Y-%m-%d %H:%M")) == ["2026-09-14 00:00", "2026-09-15 00:00"]
    assert resample.resample_bars(m1_bars(0), Timeframe.M1, Timeframe.M5).empty


@pytest.mark.parametrize(("base", "target"), [
    ("M1", "M7"), ("M1", "M9"), ("M5", "M25"), ("M10", "M40"), ("M15", "M45"), ("H1", "H5"),
])
def test_complete_aggregation_matches_independent_ohlcv_over_a_full_broker_day(base, target):
    source, period = parse_local(base), parse_local(target)
    minute = m1_bars(1440, start="2026-09-14")
    bars = minute if base == "M1" else resample.resample_bars(minute, Timeframe.M1, source)
    built = resample.resample_bars(bars, source, period, complete_only=True)
    expected = []
    for offset in range(0, 1440 - period.minutes + 1, period.minutes):
        group = minute.iloc[offset:offset + period.minutes]
        expected.append([group.time.iloc[0], group.open.iloc[0], group.high.max(), group.low.min(),
                         group.close.iloc[-1], group.tick_volume.sum(), group.spread.min(), group.real_volume.sum()])
    pd.testing.assert_frame_equal(built, pd.DataFrame(expected, columns=resample.COLUMNS), check_dtype=False)


def test_complete_aggregation_rejects_gaps_duplicates_bad_prices_and_day_tail():
    source, target = Timeframe.M1, parse_local("M7")
    bars = m1_bars(1448, start="2026-09-14")
    bars.loc[21, "high"] = bars.loc[21, "low"] - 1
    bars.loc[28, "real_volume"] = None
    bars = pd.concat([bars.drop(index=7), bars.iloc[[14]]], ignore_index=True)
    built = resample.resample_bars(bars, source, target, complete_only=True).set_index("time")
    assert len(built) == 203  # 205 no primeiro dia, menos três recusadas, mais uma no segundo
    assert built.index[-2:].tolist() == list(pd.to_datetime(["2026-09-14 23:48", "2026-09-15 00:00"]))
    assert pd.isna(built.loc["2026-09-14 00:28", "real_volume"])


def test_all_scope_uses_finest_divisor_and_retains_existing_series():
    inventory = [{"symbol": "A", "timeframe": tf, "rows": 1440} for tf in ("M2", "M5", "M30")] + [
        {"symbol": "B", "timeframe": "M1", "rows": 1440}]
    series = resample.backtest_series(inventory[:1], inventory, [parse_local("M70")])
    by_tf = {parse_local(item["timeframe"]).name: item for item in series}
    assert all(item["symbol"] == "A" for item in series)
    assert by_tf["M30"] == inventory[2]
    assert by_tf["M10"]["aggregate_from"] == by_tf["M70"]["aggregate_from"] == "M2"
    assert by_tf["M15"]["aggregate_from"] == "M5" and "M7" not in by_tf


@pytest.mark.parametrize("source, target, text", [
    (Timeframe.M5, Timeframe.M1, "só dá para montar um timeframe maior"),
    (Timeframe.M5, Timeframe.M5, "não é maior"),
    (Timeframe.M2, Timeframe.M5, "não é múltiplo"),
    (Timeframe.H1, Timeframe.W1, "calendário da corretora"),
    (Timeframe.D1, Timeframe.MN1, "calendário da corretora"),
])
def test_impossible_pairs_are_refused_with_the_reason(source, target, text):
    with pytest.raises(ValueError, match=text):
        resample.check_pair(source, target)


def test_resample_symbol_saves_marks_the_origin_and_is_repeatable(db):
    db.save_ohlcv_data("EURUSD", Timeframe.M1.label, m1_bars(120))
    summary = resample.resample_symbol(db, "EURUSD", Timeframe.M1, [Timeframe.M5, Timeframe.H1])
    assert [(r["timeframe"], r["bars"], r["source_bars"]) for r in summary] == [("M5", 24, 120), ("H1", 2, 120)]
    saved = db.load_ohlcv("EURUSD", Timeframe.M5.label)
    assert len(saved) == 24 and saved.iloc[0]["spread"] == 5 and float(saved.iloc[-1]["close"]) == 219.0
    assert resample.origins(db) == {("EURUSD", "M5"): "M1", ("EURUSD", "H1"): "M1"}
    resample.resample_symbol(db, "EURUSD", Timeframe.M1, [Timeframe.M5])           # rodar de novo não duplica
    assert len(db.load_ohlcv("EURUSD", Timeframe.M5.label)) == 24
    db.save_ohlcv_data("EURUSD", Timeframe.M1.label, m1_bars(5, "2026-09-14 11:00:00"))
    resample.resample_symbol(db, "EURUSD", Timeframe.M1, [Timeframe.M5])           # base cresceu: a série acompanha
    assert len(db.load_ohlcv("EURUSD", Timeframe.M5.label)) == 25
    with pytest.raises(ValueError, match="mt5x extract --symbols PETR4 --tf M1"):
        resample.resample_symbol(db, "PETR4", Timeframe.M1, [Timeframe.M5])
    assert resample.origins(DatabaseManager(db_type="sqlite", db_path=db.db_path + ".novo")) == {}


def test_cli_resample_and_tables(tmp_path, capsys, db):
    db.save_ohlcv_data("EURUSD", Timeframe.M1.label, m1_bars(120))
    cfg = tmp_path / "config.ini"
    cfg.write_text(f"[DATABASE]\ntype = sqlite\npath = {tmp_path / 'db.sqlite'}\n", encoding="utf-8")
    args = ["--config", str(cfg)]
    assert cli.main(args + ["resample", "--symbols", "EURUSD", "--base", "M1", "--tf", "M5,M15"]) == cli.EXIT_OK
    out = capsys.readouterr().out
    assert "EURUSD M5: 24 barras montadas de 120 barras M1" in out and "EURUSD M15: 8 barras" in out
    assert cli.main(args + ["tables"]) == cli.EXIT_OK
    out = capsys.readouterr().out
    assert out.count("(montada a partir de M1)") == 2
    assert cli.main(args + ["resample", "--symbols", "EURUSD,XPTO", "--base", "M1", "--tf", "H1"]) == cli.EXIT_FAIL
    assert "XPTO: Não há barras M1" in capsys.readouterr().out
    assert cli.main(args + ["resample", "--symbols", "EURUSD", "--base", "M5", "--tf", "M1"]) == cli.EXIT_USAGE
