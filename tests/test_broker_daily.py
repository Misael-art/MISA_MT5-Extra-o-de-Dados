from datetime import datetime, timezone
from types import SimpleNamespace

import pandas as pd
import pytest

from mt5_extracao import broker_daily, resample
from mt5_extracao.analytics import datasets
from mt5_extracao.robots import budget, campaign
from mt5_extracao.timeframes import Timeframe
from tests.test_resample import m1_bars
from tests.test_robots_batch import env


def market_minutes():
    parts = [m1_bars(60, day + " 22:00") for day in ("2026-09-14", "2026-09-15", "2026-09-16", "2026-09-17")]
    return pd.concat(parts, ignore_index=True)


def reference(minutes, *, daily=None):
    native = resample.resample_bars(minutes, Timeframe.M1, Timeframe.D1) if daily is None else daily
    return broker_daily.Reference("MetaQuotes-Demo", minutes, native,
                                  pd.Timestamp("2026-09-14"), pd.Timestamp("2026-09-18"))


def test_daily_accepts_short_broker_sessions_and_rejects_missing_or_unexpected_m1_slots():
    minutes = market_minutes()
    # Mesmo número de barras no dia 15, mas a barra das 22:00 está ausente.
    local = minutes.drop(index=[60, 120, 180]).copy()
    extra = minutes.iloc[[60]].assign(time=pd.Timestamp("2026-09-15 23:01"))
    local = pd.concat([local, extra], ignore_index=True)
    # O histórico local e a consulta M1 admitem a lacuna do dia 16, mas o D1 nativo prova a divergência.
    broker = reference(minutes.drop(index=120), daily=reference(minutes).daily)
    built, proof = broker_daily.build(local, Timeframe.M1, broker)
    assert len(built) == 1 and built.iloc[0]["time"] == pd.Timestamp("2026-09-14")
    assert built.iloc[0]["tick_volume"] == minutes.iloc[:60]["tick_volume"].sum()
    assert proof["rejected_days"] == ["2026-09-15", "2026-09-16", "2026-09-17"]
    assert len(proof["sha256"]) == 64


def test_calendar_requests_closed_days_on_the_servers_time_axis():
    source = market_minutes()
    daily = resample.resample_bars(source, Timeframe.M1, Timeframe.D1)
    calls = []

    def rows(symbol, tf, start, end):
        calls.append((symbol, tf, start, end))
        data = daily if tf == Timeframe.D1.mt5 else source
        selected = data.loc[data["time"].between(start.replace(tzinfo=None), end.replace(tzinfo=None))]
        return selected.assign(time=selected["time"].astype("datetime64[s]"))

    read = broker_daily.from_connector(SimpleNamespace(is_initialized=True, get_rates_range=rows,
                                                        server_name=lambda: "MetaQuotes-Demo"))
    observed = read("EURUSD", Timeframe.M1, source.time.iloc[0], source.time.iloc[-1], lambda: None)
    actual, _ = broker_daily.build(source.assign(time=source["time"].astype("datetime64[ns]")), Timeframe.M1, observed)
    assert len(actual) == 3
    assert calls == [
        ("EURUSD", Timeframe.D1.mt5, datetime(2026, 9, 14, tzinfo=timezone.utc),
         datetime(2026, 9, 16, 23, 59, 59, tzinfo=timezone.utc)),
        ("EURUSD", Timeframe.M1.mt5, datetime(2026, 9, 14, 22, tzinfo=timezone.utc),
         datetime(2026, 9, 16, 23, 59, 59, tzinfo=timezone.utc)),
    ]


@pytest.mark.parametrize("gap_index", [0, 120])
def test_campaign_freezes_one_window_and_refuses_an_interior_broker_gap(env, gap_index):
    robot = env.robots("alfa")[0]
    minutes = market_minutes()
    assert env.db.save_ohlcv_data("EURUSD", Timeframe.M1.label, minutes.drop(index=gap_index))
    pairs = [(robot, {"symbol": "EURUSD", "timeframe": "M1"}),
             (robot, {"symbol": "EURUSD", "timeframe": "D1", "aggregate_from": "M1"})]
    batch = campaign.prepare(env.db, env.config, pairs,
                             read_broker_calendar=lambda *_: reference(minutes), same_native_window=True)
    entries = budget.checkpoint(env.db, batch)["plan"]["jobs"]
    daily = datasets.load(env.db, entries[1]["local_data_manifest_id"])
    proof = daily.manifest["derivation"]["aggregation"]["calendar"]
    assert proof["confirmed_days"] == 3
    if gap_index == 0:
        assert {(row["start"], row["end"]) for row in entries} == {
            ("2026-09-15T00:00:00", "2026-09-18T00:00:00")}
        assert all(not row.get("preparation_error") for row in entries)
        view = campaign.review(env.db, env.config, batch, [robot], account=None, offline=True)
        assert view["window"] == ("2026-09-15T00:00:00", "2026-09-18T00:00:00")
        assert all(row["same_native_window"] for row in view["rows"])
    else:
        assert all("2026-09-16" in row.get("preparation_error", "") for row in entries)
