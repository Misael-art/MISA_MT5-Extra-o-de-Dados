"""UX-01 · recorte da conta gravada e referências de calendário."""
import configparser
import datetime as dt

import pytest

from mt5_extracao.api import calendar_view, performance_view
from mt5_extracao.api.studies import StudyError
from tests.test_mt5_plus_account_facts import _qa_pair


def epoch(iso):
    return int(dt.datetime.fromisoformat(iso).replace(tzinfo=dt.timezone.utc).timestamp())


def account(*entries):
    rows = []
    for i, (at, result) in enumerate(entries):
        for j, deal in enumerate(_qa_pair(profit=result + 2)):
            rows.append({**deal, "ticket": 2*i+j+1, "position_id": i+1, "time": epoch(at) - (1-j)*1200,
                         "magic": [0, 7, 23][i % 3], "symbol": ["EURUSD", "GBPUSD"][i % 2]})
    return {"deals": rows, "account": {"login": 42, "server": "QA-SINTETICO"}}


def config(offset):
    cfg = configparser.ConfigParser()
    cfg.read_dict({"APP": {"broker_utc_offset": str(offset)}})
    return cfg


@pytest.mark.parametrize("offset", [0, -3, 5.75])
def test_server_midnight_and_year_use_written_server_time(offset):
    cfg = config(offset)
    facts = account(("2026-12-31T23:50", -7), ("2027-01-01T00:11", 100))
    now = epoch("2027-01-01T00:10") - offset*3600
    for period in ("today", "year"):
        view = performance_view.performance(cfg, facts, period=period, now=now)
        assert view["window"]["start"] == epoch("2027-01-01T00:00")
        assert view["window"]["end"] == epoch("2027-01-01T00:10")
        assert view["summary"]["n"] == 0 and view["summary"]["drawdown_trade_money"] is None
        assert view["cards"]["drawdown_current_money"] is None
    for period in ("24h", "365"):
        view = performance_view.performance(cfg, facts, period=period, now=now)
        assert view["summary"]["n"] == 1 and view["summary"]["net"] == -7
    assert performance_view.performance(cfg, facts, days=1, now=now)["summary"]["net"] == -7
    assert performance_view.performance(cfg, facts, period="0", now=now)["summary"]["n"] == 2


def test_rolling_week_and_full_reference_close_separately():
    entries = [(f"2026-12-{day:02d}T13:20", net) for day, net in zip(
        [1, 2, 3, 4, 7, 8, 9, 10, 11, 14, 15, 16, 17, 18, 18],
        [20, -12, 0, 35, -18, 15, -6, 17, 8, -20, 14, 6, -11, 12, -7], strict=True)]
    facts = account(*entries)
    args = {"period": "7", "now": epoch("2026-12-20T21:40")}
    perf = performance_view.performance(config(0), facts, **args)
    cal = calendar_view.calendar(facts, config=config(0), **args)
    assert perf["window"] == cal["window"]
    assert perf["operations_digest"] == cal["operations_digest"]
    assert perf["deals"] == cal["deals"] == 30
    assert perf["summary"]["net"] == cal["selection"]["net"] == -6
    assert perf["summary"]["n"] == cal["selection"]["n"] == 6
    assert perf["daily"] == cal["selection"]["days"]
    month = cal["months"][0]
    assert (month["n"], month["net"], month["days"]) == (15, 53, 14)
    assert (month["positive_days"], month["negative_days"], month["zero_days"]) == (8, 5, 1)
    assert cal["years"][0]["zero_days"] == 1
    for origin in ("manual", "automático"):
        view = performance_view.performance(config(0), facts, origin=origin, **args)
        filtered = calendar_view.calendar(facts, origin=origin, config=config(0), **args)
        assert view["summary"]["net"] == filtered["selection"]["net"] == (-31 if origin == "manual" else 25)


def test_partial_day_and_entry_grouping_never_expand_the_selection():
    facts = account(("2026-12-13T12:00", 7), ("2026-12-13T21:40", 0), ("2026-12-14T00:10", -12))
    params = dict(period="7", now=epoch("2026-12-20T21:40"), config=config(0))
    cal = calendar_view.calendar(facts, **params)
    assert cal["days"][0]["net"] == 7 and cal["selection"]["days"][0]["net"] == 0
    assert cal["selection"]["days"][0]["zeros"] == 1
    day = calendar_view.day(facts, "2026-12-13", **params, revision=cal["revision"])
    assert day["summary"]["n"] == 1 and day["summary"]["net"] == 0
    entry = calendar_view.calendar(facts, grouping="entrada", **params)
    assert entry["selection"]["days"][0]["n"] == 2
    assert entry["selection"]["net"] == cal["selection"]["net"] == -12
    facts["deals"][3]["profit"] += 1
    with pytest.raises(StudyError, match="mudou"):
        calendar_view.day(facts, "2026-12-13", **params, revision=cal["revision"])


@pytest.mark.parametrize("offset", ["", "nan", "inf", "-20", "inválido"])
def test_unknown_clock_disclosed_and_unknown_result_distinct_from_zero(offset):
    facts = account(("2026-12-20T11:20", 0))
    args = dict(period="today", now=epoch("2026-12-20T12:00"))
    view = performance_view.performance(config(offset), facts, **args)
    assert view["window"]["offset"] is None
    assert view["summary"]["net"] == 0 and view["summary"]["drawdown_trade_money"] == 0
    facts["deals"][0].pop("commission")
    missing = performance_view.performance(config(offset), facts, **args)
    assert missing["incomplete_count"] == 1 and missing["summary"]["n"] == 0
    assert missing["cards"]["drawdown_current_money"] is None
    with pytest.raises(StudyError):
        performance_view.performance(config(offset), facts, days=7, **args)
    with pytest.raises(StudyError):
        calendar_view.calendar(facts, period="invalid")
