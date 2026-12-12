"""BD05 2º recorte (R06): zona do corretor, fold/gap e offset desconhecido."""
import json
from types import SimpleNamespace

import pandas as pd
import pytest

import bench
from mt5_extracao.analytics import datasets, resampling
from mt5_extracao.api import studies
from mt5_extracao.database_manager import DatabaseManager
from mt5_extracao.laboratory import service

SYMBOL = "EURUSD"
ZONE = "Europe/Athens"


def _hourly(local_times):
    n = len(local_times)
    return pd.DataFrame({"time": list(local_times), "open": 1.1, "high": 1.2, "low": 1.0,
                         "close": [1.1 + i / 1000 for i in range(n)], "tick_volume": 10, "spread": 1,
                         "real_volume": 0})


def _zone_db(path, zone=ZONE):
    return DatabaseManager(db_path=str(path), time_basis="utc", broker_timezone=zone)


def test_fold_keeps_both_real_hours_and_reopens(tmp_path):
    dst = bench.dst_transition()
    db = _zone_db(tmp_path / "zone.sqlite")
    assert db.save_ohlcv_data(SYMBOL, "1 hora", _hourly(dst["bar_start_local"]))
    stored = db.load_ohlcv(SYMBOL, "1 hora")
    assert len(stored) == len(dst)                                   # 96 de 96, antes 95
    assert stored["time"].duplicated().sum() == 1                   # 03:00 local aparece duas vezes
    reopened = _zone_db(tmp_path / "zone.sqlite")
    assert len(reopened.load_ohlcv(SYMBOL, "1 hora")) == len(dst)
    assert reopened.time_context()["offset_state"] == "zone"


def test_nonexistent_local_hour_is_refused(tmp_path):
    db = _zone_db(tmp_path / "gap.sqlite")
    spring = pd.date_range("2026-03-29 01:00", periods=4, freq="h")  # 03:00 local não existe em Atenas
    assert not db.save_ohlcv_data(SYMBOL, "1 hora", _hourly(spring))
    assert db.load_ohlcv(SYMBOL, "1 hora").empty


def test_reopening_with_another_zone_is_refused(tmp_path):
    db = _zone_db(tmp_path / "z.sqlite")
    assert db.save_ohlcv_data(SYMBOL, "1 hora", _hourly(pd.date_range("2026-10-01", periods=3, freq="h")))
    other = _zone_db(tmp_path / "z.sqlite", zone="America/New_York")
    assert not other.save_ohlcv_data(SYMBOL, "1 hora", _hourly(pd.date_range("2026-10-02", periods=3, freq="h")))
    assert len(other.load_ohlcv(SYMBOL, "1 hora")) == 3


def test_as_of_uses_the_zone_for_close_and_receipt(tmp_path):
    db = _zone_db(tmp_path / "asof.sqlite")
    local = pd.to_datetime(["2026-10-25 02:00", "2026-10-25 03:00", "2026-10-25 03:00", "2026-10-25 04:00"])
    db.save_ohlcv_data(SYMBOL, "1 hora", _hourly(local), received_at=pd.Timestamp("2026-10-26", tz="UTC"))
    seen = db.load_ohlcv_as_of(SYMBOL, "1 hora", pd.Timestamp("2026-10-26", tz="UTC"))
    assert len(seen) == 4
    single = _zone_db(tmp_path / "ambiguous.sqlite")  # 03:00 uma só vez: ambígua, sem ordem que a resolva
    assert not single.save_ohlcv_data(SYMBOL, "1 hora", _hourly(pd.date_range("2026-10-25 02:00", periods=3, freq="h")))
    # 02:00 local (+3) = 23:00 UTC do dia 24, fecha 00:00 UTC; às 23:30 UTC ainda está aberta
    db2 = _zone_db(tmp_path / "asof2.sqlite")
    db2.save_ohlcv_data(SYMBOL, "1 hora", _hourly(local[:1]), received_at=pd.Timestamp("2026-10-24 23:30", tz="UTC"))
    assert db2.load_ohlcv_as_of(SYMBOL, "1 hora", pd.Timestamp("2026-10-24 23:59", tz="UTC")).empty


def test_unknown_offset_is_explicit_and_causal_read_refuses_it(tmp_path):
    db = DatabaseManager(db_path=str(tmp_path / "unknown.sqlite"))
    assert db.time_context()["offset_state"] == "unknown"
    db.save_ohlcv_data(SYMBOL, "1 hora", _hourly(pd.date_range("2026-10-01", periods=2, freq="h")),
                       received_at=pd.Timestamp("2026-10-05", tz="UTC"))
    with pytest.raises(ValueError, match="fuso do corretor"):
        db.load_ohlcv_as_of(SYMBOL, "1 hora", pd.Timestamp("2026-10-06", tz="UTC"))
    declared = DatabaseManager(db_path=str(tmp_path / "declared.sqlite"), broker_utc_offset=2)
    assert declared.time_context()["offset_state"] == "declared"


def test_offset_only_consumers_refuse_zone_bases_explicitly(tmp_path):
    db = _zone_db(tmp_path / "consumers.sqlite")
    db.save_ohlcv_data(SYMBOL, "1 minuto", _hourly(pd.date_range("2026-10-01 10:00", periods=10, freq="min")))
    with pytest.raises(ValueError, match="zona"):
        resampling.resample_symbol(db, SYMBOL, ["M5"], symbol_info=SimpleNamespace(name=SYMBOL))
    with pytest.raises(ValueError, match="zona"):
        datasets.capture(db, SYMBOL, "M1")


def test_zone_works_without_system_tz_database_and_rejects_unknown_names(tmp_path, monkeypatch):
    """Caminho Windows: sem tzdata o zoneinfo falha; a base usa pytz e continua funcionando."""
    import zoneinfo

    def missing(*_args, **_kwargs):
        raise zoneinfo.ZoneInfoNotFoundError("sem base de fusos do sistema")

    monkeypatch.setattr(zoneinfo, "ZoneInfo", missing)
    db = _zone_db(tmp_path / "win.sqlite")
    assert db.save_ohlcv_data(SYMBOL, "1 hora", _hourly(bench.dst_transition()["bar_start_local"]))
    with pytest.raises(ValueError, match="IANA"):
        _zone_db(tmp_path / "bad.sqlite", zone="Marte/Olympus")
    with pytest.raises(ValueError, match="utc"):
        DatabaseManager(db_path=str(tmp_path / "broker.sqlite"), broker_timezone=ZONE)


@pytest.mark.parametrize("before,after,expected_first,expected_after", [
    ("2026-03-29 02:35", "2026-03-29 04:00", "2026-03-29T00:36:00+00:00", "2026-03-29T01:01:00+00:00"),
    ("2026-10-23 23:35", "2026-10-26 00:00", "2026-10-23T20:36:00+00:00", "2026-10-25T22:01:00+00:00"),
])
def test_legacy_demo_study_freezes_and_reproduces_seasonal_utc(tmp_path, before, after, expected_first, expected_after):
    db = DatabaseManager(db_path=str(tmp_path / "demo.sqlite"))
    local = pd.date_range(before, periods=25, freq="min").append(pd.date_range(after, periods=25, freq="min"))
    assert db.save_ohlcv_data(SYMBOL, "1 minuto", _hourly(local),
                              source={"provider": "mt5", "server": "MetaQuotes-Demo"})
    request = studies.validate_request({"symbol": SYMBOL, "timeframe": "M1", "bars": 50,
                                        "features": ["momentum.rsi_14"],
                                        "as_of": "2026-11-01T00:00:00Z"})
    result = studies.compute(db, request)
    report = result["report"]
    assert len(report["times"]) == 50
    assert report["times"][0] == expected_first
    assert report["times"][25] == expected_after
    assert report["populations"][0]["clock"]["broker_timezone"] == ZONE
    saved = studies.save(db.engine, result, title="Fuso histórico")
    original = db.load_ohlcv(SYMBOL, "1 minuto").time.tolist()
    assert original == local.tolist()
    assert db.time_context()["offset_state"] == "unknown"
    reopened = studies.reopen(db, saved["study_id"])
    assert reopened["report"]["analysis_id"] == report["analysis_id"]
    assert studies.verify(db, saved["study_id"])["match"]


@pytest.mark.parametrize("stamp,problem", [
    ("2026-03-29 03:30", "inexistente"),
    ("2026-10-25 03:30", "repetido"),
])
def test_demo_legacy_study_refuses_unresolvable_wall_times(tmp_path, stamp, problem):
    db = DatabaseManager(db_path=str(tmp_path / "demo.sqlite"))
    assert db.save_ohlcv_data(SYMBOL, "1 minuto", _hourly(pd.to_datetime([stamp])),
                              source={"provider": "mt5", "server": "MetaQuotes-Demo"})
    with pytest.raises(ValueError, match=problem):
        service.capture_selection(db, symbol=SYMBOL, timeframes_selected=["M1"])


def test_legacy_study_does_not_infer_zone_for_other_servers(tmp_path):
    db = DatabaseManager(db_path=str(tmp_path / "other.sqlite"))
    assert db.save_ohlcv_data(SYMBOL, "1 minuto", _hourly(pd.date_range("2026-10-26", periods=10, freq="min")),
                              source={"provider": "mt5", "server": "Other-Demo"})
    with pytest.raises(ValueError, match="Fuso do servidor não declarado"):
        service.capture_selection(db, symbol=SYMBOL, timeframes_selected=["M1"])


def test_legacy_study_does_not_reinterpret_utc_storage(tmp_path):
    path = str(tmp_path / "utc.sqlite")
    writer = DatabaseManager(db_path=path, time_basis="utc", broker_utc_offset=0)
    assert writer.save_ohlcv_data(SYMBOL, "1 minuto", _hourly(pd.date_range("2026-10-26", periods=10, freq="min")),
                                  source={"provider": "mt5", "server": "MetaQuotes-Demo"})
    legacy_reader = DatabaseManager(db_path=path)
    with pytest.raises(ValueError, match="Fuso do servidor não declarado"):
        service.capture_selection(legacy_reader, symbol=SYMBOL, timeframes_selected=["M1"])


def test_legacy_demo_study_analyzes_another_symbol_and_multiple_timeframes(tmp_path):
    db = DatabaseManager(db_path=str(tmp_path / "multi.sqlite"))
    symbol = "GBPUSD"
    for minutes, label in ((5, "5 minutos"), (15, "15 minutos")):
        local = pd.date_range("2026-10-23 21:00", periods=180 // minutes, freq=f"{minutes}min").append(
            pd.date_range("2026-10-26 00:00", periods=180 // minutes, freq=f"{minutes}min"))
        assert db.save_ohlcv_data(symbol, label, _hourly(local),
                                  source={"provider": "mt5", "server": "MetaQuotes-Demo"})
    request = studies.validate_request({"symbol": symbol, "timeframe": "M5", "timeframes": ["M5", "M15"],
                                        "bars": 72, "features": ["momentum.rsi_14"],
                                        "as_of": "2026-10-26T04:00:00Z"})
    result = studies.compute(db, request)
    report = result["report"]
    assert report["times"][0] == "2026-10-23T18:05:00+00:00"
    assert report["times"][36] == "2026-10-25T22:05:00+00:00"
    assert [p["timeframe"] for p in report["populations"]] == ["M5", "M15"]
    assert all(p["clock"]["broker_timezone"] == ZONE for p in report["populations"])
    saved = studies.save(db.engine, result)
    assert studies.verify(db, saved["study_id"])["match"]


@pytest.mark.parametrize("zoned,field", [
    (False, "storage_basis"), (False, "consumer_basis"), (False, "broker_utc_offset_hours"),
    (True, "storage_basis"), (True, "consumer_basis"), (True, "broker_utc_offset_hours"), (True, "offset_state"),
])
def test_recent_snapshot_requires_clock_metadata(tmp_path, zoned, field):
    db = DatabaseManager(db_path=str(tmp_path / "source.sqlite"), broker_utc_offset=None if zoned else 2)
    bars = _hourly(pd.date_range("2026-10-26", periods=3, freq="min"))
    assert db.save_ohlcv_data(SYMBOL, "1 minuto", bars, source={"provider": "mt5", "server": "MetaQuotes-Demo"})
    snapshot = datasets.capture(db, SYMBOL, "M1", study_broker_clock=zoned)
    path = tmp_path / "snapshot.json"
    datasets.export_snapshot(db, snapshot.manifest_id, path)
    assert datasets.import_snapshot(db, path).manifest_id == snapshot.manifest_id

    bundle = json.loads(path.read_text(encoding="utf-8"))
    del bundle["manifest"]["time"][field]
    bundle["manifest_id"] = datasets._hash(datasets._json(bundle["manifest"]))
    path.write_text(json.dumps(bundle), encoding="utf-8")
    with pytest.raises(ValueError, match="Arquivo sem integridade"):
        datasets.import_snapshot(db, path)


@pytest.mark.parametrize("periods,pending", [(["H4"], "H4"), (["M5", "D1"], "D1"), (["H4", "D1"], "H4, D1")])
def test_legacy_demo_study_explains_unqualified_session_closes(tmp_path, periods, pending):
    from sqlalchemy import text
    from mt5_extracao.timeframes import parse

    db = DatabaseManager(db_path=str(tmp_path / "demo.sqlite"))
    bars = _hourly(pd.to_datetime(["2026-10-23 00:00", "2026-10-26 00:00"]))
    for name in periods:
        assert db.save_ohlcv_data(SYMBOL, parse(name).label, bars,
                                  source={"provider": "mt5", "server": "MetaQuotes-Demo"})
    with pytest.raises(ValueError, match=f"{SYMBOL} {pending} na MetaQuotes-Demo.*primeiro recebimento"):
        service.capture_selection(db, symbol=SYMBOL, timeframes_selected=periods)
    with db.engine.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM _dataset_manifests")).scalar_one() == 0
