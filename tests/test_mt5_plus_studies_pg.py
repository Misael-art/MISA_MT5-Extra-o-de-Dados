"""Estudo do Laboratório no MT5 Plus em PostgreSQL isolado: calcular, gravar, revisar, reabrir e conferir."""
import pytest

from mt5_extracao import timeframes
from mt5_extracao.api import studies
from tests.postgres_helpers import isolated_postgresql_database
from tests.test_analytics_profiles_pg import PG_URL
from tests.test_mt5_plus_studies import FEATURES, _bars

pytestmark = pytest.mark.skipif(not PG_URL, reason="defina MT5X_TEST_PG_URL para testar com PostgreSQL")


def test_postgresql_study_is_saved_revised_reopened_and_matches_the_canonical_service():
    with isolated_postgresql_database(PG_URL, broker_utc_offset=0) as db:
        db.save_ohlcv_data("X", timeframes.parse("M5").label, _bars(800))
        base = {"symbol": "X", "timeframe": "M5", "features": FEATURES, "as_of": "2025-02-01T00:00:00Z"}
        first = studies.compute(db, studies.validate_request({**base, "bars": 300}))
        saved = studies.save(db.engine, first, title="PG")
        assert saved["state"] == "criado"
        assert studies.save(db.engine, first, study_id=saved["study_id"])["state"] == "sem_mudanca"
        second = studies.compute(db, studies.validate_request({**base, "bars": 200}))
        assert studies.save(db.engine, second, study_id=saved["study_id"])["revision"] == 2
        assert [row["revisions"] for row in studies.listing(db.engine)] == [2]
        reopened = studies.reopen(db, saved["study_id"], 1)
        assert reopened["status"] == "integro" and reopened["report"] == first["report"]
        verified = studies.verify(db, saved["study_id"], 2)
        assert verified["match"] and verified["recomputed_analysis_id"] == second["report"]["analysis_id"]


def test_postgresql_several_timeframes_strategy_annotations_and_import():
    import json

    from mt5_extracao.laboratory import service
    with isolated_postgresql_database(PG_URL, broker_utc_offset=0) as db:
        db.save_ohlcv_data("Z", timeframes.parse("M5").label, _bars(900))
        db.save_ohlcv_data("Z", timeframes.parse("M15").label, _bars(300, "15min"))
        key = next(iter(service.REGISTRY))
        request = studies.validate_request({"symbol": "Z", "timeframe": "M5", "timeframes": ["M15"], "bars": 300,
                                            "features": FEATURES, "strategy": {"key": key},
                                            "as_of": "2025-02-01T00:00:00Z"})
        result = studies.compute(db, request)
        saved = studies.save(db.engine, result)
        assert studies.verify(db, saved["study_id"])["match"]
        opened = studies.reopen(db, saved["study_id"])
        payload = opened["annotations"]["study"]
        payload["items"] = [{"id": 1, "kind": "hline", "y": 100.0, "text": "PG"}]
        assert studies.save_annotations(db.engine, saved["study_id"], None, payload)["state"] == "gravadas"
        assert studies.reopen(db, saved["study_id"])["annotations"]["state"] == "gravadas"
        text = json.dumps(result["report"], ensure_ascii=False, allow_nan=False)
        imported = studies.import_report(db.engine, text, filename="pg.json")
        assert imported["analysis_id"] == result["report"]["analysis_id"]
