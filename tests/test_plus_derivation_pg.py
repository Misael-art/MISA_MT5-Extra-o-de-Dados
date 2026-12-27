"""A transação e o comprovante de derivação também valem para o PostgreSQL."""
import os

import pytest
from tests.postgres_helpers import isolated_postgresql_database
from tests.test_mt5_plus_studies import env
from tests.test_plus_derivation import verify_review, verify_rollback

PG_URL = os.environ.get("MT5X_TEST_PG_URL")
pytestmark = pytest.mark.skipif(not PG_URL, reason="Requer PostgreSQL isolado")


def test_derived_backtest_pg(env):
    with isolated_postgresql_database(PG_URL, broker_utc_offset=0) as db:
        client, ctx = env()
        ctx._db = db
        verify_review(client, db)


def test_atomic_derivation_pg(monkeypatch):
    with isolated_postgresql_database(PG_URL, broker_utc_offset=0) as db:
        verify_rollback(db, monkeypatch)
