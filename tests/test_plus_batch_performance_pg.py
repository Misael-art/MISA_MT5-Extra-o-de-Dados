"""Publicação do livro e checkpoint no schema PostgreSQL isolado do CI."""
import os
import pytest

from tests.market_data import trend
from tests.postgres_helpers import isolated_postgresql_database
from tests.test_plus_batch_performance import atomic_case


@pytest.mark.skipif(not os.environ.get("MT5X_TEST_PG_URL"), reason="sem PostgreSQL isolado")
def test_atomic_batch_postgres(monkeypatch):
    pytest.importorskip("psycopg")
    with isolated_postgresql_database(os.environ["MT5X_TEST_PG_URL"]) as db:
        db.save_ohlcv_data("QA", "1 hora", trend(350, freq="h", spread=2, volume=500))
        atomic_case(db, monkeypatch)
