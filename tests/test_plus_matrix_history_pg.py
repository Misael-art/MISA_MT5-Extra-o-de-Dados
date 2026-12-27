"""A paginação por ensaio também usa o schema PostgreSQL de teste."""
import os
import pytest

from tests.postgres_helpers import isolated_postgresql_database
from tests.test_plus_matrix_history import exercise_history


@pytest.mark.skipif(not os.environ.get("MT5X_TEST_PG_URL"), reason="sem PostgreSQL isolado")
def test_pages_with_concurrent_append_postgresql():
    pytest.importorskip("psycopg")
    with isolated_postgresql_database(os.environ["MT5X_TEST_PG_URL"]) as db:
        exercise_history(db)
