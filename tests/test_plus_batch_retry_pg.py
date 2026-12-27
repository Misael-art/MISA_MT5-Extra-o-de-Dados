"""Retomar apenas a pesquisa interrompida usando a fila no PostgreSQL."""
import os

import pytest

from tests.postgres_helpers import isolated_postgresql_database
from tests.test_mt5_plus_studies import env
from tests.test_plus_batch_retry import retry_research


@pytest.mark.skipif(not os.environ.get("MT5X_TEST_PG_URL"), reason="sem PostgreSQL isolado")
def test_locked_retry_pg(env):
    pytest.importorskip("psycopg")
    with isolated_postgresql_database(os.environ["MT5X_TEST_PG_URL"], broker_utc_offset=0) as db:
        client, ctx = env()
        ctx._db = db
        retry_research(client, ctx)
