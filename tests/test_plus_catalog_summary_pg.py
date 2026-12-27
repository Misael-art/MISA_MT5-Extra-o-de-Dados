"""Índice, seleção da ficha e leitura de PF no banco servidor."""
import os
import pytest

from tests.postgres_helpers import isolated_postgresql_database
from tests.test_mt5_plus_studies import env
from tests.test_plus_catalog_summary import check_selection


@pytest.mark.skipif(not os.environ.get("MT5X_TEST_PG_URL"), reason="sem PostgreSQL isolado")
def test_catalog_headers_and_detail_pg(env):
    pytest.importorskip("psycopg")
    _, ctx = env()
    with isolated_postgresql_database(os.environ["MT5X_TEST_PG_URL"], broker_utc_offset=0) as db:
        check_selection(db, ctx.config)
