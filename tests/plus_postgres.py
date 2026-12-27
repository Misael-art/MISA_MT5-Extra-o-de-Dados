"""Mesma API do Plus com schema efêmero para testar os serviços SQL em PostgreSQL."""
import os

import pytest

from tests.postgres_helpers import isolated_postgresql_database
from tests.test_mt5_plus_studies import env  # noqa: F401


@pytest.fixture
def plus_pg(env):
    url = os.environ.get("MT5X_TEST_PG_URL")
    if not url:
        pytest.skip("PostgreSQL isolado para o Plus")
    with isolated_postgresql_database(url, broker_utc_offset=0) as db:
        def start():
            client, ctx = env()
            ctx._db = db
            return client, ctx
        yield start
