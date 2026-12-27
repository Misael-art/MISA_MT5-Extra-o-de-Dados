"""Contrato observado posteriormente e livro incompleto no banco servidor."""
import os
import pytest

from tests.postgres_helpers import isolated_postgresql_database
from tests.test_plus_saved_warnings import check_legacy


@pytest.mark.skipif(not os.environ.get("MT5X_TEST_PG_URL"), reason="sem PostgreSQL isolado")
def test_historical_contract_pg():
    pytest.importorskip("psycopg")
    with isolated_postgresql_database(os.environ["MT5X_TEST_PG_URL"], broker_utc_offset=0) as db:
        check_legacy(db)
