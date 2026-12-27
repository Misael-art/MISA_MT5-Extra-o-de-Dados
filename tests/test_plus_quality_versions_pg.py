"""As duas versões do relatório devem coexistir sem alteração da origem em PostgreSQL."""
import os

import pytest

from tests.postgres_helpers import isolated_postgresql_database
from tests.test_plus_quality_versions import check_import


@pytest.mark.skipif(not os.environ.get("MT5X_TEST_PG_URL"), reason="sem PostgreSQL isolado")
@pytest.mark.parametrize("with_ticks", [True, False])
def test_versions_pg(with_ticks):
    pytest.importorskip("psycopg")
    with isolated_postgresql_database(os.environ["MT5X_TEST_PG_URL"], broker_utc_offset=0) as db:
        check_import(db, with_ticks)
