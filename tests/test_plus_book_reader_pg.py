"""A paginação do livro confere os blocos e as operações no banco servidor."""
import os

import pytest

from tests.postgres_helpers import isolated_postgresql_database
from tests.test_plus_book_reader import check_pages, seed_run


@pytest.mark.skipif(not os.environ.get("MT5X_TEST_PG_URL"), reason="sem PostgreSQL isolado")
def test_reader_pg(monkeypatch):
    pytest.importorskip("psycopg")
    with isolated_postgresql_database(os.environ["MT5X_TEST_PG_URL"], broker_utc_offset=0) as db:
        run = seed_run(db)
        check_pages(db, run["run_id"], monkeypatch)
