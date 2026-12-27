"""Mesmo contrato de milissegundo em schema efêmero, com valores que não cabem em REAL."""
import os

import pytest

from tests.postgres_helpers import isolated_postgresql_database
from tests.test_plus_tick_history import Ticks, _seed_eurusd, read, run, make_client, authed  # noqa: F401


@pytest.mark.skipif(not os.environ.get("MT5X_TEST_PG_URL"), reason="CI PostgreSQL exige MT5X_TEST_PG_URL isolada")
def test_preserve_prices_and_seq_pg(make_client):
    with isolated_postgresql_database(os.environ["MT5X_TEST_PG_URL"], broker_utc_offset=0) as db:
        feed = Ticks(symbols=["EURUSD"])
        client = authed(*make_client(backend=feed))
        ctx = client.app.app.state.ctx
        ctx._db = db
        _seed_eurusd(ctx, feed)
        job = run(client)
        assert job["state"] == "concluido", job
        rows = read(db)
        assert len(rows) == 72
        assert rows[0][0] == rows[1][0] and rows[0][1:] == (0, 1.10001) and rows[1][1:] == (1, 1.10002)
        assert run(client)["result"]["reused"] == 24
        assert read(db) == rows and feed.calls_tick == 24
