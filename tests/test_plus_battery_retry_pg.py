"""Revisão original e uma única publicação por resultado em PostgreSQL."""
import os
import pytest

from tests.postgres_helpers import isolated_postgresql_database
from tests.test_mt5_plus_studies import env, _bars
from tests.test_plus_battery_retry import recover_battery


@pytest.mark.skipif(not os.environ.get("MT5X_TEST_PG_URL"), reason="sem PostgreSQL isolado")
def test_recover_battery_pg(env):
    pytest.importorskip("psycopg")
    with isolated_postgresql_database(os.environ["MT5X_TEST_PG_URL"], broker_utc_offset=0) as db:
        client, ctx = env()
        ctx._db = db
        for symbol, size in (("X", 800), ("Y", 600)):
            assert db.save_ohlcv_data(symbol, "5 minutos", _bars(size))
            db.save_symbol_spec(symbol, dict(point=.01, digits=2, tick_size=.01, tick_value=1., volume_min=1.,
                                            volume_step=1., volume_max=100., contract_size=100., spread=1.,
                                            currency_profit="BRL"), source="synthetic_test")
        recover_battery(client, ctx)
