"""Patrimônio por segundo em banco PostgreSQL isolado."""
from concurrent.futures import ThreadPoolExecutor
import threading

import pytest

from mt5_extracao.collector import equity
from tests.postgres_helpers import isolated_postgresql_database
from tests.test_analytics_profiles_pg import PG_URL

pytestmark = pytest.mark.skipif(not PG_URL, reason="defina MT5X_TEST_PG_URL para testar com PostgreSQL")


def test_equity_pg_keeps_one_observation_for_two_terminals_and_reports_gap():
    with isolated_postgresql_database(PG_URL) as db:
        account = dict(login=11, server="QA", currency="USD", equity=105, balance=100,
                       profit=5, margin=6, margin_free=99, credit=0)
        scope = equity.identity(account)
        ready = threading.Barrier(2)

        def save(name):
            ready.wait()
            return equity.record(db.engine, dict(scope, instance=name), account, 1000)

        with ThreadPoolExecutor(2) as pool:
            assert sorted(pool.map(save, ["primeira", "segunda"])) == [False, True]
        with pytest.raises(ValueError, match="segundo"):
            equity.record(db.engine, scope, dict(account, equity=107), 1900)
        assert equity.record(db.engine, scope, dict(account, equity=98, profit=-2), 4000)
        current = equity.history(db.engine, scope)
        assert current["missing_seconds"] == 2
        assert [r["equity"] for r in current["items"]] == [105, 98]


def test_equity_pg_reserves_one_writer_per_account():
    with isolated_postgresql_database(PG_URL) as db:
        scope = dict(login="11", server="QA", currency="USD", instance="principal")
        ready = threading.Barrier(2)

        def reserve(owner):
            ready.wait()
            try:
                equity.claim(db.engine, scope, owner, 1)
            except ValueError:
                return None
            return owner

        with ThreadPoolExecutor(2) as pool:
            owners = list(pool.map(reserve, ["primeira", "segunda"]))
        assert owners.count(None) == 1
        equity.release(db.engine, scope, next(owner for owner in owners if owner))
        equity.claim(db.engine, scope, "terceira", 60)
