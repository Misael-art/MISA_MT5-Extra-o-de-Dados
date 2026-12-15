"""Registro de instâncias com a mesma porta em PostgreSQL isolado."""
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
import configparser
import threading

import pytest

from mt5_extracao.api import instances
from tests.postgres_helpers import isolated_postgresql_database
from tests.test_analytics_profiles_pg import PG_URL
from tests.test_mt5_plus_instances import terminal, instance

pytestmark = pytest.mark.skipif(not PG_URL, reason="defina MT5X_TEST_PG_URL para testar com PostgreSQL")


def test_instance_pg_concurrent_registration_has_one_winner(tmp_path, monkeypatch):
    monkeypatch.setattr(instances.mt5_locator.paths, "is_windows", lambda: False)
    ready = threading.Barrier(2)
    with isolated_postgresql_database(PG_URL) as db:
        ctx = SimpleNamespace(config=configparser.ConfigParser(), db=db)
        inputs = [instance(terminal(tmp_path, name), name) for name in ("A", "B")]

        def save(data):
            ready.wait()
            try:
                return instances.save(ctx, data)["id"]
            except instances.Conflict:
                return None

        with ThreadPoolExecutor(2) as pool:
            ids = list(pool.map(save, inputs))
        assert ids.count(None) == 1
        [stored] = instances.registered(db)
        assert stored["id"] in ids and stored["login"] is None
