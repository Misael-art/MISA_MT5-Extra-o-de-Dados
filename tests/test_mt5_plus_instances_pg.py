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



def test_control_migration_on_two_postgres_connections(monkeypatch):
    from mt5_extracao.database_manager import DatabaseManager
    from sqlalchemy import inspect

    # O escopo descartável nasce sem as tabelas para exercitar a primeira abertura.
    original = DatabaseManager._ensure_control_tables
    monkeypatch.setattr(DatabaseManager, "_ensure_control_tables", lambda self: None)
    with isolated_postgresql_database(PG_URL) as db:
        monkeypatch.setattr(DatabaseManager, "_ensure_control_tables", original)
        with db.engine.begin() as conn:
            conn.exec_driver_sql("CREATE TABLE _symbol_specs (symbol TEXT PRIMARY KEY)")
            conn.exec_driver_sql("INSERT INTO _symbol_specs VALUES ('QA')")
        ready = threading.Barrier(2)

        def open_database(_):
            ready.wait()
            manager = DatabaseManager(db_type="postgresql", db_path=db.db_path)
            try:
                assert manager.is_connected()
                with manager.engine.connect() as conn:
                    assert "quality_json" in {c["name"] for c in inspect(conn).get_columns("_extraction_log")}
                    return conn.exec_driver_sql("SELECT symbol, spread_profile FROM _symbol_specs").one()
            finally:
                manager.close()

        with ThreadPoolExecutor(2) as pool:
            assert list(pool.map(open_database, range(2))) == [("QA", None), ("QA", None)]
