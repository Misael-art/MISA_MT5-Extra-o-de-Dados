"""Migração concorrente das tabelas internas em arquivo SQLite de ensaio."""
from contextlib import closing
import sqlite3

from sqlalchemy import event, inspect
from sqlalchemy.engine import Engine

from mt5_extracao.database_manager import DatabaseManager


def legacy(path):
    with closing(sqlite3.connect(path)) as old, old:
        old.execute("CREATE TABLE _symbol_specs (symbol TEXT PRIMARY KEY, point REAL)")
        old.execute("INSERT INTO _symbol_specs VALUES ('QA', 0.001)")
        old.execute("CREATE TABLE _extraction_log (table_name TEXT NOT NULL)")
        old.execute("INSERT INTO _extraction_log VALUES ('qa_m1')")


def test_symbol_profile_migration_serializes_a_competing_writer(tmp_path):
    path = tmp_path / "legacy.db"
    legacy(path)
    attempts = []

    def contender(conn, cursor, statement, args, context, many):
        if conn.engine.url.database != str(path) or "ADD COLUMN spread_profile" not in statement:
            return
        # Outra conexão entra exatamente entre a inspeção das colunas e o ALTER.
        with closing(sqlite3.connect(path, timeout=0)) as peer, peer:
            try:
                peer.execute("BEGIN IMMEDIATE")
            except sqlite3.OperationalError as exc:
                assert "locked" in str(exc).lower()
                attempts.append("bloqueada")
            else:
                peer.execute("ALTER TABLE _symbol_specs ADD COLUMN spread_profile TEXT")
                attempts.append("intercalada")

    event.listen(Engine, "before_cursor_execute", contender)
    try:
        first = DatabaseManager(db_path=str(path))
    finally:
        event.remove(Engine, "before_cursor_execute", contender)
    try:
        assert first.is_connected(), attempts
        assert attempts == ["bloqueada"]
        with first.engine.begin() as conn:
            conn.exec_driver_sql("UPDATE _symbol_specs SET spread_profile = 'QA' WHERE symbol = 'QA'")
            # A abertura de uma base pronta não precisa disputar a escrita em curso.
            second = DatabaseManager(db_path=str(path))
            try:
                assert second.is_connected()
            finally:
                second.close()
    finally:
        first.close()
    with closing(sqlite3.connect(path)) as check:
        assert check.execute("SELECT symbol, point, spread_profile FROM _symbol_specs").fetchall() == [("QA", 0.001, "QA")]
        assert check.execute("SELECT table_name, quality_json FROM _extraction_log").fetchall() == [("qa_m1", None)]


def test_interrupted_control_migration_rolls_back_ddl_and_reopens(tmp_path):
    path = tmp_path / "legacy.db"
    legacy(path)

    def fail(conn, cursor, statement, args, context, many):
        if conn.engine.url.database == str(path) and "ADD COLUMN spread_profile" in statement:
            raise sqlite3.OperationalError("interrupção da migração")

    event.listen(Engine, "before_cursor_execute", fail)
    try:
        failed = DatabaseManager(db_path=str(path))
    finally:
        event.remove(Engine, "before_cursor_execute", fail)
    assert not failed.is_connected()
    with closing(sqlite3.connect(path)) as check:
        assert [row[1] for row in check.execute("PRAGMA table_info(_symbol_specs)")] == ["symbol", "point"]
        assert [row[1] for row in check.execute("PRAGMA table_info(_extraction_log)")] == ["table_name"]
        assert check.execute("SELECT table_name FROM _extraction_log").fetchall() == [("qa_m1",)]
    recovered = DatabaseManager(db_path=str(path))
    try:
        assert recovered.is_connected()
        assert "spread_profile" in {c["name"] for c in inspect(recovered.engine).get_columns("_symbol_specs")}
        assert "quality_json" in {c["name"] for c in inspect(recovered.engine).get_columns("_extraction_log")}
    finally:
        recovered.close()
