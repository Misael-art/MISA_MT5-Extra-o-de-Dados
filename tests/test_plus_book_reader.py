"""A leitura rápida do livro preserva as verificações até a última página."""
from concurrent.futures import ThreadPoolExecutor

import pytest
from sqlalchemy import event, text

from mt5_extracao import robots
from mt5_extracao.analytics import datasets
from mt5_extracao.api import run_book
from mt5_extracao.database_manager import DatabaseManager
from mt5_extracao.robots import backtest, store as runs
from mt5_extracao.trade_analytics.trajectories import store
from tests.market_data import random_walk
from tests.test_plus_ledger_versions import ALL, extend
from tests.test_trade_cli import setup


def seed_run(db):
    db.save_ohlcv_data("BBB", "15 minutos", random_walk(3000, seed=4, vol=0.6, freq="15min", spread=10))
    robot = next(r for r in robots.load_catalog(None, db) if r.key == "python:donchian")
    db.save_symbol_spec("BBB", dict(point=.01, digits=2, tick_size=.01, tick_value=1., volume_min=1.,
                                    volume_step=1., volume_max=100., contract_size=100., spread=1.,
                                    currency_profit="BRL"), source="synthetic_test")
    return backtest.run_python(db, None, robot, "BBB", "M15")


def check_pages(db, ident, monkeypatch):
    monkeypatch.setattr(run_book, "PAGE", 1)
    control = [run_book.book(db, ident, page) for page in (0, 1)]
    assert control[0]["more"] and control[0]["equity"] and control[1]["equity"] is None
    assert control[0]["data_manifest_id"] == control[1]["data_manifest_id"]
    assert control[0]["trades"] != control[1]["trades"]
    statements = []
    def check_query(conn, cursor, statement, *args):
        normalized = " ".join(statement.lower().split())
        if normalized.startswith("select") and " from _robot_runs" in normalized:
            statements.append(normalized)
            assert "select *" not in normalized
            assert not any(col in normalized for col in runs._VALUATION_COLUMNS)
    old = datasets._validated
    decoded = []
    def counted(bundle):
        decoded.append(bundle["manifest_id"])
        return old(bundle)
    monkeypatch.setattr(datasets, "_validated", counted)
    reader = run_book.BookReader()
    event.listen(db.engine, "before_cursor_execute", check_query)
    try:
        assert reader(db, ident) == control[0]
        assert sum("equity_json" in sql for sql in statements) == 1
        statements.clear()
        assert reader(db, ident, 1) == control[1]
        assert statements and not any("equity_json" in sql for sql in statements)
    finally:
        event.remove(db.engine, "before_cursor_execute", check_query)
    assert decoded == [control[0]["data_manifest_id"]]
    assert run_book.BookReader()(db, ident) == control[0]
    assert len(decoded) == 2
    with pytest.raises(ValueError, match="exclusivo da consulta"):
        store.load(db, ident, reader=reader)
    return reader, control[0]


def test_only_first_page_needs_a_chart_and_no_page_needs_the_complete_valuation(setup, monkeypatch):
    db, run, _ = setup
    check_pages(db, run["run_id"], monkeypatch)


@pytest.mark.parametrize("component", ["block", "manifest", "missing_version", "reference", "ledger", "observations"])
def test_cached_bars_never_hide_a_change_in_the_source(setup, component):
    db, run, _ = setup
    reader = run_book.BookReader()
    ident = run["run_id"]
    before = reader(db, ident)
    assert before["subject"] and before["data_manifest_id"]
    manifest = before["data_manifest_id"]
    original = datasets._bundle(db, manifest)
    block = original["manifest"]["frames"]["bars"][0]
    commands = {
        "block": "UPDATE _dataset_blocks SET payload_json=payload_json||' ' WHERE block_id=:b",
        "manifest": "UPDATE _dataset_manifests SET payload_json=replace(payload_json, 'BBB','QQQ') WHERE manifest_id=:m",
        "missing_version": """UPDATE _dataset_manifests SET payload_json='{"frames":{}}' WHERE manifest_id=:m""",
        "reference": "DELETE FROM _dataset_references WHERE run_id=:r",
        "ledger": "UPDATE _trade_ledger SET pnl=pnl+1 WHERE run_id=:r",
        "observations": "UPDATE _trade_trajectories SET payload_json=payload_json||' ' WHERE run_id=:r",
    }
    with db.engine.begin() as c:
        assert c.execute(text(commands[component]), {"r": ident, "m": manifest, "b": block}).rowcount >= 1
    after = reader(db, ident)
    assert after["read_version"] != before["read_version"]
    assert after["subject"] is None and not after["evidence"]
    assert any("Trajetória completa" in value for value in after["issues"])
    if component == "block":
        with db.engine.begin() as c:
            c.execute(text("UPDATE _dataset_blocks SET payload_json=:v WHERE block_id=:b"),
                      {"v": original["blocks"][block], "b": block})
        assert reader(db, ident) == before


def test_older_ledger_is_reconciled_on_every_call(setup):
    db, run, _ = setup
    ident = run["run_id"]
    reader = run_book.BookReader()
    assert reader(db, ident)["subject"]
    extend(db, ALL)
    legacy = reader(db, ident)
    assert not legacy["subject"] and any("colunas originais" in msg for msg in legacy["issues"])
    with db.engine.begin() as c:
        c.execute(text("UPDATE _trade_ledger SET trailing_stop_applied=0 WHERE run_id=:r"), {"r": ident})
    again = reader(db, ident)
    assert any("Trajetória completa" in msg for msg in again["issues"])


def test_concurrent_reads_and_change_of_database_do_not_share_results(setup, tmp_path):
    db, run, _ = setup
    ident = run["run_id"]
    reader = run_book.BookReader()
    before = run_book.book(db, ident)
    with ThreadPoolExecutor(max_workers=2) as threads:
        results = list(threads.map(lambda _: reader(db, ident), range(3)))
    assert results == [before]*3
    other = DatabaseManager(db_path=str(tmp_path / "second.sqlite"))
    try:
        with pytest.raises(ValueError):
            reader.load(other, before["data_manifest_id"])
        assert reader(db, ident) == before
    finally:
        other.close()
