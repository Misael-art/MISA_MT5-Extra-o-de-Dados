"""Os livros admitem somente as duas extensões documentadas e sem valores novos."""
import json

import pytest
from sqlalchemy import text

from mt5_extracao.api import run_book
from mt5_extracao.trade_analytics import cache, ledger
from mt5_extracao.trade_analytics.trajectories import service, store
from mt5_extracao.trade_analytics.trajectories.clocks import Clock
from tests.test_trajectory_store import prepared
from tests.test_trade_cli import setup


PATTERN = ("entry_pattern",)
FLAGS = ("linear_gradient_applied", "trailing_stop_applied")
ALL = PATTERN + FLAGS


def extend(db, columns):
    with db.engine.begin() as conn:
        for name in columns:
            kind = "TEXT" if name == "entry_pattern" else "INTEGER"
            conn.execute(text(f"ALTER TABLE _trade_ledger ADD COLUMN {name} {kind}"))


def check_columns(db, ident, new=ALL):
    before = store.load(db, ident)
    assert before
    extend(db, new)
    with pytest.raises(ValueError, match="Ledger ou revisão"):
        store.load(db, ident)
    loaded = store.load(db, ident, review=True)
    proof = loaded.pop("ledger_review")
    assert proof["added_columns"] == new
    assert before == loaded
    current = ledger.load(db, run_id=ident)
    assert proof["current_sha256"] == cache._frame_digest(current)
    assert before["ledger_sha256"] != proof["current_sha256"]
    assert before["ledger_sha256"] == cache._frame_digest(current.drop(columns=list(new)))
    return before


@pytest.mark.parametrize("columns", [PATTERN, ALL])
def test_review_does_not_change_the_original_signed_content_or_grant_strict_access(prepared, columns):
    db, payload = prepared
    ident = store.save(db, "r", payload, source="python", clock=Clock("utc"))
    before = check_columns(db, "r", columns)
    assert before["trajectory_id"] == ident
    with db.engine.connect() as c:
        row = c.execute(text("SELECT trajectory_id, payload_json FROM _trade_trajectories")).one()
    assert row.trajectory_id == ident == store._hash(row.payload_json)
    assert json.loads(row.payload_json)["observations"] == payload


def test_management_fields_added_to_existing_pattern(prepared):
    db, payload = prepared
    extend(db, PATTERN)
    with db.engine.begin() as c:
        c.execute(text("UPDATE _trade_ledger SET entry_pattern='rompimento'"))
    store.save(db, "r", payload, source="python", clock=Clock("utc"))
    check_columns(db, "r", FLAGS)
    with db.engine.begin() as c:
        c.execute(text("UPDATE _trade_ledger SET entry_pattern='retorno'"))
    with pytest.raises(ValueError, match="Ledger ou revisão"):
        store.load(db, "r", review=True)


@pytest.mark.parametrize("column,value", [
    ("entry_pattern", ""), ("entry_pattern", "teste"), ("linear_gradient_applied", 0),
    ("trailing_stop_applied", 1), ("pnl", -999), ("entry_price", 50.), ("params_hash", "novo"),
])
def test_a_single_non_null_or_changed_value_prevents_use(prepared, column, value):
    db, payload = prepared
    store.save(db, "r", payload, source="python", clock=Clock("utc"))
    extend(db, ALL)
    with db.engine.begin() as c:
        c.execute(text(f"UPDATE _trade_ledger SET {column}=:value"), {"value": value})
    with pytest.raises(ValueError, match="Ledger ou revisão"):
        store.load(db, "r", review=True)


@pytest.mark.parametrize("columns", [("extra",), FLAGS, PATTERN + FLAGS[:1], ALL + ("extra",)])
def test_unknown_shape_cannot_be_inferred_even_with_nulls(prepared, columns):
    db, payload = prepared
    store.save(db, "r", payload, source="python", clock=Clock("utc"))
    extend(db, columns)
    with pytest.raises(ValueError, match="Ledger ou revisão"):
        store.load(db, "r", review=True)


def test_tampered_trajectory_stays_blocked(prepared):
    db, payload = prepared
    store.save(db, "r", payload, source="python", clock=Clock("utc"))
    extend(db, ALL)
    with db.engine.begin() as c:
        c.execute(text("UPDATE _trade_trajectories SET payload_json='{}'"))
    with pytest.raises(ValueError, match="sem integridade"):
        store.load(db, "r", review=True)


def test_full_signature_takes_precedence_when_present(prepared):
    db, payload = prepared
    store.save(db, "r", payload, source="python", clock=Clock("utc"))
    extend(db, ALL)
    new = store.save(db, "r", payload, source="python", clock=Clock("utc"))
    report = store.load(db, "r", review=True)
    assert report["trajectory_id"] == new
    assert report["ledger_review"]["added_columns"] == ()
    assert store.load(db, "r")["trajectory_id"] == new


def test_book_and_trajectory_view_are_consistent_but_original_cannot_be_promoted(setup):
    db, run, _ = setup
    ident = run["run_id"]
    before = service.query(db, ident)
    check_columns(db, ident)
    assert service.query(db, ident) == before
    book = run_book.book(db, ident)
    assert book["subject"] is None and not book["evidence"]
    assert any("colunas originais" in msg for msg in book["issues"])
    assert not any("Trajetória completa" in msg for msg in book["issues"])
    assert book["trades"]


def test_reader_checks_every_row_again_during_consultation(setup, monkeypatch):
    db, run, _ = setup
    ident = run["run_id"]
    extend(db, ALL)
    original = ledger.load
    def changed(*args, **kwargs):
        frame = original(*args, **kwargs)
        if kwargs.get("connection") is not None:
            # A chamada dentro de store.load vê os dados do banco.
            return frame
        frame.loc[frame.index[-1], "trailing_stop_applied"] = 0
        return frame
    monkeypatch.setattr(ledger, "load", changed)
    book = run_book.book(db, ident)
    assert any("mudou durante a consulta" in msg for msg in book["issues"])
    assert any("Trajetória completa" in msg for msg in book["issues"])
