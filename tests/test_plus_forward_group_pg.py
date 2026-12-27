"""Registro único de confirmação e reserva no PostgreSQL."""
from tests.plus_postgres import env, plus_pg  # noqa: F401
from tests.test_plus_forward_group import verify_selection


def test_selection_pg(plus_pg, monkeypatch):
    verify_selection(plus_pg, monkeypatch)
