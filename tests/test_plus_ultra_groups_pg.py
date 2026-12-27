"""Congelamento conjunto de condições sob orçamentos de carteira no PostgreSQL."""
from tests.plus_postgres import env, plus_pg  # noqa: F401
from tests.test_plus_ultra_groups import verify_group


def test_grouped_pg(plus_pg, monkeypatch):
    verify_group(plus_pg,monkeypatch)
