"""Prioridades, exposição, persistência e adulteração do plano em PostgreSQL."""
from tests.plus_postgres import env, plus_pg  # noqa: F401
from tests.test_plus_portfolio import verify_projection


def test_projection_pg(plus_pg):
    verify_projection(plus_pg)
