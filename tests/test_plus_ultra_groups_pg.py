"""Congelamento conjunto de condições sob orçamentos de carteira no PostgreSQL."""
from tests.plus_postgres import env, plus_pg  # noqa: F401
from tests.test_plus_ultra_groups import verify_group


def test_grouped_pg(plus_pg, monkeypatch):
    verify_group(plus_pg,monkeypatch)


def test_api_cycle_postgres(plus_pg, monkeypatch):
    from tests.test_plus_ultra_cycle import check_api_cycle
    check_api_cycle(plus_pg, monkeypatch)
