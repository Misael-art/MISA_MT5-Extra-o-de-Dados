"""Tentativa única, identidade e recuperação de evidências no PostgreSQL."""
from tests.plus_postgres import env, plus_pg  # noqa: F401
from tests.test_plus_ultra_native import verify_single_pass


def test_single_pass_pg(plus_pg, tmp_path, monkeypatch):
    verify_single_pass(plus_pg, tmp_path, monkeypatch)
