from tests.plus_postgres import env, plus_pg  # noqa: F401
from tests.test_plus_quote_sessions import verify_pause


def test_bulletin_trading_break_in_postgresql(plus_pg):
    verify_pause(plus_pg)
