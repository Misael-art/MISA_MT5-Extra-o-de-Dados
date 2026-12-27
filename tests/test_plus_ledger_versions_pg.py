"""Consulta histórica em servidor sem migração das tabelas do usuário."""
import os

import pytest
from sqlalchemy import text

from mt5_extracao.trade_analytics import ledger
from mt5_extracao.trade_analytics.trajectories import store
from mt5_extracao.trade_analytics.trajectories.clocks import Clock
from mt5_extracao.strategies.backtester import BacktestConfig, SymbolSpec, run_backtest
from tests.postgres_helpers import isolated_postgresql_database
from tests.test_backtester import Manual, bars
from tests.test_plus_ledger_versions import ALL, PATTERN, check_columns


@pytest.mark.skipif(not os.environ.get("MT5X_TEST_PG_URL"), reason="sem PostgreSQL isolado")
@pytest.mark.parametrize("added", [PATTERN, ALL])
def test_history_pg(added):
    pytest.importorskip("psycopg")
    with isolated_postgresql_database(os.environ["MT5X_TEST_PG_URL"], broker_utc_offset=0) as db:
        data = bars([[100, 101, 99, 100], [100, 102, 99, 101], [101, 103, 100, 102]],
                    start="2026-01-05 10:00", freq="min")
        result = run_backtest(data, Manual(long=[0], stop={0: 90}),
                              SymbolSpec(point=1, tick_size=1, tick_value=1), BacktestConfig(),
                              observation_timeframe="M1")
        ledger.save_trades(db, "r", result.trades, symbol="X", timeframe="M1", source="python")
        store.save(db, "r", result.trajectory, source="python", clock=Clock("utc"))
        check_columns(db, "r", added)
        with db.engine.begin() as conn:
            conn.execute(text("UPDATE _trade_ledger SET entry_pattern=''"))
        with pytest.raises(ValueError, match="Ledger ou revisão"):
            store.load(db, "r", review=True)
