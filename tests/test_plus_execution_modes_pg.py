"""Reprodução com preços e livro recarregados de um schema separado do PostgreSQL."""
import os

import pytest
from sqlalchemy import text

from tests.postgres_helpers import isolated_postgresql_database
from tests.test_mt5_plus_studies import env, _bars
from tests.test_plus_batch_review import BODY, _review, _submit, wait
from tests.test_plus_execution_modes import COMPARE


@pytest.mark.skipif(not os.environ.get("MT5X_TEST_PG_URL"), reason="Requer PostgreSQL isolado")
def test_reference_all_curves_and_prices_round_trip(env):
    with isolated_postgresql_database(os.environ["MT5X_TEST_PG_URL"], broker_utc_offset=0) as db:
        client, ctx = env()
        ctx._db = db
        db.save_symbol_spec("X", dict(point=.01, digits=2, tick_size=.01, tick_value=1., volume_min=1.,
                                      volume_step=1., volume_max=100., contract_size=100., spread=1.,
                                      currency_profit="BRL"), source="synthetic_test")
        assert db.save_ohlcv_data("X", "5 minutos", _bars(800))
        plan = _review(client, dict(BODY, study_risk_pct=.42,
                                    study_costs=dict(account_currency="BRL", commission_per_lot=.73,
                                                     slippage_points=1)))
        assert plan["eligible"] == 1, plan["counts"]
        job = wait(client, _submit(client, plan).json())
        assert job["state"] == "concluido", job.get("error")
        result = job["result"]["batch"][0]["run"]
        request = dict(run=result["run_id"], modes=["ponto_fixo","alvo_r"])
        answer = client.post(COMPARE, json=request)
        assert answer.status_code == 200, answer.text
        mode = answer.json()["modes"]["ponto_fixo"]
        assert mode["metrics"]["n"] == result["metrics"]["trades"] > 0
        assert mode["metrics"]["net"] == pytest.approx(result["metrics"]["net_profit"],abs=1.e-6)
        with db.engine.begin() as conn:
            conn.execute(text("UPDATE _trade_ledger SET entry_price=entry_price+0.01 WHERE seq=0 AND run_id=:r"),
                         dict(r=result["run_id"]))
        assert client.post(COMPARE, json=request).status_code == 400
