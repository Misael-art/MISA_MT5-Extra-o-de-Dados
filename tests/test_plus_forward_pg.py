"""Prova por ensaio com precisão original do PostgreSQL no schema de QA efêmero da CI."""
import os

import pytest

from mt5_extracao.experiments import frozen
from mt5_extracao.strategies import verdicts
from tests.postgres_helpers import isolated_postgresql_database
from tests.test_mt5_plus_studies import env
from tests.test_plus_forward import launch, observed, evaluate


@pytest.mark.skipif(not os.environ.get("MT5X_TEST_PG_URL"), reason="CI PostgreSQL exige MT5X_TEST_PG_URL isolada")
def test_protected_windows_and_exact_replay_pg(env):
    with isolated_postgresql_database(os.environ["MT5X_TEST_PG_URL"], broker_utc_offset=0) as db:
        client, ctx = env()
        ctx._db = db
        observed(ctx)
        request = launch(client, ctx)
        trial = frozen.load(db, request["run_id"])
        assert trial.reproduce(db).trades
        job = evaluate(client, "forward", step="select", **request)
        assert job["state"] == "concluido", job
        item = verdicts.get(db, job["result"]["id"])
        assert item["subject"] == trial.subject and not item["payload"]["passed"]
        assert evaluate(client, "forward", step="select", **request)["state"] == "erro"
