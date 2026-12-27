"""O recibo, a revisão e a retomada precisam reconhecer o mesmo ambiente numérico."""
import platform

import numpy as np
import pandas as pd
import pytest

from mt5_extracao.api.backtests_view import BacktestBatches
from mt5_extracao.api.base_view import Batteries
from mt5_extracao.api.studies import StudyError
from mt5_extracao.robots import backtest, budget, store
from tests.test_mt5_plus_studies import env
from tests.test_plus_batch_review import BATCH, BODY, _review, _submit, wait
from tests.test_plus_batch_retry import _limited
from tests.test_plus_battery_retry import URL, _plan, _wait


def change(monkeypatch, component):
    if component == "python":
        monkeypatch.setattr(platform, "python_version", lambda: "3.12.901")
    else:
        monkeypatch.setattr(np if component == "numpy" else pd, "__version__", "2.3.901")


@pytest.mark.parametrize("component", ["python", "numpy", "pandas"])
def test_runtime_change_invalidates_frozen_review_before_submission(env, monkeypatch, component):
    client, ctx = env()
    original = _review(client, BODY)
    code = backtest._execution_code_digest()
    with monkeypatch.context() as mp:
        change(mp, component)
        assert backtest._execution_code_digest() != code
        assert _review(client, BODY)["review_id"] != original["review_id"]
        assert _submit(client, original).status_code == 409
        assert not store.load_runs(ctx.db)
    assert _review(client, BODY)["review_id"] == original["review_id"]


@pytest.mark.parametrize("battery", [False, True])
def test_different_runtime_never_claims_interrupted_batch(env, monkeypatch, battery):
    if battery:
        client, ctx = env()
        ctx.config["ROBOTS"] = {"batch_max_jobs": "1"}
        job = _wait(client, client.post(URL, json=_plan(client, ctx.db)))
        assert job["state"] == "interrompido" and job["current"] == 1
        path = URL + "/" + job["batch_id"] + "/resume"
        body = {"confirm": True, "revision": job["result"]["retry"]["revision"]}
    else:
        client, ctx, job, path, body = _limited(env)
    ctx.config["ROBOTS"] = {"batch_max_jobs": "6"}
    before = budget.checkpoint(ctx.db, job["batch_id"])
    with monkeypatch.context() as mp:
        change(mp, "python")
        reply = client.post(path, json=body)
        if reply.status_code == 202:
            _wait(client, reply, URL if battery else BATCH)
        assert reply.status_code == 409
        assert reply.json()["state"] == "ambiente_incompativel"
        assert "ambiente" in reply.json()["message"].lower()
        # O caminho automático não recebe o token de confirmação do navegador.
        handler = Batteries() if battery else BacktestBatches()
        with pytest.raises(StudyError, match="ambiente"):
            handler.submit(ctx, before["plan"]["context"]["request"], recovery_id=job["batch_id"])
        assert budget.checkpoint(ctx.db, job["batch_id"]) == before
        assert len(store.load_runs(ctx.db)) == 1
    restored = _wait(client, client.post(path, json=body), URL if battery else BATCH)
    assert restored["state"] == "concluido"
    assert restored["result"]["summary"]["skipped"] == 1
    assert restored["batch_id"] == job["batch_id"]


def test_runtime_is_visible_in_identity_and_changed_runtime_cannot_skip(env, monkeypatch):
    client, ctx = env()
    request = dict(BODY, resume=True)
    plan = _review(client, request)
    first = wait(client, _submit(client, plan).json())
    assert first["state"] == "concluido"
    saved = budget.checkpoint(ctx.db, first["batch_id"])
    original, = store.load_runs(ctx.db)
    identity = original["metrics"]["execution_identity"]
    expected = dict(python=platform.python_version(), numpy=np.__version__, pandas=pd.__version__)
    assert identity["runtime"] == plan["runtime"] == saved["plan"]["context"]["runtime"] == expected
    with monkeypatch.context() as mp:
        change(mp, "python")
        other = wait(client, _submit(client, _review(client, request)).json())
        assert other["state"] == "concluido"
        assert other["batch_id"] != first["batch_id"]
        assert other["result"]["summary"] == dict(total=1, tested=1, skipped=0, failed=0)
        assert len(store.load_runs(ctx.db)) == 2
    reused = wait(client, _submit(client, _review(client, request)).json())
    assert reused["result"]["summary"] == dict(total=1, tested=0, skipped=1, failed=0)
    assert reused["result"]["batch"][0]["run"]["run_id"] == original["run_id"]


def test_before_runtime_registration_book_stays_readable_without_resume(env, monkeypatch):
    client, ctx, job, _, _ = _limited(env)
    history = budget.checkpoint(ctx.db, job["batch_id"])
    original = history["plan"]["context"]
    # O servidor recebeu de uma versão anterior um plano sem versões numéricas.
    old = {k: v for k, v in original.items() if k != "runtime"}
    plan = dict(history["plan"], context=old)
    with monkeypatch.context() as mp:
        mp.setattr(budget, "checkpoint", lambda *_: dict(history, plan=plan))
        with pytest.raises(StudyError, match="ambiente"):
            BacktestBatches().submit(ctx, original["request"], recovery_id=job["batch_id"])
    assert len(store.load_runs(ctx.db)) == 1
    assert budget.checkpoint(ctx.db, job["batch_id"]) == history
