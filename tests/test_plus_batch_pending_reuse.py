"""A opção da revisão vale também para um item ainda sem reserva ao retomar."""
import pytest

from mt5_extracao.robots import budget, store
from tests.test_mt5_plus_studies import env, _bars
from tests.test_plus_batch_review import BATCH, BODY, _review, _submit, wait


def execute(client, request):
    accepted = _submit(client, _review(client, request))
    assert accepted.status_code == 202, accepted.text
    return wait(client, accepted.json())


def retry(client, case):
    path = BATCH + "/" + case["batch_id"] + "/resume"
    offer = case["result"]["retry"]
    response = client.post(path, json={"revision": offer["revision"], "confirm": True})
    assert response.status_code == 202, response.text
    return wait(client, response.json())


@pytest.mark.parametrize("reuse,change,expected", [
    (True, "none", True), (True, "after", True),
    (True, "before", False), (False, "none", False),
])
def test_unstarted_symbol_uses_only_requested_identity_in_frozen_snapshot(env, reuse, change, expected):
    client, ctx = env()
    earlier = execute(client, dict(BODY, symbols=["Z"]))
    available = earlier["result"]["batch"][0]["run"]["run_id"]
    if change == "before":
        ctx.db.save_ohlcv_data("Z", "5 minutos", _bars(900, drift=8))
    ctx.config["ROBOTS"] = {"batch_max_jobs": "1"}
    limited = execute(client, dict(BODY, symbols=["X", "Y", "Z"], resume=reuse))
    assert limited["state"] == "interrompido" and limited["current"] == 1
    assert limited["result"]["retry"]["pending"] == 2
    start = limited["result"]["batch"][0]["run"]["run_id"]
    if change == "after":
        ctx.db.save_ohlcv_data("Z", "5 minutos", _bars(900, drift=8))
    client, ctx = env()
    ctx.config["ROBOTS"] = {"batch_max_jobs": "3"}
    finished = retry(client, limited)
    assert finished["state"] == "concluido", finished.get("error")
    x, y, z = finished["result"]["batch"]
    assert x["run"]["run_id"] == start and x["reuse_basis"] == "checkpoint"
    assert not y["skipped"]
    assert z["skipped"] is expected
    assert (z["run"]["run_id"] == available) is expected
    if expected:
        assert z["reuse_basis"] == "execution_identity"
    assert len(store.load_runs(ctx.db)) == (3 if expected else 4)
    saved = client.get(BATCH + "?limit=50").json()["latest"]
    assert saved["result"]["summary"] == finished["result"]["summary"]
    assert saved["result"]["batch"][2]["run"]["run_id"] == z["run"]["run_id"]


@pytest.mark.parametrize("explicit", [True, False])
def test_failed_item_keeps_its_reservation_if_another_batch_has_since_completed(env, monkeypatch, explicit):
    client, ctx = env()
    request = dict(BODY, resume=True, symbols=["X", "Y"])
    # A marca de histórico participa da revisão. Ela precisa estar estável entre
    # as tentativas, sem deixar um resultado elegível para a configuração pedida.
    seed = execute(client, dict(request, resume=False, strategy_params={"python:ema_atr": {"fast": 11}}))
    assert seed["result"]["summary"]["tested"] == 2
    signature = _review(client, request)["review_id"]
    original = store.save_run

    def once(db, record, *args, **kwargs):
        if record["symbol"] == "Y":
            raise RuntimeError("Interrupção controlada antes de gravar.")
        return original(db, record, *args, **kwargs)

    with monkeypatch.context() as mp:
        mp.setattr(store, "save_run", once)
        partial = execute(client, request)
    assert partial["state"] == "parcial" and partial["result"]["retry"]["failed"] == 1
    plan = budget.checkpoint(ctx.db, partial["batch_id"])
    reserved, = [j["run_id"] for j in plan["jobs"] if j["status"] == "failed"]
    alternate = execute(client, dict(BODY, symbols=["Y"]))
    new_id = alternate["result"]["batch"][0]["run"]["run_id"]
    assert new_id != reserved
    assert _review(client, request)["review_id"] == signature
    final = retry(client, partial) if explicit else execute(client, request)
    assert final["state"] == "concluido", final.get("error")
    assert final["batch_id"] == partial["batch_id"]
    x, y = final["result"]["batch"]
    assert x["skipped"] and not y["skipped"]
    assert y["run"]["run_id"] == reserved
    assert len(store.load_runs(ctx.db)) == 5


@pytest.mark.parametrize("workflow,resume,forward", [
    ("plus-batch-v2", True, {"selection": "training"}),
    ("plus-batch-v2", False, None),
    ("plus-base-v2", True, None),
    ("campaign", True, None),
])
def test_other_protocols_do_not_enable_cross_batch_reuse_on_explicit_retry(env, workflow, resume, forward):
    _, ctx = env()
    control = budget.Budget(ctx.db, ctx.config, batch_id="reserved-protocol")
    context = dict(workflow=workflow, request={"resume": resume}, forward=forward)
    control.begin(dict(jobs=[{"key": "a"}], context=context))
    try:
        assert not control.can_reuse_pending("a", explicit=True)
        assert not control.can_reuse_pending("a", explicit=False)
    finally:
        control.finish()
