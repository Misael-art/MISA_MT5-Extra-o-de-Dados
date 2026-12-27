"""Uma hipótese por alteração declarada. Sem seleção por retorno ou busca fora da grade."""
from copy import deepcopy
import pytest

from mt5_extracao.robots import budget, operational, store
from mt5_extracao.strategies import BACKTEST_REGISTRY
from mt5_extracao.experiments import forward_plan, run_validation
from tests.test_mt5_plus_studies import env
from tests.test_plus_batch_review import BODY, BATCH, REVIEW, _review, _submit, wait
from tests.test_plus_forward import REQUEST, observed, evaluate
from tests.test_plus_forward_group import _book, _assessment

ROBOT = "python:ema_atr"
REGISTERED = dict(registered=True,extra=[])
AXIS = dict(robot=ROBOT,field="fast",values=[14])


def test_registered_axes_include_each_value_once_and_only_one_change(env):
    client, _ = env()
    robots = ["python:"+x for x in BACKTEST_REGISTRY]
    plan = _review(client,dict(BODY,robots=robots,methods=["fixed_r"],parameter_grid=REGISTERED))
    catalog = client.get("/api/backtests/options").json()["operational"]
    assert catalog["axes"] == operational.declared_axes()
    assert len(catalog["axes"]) == 6
    for robot in robots:
        rows = [r for r in plan["details"] if r["robot"]==robot]
        control, = [r["params"] for r in rows if r["method_id"] == "reference"]
        grid = [r for r in rows if r["method_id"] == "parameter"]
        name = robot.split(":")[1]
        expected = {(k,v) for k,values in BACKTEST_REGISTRY[name].param_grid.items()
                          for v in values if v != control[k]}
        assert len(expected) == len(grid)
        for r in grid:
            changed, = [(k,v) for k,v in r["params"].items() if v != control[k]]
            expected.remove(changed)
            assert r["composition"] is None and r["variant"] == f"{changed[0]} = {changed[1]}"
        assert not expected
        assert all(r["params"] == control for r in rows if r["method_id"]!="parameter")


def test_grid_rejects_duplicates_foreign_and_off_axis_values_and_changes_before_confirm(env):
    client, _ = env()
    for bad in (None, {}, dict(registered=1,extra=[]),dict(registered=False,extra=[]),dict(REGISTERED,another=True),
                *[dict(REGISTERED,extra=[v]) for v in (
                    [],dict(AXIS,values=[]),dict(AXIS,values=[1,1]),dict(AXIS,field="trend"),
                    dict(AXIS,values=[10]),dict(AXIS,values=[True]),dict(AXIS,values=[4.5]),
                    dict(AXIS,values=list(range(4096))),dict(AXIS,robot="python:donchian"))]):
        assert client.post(REVIEW,json=dict(BODY,parameter_grid=bad)).status_code==400
    body = dict(BODY,parameter_grid=dict(registered=False,extra=[AXIS]))
    assert client.post(BATCH,json=body).status_code==409
    plan = _review(client,body)
    changed = deepcopy(body)
    changed["parameter_grid"]["extra"][0]["values"][0]=13
    assert client.post(BATCH,json=dict(changed,review_id=plan["review_id"])).status_code==409
    body["parameter_grid"]["extra"] = [dict(AXIS,values=[20])]
    assert client.post(REVIEW,json=body).status_code==400


def test_parameter_trials_are_distinct_and_reusable(env):
    client, ctx = env()
    body=dict(BODY,parameter_grid=dict(REGISTERED,extra=[AXIS]))
    for resume in (False,True):
        plan = _review(client,dict(body,resume=resume))
        assert plan["eligible"] == 5
        job = wait(client,_submit(client,plan).json())
        assert job["state"]=="concluido",job["lines"]
        assert job["result"]["summary"]["skipped"]==(5 if resume else 0)
        items = budget.checkpoint(ctx.db,job["batch_id"])["plan"]["jobs"]
        assert len(set(i["key"] for i in items))==5 and len({i["data_manifest_id"] for i in items})==1
        runs=store.load_run_summaries(ctx.db)
        assert len(runs)==5 and {r["params"]["fast"] for r in runs}=={10,14,20,30}
        assert len({r["metrics"]["execution_identity"]["digest"] for r in runs}) == 5


def test_selection_compares_parameter_to_same_reference_and_corrects_for_all(env,monkeypatch):
    client,ctx = env()
    observed(ctx)
    plan = _review(client,dict(REQUEST,methods=[],forward=dict(REQUEST["forward"],family=1),
                               parameter_grid=REGISTERED))
    assert plan["eligible"]==4 and plan["forward"]["criteria"]["family"]>=4
    job=wait(client,_submit(client,plan).json())
    assert job["state"]=="concluido"
    items=client.get("/api/backtests/book").json()["items"]
    key=items[0]["run_id"]
    state = _book(client,key)["forward"]
    assert len(state["choices"])==4
    ref, = [row["run"] for row in state["choices"] if row["method"]=="reference"]
    keys = [row["run"] for row in state["choices"] if row["method"]=="parameter"]
    evaluated = []
    def score(item,*args,**kwargs):
        evaluated.append(item.record["run_id"])
        return _assessment(True)
    monkeypatch.setattr(run_validation,"pair",score)
    group = evaluate(client,"forward",step="select",run_id=keys[0],protocol_id=state["id"],
                     members=[keys[1]],acknowledge=True)
    assert group["state"]=="concluido",group
    assert sorted(evaluated) == sorted([ref, *keys[:2]])
    receipts = []
    base = _book(client,ref)["subject"]
    for key in keys[:2]:
        result = _book(client,key)
        selected = result["forward"]["evidence_ids"]
        from mt5_extracao.strategies import verdicts
        payload = verdicts.get(ctx.db,selected[0])["payload"]
        assert payload["selection"]["reference"] == base
        receipts.append((payload["reference_receipt"],payload["reference"]))
        assert not payload["approved"] and not payload["activation_authorized"]
    assert not _book(client,keys[2])["forward"]["evidence_ids"]
    assert receipts[0] == receipts[1] and receipts[0][0]["signals"]


def test_resolution_accounts_for_all_attempts_before_scoring():
    from configparser import ConfigParser
    from mt5_extracao.strategies.session_statistics import Protocol
    config = ConfigParser()
    for n in (1, 100, 168, 1024, 4096, 5000, 5001):
        frozen = Protocol.for_config(config, family=n)
        assert 2000 <= frozen.draws <= 100000
        assert (n <= frozen.alpha*(frozen.draws+1)) == (n <= 5000)
