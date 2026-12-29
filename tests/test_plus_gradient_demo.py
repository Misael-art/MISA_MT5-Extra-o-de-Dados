"""Diagnóstico WEB de uma seleção congelada. Não chama o terminal."""
from copy import deepcopy

import pytest
from sqlalchemy import text

from mt5_extracao.api import run_assessments, ultra_view
from mt5_extracao.api.studies import StudyError
from mt5_extracao.composition import base_composition, ultra, ultra_gradients as grids
from mt5_extracao.experiments.schema import digest
from mt5_extracao.laboratory import gradient_demo as demo, ultra_diagnostic
from mt5_extracao.presets import ultra_gradient
from tests.test_mt5_plus_studies import env
from tests.test_plus_ultra_gradient_presets import original


def reference(key):
    data = base_composition(key,symbol="EURUSD",timeframe="M5",risk_fraction=.005).to_dict()
    operations = {k:v for k,v in data.items() if k not in
                  {"strategy","context","orientation","sizing","composition_schema_version"}}
    return dict(original(),strategy=key,parameters=data["strategy"]["params"],orientation=data["orientation"],
                operations=operations)


def plan():
    routes = []
    for i,mode in enumerate(grids.MODES):
        key = "ema_atr" if i%2 else "ha_hilo"
        gradient = grids.plan(mode,2,100 if mode in grids.ATR else 5,target_milli_r=1500)
        data = base_composition(key,symbol="EURUSD",timeframe="M5",risk_fraction=.0005,gradient=gradient).to_dict()
        routes.append(dict(priority=i,strategy=key,gradient=grids.LABELS[mode],composition=data,
                           preset=digest(data),candidate_revision=i+1))
    return dict(scope=dict(symbol="EURUSD",timeframe="M5"), routes=routes, request=dict(cap_bp=100),
                activation_authorized=False,economic_approval=False)


def test_research_tester_has_a_distinct_closed_endpoint_and_requires_consent():
    request = dict(action="ultra_research_tester",signature="a"*64, day="2026-11-24",acknowledge=True)
    assert ultra_view.parse(request,native=True)==request
    for bad in (dict(day=""), dict(day="2026-02-29"),dict(acknowledge=1),dict(acknowledge=False),
                dict(signature="X"*64),dict(variants=[]),dict(account="real")):
        with pytest.raises(StudyError):
            ultra_view.parse({**request,**bad},native=True)
    with pytest.raises(StudyError):
        run_assessments.parse(request)


@pytest.mark.parametrize(("slot","module"), [
    ("entry", dict(mode="limit",params=dict(distance_points=20))),
    ("profit_exit",dict(mode="signal_exit",params={})),
    ("protection",dict(mode="trailing_points",params=dict(distance_points=20))),
    ("partial_exit_plan",dict(mode="disabled",params={})),
    ("orientation",dict(mode="inverted",params={})),
    ("filters",[dict(mode="cooldown_v1",params=dict(seconds=60))]),
    ("sizing",dict(mode="risk_fraction",params=dict(risk_fraction=.00015,compound=True))),
])
def test_a_single_extra_policy_blocks_every_route_without_substitution(slot,module):
    p=plan()
    p["routes"][3]["composition"][slot]=module
    verdict=demo.review(p)
    assert not verdict["allowed"] and len(verdict["issues"])==1
    with pytest.raises(ValueError):
        demo.selection(p,[reference("ema_atr"),reference("ha_hilo")])


def test_same_priorities_risk_and_revisions_from_research_to_receipt(env):
    _,ctx=env()
    p=plan()
    assert demo.review(p)["allowed"]
    owners=[reference("ema_atr"),reference("ha_hilo")]
    desired=demo.selection(p,owners)
    rows=ultra_gradient.bind(owners,desired,501)
    assert [t["gradient"]["mode"] for t in rows]==list(grids.MODES)
    assert [t["gradient_preset"]["revision"] for t in rows]==list(range(1,7))
    assert [t["magic"] for t in rows]==list(range(501,507))
    assert all(t["gradient_preset"]["risk_bp"]==5 for t in rows)
    assert ultra.index(rows,"EURUSD","M5")["conditions"]==6
    cell,=ultra_diagnostic.matrix(["EURUSD"],["M5"],["2026-11-24"])
    flags=dict(activation_authorized=False,economic_approval=False)
    policy=dict(**flags,purpose="diagnostic_only",symbol=cell["symbol"],timeframe=cell["timeframe"],
                start_msc=cell["start"],end_msc=cell["end"],routes=rows)
    policy["plan_sha256"]=digest(policy)
    receipt=dict(**flags,status="diagnostic_only",attempt="b"*32,preset=dict(policy=policy))
    state=dict(attempt=receipt["attempt"],receipt=digest(receipt),plan=policy["plan_sha256"])
    proof=demo.link(ctx.db,p,state,receipt,desired,cell)
    assert proof["signature"]==digest(p) and len(proof["participants"])==6
    assert demo.link(ctx.db,p,state,receipt,desired,cell)==proof
    with ctx.db.engine.connect() as conn:
        assert conn.execute(text("SELECT COUNT(*) FROM _gradient_demo_links")).scalar()==1
    wrong=deepcopy(desired)
    wrong["ha_hilo"][0]["priority"]=1
    with pytest.raises(ValueError):
        ultra_gradient.bind(owners,wrong,501)
    with pytest.raises(ValueError):
        demo.selection(p,[dict(owners[0],source="M1"),owners[1]])
    with pytest.raises(ValueError):
        demo.link(ctx.db,p,state,dict(receipt,activation_authorized=True),desired,cell)
    with pytest.raises(ValueError):
        demo.link(ctx.db,p,state,receipt,desired,dict(cell,end=0))


def test_repeat_keeps_owners_interleaved_in_the_saved_priority(monkeypatch):
    from mt5_extracao.robots import ultra_attempts
    owners = [reference("ema_atr"), reference("ha_hilo")]
    selected = demo.selection(plan(), owners)
    routes = ultra_gradient.bind(owners, selected, 501)
    flags = dict(activation_authorized=False, economic_approval=False)
    policy = dict(routes=routes, purpose="diagnostic_only", shared=dict(rule="selected_only"), **flags)
    policy["plan_sha256"] = digest(policy)
    receipt = dict(status=policy["purpose"], preset=dict(policy=policy), **flags)
    monkeypatch.setattr(ultra_attempts, "read", lambda db,key:dict(state="insufficient"))
    monkeypatch.setattr(ultra_attempts, "evidence", lambda db,cfg,item:receipt)
    replay = ultra_gradient.replay_selection(None, None, "test")
    assert ultra_gradient.bind(owners, replay, 501) == routes
    replay["ha_hilo"][0]["priority"] = 1
    with pytest.raises(ValueError):
        ultra_gradient.bind(owners, replay, 501)
