from copy import deepcopy
import json

import pytest

from mt5_extracao.composition import ultra_gradients as grid
from mt5_extracao.presets import ultra_gradient as saved
from mt5_extracao.experiments.schema import encoded
from tests.test_plus_ultra_gradients import route


def original():
    return dict(route(),robot="robot",inputs={"InpRiskPct":"0.500"},source_fingerprint="source",risk_pct="0.500")


def test_restore_bound_preset_and_do_not_mutate_control():
    base=original()
    cfg=grid.plan(grid.MODES[5],2,100)
    packet=saved.freeze(base,cfg,8,revision=2)
    restored=json.loads(encoded(packet))
    plain,cycle=saved.bind([base],{"ha_hilo":[None,restored]},800)
    assert "gradient" not in plain and "gradient" not in base
    assert cycle["gradient"]==cfg and cycle["magic"]==801
    saved.check(cycle)
    for name in ("symbol","package","timeframe","inputs","source_fingerprint"):
        with pytest.raises(ValueError):
            saved.apply(dict(base,**{name:"other"}),restored)
    bad=deepcopy(cycle)
    bad["gradient"]["weights"][0]=5
    with pytest.raises(ValueError):
        saved.check(bad)
    with pytest.raises(ValueError):
        saved.apply(base,dict(packet,risk_bp=20))
    for bp in (0,51,True,0.1):
        with pytest.raises(ValueError):
            saved.freeze(base,cfg,bp)


def test_cannot_implicitly_select_or_promote_grid():
    for s in ({},{"other":[None]},{"ha_hilo":[]},{"ha_hilo":[None]},{"ha_hilo":[{"risk_bp":1}]}):
        with pytest.raises(ValueError):
            saved.bind([original()],s,800)


def test_same_signal_multiple_named_methods():
    from mt5_extracao.composition import ultra
    methods=[dict(method=grid.plan(m,2,5,target_milli_r=500),risk_bp=5) for m in grid.MODES]
    owners=saved.bind([original()],{"ha_hilo":methods},700)
    assert len(set(map(ultra.slot_name,owners)))==6
    assert len(ultra.index(owners,"EURUSD","M5")["groups"])==1


def test_repeat_uses_receipt_as_source_for_all_variants(monkeypatch):
    from mt5_extracao.robots import ultra_attempts
    from mt5_extracao.experiments.schema import digest
    base=original()
    methods=[None]+[dict(method=grid.plan(m,2,5,target_milli_r=500),risk_bp=5) for m in grid.MODES]
    owners=saved.bind([base],{"ha_hilo":methods},700)
    flags=dict(activation_authorized=False,economic_approval=False)
    policy=dict(routes=owners,purpose="diagnostic_only",**flags)
    policy["plan_sha256"]=digest(policy)
    receipt=dict(status=policy["purpose"],preset=dict(policy=policy),**flags)
    monkeypatch.setattr(ultra_attempts,"read",lambda db,key:dict(state="insufficient"))
    monkeypatch.setattr(ultra_attempts,"evidence",lambda db,cfg,item:receipt)
    selection=saved.replay_selection(None,None,"test")
    assert saved.bind([base],selection,700)==owners
    selection["ha_hilo"][1]["method"]["weights"][0]=7
    assert owners[1]["gradient"]["weights"][0]==1
    with pytest.raises(ValueError):
        saved.bind([base],selection,700)
    policy["routes"][1]["inputs"]["InpRiskPct"]="0.001"
    with pytest.raises(ValueError):
        saved.replay_selection(None,None,"test")
