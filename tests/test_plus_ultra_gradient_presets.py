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
