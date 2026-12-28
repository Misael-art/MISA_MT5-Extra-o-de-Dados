from copy import deepcopy

import pytest

from mt5_extracao.composition import ultra, ultra_gradients as grid


def route(i=0):
    return dict(symbol="EURUSD",timeframe="M5",strategy="ha_hilo",magic=300+i,priority=i,
                orientation="normal",parameters={},source="M5",units=5,revision=1,
                package="a",candidate="b",origin="c",operations={"entry":"market"})


@pytest.mark.parametrize("mode",grid.MODES)
def test_cycle_is_bounded_and_distinct_from_signal(mode):
    spec=grid.plan(mode,4,100,target_milli_r=1500)
    a,b=route(),dict(route(1),gradient=spec)
    index=ultra.index([a,b],"EURUSD","M5")
    actions=index["groups"][0]["actions"]
    assert len(actions)==2 and actions[0]["condition"]!=actions[1]["condition"]
    assert len(grid.legs(spec))==spec["position_limit"]==(9 if mode==grid.MODES[5] else 5)
    with pytest.raises(ValueError):
        ultra.index([dict(a,gradient=spec),b],"EURUSD","M5")
    for field,broken in (("distance",False),("levels",0),("weights",[1]),("exit","other"),
                         ("position_limit",10),("unit","other"),("levels",5),("weights",[True]*5)):
        with pytest.raises(ValueError):
            grid.validate(dict(spec,**{field:broken}))


def test_replacement_requires_corresponding_fill():
    spec=grid.plan("gradiente_reposicao",2,10,weights=[1,2,3])
    assert grid.legs(spec)==[(0,0,-1,1),(1,1,0,2),(2,2,1,3),(3,0,1,2),(4,1,2,3)]
    spec["weights"][-1]=1
    with pytest.raises(ValueError):
        grid.validate(spec)
    with pytest.raises(ValueError):
        grid.plan("gradiente_vetor",2,10,weights=[1,2,3])
