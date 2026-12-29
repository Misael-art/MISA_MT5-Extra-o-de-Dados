"""Carga reproduzível do auditor. Não cria ordens ou carteiras no terminal."""
from collections import defaultdict

import numpy as np
import pytest

from mt5_extracao.composition import ultra, ultra_gradients as grid, ultra_grid_budget
from mt5_extracao.laboratory import ultra_grid_audit, ultra_market
from mt5_extracao.presets import ultra_gradient
from tests.test_plus_ultra_gradient_presets import original


@pytest.mark.parametrize("owners", [2,12,32])
def test_concurrent_replacement_cycles(tmp_path,owners):
    quotes=[100,105,110,115,120,115,110,105,100,99]
    ticks=np.zeros(len(quotes),dtype=ultra_market.TICK)
    ticks["time_msc"]=range(100,110)
    ticks["ask"]=quotes
    ticks["bid"]=ticks["ask"]-1
    (tmp_path/"market").mkdir()
    ticks.tofile(tmp_path/"market"/"ticks.bin")
    spec=grid.plan("gradiente_reposicao",4,5)
    steps=ultra_grid_budget.size(spec,[100]*9,ceiling=1000,min_steps=1,max_steps=10)
    assert steps["steps"]==[1]*9
    selection={"ha_hilo":[dict(method=grid.plan("gradiente_reposicao",4,5,target_milli_r=1000+20*k),
                               risk_bp=1) for k in range(owners)]}
    routes=ultra_gradient.bind([original()],selection,1000)
    assert ultra.index(routes,"EURUSD","M5")["conditions"]==owners
    plan=dict(routes=routes,purpose="diagnostic_only",cap_pct=1,
              basis=dict(terms=dict(point=1,tick_size=1,volume_step=".01")))
    rows=defaultdict(list)
    def event(tag,*fields):
        rows[tag].append(list(map(str,fields)))
    deals=[]
    for j,(i,price) in enumerate(zip([0,1,2,3,4,8,7,6,5],quotes)):
        average=(sum(quotes[:j+1])+j)//(j+1)
        for route in routes:
            m=route["magic"]
            pos=m+j*owners
            ticket=pos+5000
            deals.append(dict(msc=100+j,position=pos,ticket=ticket,order=pos,owner=m,type="DEAL_TYPE_BUY",
                              entry="DEAL_ENTRY_IN",steps=1,price=price,sl=50))
            event("GRIDFILL",m,100+j,j+1,m,i,pos,pos,ticket,1,price,price,1,average,50,150+m-1000,5,100)
            if i:
                event("GRIDORDER",m,100+j,0,4,1,10009,pos,ticket,".01","ok")
            active=owners if j else len(deals)
            event("GRIDRISK",m,100+j,j+1,i,9,10,9*active,100000,200*active,100000,9*active-len(deals),1,8-j)
    for d in deals.copy():
        deals.append(dict(d,ticket=d["ticket"]+5000,msc=109,entry="DEAL_ENTRY_OUT"))
    for r in routes:
        m=r["magic"]
        event("GRIDEND",m,109,10,m,9,"fim da fita")
    def run():
        return ultra_grid_audit.inspect(plan,rows,deals,tmp_path,lambda:None)
    proof=run()
    assert proof["peak"]==proof["fills"]==owners*9
    assert proof["cycles"]==owners
    assert all(p["peak"]==9 and p["adds"]==8 and p["replacements"]==4
               for p in proof["participants"].values())
    assert run()==proof
    rows["GRIDFILL"][-1][0]=str(routes[0]["magic"])
    with pytest.raises(ValueError,match="negócio"):
        run()


def test_technical_selection_is_independent_per_owner():
    from mt5_extracao.laboratory.ultra_diagnostic import gradient_selection
    a=gradient_selection()
    assert [m["method"]["mode"] for m in a["ha_hilo"]]==list(grid.MODES)
    assert sum(r["risk_bp"] for family in a.values() for r in family)==35
    a["donchian"][0]["method"]["weights"][0]=2
    assert a["ha_hilo"][0]["method"]["weights"]==[1,1,1]
    assert a!=gradient_selection()
