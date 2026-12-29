import pytest
import numpy as np

from mt5_extracao.composition import ultra_gradients as grid
from mt5_extracao.robots import ultra_gradients as native
from mt5_extracao.laboratory import ultra_grid_audit as audit, ultra_market


@pytest.mark.parametrize("side",[1,-1])
def test_partial_by_ticket_freezes_new_levels_and_never_closes_the_entire_position(side):
    cfg=dict(trigger_milli_r=500,fraction_bp=5000)
    spec=grid.plan(grid.MODES[0],2,6,target_milli_r=1500,partial=cfg)
    assert "ug[0].fraction=5000" in native.configure(0,17,spec)
    data=np.zeros(5,dtype=ultra_market.TICK)
    data["time_msc"]=[1,2,3,4,5]
    quotes=[100,100-6*side,100+8*side,100-13*side,100]
    data["ask" if side>0 else "bid"]=quotes
    data["bid" if side>0 else "ask"]=[v-side for v in quotes]
    stop=100-side*20
    rows=[[17,i+1,i+1,7,i,7+i,7+i,7+i,side,p,p,5,100-side*3*i,stop,100+side*30,6,100]
          for i,p in enumerate(quotes[:2])]
    def run(parts):
        report={}
        audit.replay(spec,rows,[],None,5,data,1,report,lambda:None,parts=parts)
        return report
    parts=[(3,pos,5,2,3,100+7*side) for pos in (7,8)]
    assert run(parts)=={"partial_tickets":2,"partial_cycles":1}
    for wrong in ([],parts[:1],parts*2,[(3,7,5,3,2,107),parts[1]]):
        with pytest.raises(ValueError):
            run(wrong)
    for bad in (dict(cfg,fraction_bp=10000),dict(cfg,trigger_milli_r=1500),dict(cfg,fraction_bp=True)):
        with pytest.raises(ValueError):
            grid.plan(grid.MODES[0],2,6,target_milli_r=1500,partial=bad)
