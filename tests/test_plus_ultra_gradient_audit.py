from copy import deepcopy
import pytest
import numpy as np

from mt5_extracao.laboratory import ultra_grid_audit as audit, ultra_market
from mt5_extracao.composition import ultra_gradients as grid


@pytest.mark.parametrize("side",[-1,1])
@pytest.mark.parametrize("mode",grid.MODES)
def test_replay_cycle_against_each_tick(side,mode):
    spec=grid.plan(mode,1,5,weights=[1,2],target_milli_r=2000)
    buy=side>0
    direction=1 if mode in grid.FORWARD else -1
    stop=100-side*20
    prices=[100,100+side*direction*5,100,100+2*side]
    moves=[]
    if mode==grid.MODES[2]:
        prices[2]=100+side*6
        moves=[(2,100,"grid_pyramid")]
    data=np.zeros(len(prices),dtype=ultra_market.TICK)
    data["time_msc"]=[10,10,12,14]
    data["ask" if buy else "bid"]=prices
    data["bid" if buy else "ask"]=[p-side for p in prices]
    avg=97 if buy else 103
    if direction==1:
        avg=104 if buy else 96
    def row(i,price,average):
        target=(average if mode==grid.MODES[3] else 100)+side*40
        return [1,int(data[i]["time_msc"]),i+1,2,i,2+i,20+i,30+i,side,price,price,
                1 if i==0 else 2,average,stop,target,5,100]
    fills=[row(0,100,100),row(1,prices[1],avg)]
    if mode==grid.MODES[5]:
        fills.append(row(2,100,100+side*2))
    def run(events):
        audit.replay(spec,events,moves,None,4,data,1,dict(replacements=0),lambda:None)
    run(fills)
    for field in (1,2,4,8,9,10,11,12,13,14,15,16):
        bad=deepcopy(fills)
        bad[1][field]+=1
        with pytest.raises(ValueError):
            run(bad)
    with pytest.raises(ValueError):
        run(fills[:1])


def test_reanchored_moves_pending_and_protection_together():
    data=np.zeros(4,dtype=ultra_market.TICK)
    data["time_msc"]=[10,11,12,14]
    data["ask"]=[100,106,100,102]
    data["bid"]=[99,105,99,101]
    fills=[[1,10,1,2,0,2,20,30,1,100,100,1,100,80,140,5,100],
           [1,12,3,2,1,3,21,31,1,100,100,1,100,85,140,5,105]]
    def run(stop):
        audit.replay(grid.plan(grid.MODES[4],1,250,target_milli_r=2000),fills,
                     [(2,stop,"grid_anchor")],None,4,data,1,{},lambda:None)
    run(85)
    with pytest.raises(ValueError):
        run(86)


def test_total_limits_do_not_ignore_pending_levels():
    row=[0]*4+[30,50,90,10000,7600,10000,10,10,10]
    audit.budget(row,50,1)
    for field,value in [(4,51),(5,29),(6,101),(7,8000),(8,8000),(9,100),(10,81),(11,31),(12,11)]:
        bad=row.copy()
        bad[field]=value
        with pytest.raises(ValueError):
            audit.budget(bad,50,1)


def test_pyramid_waits_at_binary_boundary_before_management_intent():
    assert not audit.protection_ready(1.09035,1.09034,1,.00001)
    assert audit.protection_ready(1.09036,1.09034,1,.00001)
    assert audit.protection_ready(1.09034,1.09036,-1,.00001)
    assert not audit.protection_ready(1.09035,1.09035,-1,.00001)
