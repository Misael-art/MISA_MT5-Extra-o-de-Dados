from copy import deepcopy
import numpy as np
import pytest

from mt5_extracao.api import ultra_view, run_assessments
from mt5_extracao.api.studies import StudyError
from mt5_extracao.laboratory import ultra_cycle_report, ultra_market, ultra_diagnostic


def request():
    variants=[dict(strategy=k,mode="gradiente_fixo",distance=6,levels=2,weights=[1,1,1],
                   target_milli_r=1500,risk_bp=5,partial=None) for k in ("donchian","ha_hilo")]
    return dict(action="ultra_gradient",symbol="EURUSD",timeframe="M15",day="2026-11-24",
                acknowledge=True,variants=variants)


def test_only_native_request_with_explicit_consent_and_exact_participants():
    data=request()
    parsed=ultra_view.parse(data,native=True)
    assert set(parsed["selection"])=={"donchian","ha_hilo"}
    assert parsed["cell"]["timeframe"]=="M15"
    with pytest.raises(StudyError):
        run_assessments.parse(data)
    for mutant in (dict(data,acknowledge=1),dict(data,path="a"),dict(data,day="2026-13-05"),
                   dict(data,variants=data["variants"][:1]),dict(data,variants=data["variants"]*2)):
        with pytest.raises(StudyError):
            ultra_view.parse(mutant,native=True)
    for key,value in (("risk_bp",True),("strategy","extract"),("distance",0),("levels",5),
                      ("partial",dict(trigger_milli_r=500,fraction_bp=10000)),("weights",[1])):
        mutant=deepcopy(data)
        mutant["variants"][0][key]=value
        with pytest.raises(StudyError):
            ultra_view.parse(mutant,native=True)


@pytest.mark.parametrize("side",[-1,1])
def test_cycle_and_split_costs_telescope_even_with_partial_close(side):
    spec=dict(mode="gradiente_fixo",levels=2)
    route=dict(strategy="donchian",magic=17,gradient=spec,gradient_preset=dict(signature="b"*64))
    plan=dict(routes=[route],demo_costs=dict(commission_per_lot=3.25,slippage_points=1.),
              timeframe="M5",symbol="EURUSD",start_msc=0,deposit_cents=10000000,
              basis=dict(terms=dict(volume_step=.01,tick_value=1,tick_size=1,currency="USD")))
    data=np.zeros(5,dtype=ultra_market.TICK)
    data["time_msc"]=[1,1,3,4,5]
    data["bid" if side>0 else "ask"]=[100-side,100-5*side,100+10*side,100-3*side,100+2*side]
    r=dict(owner=17,commission=0,fee=0,swap=0,profit=0,cause="DEAL_REASON_EXPERT",price=100)
    deals=[dict(r,ticket=1,position=7,steps=3,msc=1,entry="DEAL_ENTRY_IN"),
           dict(r,ticket=2,position=7,steps=1,msc=3,entry="DEAL_ENTRY_OUT",profit=10),
           dict(r,ticket=3,position=7,steps=2,msc=5,entry="DEAL_ENTRY_OUT",profit=4)]
    rows=dict(CLOSE=[],GRIDFILL=[[17,1,1,7,0,7,1,1,side]],GRIDPART=[[17,3,3,7,7,3,1,2,110]],
              GRIDEND=[[17,5,5,7,1,"fim"]])
    def read():
        result=ultra_cycle_report.aggregate(plan,rows,deals,data,lambda:None)
        a=result["rows"][0]
        assert all(sum(v["net"] for v in a[k].values())==a["net"] for k in ("entries","exits"))
        return a
    x=read()
    assert x["cycles"]==x["losses"]==1 and x["avg_ms"]==x["loss_ms"]==4
    assert x["win_ms"] is None and x["mfe"]==30 and x["mae"]==-15
    assert x["net"]==-6 and x["dd"]==29 and x["exits"]["Parcial"]["net"]==4
    assert x["max_buy"]+x["max_sell"]==side*.03
    deals[0]["commission"]=-14
    x=read()
    assert x["flat"]==1 and x["pf"] is None and x["net"]==0
    deals[0]["commission"]=-1
    x=read()
    assert x["wins"]==1 and x["net"]==13 and x["gross_loss"]==0
    deals[-1]["steps"]=1
    with pytest.raises(ValueError):
        read()

    with pytest.raises(ValueError,match="parcial sem registro"):
        read()
    data["time_msc"][3] = 3
    deals.insert(2,dict(deals[1],ticket=4,profit=2))
    rows["GRIDPART"].append([17,3,4,7,7,2,1,1,100-3*side])
    graded = read()
    assert graded["exits"]["Parcial"]["count"]==2 and graded["cycles"]==1
    rows["GRIDPART"][1][5] = 3
    with pytest.raises(ValueError,match="volume da parcial"):
        read()
    rows["GRIDPART"][1][5] = 2
    rows["GRIDPART"][0][2],rows["GRIDPART"][1][2] = 4,3
    with pytest.raises(ValueError,match="tick de execução"):
        read()
    rows["GRIDPART"][0][2],rows["GRIDPART"][1][2] = 3,4
    rows["GRIDPART"].append(rows["GRIDPART"][1][:])
    with pytest.raises(ValueError,match="parcial sem negócio"):
        read()
