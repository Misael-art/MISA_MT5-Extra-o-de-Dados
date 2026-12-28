from types import SimpleNamespace
import numpy as np
import pandas as pd
import pytest

from mt5_extracao.laboratory import ultra_rolling as rolling


def _bars():
    n = 1502
    data = {k:np.ones(n) for k in rolling.COLUMNS}
    return pd.DataFrame(dict(data,time=np.arange(n)*300))


def test_rolling_excludes_open_candle_and_independently_checks_quotes(monkeypatch):
    frame = _bars()
    plan = dict(purpose="diagnostic_only",symbol="QA",timeframe="M5",routes=[dict(magic=1)],
                start_msc=1500*300000,end_msc=len(frame)*300000,basis={"terms":{"tick_size":.00001,"point":.00001}})
    calls = []
    class TestAdapter:
        def rules(self):
            return SimpleNamespace(signal_stop_offset_points=0,signal_target_points=None,target_r=2,partial_r=None,trailing_atr=0,max_bars=0,eod_exit=False)

        def signals(self,bars):
            calls.append((len(bars),bars.time.iloc[-1]))
            return pd.DataFrame([dict(entry_long=False,entry_short=False,exit_long=True,exit_short=False)])
    monkeypatch.setattr(rolling.ultra_catalog,"composition",lambda r:r)
    monkeypatch.setattr(rolling,"BaseAdapter",lambda c:TestAdapter())
    ref = rolling.Rolling(plan,frame,lambda:None)
    for i in range(1501):
        ref.consume("RATE",[str(i*300),*(["1"]*7)])
        if i<1499:
            continue
        bar = str((i+1)*300)
        event = ["1",bar+"000",bar]
        flags = ["0","0","1","0",*(["0"]*4)]
        ref.consume("RAW",event+[str((i-1499)*300),str(i*300),"1500"]+flags)
        ref.consume("BAR",event+[str(i*300)]+flags)
    assert ref.finish()["complete"]
    assert calls==[(1500,pd.to_datetime(i*300,unit="s")) for i in (1499,1500)]
    ref = rolling.Rolling(plan,frame,lambda:None)
    ref.consume("RATE",["0","0",*(["1"]*6)])
    assert ref.reasons["warmup_rate"]==1


def test_no_silent_reordering_or_truncated_history():
    data = _bars()
    with pytest.raises(ValueError,match="aquecimento"):
        rolling._frame(data,300,len(data)*300)
    data.loc[2,"time"] = 300
    with pytest.raises(ValueError,match="ordenadas"):
        rolling._frame(data,1500*300,len(data)*300)


def test_attribution_reconciles_partial_closes_and_rejects_transfer():
    model = rolling.ultra_demo_costs
    terms = dict(currency="USD",contract_size=100000,point=.00001,tick_size=.00001,tick_value=1,volume_step=.01)
    plan = dict(purpose="diagnostic_only",symbol="EURUSD",basis=dict(terms=terms),start_msc=0,end_msc=86400000,
                deposit_cents=100000,demo_costs=model.profile("EURUSD",terms),routes=[dict(magic=i) for i in [1,2]])
    deals = [dict(owner=1,position=1,steps=n,entry="DEAL_ENTRY_OUT" if i else "DEAL_ENTRY_IN",ticket=i+1,
                  msc=1,commission=0,fee=0,swap=0,profit=i*300) for i,n in enumerate((100,30,70))]
    totals = model.scenario(plan,deals,100900)
    values = rolling._attribution(plan,deals,totals)
    assert values["1"]["estimated_cents"]==249 and values["2"]["estimated_cents"]==0
    deals[2]["owner"] = 2
    with pytest.raises(ValueError,match="responsável"):
        rolling._attribution(plan,deals,totals)


def test_signal_levels_include_distance_in_points_for_both_sides():
    bars = pd.DataFrame(dict(close=[1.0904,1.0904]))
    signals = pd.DataFrame(dict(entry_long=[True,True],entry_short=[True,True],
                                stop_long=[1.09023,1.092],stop_short=[1.09023,1.089]))
    rules = SimpleNamespace(signal_stop_offset_points=50,signal_target_points=100)
    spec = rolling.SymbolSpec(symbol="EURUSD",point=.00001,tick_size=.00001,known=True)
    actual = rolling.point_levels(signals,bars,rules,spec)
    assert actual.stop_long.iloc[0]==pytest.approx(1.08973)
    assert actual.stop_short.iloc[0]==pytest.approx(1.09073)
    assert actual.target_long.iloc[0]==pytest.approx(1.0914)
    assert actual.target_short.iloc[0]==pytest.approx(1.0894)
    assert list(actual.entry_long)==list(actual.entry_short)==[True,False]
    assert signals.stop_long.iloc[0]==1.09023
    with pytest.raises(ValueError):
        rolling.point_levels(signals,bars,rules,rolling.SymbolSpec(known=False))
