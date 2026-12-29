import pytest
from mt5_extracao.laboratory import ultra_diagnostic as diag, ultra_demo_costs as costs, ultra_rolling


def test_each_market_has_separate_days_and_clock():
    cells=diag.matrix(["EURUSD","GBPUSD"],["M5","M15","H1"],["2026-11-24","2026-11-25"])
    assert len(cells)==12 and cells[0]["end"]==cells[1]["start"]
    assert cells[0]["start"]==1795478400000
    for bad in (["M5","M5"],[],["W1"]):
        with pytest.raises(ValueError):
            diag.matrix(["EURUSD"],bad,["2026-11-24"])


def test_transfer_of_costs_is_explicit_and_diagnostic_only():
    terms=dict(currency="USD",contract_size=100000,point=.00001,tick_size=.00001,tick_value=1)
    model=costs.diagnostic_profile("GBPUSD",terms)
    assert model["proxy"]=="EURUSD" and not model["economic_approval"]
    for symbol in ("EURJPY","GBPJPY","XAUUSD"):
        with pytest.raises(ValueError):
            costs.diagnostic_profile(symbol,terms)
    with pytest.raises(ValueError):
        costs.diagnostic_profile("GBPUSD",dict(terms,tick_value=10))


@pytest.mark.parametrize("period",[900,3600])
def test_warmup_uses_selected_period(period):
    import numpy as np
    rates={name:np.ones(1502) for name in ultra_rolling.COLUMNS}
    rates["time"]=np.arange(1502)*period
    assert ultra_rolling._frame(rates,1500*period,1502*period,period)[2]==1500
    rates["time"][2]+=300
    with pytest.raises(ValueError):
        ultra_rolling._frame(rates,1500*period,1502*period,period)


def test_local_day_frozen_in_tick_order(tmp_path):
    import pandas as pd
    from mt5_extracao.database_manager import DatabaseManager
    from mt5_extracao.analytics import datasets
    from mt5_extracao.laboratory import ultra_history, ultra_market
    from mt5_extracao.experiments.schema import digest
    db=DatabaseManager(db_path=str(tmp_path/"qa.db"),broker_utc_offset=0)
    try:
        datasets.declare_source(db,dict(provider="mt5",server="Test-Demo"))
        begin=1795478400000
        records=[dict(time_msc=begin+5,seq=i,bid=1.03+i*.01,ask=1.05+i*.01,last=0.,
                      volume=0,flags=2,volume_real=0.) for i in range(2)]
        name=db.get_table_name_for_symbol("GBPUSD","ticks")
        assert db.save_ticks(name,pd.DataFrame(records))==2
        obs=dict(source=dict(mode="demo",server="Test-Demo"),account={},contract=dict(current=dict(trade_tick_size=.00001)))
        args=(db,obs,"GBPUSD",begin,begin+86400000,lambda:None)
        w=ultra_history.local_window(*args)
        assert w["rows"]==2 and w.pop("signature")==digest(w)
        spec=dict(symbol=w["symbol"],start_msc=begin,end_msc=w["end"],basis=dict(terms=dict(server="Test-Demo")),
                  purpose="diagnostic_only",plan_sha256="1"*64)
        manifest=ultra_market.capture(db,spec,obs,tmp_path/"market",check=lambda **kw:None,progress=lambda s:None)
        assert w["tick_sha256"]==manifest["tick_sha256"]
        ultra_market.verify(tmp_path/"market")
        (tmp_path/"market"/"flags400.bin").write_bytes(bytes([1,0]))
        with pytest.raises(ValueError):
            ultra_market.verify(tmp_path/"market")
        obs["source"]["server"]="Another"
        with pytest.raises(ValueError):
            ultra_history.local_window(*args)
    finally:
        db.close()
