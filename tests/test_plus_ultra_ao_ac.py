from datetime import datetime, timezone

import numpy as np
import pandas as pd
import pytest

from mt5_extracao.api import ultra_gradient
from mt5_extracao.composition import BaseAdapter
from mt5_extracao.laboratory import (ultra_ao_ac as ao, ultra_ao_replay as replay, ultra_catalog,
                                       ultra_grid_audit, ultra_session as session)
from mt5_extracao.presets import ultra_gradient as preset


def request():
    row = dict(strategy=ao.KEY, mode="gradiente_dinamico", levels=2, distance=250,
               weights=[1,1,1], target_milli_r=0, risk_bp=5, partial=None)
    return dict(action="ultra_gradient", acknowledge=True, symbol="EURUSD", timeframe="M1",
                day="2025-01-06", variants=[dict(row, strategy="donchian"),row])


def test_candidate_requires_explicit_comparison_and_signed_window():
    body = request()
    assert ao.KEY not in ultra_catalog.MARKET_NATIVE
    assert ultra_gradient.parse(body)["entry_window"] == session.ALL
    result = ultra_gradient.parse(dict(body, entry_window=session.DAY))
    assert result["cell"]["timeframe"] == "M1"
    row = ao.owner(5,session.DAY)
    variant, = result["selection"][ao.KEY]
    chosen = preset.freeze(row, **variant)
    route = preset.apply(row,chosen)
    plan = dict(purpose="diagnostic_only", shared={"rule":"selected_only"},
                symbol="EURUSD", timeframe="M1", routes=[route], entry_window=session.DAY,
                hours=list(range(9,17)),basis={"history":{"digits":5}})
    assert session.verify(plan) == session.POLICY
    ao.verify(plan,route)
    assert BaseAdapter(ultra_catalog.composition(route)).rules().temporal.max_seconds == 900
    with pytest.raises(ValueError):
        preset.apply(ao.owner(5,session.ALL),chosen)
    for bad in (dict(purpose="live"), dict(hours=list(range(24))),dict(entry_window="all")):
        with pytest.raises(ValueError):
            session.verify(dict(plan,**bad))
    with pytest.raises(ValueError):
        ao.verify(plan,dict(route,cycle_exit={}))
    for fields in (dict(symbol="GBPUSD"),dict(timeframe="M5"),dict(entry_window=None),
                   dict(entry_window="09:17"),dict(variants=body["variants"][1:])):
        with pytest.raises(ValueError):
            ultra_gradient.parse(dict(body,**fields))
    for change in (dict(weights=[1,2,3]), dict(target_milli_r=1500),dict(risk_bp=50),dict(distance=300)):
        with pytest.raises(ValueError):
            ultra_gradient.parse(dict(body,variants=[body["variants"][0],dict(body["variants"][1],**change)]))


@pytest.mark.parametrize("day,hour,minute,expected",[(6,8,59,False),(6,9,0,True),(10,16,59,True),
                                                       (10,17,0,False),(11,10,0,False),(12,10,0,False)])
def test_server_weekdays(day,hour,minute,expected):
    at = int(datetime(2025,1,day,hour,minute,tzinfo=timezone.utc).timestamp())
    assert session.POLICY.decide(at,0)["allowed"] is expected


def test_closed_signals_without_reversal_do_not_change_legacy_strategy():
    x = np.arange(500)
    close = 1+np.sin(x/2)/1000+np.cos(x/5)/1000
    bars = pd.DataFrame(dict(time=pd.date_range("2025-01-06",periods=len(x),freq="min"),
                             open=close,high=close+.0001,low=close-.0001,close=close))
    adapter = BaseAdapter(ao.composition())
    original = adapter.signals(bars)
    assert original.exit_long.any() and original.exit_short.any()
    result = ao.signals(adapter,bars)
    assert not result.exit_long.any() and not result.exit_short.any()
    assert result.entry_long.equals(original.entry_long)
    pd.testing.assert_frame_equal(ao.signals(adapter,bars.iloc[:320]),result.iloc[:320])


@pytest.mark.parametrize("side",[1,-1])
def test_stop_first_late_reinforcements_and_timer_from_initial_fill(side):
    start = int(datetime(2025,1,6,16,59,tzinfo=timezone.utc).timestamp())*1000+700
    stamp = start+np.array([0,61000,120000,899999,900000,900001])
    enter = 105000+side*np.array([0,-5,-10,-11,4,100])
    mark = enter-2*side
    ticks = dict(time_msc=stamp,bid=np.minimum(enter,mark)/1e5,ask=np.maximum(enter,mark)/1e5)
    stream = replay.quotes(ticks)
    signal = (0,side,105000-side*40,.0002)
    for dynamic in (False, True):
        r = replay.replay(stream,[signal,signal],replay.Costs(225,0),dynamic)
        assert r["economic_approval"] is r["activation_authorized"] is False
        assert r["skipped"]=={"ocupado":1}
        row, = r["cycles"]
        assert row["reason"]=="prazo" and row["closed"]==start+900000
        assert len(row["fills"])==(3 if dynamic else 1) and row["budget"]<=5000
        assert row["fees"]>0
        assert row["net"]==sum(side*(row["exit"]-p)*row["units"] for _,p in row["fills"])-row["fees"]
        assert r["drawdown"]>=-row["low"]>0
    mark[4]=105000-side*45
    stream=(stamp,mark,enter) if side>0 else (stamp,enter,mark)
    assert replay.cycle(stream,signal,replay.Costs(0,0),True)["reason"]=="stop"
    data=np.rec.fromarrays([stamp],names="time_msc")
    ultra_grid_audit.audit_deadline(start,int(stamp[4]),5,data,"prazo 15 min")
    for k,reason in ((3,"prazo 15 min"),(5,"prazo 15 min"),(2,"saída por sinal")):
        with pytest.raises(ValueError):
            ultra_grid_audit.audit_deadline(start,int(stamp[k]),k+1,data,reason)


def test_prices_and_missing_tail_fail_closed():
    stamp=np.array([86400000,86400001])
    ticks=dict(time_msc=stamp,bid=np.array([1.,1.]),ask=np.array([1.00001,1.]))
    with pytest.raises(ValueError):
        replay.quotes(dict(ticks,time_msc=stamp[::-1]))
    with pytest.raises(ValueError):
        replay.quotes(dict(ticks,bid=[1.,2.]))
    with pytest.raises(ValueError):
        replay.cycle(replay.quotes(ticks),(0,1,99950,.0002),replay.Costs(0,0),False)
    with pytest.raises(ValueError):
        replay.Costs(-1,0)


def test_control_and_dynamic_share_signal_but_keep_separate_positions():
    from mt5_extracao.composition import ultra, ultra_gradients as grid
    from mt5_extracao.robots import ultra_gradients as native
    body = request()
    single = dict(body["variants"][1],mode="entrada_unica",distance=0,levels=0,weights=[1])
    body["variants"].append(single)
    selected = ultra_gradient.parse(body)["selection"]
    base = ao.owner(5,session.DAY)
    rows = preset.bind([base],{ao.KEY:selected[ao.KEY]},101)
    assert len(ultra.index(rows,"EURUSD","M1")["groups"]) == 1
    assert len({ultra.slot_name(r) for r in rows}) == 2
    assert rows[1]["gradient"] == grid.control()
    assert "UGControl(ug[1],102)" in native.configure(1,102,rows[1]["gradient"])
    with pytest.raises(ValueError):
        grid.validate(grid.control())
    for tampered in (dict(distance=1), dict(levels=False), dict(weights=[True]),dict(strategy="donchian")):
        body["variants"][-1] = dict(single,**tampered)
        with pytest.raises(ValueError):
            ultra_gradient.parse(body)


def test_opportunities_do_not_anticipate_next_open_or_trade_at_seventeen():
    start = int(datetime(2025,1,6,tzinfo=timezone.utc).timestamp())*1000
    stamps = start + np.arange(-1600,1441)*60000
    rng = np.random.default_rng(44)
    bid = 108000 + np.cumsum(rng.integers(-18,19,len(stamps)))
    signals = replay.opportunities((stamps,bid,bid+2),start,start+86400000)
    assert signals
    for k,*_ in signals:
        assert 9 <= (stamps[k]//3600000)%24 < 17
    first = signals[0][0]
    changed = bid.copy()
    changed[first:] += 2000
    assert replay.opportunities((stamps,changed,changed+2),start,start+86400000)[0] == signals[0]


def test_raw_price_is_an_explicit_scenario_and_never_duplicates_charged_fees():
    from mt5_extracao.laboratory import ultra_demo_costs as costs
    body = request()
    assert ultra_gradient.parse(dict(body,tariff="raw_3"))["tariff"] == "raw_3"
    with pytest.raises(ValueError):
        ultra_gradient.parse(dict(body,tariff=0))
    terms = dict(currency="USD",contract_size=100000,point=.00001,tick_size=.00001,tick_value=1,volume_step=.01)
    prices = costs.diagnostic_profile("EURUSD",terms,"raw_3")
    assert prices["commission_per_lot"] == 3 and prices["historical_evidence"] is False
    assert costs.diagnostic_profile("EURUSD",terms)["commission_per_lot"] == 3.25
    with pytest.raises(ValueError):
        costs.diagnostic_profile("GBPUSD",terms,"raw_3")
    plan = dict(purpose="diagnostic_only",tariff="raw_3",demo_costs=prices,symbol="EURUSD",
                start_msc=0,end_msc=86400000,deposit_cents=100000,basis={"terms":terms})
    leg = dict(commission=0,fee=0,profit=0,swap=0,steps=100,position=1,msc=1000)
    assert costs.scenario(plan,[leg,leg],100000)["additional_commission_cents"] == 600
    assert costs.scenario(plan,[dict(leg,commission=-600),leg],99400)["additional_commission_cents"] == 0
    with pytest.raises(ValueError):
        costs.scenario(dict(plan,tariff="average"),[leg],100000)
