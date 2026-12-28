"""Muitos gatilhos sob o mesmo orçamento. Cenários artificiais sem autorizar negociação."""
from copy import deepcopy
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from mt5_extracao.api import run_assessments, ultra_view
from mt5_extracao.api.studies import StudyError
from mt5_extracao.composition import ultra, ultra_groups
from mt5_extracao.composition.shared_native import PROFILES
from mt5_extracao.experiments.schema import digest
from mt5_extracao.laboratory import champion_portfolio as portfolio
from mt5_extracao.laboratory.ultra_group_decisions import pooled
from mt5_extracao.laboratory.ultra_group_study import Selection
from mt5_extracao.laboratory.ultra_market_decisions import Decisions
from mt5_extracao.robots import ultra_group_native
from mt5_extracao.robots.operational import MAX_VARIANTS
from mt5_extracao.strategies.bb_rsi import BollingerRsiReversion
from mt5_extracao.strategies.squeeze import Squeeze
from tests.test_mt5_plus_studies import env
from tests.test_plus_catalogue import _roster
from tests.test_plus_portfolio import _route, _trade

BASE = portfolio.MAGIC_BASE
CAT = digest("catálogo sintético")


def condition(i, strategy=BollingerRsiReversion, **args):
    route = _route(i)
    robot, = [k for k,v in PROFILES.items() if v[0] == strategy.key]
    _, fingerprint, magic, fields = PROFILES[robot]
    params = strategy(**args).params
    inputs = dict(route["inputs"], InpMagicNumber=str(magic))
    inputs.update({"Inp"+name:str(params[k]) for k,name in fields.items()})
    return dict(route, strategy=strategy.key, source_fingerprint=fingerprint, robot=robot,
                parameters=params, inputs=inputs)


def bars(n=760):
    rng = np.random.default_rng(872)
    close = 120+rng.normal(0, 0.2, n).cumsum()
    spread = rng.uniform(.04, .27, n)
    start = np.r_[close[0], close[:-1]]
    return pd.DataFrame(dict(open=start, high=np.maximum(start,close)+spread,
                             low=np.minimum(start,close)-spread, close=close,
                             time=pd.date_range("2024-01-01", periods=n, freq="15min", tz="UTC")))


@pytest.mark.parametrize("strategy,changes", [
    (BollingerRsiReversion,[dict(bb_k=2.7),dict(rsi_low=25.),{},dict(bb_k=1.),dict(rsi_low=9.)]),
    (BollingerRsiReversion,[dict(rsi_low=30.),dict(rsi_low=11.),dict(rsi_low=0.),dict(rsi_low=50.)]),
    (Squeeze,[dict(lookback=7),dict(kc_mult=2.2),dict(kc_mult=1.15),dict(lookback=1),{}]),
    (Squeeze,[dict(kc_mult=1.05),dict(lookback=2),dict(lookback=4),dict(kc_mult=2.)]),
    (Squeeze,[dict(lookback=8),dict(lookback=20)]),
])
def test_every_entry_including_ties_preserves_stops_and_priority(strategy, changes):
    data = bars()
    routes = [condition(i,strategy,**a) for i,a in enumerate(changes)]
    groups, assigned = ultra_groups.group([*routes,_route(len(routes))], CAT, BASE)
    assert assigned == {i:int(i == len(routes)) for i in range(len(routes)+1)}
    route = groups[0]
    pool = route["pool"]
    reference = [strategy(**v).gerar_sinais(data) for v in changes]
    merged = reference[0].copy()
    recorded = pooled(pool, route["parameters"], data, merged, check=lambda:None)
    disabled = len(changes)
    order = np.full(len(data), disabled)
    for d, key in enumerate(("entry_long","entry_short")):
        original = np.array([f[key].to_numpy() for f in reference])
        assert original.any()
        np.testing.assert_array_equal(merged[key].to_numpy(), original.any(axis=0))
        order = np.minimum(order, np.where(original.any(axis=0),original.argmax(axis=0),disabled))
        for k, axis in enumerate(pool["axes"]):
            hits = recorded[:,2*k+d]
            for rank,(ordinal,value) in enumerate(axis):
                np.testing.assert_array_equal(hits>rank, original[ordinal])
    np.testing.assert_array_equal(recorded[:,4],np.where(order==disabled,-1,order))
    assert recorded[:,:4].sum(axis=1).max() >= 2
    cols = ["stop_long","stop_short","exit_long","exit_short","target_long","target_short"]
    pd.testing.assert_frame_equal(merged[cols], reference[0][cols])
    block = ultra_group_native._BLOCK[strategy.key]
    new = ultra_group_native.specialize(block, route)
    assert new.count("POOL|") == 1 and new.count("while(left<right)") == sum(bool(x) for x in pool["axes"])
    with pytest.raises(ValueError, match="requalifique|Requalifique"):
        ultra_group_native.specialize(block.replace("s.entry_long","mutated"), route)


def test_4096_thresholds_two_budgets_sparse_and_simultaneous():
    n = MAX_VARIANTS//2
    routes = [condition(i,bb_k=round(1+i*.001,3)) for i in range(n)]
    routes.extend(condition(i+n,Squeeze,kc_mult=round(1+i*.001,3)) for i in range(n))
    owners, _ = ultra_groups.group(routes,CAT,BASE)
    assert len(owners)==2 and sum(map(ultra_groups.count,owners))==4096
    idx = ultra.index(owners,"TEST","H1")
    assert idx["conditions"]==2
    data = bars(510)
    for r,cls in zip(owners,[BollingerRsiReversion,Squeeze]):
        s = cls(**r["parameters"]).gerar_sinais(data)
        calls = []
        obs = pooled(r["pool"],r["parameters"],data,s,check=lambda:calls.append(1))
        assert 0 < len(calls) <= 4*n.bit_length()
        assert obs[:,:4].max()>100 and obs[:,:4].sum(axis=1).min()==0
        for limit in (0,1,n//3,n-1):
            ordinal,_ = r["pool"]["axes"][0][limit]
            expected = cls(**routes[r["priority"]*n+ordinal]["parameters"]).gerar_sinais(data)
            np.testing.assert_array_equal(obs[:,0]>limit,expected.entry_long.to_numpy())
            np.testing.assert_array_equal(obs[:,1]>limit,expected.entry_short.to_numpy())


def test_only_entry_limits_can_be_shared_and_no_repeated_guard():
    routes = [condition(0),condition(1,bb_k=1.7),condition(2,bb_k=2.3,stop_atr=2.0),condition(3,rsi_low=8.0)]
    routes[3]["operations"]["mode"] = 0
    groups, assigned = ultra_groups.group(routes,CAT,BASE)
    assert assigned == {0:0,1:0,2:1,3:2}
    assert [ultra_groups.count(g) for g in groups] == [2,1,1]
    assert [r["magic"] for r in groups] == list(range(BASE,BASE+3))
    for key, value in [("risk_pct",".2"), ("orientation","inverted"), ("units",3),
                       ("source_fingerprint", "changed")]:
        with pytest.raises(ValueError, match="Nenhuma entrada"):
            ultra_groups.group([routes[0], dict(routes[1],**{key:value}),*routes[2:]], CAT, BASE)
    with pytest.raises(ValueError, match="mesmo gatilho"):
        ultra_groups.group([routes[0],condition(1),_route(2)],CAT,BASE)
    with pytest.raises(ValueError, match="única mudança"):
        ultra_groups.group([routes[0],condition(1,bb_k=1.),condition(2,rsi_low=8.),
                            condition(3,bb_k=1.,rsi_low=8.),_route(4)],CAT,BASE)
    with pytest.raises(ValueError, match="32"):
        ultra_groups.group([*routes[:2], *[_route(i) for i in range(2,34)]],CAT,BASE)
    bad = deepcopy(routes)
    bad[1]["inputs"]["InpBbDeviation"]="1.7001"
    with pytest.raises(ValueError):
        ultra_groups.group(bad,CAT,BASE)
    broken = deepcopy(groups)
    broken[0]["pool"]["axes"][0].reverse()
    with pytest.raises(ValueError):
        ultra.index(broken,"TEST","H1")
    with pytest.raises(ValueError, match="1.500"):
        ultra_groups.group([condition(0,Squeeze,lookback=1500),condition(1,Squeeze),_route(2)],CAT,BASE)


@pytest.mark.parametrize("fault", ["none","missing","count","priority","duplicate","owner","orphan"])
def test_stream_requires_exact_owner_thresholds_and_priority_before_entry(fault):
    events = Decisions([20,80], [[10,11,8,9,0,0,1]],
                       {"66":(np.array([1,0], dtype=np.uint8),{(0,0):(8.,0.)})},{},.01,["66"],
                       groups={"66":([[2,0,1,0,0]],["first","second","third"])})
    events.consume("RATE", ["20","10","11","8","9","0","0","1"])
    row = ["66","20","2","0","1","0","0"]
    if fault=="count":
        row[2] = "1"
    elif fault=="priority":
        row[6] = "2"
    elif fault=="owner":
        row[0] = "77"
    if fault!="missing":
        events.consume("POOL",row)
    if fault=="duplicate":
        events.consume("POOL",row)
    events.consume("RAW",["66","80000","80","0","20","300","1","0","0","0","8","0","0","0"])
    events.consume("BAR",["66","80000","80","20","1","0","0","0","8","0","0","0"])
    events.consume("ENTRY",["66","80000","0","4","1","10009","1","1","0.01",""])
    if fault=="orphan":
        events.consume("POOL",row)
    report = events.finish()
    if fault != "none":
        assert not report["complete"] and any("pool" in reason or "group" in reason for reason in report["failures"])
    else:
        assert report["complete"], report
        assert report["pool_bars"] == {"66":1} and report["lower_priority"] == {"66":2}
        assert report["selected"] == report["entry_decisions"] == {"first":1}
        assert events.filled == {1:"first"}


def fake_group(db, monkeypatch, pid):
    routes = [condition(0),_route(1),condition(2,bb_k=1.98),condition(3,rsi_low=22.)]
    members = _roster(routes)
    state = dict(id=pid, group=dict(signature=digest("order")))
    scope = dict(symbol="TEST", timeframe="H1", protocol=pid, manifest="m", terms=dict(leverage=100),
                 settings={}, start_msc=0,end_msc=1000,deposit_cents=1000000,currency="USD")
    signature = digest(portfolio._roster(members))
    request = dict(action="ultra_catalogue", run_id=members[0]["run"], signature=state["group"]["signature"],
                   roster=signature)
    monkeypatch.setattr(portfolio,"_cohort",lambda db,run:(state,members))
    monkeypatch.setattr(portfolio,"options",lambda db,run:dict(items=members,roster=signature))
    monkeypatch.setattr(portfolio.datasets,"load",lambda db,m:SimpleNamespace(spec=1))
    monkeypatch.setattr(portfolio.tester_history,"terms",lambda spec:scope["terms"])
    monkeypatch.setattr(portfolio,"_route",lambda db,robots,item,i,check,*,qualifications:(routes[i],scope,{}))
    monkeypatch.setattr(portfolio,"book_rows",lambda i,*args:[_trade(i,t=i+1,end=8,money=-11 if not i else 200)])
    doc = portfolio._archive(scope,routes,request)
    return portfolio.save(db, doc), routes


def verify_group(env, monkeypatch):
    _, ctx = env()
    cat, routes = fake_group(ctx.db,monkeypatch,digest("qa"))
    request = dict(action="ultra_grouped",catalogue=cat,cap_pct=1.)
    assert run_assessments.parse(request)==request
    for bad in (dict(cap_pct=2), dict(cap_pct=True), dict(catalogue="wrong"), dict(live=True),
                dict(participants=[])):
        with pytest.raises(StudyError):
            run_assessments.parse(dict(request,**bad))
    run = dict(guard=SimpleNamespace(limits=SimpleNamespace(max_jobs=7),check=lambda:None),
               progress=lambda message:None)
    admitted = []
    plan = portfolio.compose(ctx.db,[],request,collected=admitted,**run)
    assert [r["condition"] for r in admitted] == [0,1]
    assert plan["study"]["full"]["net_cents"] == 189
    assert plan["shared"]["first_in_bar"] == {"0":2}
    assert plan["shared"]["all_entries"]==4 and plan["shared"]["owners"]==2
    marginal = plan["study"]["marginal"][0]
    assert marginal["members"]==3 and "run" not in marginal and marginal["contribution_cents"]==-11
    ident = portfolio.save(ctx.db,plan)
    assert portfolio.reproduce(ctx.db,[],ident,**run)==plan
    brief = ultra_view.document(ctx.db,ident,False)
    assert brief["conditions"]==4 and brief["routes"][0]["members"]==3
    assert not brief["activation_authorized"] and not brief["economic_approval"]
    select = Selection(portfolio.read(ctx.db,cat,include_catalogue=True),BASE)
    with pytest.raises(ValueError,match="repetida"):
        select.add(0,[_trade(0),_trade(0,t=20,end=26)])
    run["guard"].limits.max_jobs=6
    with pytest.raises(ValueError, match="orçamento"):
        portfolio.compose(ctx.db,[],request,**run)
    run["guard"].limits.max_jobs=7
    routes[2]["candidate"] = digest("updated")
    with pytest.raises(ValueError):
        portfolio.reproduce(ctx.db,[],ident,**run)


def test_compose_and_reproduce_all_origins_never_choose_by_profit(env, monkeypatch):
    verify_group(env,monkeypatch)
