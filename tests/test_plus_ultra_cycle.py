"""Ciclo do Ultra sem conta, ordem ou terminal externo."""
from types import SimpleNamespace

import pytest

from mt5_extracao.api import run_assessments, ultra_view
from mt5_extracao.api.studies import StudyError
from mt5_extracao.experiments.schema import digest
from mt5_extracao.laboratory import champion_portfolio as portfolio
from tests.test_mt5_plus_studies import env
from tests.test_plus_ultra_groups import fake_group


def guard(n=40):
    return SimpleNamespace(limits=SimpleNamespace(max_jobs=n), check=lambda:None)


def test_automatic_is_replayable_and_waits_for_every_member(env, monkeypatch):
    _, ctx = env()
    cat, routes = fake_group(ctx.db, monkeypatch, digest("auto"))
    source = portfolio.read(ctx.db, cat, include_catalogue=True)["request"]
    request = dict(source, action="ultra_auto", cap_pct=1)
    assert run_assessments.parse(request) == request
    for change in (dict(activate=True), dict(cap_pct=True), dict(acknowledge=True), dict(roster=None)):
        with pytest.raises(StudyError):
            run_assessments.parse(dict(request, **change))
    with pytest.raises(ValueError, match="orçamento"):
        ultra_view._automatic(ctx, [], request, guard(4), print)
    result = ultra_view._automatic(ctx, [], request, guard(), print)
    assert not result["activation_authorized"] and result["catalogue"] == cat
    assert result["id"] == ultra_view._automatic(ctx, [], request, guard(), print)["id"]
    assert result["shared"]["owners"] == 2
    members = portfolio.options(ctx.db, None)["items"]
    members[0]["ready"] = False
    def pending(*args):
        raise ValueError("Aguardando replay")
    monkeypatch.setattr(ultra_view, "_prepare_member", pending)
    stopped = ultra_view._automatic(ctx, [], request, guard(), print)
    assert stopped["incomplete"] and stopped["pending"] == [dict(run=routes[0]["origin"],reason="Aguardando replay")]


def test_prepare_member_roundtrip_and_only_existing_demo_evidence(monkeypatch):
    from mt5_extracao.api import candidate_view
    from mt5_extracao.presets import candidates, STRATEGY_EXPERT
    doc = dict(candidate=dict(family=dict(robot="python:ema_atr")), fingerprint=digest(1))
    calls = []
    monkeypatch.setattr(candidates, "create", lambda *a, **k:doc)
    monkeypatch.setattr(candidates, "reimport_receipt", lambda *a:None)
    monkeypatch.setattr(candidates, "reimport", lambda db, copy, **k:calls.append(copy == doc and copy is not doc))
    monkeypatch.setattr(candidates, "native", lambda *a:SimpleNamespace(package_hash=digest(2)))
    monkeypatch.setattr(candidate_view, "execute", lambda ctx, body, **k:calls.append(body["action"]))
    robots = [SimpleNamespace(key=STRATEGY_EXPERT["ema_atr"])]
    ultra_view._prepare_member(SimpleNamespace(db=None), robots, "a"*32, guard(), print)
    assert calls == [True, "parity", "save_qualified"]


def grouped(ctx, monkeypatch):
    cat, routes = fake_group(ctx.db, monkeypatch, digest("group"))
    request = dict(action="ultra_grouped", catalogue=cat, cap_pct=1.)
    return portfolio.save(ctx.db, portfolio.compose(ctx.db, [], request, guard=guard(), progress=print))


def test_condition_removal_releases_next_proposal_without_changing_original(env, monkeypatch):
    from mt5_extracao.laboratory import ultra_analysis
    _, ctx = env()
    key = grouped(ctx, monkeypatch)
    assert run_assessments.parse(dict(action="ultra_analysis",plan=key))["plan"] == key
    output = ultra_analysis.analyze(ctx.db, [], key, guard(), print)
    assert output["full"]["net_cents"] == 189
    rows = output["conditions"]
    assert [r["contribution_cents"] for r in rows] == [-211,200,0,0]
    assert rows[0]["substitutions"] == 1 and rows[0]["without"]["net_cents"] == 400
    assert not rows[2]["precedences"] and not output["activation_authorized"]
    assert portfolio.read(ctx.db,key)["study"]["marginal"][0]["contribution_cents"] == -11
    with pytest.raises(ValueError, match="orçamento"):
        ultra_analysis.analyze(ctx.db, [], key, guard(7), print)


def test_reduction_rebuilds_groups_and_preserves_original(env, monkeypatch):
    from mt5_extracao.laboratory import ultra_analysis
    from tests.test_plus_portfolio import _trade
    _, ctx = env()
    key = grouped(ctx, monkeypatch)
    source = portfolio.read(ctx.db, key)
    routes = portfolio.read(ctx.db, source["shared"]["catalogue"], include_catalogue=True)["routes"]
    original = portfolio._route
    def rebuilt(db, robots, pick, i, *a, **kw):
        old = next(k for k,r in enumerate(routes) if r["origin"] == pick["run"])
        _,scope,_ = original(db,robots,pick,i,*a,**kw)
        return dict(routes[old], priority=i, magic=portfolio.MAGIC_BASE+i), scope, old
    monkeypatch.setattr(portfolio, "_route", rebuilt)
    monkeypatch.setattr(portfolio, "book_rows", lambda i,old,*a:[_trade(i,t=old+1,end=8,money=-11 if not old else 200)])
    result = ultra_analysis.optimize(ctx.db, [], key, guard(100), print)
    assert len(result["steps"]) == 1 and not result["economic_approval"]
    new = portfolio.reproduce(ctx.db, [], result["plan"], guard=guard(),progress=print)
    assert new["study"]["full"]["net_cents"] == 400
    assert portfolio.read(ctx.db, key) == source
    assert new["routes"][0]["origin"] == routes[1]["origin"]
    assert new["shared"]["origins"] == 3


def test_correlations_include_no_exit_days_and_undefined():
    from mt5_extracao.laboratory.ultra_analysis import allocation
    rows = [dict(owner=i, net=(1-2*i)*day, entry_msc=day, exit_msc=day*86400000, risk_cents=20, side=1)
            for day in range(3) for i in range(2)]
    result = allocation(dict(routes=[{}, {}, {}]), rows)
    assert result["risk_cents"] == [60,60,0]
    assert result["pairs"][0]["correlation"] == -1 and result["pairs"][0]["same_entries"] == 3
    assert result["pairs"][1]["correlation"] is None


def test_future_registration_is_locked_and_depends_on_order_and_costs(env):
    from copy import deepcopy
    from mt5_extracao.laboratory import ultra_forward as forward
    from tests.test_plus_portfolio import _policy, _trade
    _,ctx = env()
    plan = _policy([_trade(0)])
    body = dict(action="ultra_reserve",plan=plan["plan_sha256"],start="2090-01-01",end="2090-04-01")
    assert run_assessments.parse(body)==body
    for bad in (dict(end="2090-01-02"),dict(start=None),dict(activate=True)):
        with pytest.raises(StudyError):
            run_assessments.parse(dict(body,**bad))
    def reserve(a,b):
        return forward.register(ctx.db, plan, a,b)
    with pytest.raises(ValueError, match="futura"):
        reserve("2000-01-01","2000-04-01")
    saved = reserve(body["start"],body["end"])
    assert reserve(body["start"],body["end"]) == saved
    with pytest.raises(ValueError,match="reservada"):
        reserve("2090-02-01","2090-05-01")
    changed = deepcopy(plan)
    changed["basis"]["costs"]="other"
    assert forward.design(changed) != saved["design"]
    assert forward.design(dict(plan,routes=plan["routes"][::-1])) != saved["design"]


def test_bootstrap_requires_enough_independent_days_and_both_directions():
    from mt5_extracao.laboratory.ultra_forward import statistics, DAY, session_statistics
    def evaluate(n, side=None, net=1):
        positions = [dict(entry_msc=i*DAY, exit_msc=i*DAY+10,side=side or (-1)**i, net=net) for i in range(n)]
        return statistics(dict(deposit_cents=100000),set(range(n+5)),positions,session_statistics.Protocol(),lambda:None)
    assert not evaluate(8)["passed"] and not evaluate(101,side=1)["passed"]
    assert not evaluate(101,net=-1)["passed"]
    result = evaluate(120)
    assert result["passed"] and result["block"]["sessions"]==125
    assert not result["activation_authorized"] and not result["economic_approval"]


def test_only_one_verified_receipt_can_consume_a_future_window(env, monkeypatch):
    from datetime import datetime, timezone
    from mt5_extracao.laboratory import ultra_forward as f
    from tests.test_plus_portfolio import _policy, _trade
    _,ctx = env()
    plan = _policy([_trade(0)])
    plan["basis"]["terms"].update(tick_value=1, volume_step=.01)
    record = f.register(ctx.db,plan,"2090-01-01","2090-04-01")
    clock = datetime(2090,5,1,tzinfo=timezone.utc)
    monkeypatch.setattr(f,"datetime",SimpleNamespace(now=lambda zone:clock))
    plan.update(start_msc=record["start"],end_msc=record["end"])
    plan["basis"].update(manifest="a",history="bars")
    plan.pop("plan_sha256")
    plan["plan_sha256"]=digest(plan)
    key = portfolio.save(ctx.db,plan)
    row = dict(owner=0,entry_msc=record["start"],exit_msc=record["start"]+5,net=2,side=1,position=41)
    gap = dict(differences={},journal_verified=True,positions=[dict(native=row)])
    receipt = dict(preset=dict(policy=plan),status="portfolio_matches",attribution=gap,
                   comparison=dict(performance=dict(equity=dict(drawdown=.01)),
                                   deals=[dict(msc=record["start"],position=41,steps=1,profit=2,commission=0,fee=0,swap=0)]))
    monkeypatch.setattr(f.ultra_attempts,"read",lambda db,a:dict(plan=key,state="verified",receipt=digest(a)))
    monkeypatch.setattr(f.ultra_attempts,"evidence",lambda *a:receipt)
    monkeypatch.setattr(f.datasets,"load",lambda *a:SimpleNamespace(bars=SimpleNamespace(time=["2090-01-01"])))
    monkeypatch.setattr(f.tester_history,"digest_python",lambda source:"bars")
    from mt5_extracao.laboratory import ultra_replay
    passes = {"attempts":["a"*32,"c"*32]}
    monkeypatch.setattr(ultra_replay, "verify", lambda *a:passes.copy())
    first = f.assess(ctx.db,ctx.config,"a"*32,lambda:None)
    assert first == f.assess(ctx.db,ctx.config,"a"*32,lambda:None) and not first["passed"]
    passes["attempts"]=["b"*32,"c"*32]
    with pytest.raises(ValueError,match="outro resultado"):
        f.assess(ctx.db,ctx.config,"b"*32,lambda:None)


def test_suspension_requires_two_new_windows_and_no_trading():
    from mt5_extracao.laboratory.ultra_forward import trajectory
    def status(*sequence):
        return trajectory(sequence, ["1.1"])
    def observation(n, passed=True):
        return dict(passed=passed,conditions={"1.1":dict(n=abs(n),net_cents=n)})
    win,loss = observation(2),observation(-1)
    assert status(win)["state"]=="observando"
    assert status(win,loss,win)["state"]=="suspensa"
    assert status(win,None,win)["state"]=="suspensa"
    assert status(win,observation(2,False))["state"]=="suspensa"
    assert status(loss,win,observation(0),win)["state"]=="suspensa"
    recovered = status(loss,win,win)
    assert recovered["state"]=="requalificada para pesquisa"
    assert not recovered["activation_authorized"] and not recovered["economic_approval"]


def test_pooled_attribution_requires_original_condition(env, monkeypatch):
    from mt5_extracao.laboratory.ultra_forward import condition_totals
    _,ctx = env()
    plan = portfolio.read(ctx.db,grouped(ctx,monkeypatch))
    def pair(i):
        return dict(study=dict(condition=i), native=dict(owner=0,net=-70))
    totals = condition_totals(plan,[pair(2)])
    assert totals["1.2"]==dict(n=1,net_cents=-70) and totals["1.1"]["n"]==0
    with pytest.raises(ValueError,match="vínculo"):
        condition_totals(plan,[pair(1)])


def test_replay_requires_distinct_sessions_and_same_deals(env,monkeypatch):
    from copy import deepcopy
    from mt5_extracao.laboratory import ultra_replay as replay
    from mt5_extracao.robots import ultra_attempts as attempts
    from tests.test_plus_portfolio import _policy, _trade
    _,ctx = env()
    db = ctx.db
    plan = _policy([_trade(0),_trade(1)])
    key = portfolio.save(db,plan)
    receipt = dict(status="portfolio_matches", activation_authorized=False, economic_approval=False,
        preset=dict(policy=plan), manifest_hash=digest("m"), preset_sha256=digest("p"),
        source_closure_sha256=digest("source"), package_sha256=digest("pkg"),
        comparison=dict(status="portfolio_matches", issues=[], synchronization=dict(complete=True),
            tick_comparison=dict(status="tick_stream_matches",account_margin_mode=2,observed_ticks=50,
                                 tape_sha256=digest("tape"),terminal_build=5110),
            performance=dict(latency={"tick":{}},equity={"drawdown":.01},ticks=50,late_ticks=0,late_bars=0),
            peak=dict(chronological=2),final=dict(settled=True,open_positions=0,pending_orders=0),
            deals=[1,2,3,4],owners=[1,2],totals=dict(deals=4)),
        attribution=dict(differences={},journal_verified=True,matched=2,positions=[1,2]))
    saved = {}
    monkeypatch.setattr(attempts,"evidence",lambda db,cfg,item:saved[item["session"]])
    for letter in "ab":
        if letter=="b":
            with pytest.raises(ValueError,match="duas tentativas"):
                replay.verify(db,None,key,lambda:None)
        item = attempts.create(db,key)
        session = letter*32
        saved[session]=dict(deepcopy(receipt),session=session)
        for state in ("ready","reserved","compiling","testing","collecting","verified"):
            fields = dict(session=session) if state=="reserved" else dict(receipt=digest(letter)) if state=="verified" else {}
            item=attempts.move(db,item,state,**fields)
    result = replay.verify(db,None,key,lambda:None)
    assert result["technical_replay"] and not result["activation_authorized"]
    saved["a"*32]["comparison"]["deals"].reverse()
    with pytest.raises(ValueError,match="deals"):
        replay.verify(db,None,key,lambda:None)
    attempts.create(db,key)
    with pytest.raises(ValueError,match="duas tentativas"):
        replay.verify(db,None,key,lambda:None)


def test_equal_net_is_not_evidence_of_the_trigger():
    from mt5_extracao.laboratory.portfolio_attribution import condition_links
    plan = dict(routes=[dict(pool=dict(members=[[0,"a","x"],[2,"b","y"]]))])
    positions = [dict(status="paired",owner=0,study=dict(condition=2,net=10),native=dict(position=7,net=10))]
    assert condition_links(plan,{"7":"b"},positions)
    assert not condition_links(plan,{"7":"a"},positions)
    assert not condition_links(plan,{},positions)
    assert not condition_links(plan,{"7":"b","8":"b"},positions)


def check_api_cycle(env, monkeypatch):
    from tests.test_plus_frozen_validation import evaluate
    client,ctx = env()
    monkeypatch.setattr(ultra_view.presets, "_catalog", lambda *a:[])
    cat,_ = fake_group(ctx.db,monkeypatch,digest("api"))
    source = portfolio.read(ctx.db,cat,include_catalogue=True)["request"]
    job = evaluate(client, **dict(source,action="ultra_auto",cap_pct=1))
    assert job["state"]=="concluido", job.get("error")
    plan = job["result"]["id"]
    analysis = evaluate(client, "ultra_analysis",plan=plan)
    assert analysis["result"]["conditions"][0]["contribution_cents"] == -211
    assert evaluate(client, "ultra_replay", plan=plan)["state"]=="erro"
    result = evaluate(client, "ultra_reserve", plan=plan,start="2092-04-01",end="2092-09-02")
    assert result["state"]=="concluido", result.get("error")
    status = client.get("/api/backtests/ultra/attempts/"+plan).json()
    assert len(status["monitoring"]["reservations"])==1 and status["monitoring"]["state"]=="observando"
    assert status["attempts"]==[] and not status["activation_authorized"]


def test_api_cycle(env, monkeypatch):
    check_api_cycle(env, monkeypatch)


def test_reserve_rejects_known_data_even_if_clock_is_in_the_future(env):
    from sqlalchemy import text
    from mt5_extracao.laboratory import ultra_forward as f
    from tests.test_plus_portfolio import _policy, _trade
    _,ctx = env()
    with ctx.db.engine.begin() as conn:
        conn.execute(text("CREATE TABLE IF NOT EXISTS _strategy_validation(symbol TEXT,data_start TEXT,data_end TEXT)"))
        conn.execute(text("INSERT INTO _strategy_validation(symbol,data_start,data_end) VALUES('TEST','2090-02-20','2090-02-25')"))
    with pytest.raises(ValueError,match="já exposta"):
        f.register(ctx.db,_policy([_trade(0)]),"2090-01-01","2090-04-01")


def test_opening_cost_and_partial_cash_change_next_admission_in_event_order():
    from mt5_extracao.laboratory.portfolio_attribution import _project
    from tests.test_plus_portfolio import _route, _trade
    policy = dict(routes=[_route(0),_route(1)],deposit_cents=1000000,margin_buffer_pct=20,
                  cap_pct="1",study_contract="fill_reserves_v2")
    def trade(i,a,b,cost,risk,mid=()):
        fills = [[a,15,2,0,-cost,0,0],*mid,[b,16,1 if mid else 2,100,0,0,0]]
        return dict(_trade(i,t=a,end=b,risk=risk,money=sum(sum(r[3:]) for r in fills)), fills=fills)
    initial = trade(0,1,8,100,50,[[4,16,1,200,0,0,0]])
    before = _project(policy,[initial,trade(1,3,6,0,5000)],True)
    assert before["blocked"][0]["reason"]=="volume" and before["realized_drop_cents"]==100
    after = _project(policy,[initial,trade(1,5,6,0,5000)],True)
    assert not after["blocked"] and after["peak"]==2
    initial["net"]+=1
    with pytest.raises(ValueError,match="Fluxo"):
        _project(policy,[initial],True)


def test_tick_equity_needs_both_samples_and_consistent_closing_drawdown():
    from mt5_extracao.laboratory.ultra_market_portfolio_audit import equity_sample
    def read(*rows):
        return equity_sample(rows,dict(ticks=3,start_msc=21,last_msc=24),10000,11000)
    sample = [6,12000,10000,7500,23,11000]
    assert read(sample)["drawdown"] == .25
    assert read([6,11000,10000,10000,0,11000])["drawdown"] == 0
    for bad in ([], [sample,sample], [[5,*sample[1:]]], [[*sample[:-2],20,11000]],
                [[*sample[:-1],11001]], [[6,12000,10000,9900,23,11000]]):
        with pytest.raises(ValueError):
            read(*bad)


def test_adverse_fills_and_floating_drawdown_can_veto_positive_balance():
    from mt5_extracao.laboratory import ultra_forward as f
    plan = dict(deposit_cents=100000,basis=dict(terms=dict(tick_value=1,volume_step=.01)))
    def run(net,drawdown):
        positions, deals = [], []
        for i in range(120):
            t = i*f.DAY
            positions.append(dict(position=i,entry_msc=t,exit_msc=t+10,net=net,side=(-1)**i))
            for stamp, amount, fee in ((t,0,-1),(t+10,net+1,0)):
                deals.append(dict(position=i,steps=1,msc=stamp,profit=amount,commission=fee,fee=0,swap=0))
        comp = dict(performance=dict(equity=dict(drawdown=drawdown)),deals=deals)
        return f.evaluate_scenarios(plan, set(range(120)), positions, f.session_statistics.Protocol(), lambda:None, comp)
    assert run(8,.01)["passed"]
    weak = run(2,.01)
    assert not weak["passed"] and weak["net_cents"] == 240 and weak["adverse"]["net_cents"] == -120
    exposed = run(8,.21)
    assert not exposed["passed"] and not exposed["checks"]["floating"] and exposed["adverse"]["passed"]


def test_pair_reservations_are_atomic_future_only_and_idempotent(env):
    from mt5_extracao.laboratory import ultra_forward as f
    from tests.test_plus_portfolio import _policy,_trade
    _,ctx = env()
    plan = _policy([_trade(0)])
    request = dict(action="ultra_reserve",plan=plan["plan_sha256"],start="2090-01-01",
                   end="2090-04-01",next_end="2090-07-01")
    assert run_assessments.parse(request)==request
    for bad in ("2090-04-21",None,"2090-03-31"):
        with pytest.raises(StudyError):
            run_assessments.parse(dict(request,next_end=bad))
    args = request["start"],request["end"]
    with pytest.raises(ValueError,match="diagnóstico"):
        f.register(ctx.db,dict(plan,purpose="diagnostic_only"),*args)
    f.register(ctx.db,plan,"2090-05-01","2090-08-01")
    with pytest.raises(ValueError,match="reservada"):
        f.register(ctx.db,plan,*args,next_end=request["next_end"])
    monitor = f.monitor(ctx.db,plan,[])
    assert len(monitor["reservations"])==1 and monitor["windows"]==0
    assert monitor["reservations"][0]["phase"]=="agendada"
    assert monitor["suggested"]["start"]=="2090-08-01"
    def reserve():
        return f.register(ctx.db,plan,**monitor["suggested"])
    saved = reserve()
    assert saved == reserve() and not saved["economic_approval"]
    a,b = saved["reservations"]
    assert a["end"]==b["start"] and a["design"]==b["design"] and a["policy"]["family"]+1==b["policy"]["family"]
    assert len(f.monitor(ctx.db,plan,[])["reservations"])==3
