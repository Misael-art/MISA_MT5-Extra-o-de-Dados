"""Contratos do diagnóstico. Não abre terminal, não precisa do repositório de Experts."""
from copy import deepcopy
from decimal import Decimal
from types import SimpleNamespace

import pytest

from mt5_extracao.api import ultra_view
from mt5_extracao.api.studies import StudyError
from mt5_extracao.composition import gradient_native as contract, gradient_options, ultra_gradients as grids
from mt5_extracao.laboratory import gradient_demo as demo, gradient_native_audit as audit
from mt5_extracao.presets import ultra_gradient as saved
from mt5_extracao.robots import ultra_gradients, ultra_gradient_rules as native, ultra_market_portfolio as host
from tests.test_plus_gradient_demo import plan, reference


def module(slot,mode,**params):
    return dict(mode=mode,params={**gradient_options.defaults(slot,mode),**params})


@pytest.mark.parametrize("slot,mode",[(s,m) for s,ms in contract.SLOTS.items() for m in ms])
def test_each_profile_preserves_its_values_and_the_six_signed_grids(slot,mode):
    book = plan()
    for row in book["routes"]:
        row["composition"][slot] = module(slot,mode)
    bases = [reference(key) for key in ("ema_atr","ha_hilo")]
    selection = demo.selection(book,bases,operational=True)
    rows = saved.bind(bases,selection,300)
    for i,row in enumerate(rows):
        saved.check(row)
        packet = row["gradient_preset"]
        assert packet["method"]["mode"]==grids.MODES[i]
        rules = packet["operational"]
        assert rules[slot]==module(slot,mode) and rules["schema"]==contract.CONTRACT
        code = native.configure(i,rules)
        assert "UOPContract" in code and "OrderSend(" not in code
        assert not packet["activation_authorized"] and not packet["economic_approval"]
        broken = deepcopy(row)
        broken["gradient_preset"]["operational"][slot]["mode"]="replace();"
        with pytest.raises(ValueError):
            saved.check(broken)


def test_only_an_explicit_known_contract_unlocks_custom_methods():
    p = plan()
    assert "operational_contract" not in demo.offer(p)
    row = p["routes"][0]["composition"]
    row["entry"]=module("entry","stop_limit")
    assert demo.offer(p)["operational_contract"]==contract.CONTRACT
    assert not demo.review(p)["allowed"]
    request = dict(action="ultra_research_tester",day="2026-11-24",signature="1"*64,acknowledge=True,
                   operational_contract=contract.CONTRACT)
    assert ultra_view.parse(request,native=True)==request
    for bad in (dict(operational_contract="old"),dict(strategy="x"),dict(acknowledge=False)):
        with pytest.raises(StudyError):
            ultra_view.parse({**request,**bad},native=True)
    row["filters"]=[module("filters","cooldown_v1")]
    assert not demo.offer(p)["allowed"]


def test_no_implicit_rounding_of_fractions_distances_or_trailing_history():
    d=plan()["routes"][0]["composition"]
    for slot,mode,p in (
        ("entry","limit",dict(distance_points=1.5)),
        ("partial_exit_plan","fixed_r",dict(fraction=.5000001)),
        ("protection","trailing_barras",dict(period=1501)),
        ("profit_exit","fixed_r",dict(target_r=1.000000001)),
    ):
        with pytest.raises(ValueError):
            contract.extract({**d,slot:module(slot,mode,**p)})


def test_only_private_diagnostic_template_gets_virtual_orders_and_per_ticket_controls():
    tpl = (ultra_gradients.TEMPLATE.parent/"UltraMarketPortfolio.mq5.tmpl").read_text(encoding="utf-8-sig")
    base = ultra_gradients.adapt_host(tpl,"guard.mqh",host._replace)
    combined = native.adapt_host(base,host._replace)
    assert "UOP" not in base and "GRIDINTENT" not in base and "GRIDINTENT" in combined
    for token in ("MQL_TESTER","ACCOUNT_TRADE_MODE_DEMO","ACCOUNT_MARGIN_MODE_RETAIL_HEDGING",
                  "UGOwn(s,i)","UltraClose(exec,s.magic,s.ticket[i]","UGProtect(s,exec","UOPVolumes(",
                  "UOPManage(","UOPContract(","UOPReady(","uop_ask=tick.ask;","exec.EntryIntent("):
        assert token in combined
    assert "s.fill_order[s.filled]=i;" in combined
    assert combined.count("int i=s.fill_order[order];")==2
    assert 'string action="grid_partial_"+IntegerToString(j+1);' in combined
    assert 'UltraClose(exec,s.magic,s.ticket[i],action,NormalizeDouble(takes[i]*step,8))' in combined
    assert 'StringFormat("close:%I64d:%s:%.8f",position,kind,volume)' in combined
    assert "OrderSend(" not in combined and combined.count("$includes")==1
    with pytest.raises(ValueError):
        native.adapt_host(combined,host._replace)


def _tape(side):
    # O retorno no mesmo candle do disparo não é uma execução.
    quotes = [100,101,103,101,102,101,100,120]
    milliseconds = [1,300000,300000,300000,600001,600001,600002,900001]
    return [dict(time_msc=m,bid=1000+side*(q-100)-(side>0),ask=1000+side*(q-100)+(side<0))
            for q,m in zip(quotes,milliseconds)]


def _scenario(side):
    data = _tape(side)
    d = plan()["routes"][0]["composition"]
    d["entry"] = module("entry","stop_limit",distance_points=3,return_points=2)
    d["profit_exit"] = module("profit_exit","planned_r_v1",target_r=2)
    d["protection"] = module("protection","fixed_points",stop_points=20)
    ops = contract.extract(d)
    owners = {10:dict(gradient_preset=dict(operational=ops))}
    def event(k,action,price):
        return list(map(str,[10,data[k-1]["time_msc"],k,data[k-1]["time_msc"]//300000*300,
                             action,side,price,1000+3*side,1000+side]))
    root = [10,600001,6,55,0,55,77,88,side,1000+side,1000+side,10,1000+side,
            1000-19*side,1000+41*side,4,1000+side]
    events = [event(2,"arm",1000),event(3,"trigger",1000+3*side),
              event(5,"return",0),event(6,"touch",1000+side)]
    rows = dict(RATE=[],BAR=[["10","300000","300","0",str(int(side>0)),str(int(side<0))]],
                GRIDEND=[["10","900001","8","55","1","fim da fita"]],
                GRIDFILL=[list(map(str,root))],GRIDINTENT=events,
                ENTRY=[["10","600001",str(int(side<0)),"4","1","1","77","88","1",""]])
    return owners,rows,data,root,d["bar_policy"]["gradient"]


@pytest.mark.parametrize("side",(-1,1))
def test_stop_limit_touch_in_same_millisecond_is_audited_by_sequence(side):
    owners,rows,data,root,spec = _scenario(side)
    book = audit.Book(owners,rows,data,300,1,Decimal(".01"),lambda:None)
    assert book.begin(root,spec,8,[],{}).override
    with pytest.raises(ValueError,match="alvo"):
        book.begin(root[:14]+[0]+root[15:],spec,8,[],{})
    for index,field in [(0,7),(1,2),(2,8),(3,2)]:
        wrong=deepcopy(rows)
        wrong["GRIDINTENT"][index][field]="0"
        with pytest.raises(ValueError):
            audit.Book(owners,wrong,data,300,1,Decimal(".01"),lambda:None)
    rows["ENTRY"]=[]
    with pytest.raises(ValueError):
        audit.Book(owners,rows,data,300,1,Decimal(".01"),lambda:None)


@pytest.mark.parametrize("side",(-1,1))
@pytest.mark.parametrize("mode",("staged_fraction","staged_lots"))
def test_two_confirmed_reductions_preserve_a_residual_per_ticket(side,mode):
    owners,rows,data,root,spec = _scenario(side)
    agenda = module("partial_exit_plan",mode,breakeven_after_confirmation=True)
    owners[10]["gradient_preset"]["operational"]["partial_exit_plan"] = agenda
    book = audit.Book(owners,rows,data,300,1,Decimal(".01"),lambda:None)
    price = root[10]
    report = {}
    take = 1 if mode=="staged_lots" else 2
    parts = [(7,55,10,take,10-take,price+side*20),
             (7,55,10-take,take,10-2*take,price+side*20)]
    cycle = book.begin(root,spec,8,parts,report)
    assert cycle.observe(7,8,[root],price+side*20,root[13],root[14],lambda proposed:True,[(price,"op_partial")])
    assert cycle.units[55]==10-2*take and not cycle.parts
    assert report["partial_tickets"]==report["partial_stages"]==2 and report["partial_cycles"]==1
    # Mesmo volume no mesmo ticket e milissegundo. Só a etapa distingue as intenções.
    closes = [["10",str(data[6]["time_msc"]),"55","grid_partial_"+str(n),
               str(a/100),str(q/100),str(b/100),"1","1",""]
              for n,(_,_,a,q,b,_) in enumerate(parts,1)]
    book.verify_partials(closes)
    for wrong in (closes[:1],closes[::-1],closes+closes[:1]):
        with pytest.raises(ValueError,match="etapa parcial"):
            book.verify_partials(wrong)
    closes[1][3] = "grid_partial_1"
    with pytest.raises(ValueError,match="etapa parcial"):
        book.verify_partials(closes)
    bad = book.begin(root,spec,8,parts[:1],{})
    with pytest.raises(ValueError,match="parcial por etapa"):
        bad.observe(7,8,[root],price+side*20,root[13],root[14],lambda proposed:True,[(price,"op_partial")])


@pytest.mark.parametrize("side", (-1, 1))
def test_lots_take_the_oldest_replacement_by_fill_order_even_with_tied_clocks(side):
    owners,rows,data,root,spec = _scenario(side)
    agenda = module("partial_exit_plan","staged_lots",count=1,quantity1=.19,trigger1_r=.5,
                    breakeven_after_confirmation=False)
    owners[10]["gradient_preset"]["operational"]["partial_exit_plan"] = agenda
    book = audit.Book(owners,rows,data,300,1,Decimal(".01"),lambda:None)
    # O retorno da primeira stop veio antes da segunda stop. Cada ticket tem dez passos.
    fills = [root[:4]+[index,55+index]+root[6:] for index in (0,1,3,2)]
    mark = root[10]+side*20
    parts = [(7,55,10,9,1,mark),(7,56,10,9,1,mark),(7,58,10,1,9,mark)]
    cycle = book.begin(root,spec,8,parts,{})
    assert cycle.observe(7,8,fills,mark,root[13],root[14],lambda proposed:True,[])
    assert cycle.units=={55:1,56:1,58:9,57:10} and not cycle.parts
    bad = book.begin(root,spec,8,parts[:2]+[(7,57,10,1,9,mark)],{})
    with pytest.raises(ValueError,match="parcial por etapa"):
        bad.observe(7,8,fills,mark,root[13],root[14],lambda proposed:True,[])


@pytest.mark.parametrize("d",(-1,1))
@pytest.mark.parametrize("mode",("break_even","managed_v1","trailing"))
@pytest.mark.parametrize("before",(1,.1,0,-1))
def test_decimal_price_reaches_but_does_not_anticipate_a_stop_trigger(d,mode,before):
    from mt5_extracao.strategies.gradient import Gradient
    from mt5_extracao.strategies.grid_orders import protection_at_close
    step = Decimal("0.00001")
    origin = Decimal("1.10000")
    end = float(origin - d * 100 * step)
    spec = SimpleNamespace(point=float(step),tick=float(step),volume_step=.01,execution_profile={})
    grid = Gradient(grids.plan(grids.MODES[0],2,10),spec,SimpleNamespace(slippage_points=0),
                    d,float(origin),end,None,.01)
    position = dict(grid=grid,dir=d,stop=end,lots=[(float(origin),.01,0)],
                    risk_px=(float(origin)-end)*d)
    trigger = (5 if d>0 else 10) if mode=="break_even" else 7
    mark = float(origin + (trigger - Decimal(str(before))) * d * step)
    quote = [0]*8
    quote[3 if d>0 else 7] = mark
    if mode=="break_even":
        policy = module("protection",mode,trigger_points=trigger)
    else:
        trailing = mode=="trailing"
        policy = module("protection","managed_v1",trailing_mode=int(trailing),
                        trailing_points=3 if trailing else 0,trailing_trigger_r=.07 if trailing else 0,
                        breakeven_trigger_r=0 if trailing else .07)
    protection_at_close(position,0,policy,spec,quote,[],[],[],0)
    if before>0:
        assert position["stop"]==end and "stop_kind" not in position
    elif mode=="trailing":
        assert position["stop"]==pytest.approx(mark-3*d*float(step),abs=1e-12)
        assert position["stop_kind"]=="trailing"
    else:
        assert position["stop"]==float(origin) and position["stop_kind"]=="breakeven"


@pytest.mark.parametrize("d",(-1,1))
def test_native_protection_and_audit_compare_exact_decimal_risk(d):
    owners,_,_,root,_ = _scenario(d)
    root[13] = root[10]-100*d
    ops = owners[10]["gradient_preset"]["operational"]
    ops["protection"] = module("protection","managed_v1",breakeven_trigger_r=.07,
                               trailing_mode=1,trailing_points=3,trailing_trigger_r=.07)
    code = native.configure(0,ops)
    for name in ("trailing","breakeven"):
        assert f"uop[0].p_{name}_trigger_r_units=7000000;" in code
        assert f"UOPReached(advance,s.initial_risk,p.p_{name}_trigger_r_units)" in native.TEMPLATE.read_text()
    for gain in (6,7,8):
        mark = root[10]+gain*d
        book = SimpleNamespace(step=Decimal(".01"),bar=lambda k:k,price=lambda k,side:mark)
        cycle = audit.Cycle(book,root,ops,[],{},None)
        expected = [] if gain<7 else [(root[10],"op_be"),(mark-3*d,"op_protect")]
        assert list(cycle._protection(8,root[10]))==expected


def test_break_even_uses_the_previous_close_and_requires_a_real_improvement():
    owners,rows,data,root,spec = _scenario(1)
    ops = owners[10]["gradient_preset"]["operational"]
    ops["protection"] = module("protection","break_even",trigger_points=5)
    rows["BAR"][0].extend(["0","0",str(root[13]),"0"])
    data[6]["bid"]=1010
    data[6]["ask"]=1011
    book = audit.Book(owners,rows,data,300,1,Decimal(".01"),lambda:None)
    cycle = book.begin(root,spec,8,[],{})
    with pytest.raises(ValueError,match="proteção"):
        cycle.observe(7,8,[root],1010,root[13],root[14],lambda _:True,[(root[10],"op_be")])
    cycle.observe(8,9,[root],1019,root[13],root[14],lambda _:True,[(root[10],"op_be")])
    with pytest.raises(ValueError,match="proteção"):
        cycle.observe(8,9,[root],1019,root[10],root[14],lambda _:True,[(root[10],"op_be")])


def test_two_policies_share_a_single_signal_without_sharing_an_operational_owner():
    from mt5_extracao.composition import ultra
    p=plan()
    p["routes"][2]["composition"]=deepcopy(p["routes"][0]["composition"])
    p["routes"][2]["composition"]["entry"]=module("entry","limit")
    base=[reference(key) for key in ("ha_hilo","ema_atr")]
    rows=saved.bind(base,demo.selection(p,base,operational=True),917)
    index=ultra.index(rows,"EURUSD","M5")
    assert len(index["groups"])==2 and index["conditions"]==6
    p["routes"][0]["composition"]["entry"]=module("entry","limit")
    rows=saved.bind(base,demo.selection(p,base,operational=True),917)
    with pytest.raises(ValueError,match="mesma condição"):
        ultra.index(rows,"EURUSD","M5")


@pytest.mark.parametrize("side",(-1,1))
def test_rolling_attests_order_trigger_and_touch_on_different_ticks(side):
    from mt5_extracao.laboratory.ultra_market_decisions import Decisions
    from mt5_extracao.laboratory.ultra_rolling import Rolling
    owners,rows,*_ = _scenario(side)
    r = Rolling.__new__(Rolling)
    Decisions.__init__(r,[],[],{},{},1,["10"])
    r.custom = r.routes = {"10":owners[10]}
    r.virtual = {}
    r.pending.add(("10","300000",int(side<0)))
    for event in rows["GRIDINTENT"]:
        assert r.consume("GRIDINTENT",event)
    assert r.pending=={("10","600001",int(side<0))}
    r.consume("ENTRY",rows["ENTRY"][0])
    assert not r.pending and not r.virtual and not r.reasons
    r.consume("ENTRY",rows["ENTRY"][0])
    assert r.reasons["unplanned_entry"]==1
    r.consume("GRIDINTENT",rows["GRIDINTENT"][-1])
    assert r.reasons["intent_phase"]==1


def test_execution_view_distinguishes_requested_triggered_and_filled_orders():
    owners,rows,*_ = _scenario(1)
    p=owners[10]
    p.update(magic=10,priority=0)
    p["gradient_preset"]["signature"]="a"*64
    report=dict(rows=[dict(owner=10,preset="a"*64,cycles=1)])
    proof=dict(participants={"10":dict(cycles=1,partial_cycles=1,partial_stages=2,partial_tickets=3,moves=2)})
    rows["GRIDMOVE"]=[["10","1000","4","5","90","grid_pyramid"],["10","2000","5","5","95","op_partial"]]
    audit.detail(report,dict(routes=[p]),proof,rows)
    r=report["rows"][0]
    assert r["armed"]==r["touched"]==r["cycles"]==1 and r["refused"]==r["expired"]==r["pending"]==0
    assert r["reductions"]==2 and r["methods"]["entry"]==gradient_options.LABELS["entry"]["stop_limit"]
    assert r["protection_by_reason"]=={"Entrada anterior":1,"Break-even após parcial":1}
    assert r["reduced_tickets"]==3
    last=rows["GRIDMOVE"].pop()
    with pytest.raises(ValueError,match="total de ajustes"):
        audit.detail(report,dict(routes=[p]),proof,rows)
    rows["GRIDMOVE"].append(last)
    rows["GRIDINTENT"].pop()
    with pytest.raises(ValueError,match="resumo"):
        audit.detail(report,dict(routes=[p]),proof,rows)


@pytest.mark.parametrize("side,origin,stop,expected", (
    (1, 1.05005, 1.04960, 1.05073),
    (-1, 1.05002, 1.05047, 1.04935),
))
@pytest.mark.parametrize("mode", ("fixed_r", "planned_r_v1", "postfill_r_v1"))
def test_half_tick_targets_and_partials_round_the_price_up(side,origin,stop,expected,mode):
    from types import SimpleNamespace
    from mt5_extracao.strategies import grid_orders, gradient
    from mt5_extracao.strategies.backtester import _signal_price, SymbolSpec, BacktestConfig

    profile = dict(protection=module("protection","strategy_default"),
                   profit_exit=module("profit_exit",mode,target_r=1.5))
    fill = grid_orders.Fill(origin, origin, "open", origin)
    tick = .00001
    _,target = grid_orders.dynamic_levels(profile,side,fill,stop,None,0,tick)
    assert _signal_price(target,tick)==expected
    assert audit._rounded((Decimal(str(origin))+(Decimal(str(origin))-Decimal(str(stop)))*
                           Decimal("1.5"))/Decimal(str(tick)))==round(expected/tick)
    spec=SymbolSpec(symbol="EURUSD",point=tick,tick_size=tick,tick_value=1,
                    volume_step=.01,volume_min=.01,volume_max=100)
    g=gradient.Gradient(grids.plan(grids.MODES[0],1,10),spec,BacktestConfig(),side,origin,stop,None,0.)
    g.initial=[.04]
    parts=[]
    pos=dict(lots=[[origin,.04,1]],remaining=.04,target=None,risk_px=abs(origin-stop),
             result=SimpleNamespace(close=lambda *row: parts.append(row)))
    agenda=[dict(mode=0,trigger_r=1.5,quantity=.5,base=0)]
    g.reduce(pos,2,agenda,False,None,expected-side*tick,lambda *args:None)
    assert not parts
    g.reduce(pos,3,agenda,False,None,expected,lambda *args:None)
    assert parts==[(origin,expected,.02,1,3)] and pos["remaining"]==.02


def test_fault_precedes_generic_missing_measurement_error_and_hides_untrusted_text():
    from mt5_extracao.laboratory import ultra_diagnostic, ultra_market_portfolio_audit as envelope
    plan = dict(purpose=ultra_diagnostic.PURPOSE, routes=[dict(magic=19, strategy="ha_hilo",
                gradient=dict(mode="gradiente_vetor"))])
    for operation, expected in [("parcial por etapa","confirmar a parcial"),("não exibir","conciliar a operação")]:
        with pytest.raises(ValueError,match=expected) as failure:
            ultra_diagnostic.measure(dict(preset=dict(policy=plan)),{},
                envelope.MARKER+"GRIDFAULT|19|1|"+operation,{},lambda:None,None,None,None)
        assert "não exibir" not in str(failure.value) and "ha_hilo" in str(failure.value)
