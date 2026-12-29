"""Ensaio de carga DEMO. A grade artificial não tem livro, aprovação ou rota de promoção."""
from copy import deepcopy
from datetime import date, timedelta
from decimal import Decimal

from ..composition import native, ultra, ultra_groups
from ..experiments.schema import digest
from ..presets import compiler, STRATEGY_EXPERT, ultra_gradient
from . import champion_portfolio as portfolio
from .ultra_catalog import MARKET_NATIVE
from .ultra_history import DAY
from . import ultra_demo_costs, ultra_ao_ac, ultra_session

PURPOSE = "diagnostic_only"


def _day(ms):
    return (date(1970,1,1)+timedelta(days=ms//DAY)).isoformat()


def _owners(robots, symbol, period, window, digits, selected=None):
    defaults = []
    for i, key in enumerate(MARKET_NATIVE):
        if selected is not None and key not in selected:
            continue
        matches = [robot for robot in robots if robot.key == STRATEGY_EXPERT[key]]
        if len(matches) != 1:
            raise ValueError("A grade de desempenho exige exatamente um Expert para "+key)
        robot, = matches
        comp = native.default_composition(robot, symbol=symbol, timeframe=period)
        packet = compiler.compile_package(comp, robot,
            compiler.PresetIdentity("bench"+str(i),1,"Manual","Diagnóstico "+key),
            compiler.TestContext(_day(window["start"]),_day(window["end"]),100000,"4"), canonical_filename=True)
        profile = packet.manifest["native"]
        args = packet.manifest["composition"]
        if args["strategy"]["key"] != key:
            raise ValueError("O Expert não reproduz a estratégia de referência.")
        inputs = profile["parameters"]
        fingerprint = digest([PURPOSE,packet.package_hash,i])
        defaults.append(dict(strategy=key,symbol=symbol,source=period,timeframe=period,
            priority=i,magic=portfolio.MAGIC_BASE+i,parameters=args["strategy"]["params"],
            operations={k:v for k,v in args.items() if k not in
                        {"context","orientation","strategy","sizing","composition_schema_version"}},
            orientation=args["orientation"],inputs=inputs,units=digits,revision=1,
            run_id=fingerprint[32:],origin=fingerprint[:32],package=packet.package_hash,
            candidate=fingerprint,risk_pct=inputs["InpRiskPct"],
            source_fingerprint=profile["robot"]["fingerprint"],robot=robot.key))
    return defaults


def expand(defaults, count):
    """Uma mudança de entrada por linha. Ausência de escolha por retorno."""
    if type(count) is not int or not len(defaults) <= count <= 4096:
        raise ValueError("Tamanho de grade técnica inválido.")
    rows = list(defaults)
    by_strategy = {row["strategy"]:row for row in defaults}
    for j in range(count-len(defaults)):
        key, field, name = (("bb_rsi","bb_k","InpBbDeviation") if j%2==0
                            else ("squeeze","kc_mult","InpKeltnerMult"))
        row = deepcopy(by_strategy[key])
        value = Decimal("1.0001") + Decimal("0.0001")*(j//2)
        if Decimal(str(row["parameters"][field])) == value:
            raise ValueError("O controle coincide com a grade artificial.")
        row["parameters"][field] = float(value)
        row["inputs"][name] = str(value)
        ident = digest([PURPOSE,row["package"],name,str(value)])
        row.update(priority=len(rows),magic=portfolio.MAGIC_BASE+len(rows),
                   origin=ident[:32],run_id=ident[32:],candidate=ident,package=digest([ident,row["inputs"]]))
        if "gradient" in row:
            row["gradient_preset"] = ultra_gradient.freeze(row,row["gradient"],row["gradient_preset"]["risk_bp"],
                                                           revision=row["gradient_preset"]["revision"])
        rows.append(row)
    return rows


def verify_current(original,current):
    from .ultra_market import CONTRACT
    # A primeira captura não exportava chart_mode. O diagnóstico só aceita barras Bid.
    supplemental = ["chart_mode"] if "chart_mode" not in original else []
    if (set(current)!=set(CONTRACT) or current["chart_mode"]!=0 or
            any(original.get(k)!=v for k,v in current.items() if k not in supplemental)):
        raise ValueError("Contrato atual diferente do registrado na captura ou gráfico fora de Bid.")
    return supplemental


def benchmark(robots, window, observed, count, *, gradients=None, timeframe="M5", selected_only=False,
              entry_window=ultra_session.ALL, tariff="average"):
    if (window["purpose"] != PURPOSE or window["end"]-window["start"] != DAY or
            window["signature"] != digest({k:v for k,v in window.items() if k!="signature"}) or
            observed["account"] != window["account"] or observed["source"]["mode"] != "demo" or
            observed["source"]["server"] != window["source"]["server"]):
        raise ValueError("O diagnóstico exige um dia da mesma origem DEMO conferida.")
    current = observed["contract"]["current"]
    supplemental = verify_current(window["contract"]["current"],current)
    account = observed["account"]
    terms = dict(server=observed["source"]["server"],currency=account["currency"],leverage=account["leverage"])
    for attr, field in (("point","point"),("tick_size","trade_tick_size"),("tick_value","trade_tick_value"),
                         ("contract_size","trade_contract_size"),("volume_min","volume_min"),
                         ("volume_step","volume_step"),("volume_max","volume_max"),("calc_mode","trade_calc_mode"),
                         ("stops_level","trade_stops_level"),("freeze_level","trade_freeze_level")):
        terms[attr] = current[field]
    if timeframe not in PERIODS:
        raise ValueError("Escolha M1, M5, M15 ou H1 no diagnóstico.")
    symbol, period = window["symbol"],timeframe
    if selected_only and (not gradients or len(gradients)<2):
        raise ValueError("São necessários dois Experts para o comparativo.")
    base = _owners(robots,symbol,period,window,current["digits"],gradients if selected_only else None)
    filters = ultra_session.filters(entry_window)
    if filters:
        for route in base:
            if route["operations"].get("filters"):
                raise ValueError("A janela não pode substituir filtros da estratégia.")
            route["operations"]["filters"] = deepcopy(filters)
    if selected_only and ultra_ao_ac.KEY in gradients:
        base.append(ultra_ao_ac.owner(current["digits"], entry_window))
    if gradients is not None:
        base = ultra_gradient.bind(base,gradients,portfolio.MAGIC_BASE)
    for route in base:
        if route["strategy"] == ultra_ao_ac.KEY:
            ultra_ao_ac.validate(symbol,period,route["gradient"],route["gradient_preset"]["risk_bp"])
    rows = expand(base,count)
    catalogue = digest(rows)
    if selected_only:
        if count!=len(base) or not all("gradient" in r for r in base):
            raise ValueError("O passe deve incluir exatamente as variantes solicitadas.")
        routes,links=base,base
    else:
        if count <= len(base):
            raise ValueError("Faltam alternativas para o ensaio de agrupamento.")
        routes, links = ultra_groups.group(rows,catalogue,portfolio.MAGIC_BASE)
    if len(links) != count or len(routes) != len(base):
        raise ValueError("O agrupamento perdeu condições ou mudou o número de participantes.")
    model = ultra_demo_costs.diagnostic_profile(symbol,terms,tariff)
    policy = dict(demo_costs=model,schema=portfolio.SCHEMA,variant="plus",purpose=PURPOSE,
        diagnostic_origin=window["signature"],current_only=supplemental,symbol=symbol,timeframe=period,routes=routes,
        activation_authorized=False,economic_approval=False,clock="mt5_raw_clock",hours=list(range(24)),
        cap_pct="1",leverage=terms["leverage"],risk_pct=.5,deposit_cents=10000000,
        basis=dict(currency=terms["currency"],terms=terms,history=dict(digits=current["digits"]),model="4",
                   settings={k:model[k] for k in ("commission_per_lot","slippage_points")}),
        index=ultra.index(routes,symbol,period),deadlines_us=dict(bar=100000,tick=10000),
        start_msc=window["start"],end_msc=window["end"],
        shared=dict(owners=len(routes),origins=count,rule="selected_only" if selected_only else ultra_groups.RULE,catalogue=catalogue))
    if tariff!="average":
        policy["tariff"]=tariff
    if filters:
        policy.update(entry_window=entry_window, hours=list(range(9,17)))
    ultra_session.verify(policy)
    return dict(policy,plan_sha256=digest(policy))


def measure(bundle, tape, journal, quality, check, common, root, html):
    """Resumo técnico independente do relógio de CPU. Não valida a estratégia."""
    from . import ultra_market_portfolio_audit as audit
    plan=bundle["preset"]["policy"]
    if plan.get("purpose")!=PURPOSE or "study" in plan:
        raise ValueError("Use a auditoria completa para carteiras qualificadas.")
    class Records:
        def consume(self, kind, values):
            return False
    rows=audit._records(journal,Records(),[],check)
    issues=[]
    def verify(ok, name):
        if not ok and name not in issues:
            issues.append(name)
    performance,margin=audit._envelope(bundle,rows,verify)
    verify(tape["status"]=="tick_stream_matches" and tape["account_margin_mode"]==2 and
           tape["observed_ticks"]==performance["ticks"], "tick_stream")
    verify(quality["real_tick_fraction_reported"]==1 and quality["real_tick_coverage_status"]=="reported",
           "real_ticks_report")
    if len(rows["FINAL"])!=1 or rows["FINAL"][0][0]!=bundle["binding"]:
        raise ValueError("Ausência de fechamento único da sessão.")
    final=rows["FINAL"][0]
    cents=Decimal(".01")
    closing=audit._atoms(final[2],cents)
    performance["equity"]=audit.equity_sample(rows["EQUITY"],bundle["window"],plan["deposit_cents"],closing)
    verify(final[3:5]==["0","0"] and final[6:8]==["1","1"] and audit._atoms(final[1],cents)==closing,"settlement")
    verify(rows["PRESET"]==[[bundle["preset_sha256"],str(bundle["preset_version"]),bundle["manifest_hash"],
                            bundle["source_closure_sha256"],bundle["binary_sha256"]]],"preset")
    verify(rows["INPUTS"]==[[str(r["magic"]),r["preset_sha256"],r["inputs_sha256"]] for r in bundle["slots"]],"inputs")
    owners = [(str(r["magic"]),r["key"],"1") for r in bundle["slots"]]
    verify([(m,k,ok) for m,k,ok,_ in rows["OWNER"]] == owners,"owners")
    verify([r[0] for r in rows["RULES"]] == [m for m,_,_ in owners],"rules")
    reservations = audit._journal(common,root,final[8],final[9])
    verify(reservations and reservations["matches"],"portfolio_journal")
    if profile := audit.ultra_reservations.profile(bundle,rows,root,reservations,verify):
        performance["journal"]=profile
    terms=plan["basis"]["terms"]
    verify(len(rows["ACCOUNT"])==1 and rows["ACCOUNT"][0][0]==plan["symbol"] and
           list(map(Decimal,rows["ACCOUNT"][0][1:]))==[Decimal(plan["deposit_cents"])/100,
           Decimal(str(terms["tick_size"])),Decimal(str(terms["volume_step"]))],"account")
    deals=list(audit._deals(rows["DEAL"],Decimal(str(terms["tick_size"])),Decimal(str(terms["volume_step"]))))
    costs=ultra_demo_costs.scenario(plan,deals,closing)
    window=bundle["window"]
    verify(rows["BOUNDARY"]==[[str(window["last_msc"]),str(window["ticks"]),"0","0"]],"window_settlement")
    orders={int(o[0]):o for o in rows["ORDER"]}
    verify(len(orders)==len(rows["ORDER"]) and len({d["ticket"] for d in deals})==len(deals),"unique_tickets")
    report=audit.compare_report(dict(specification=terms),dict(cycles=[dict(deals=deals)],
        platform_account=dict(symbol=plan["symbol"],cash=plan["deposit_cents"]),platform_final=dict(cash=closing)),html)
    report_orders=audit._report_orders(html,orders,plan["symbol"],
        Decimal(str(terms["tick_size"])),Decimal(str(terms["volume_step"])))
    verify(report["status"]==report_orders["status"]=="report_matches","tester_report")
    verify(audit.stop_checks(rows["ENTRY"],rows["STOPCHECK"]),"stop_quote")
    refusals = {}
    for magic,msc,direction,state,attempts,retcode,order,deal,qty,reason in rows["ENTRY"]:
        if state!="4":
            refusals[reason or retcode] = refusals.get(reason or retcode,0)+1
            verify(state in ("1","2") and attempts=="0" and reason and reason not in
                   ("ultra:calculo","ultra:cotacao","ultra:posicao","ultra:exposicao","ultra:aguarda_conciliacao"),
                   "failed_entry")
    verify(len(rows["BAR"])==len(rows["RAW"])==performance["computed"]+performance["cached"],"decision_coverage")
    verify(int(final[5])>=2,"simultaneous_positions")
    trace = {k:digest(rows[k]) for k in ("RATE","RULES","BAR","RAW","POOL","ENTRY","ORDER","DEAL","PROTECT","CLOSE","BUDGET","IGNORED","RESPONSE","STOPCHECK")}
    extra = {}
    if any("gradient" in route for route in plan["routes"]):
        from . import ultra_grid_audit
        try:
            grid = ultra_grid_audit.inspect(plan,rows,deals,root,check)
            verify(grid["peak"]==int(final[5]),"grid_peak")
            from ..composition.ultra_gradients import CONTROL
            verify(all(r["peak"] >= (1 if r["mode"]==CONTROL else 2)
                       for r in grid["participants"].values()),"grid_coverage")
            from . import ultra_cycle_report
            cycles=ultra_cycle_report.summarize(plan,rows,deals,root,check)
            if all("gradient" in route for route in plan["routes"]):
                for key in ("native","estimated","stressed"):
                    verify(cycles["totals"]["net" if key=="estimated" else key]==costs[key+"_cents"],"cycle_costs")
            from . import ultra_screening
            extra["cycle_report"]=ultra_screening.screen(cycles)
            extra["cycle_report"]["entry_window"]=plan.get("entry_window",ultra_session.ALL)
            extra["cycle_report"]["commission_per_lot"]=plan["demo_costs"]["commission_per_lot"]
            extra["gradient_audit"]=grid
            trace["gradient_audit"]=digest(grid)
        except ValueError as exc:
            verify(False,"grid_audit")
            extra["gradient_error"]=str(exc)[:200]
    return dict(**extra, issues=issues, costs=costs, purpose=PURPOSE, ticks=tape["observed_ticks"], tape=tape["tape_sha256"],
                reservations=reservations, refusals=refusals, report=report, report_orders=report_orders,
                stream=tape["status"], quotes_exact=tape["quotes_exact"],
                mismatch_counts=tape["mismatch_counts"], build=tape["terminal_build"], performance=performance, margin=margin, trace=trace,
                owners=len(rows["OWNER"]), conditions=plan["shared"]["origins"], orders=len(rows["ORDER"]),
                deals=len(rows["DEAL"]),peak=int(final[5]),equity_cents=closing, economic_approval=False,
                activation_authorized=False)


def gradient_selection():
    """Cenário de carga congelado antes dos passes. Uso exclusivo no diagnóstico DEMO."""
    from ..composition import ultra_gradients as grid

    def variant(mode):
        method=grid.plan(mode,2,250 if mode in grid.ATR else 6,
                         weights=[1,2,3] if mode=="gradiente_vetor" else None,target_milli_r=1500)
        return dict(method=method,risk_bp=5)

    return {"donchian":[variant("gradiente_fixo")],
            "ha_hilo":[variant(mode) for mode in grid.MODES]}


PERIODS={"M1":60,"M5":300,"M15":900,"H1":3600}


def matrix(symbols, periods, days):
    """Uma célula por sessão DEMO, sem misturar ativos em uma mesma fita."""
    from datetime import date
    from itertools import product
    for values in (symbols,periods,days):
        if (type(values) is not list or not values or not all(type(v) is str for v in values)
                or len(set(values))!=len(values)):
            raise ValueError("Revise os eixos repetidos ou vazios da matriz.")
    if (not set(symbols)<={"EURUSD","GBPUSD"} or not set(periods)<=set(PERIODS)
            or len(symbols)*len(periods)*len(days)>64):
        raise ValueError("O diagnóstico permite até 64 passes individuais com suporte de custos.")
    cells=[]
    for symbol,period,day in product(symbols,periods,days):
        stamp=date.fromisoformat(day)
        if stamp.isoformat()!=day:
            raise ValueError("Informe o dia da série em AAAA-MM-DD.")
        start=(stamp-date(1970,1,1)).days*DAY
        cells.append(dict(symbol=symbol,timeframe=period,start=start,end=start+DAY))
    return cells
