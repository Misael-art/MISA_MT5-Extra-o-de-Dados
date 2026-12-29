"""Auditoria da carteira na sessão privada. Não concede aceite econômico nem ativação."""
from collections import Counter, defaultdict
from datetime import datetime, timezone
from decimal import Decimal
from html import unescape
import re
import shutil

from ..robots.backtest import _CELL, _ROW, _TAG, _TIME
from . import ultra_market, ultra_reservations
from .portfolio_journal import _atoms, _deals, MARKER
from .ultra_platform import compare_report

_WIDTHS = {"GRIDINTENT":9,"GRIDPART":9,"GRIDORDER":10,"GRIDFILL":17,"GRIDMOVE":6,"GRIDEND":6,"GRIDVETO":6,"GRIDRISK":13,"GRIDFAULT":3,
           "STOPCHECK":7,"JOURNAL":5,"ARCHIVE":6,"OWNER": 4, "RULES": 8, "ACCOUNT": 4, "BAR": 12, "ENTRY": 10, "PEAK": 3,
           "PROTECT": 10, "CLOSE": 10, "ORDER": 11, "DEAL": 16, "FINAL": 11,
           "PLAN": 11, "RESPONSE": 7, "DEAL_EVENT": 3, "BOUNDARY": 4,
           "PRESET":5,"INPUTS":3,"RAW":14,"RATE":8,"PACKAGE":3,"PERFORMANCE":11,"BUDGET":12,
           "MARGIN":5,"LATENCY":3,"EQUITY":6,"POLICY":6,"IGNORED":5,"POOL":7}


def stop_checks(entries, records):
    """Cada recusa por spread deve justificar o gatilho e provar zero envios."""
    expected = set()
    for magic,msc,side,state,tries,retcode,order,deal,qty,reason in entries:
        if reason not in ("ultra:stop_bid","ultra:stop_ask"):
            continue
        key = (magic,msc,side)
        if (key in expected or state not in ("1","2") or (tries,retcode,order,deal)!=("0",)*4 or
                (side,reason) not in (("0","ultra:stop_bid"),("1","ultra:stop_ask"))):
            return False
        expected.add(key)
    for magic,msc,side,*fields in records:
        key = (magic,msc,side)
        if key not in expected:
            return False
        expected.remove(key)
        bid,ask,stop,minimum = map(int,fields)
        distance = bid-stop if side=="0" else stop-ask
        if min(bid,stop)<=0 or ask<bid or minimum<0 or (distance>0 and distance>=minimum):
            return False
    return not expected


def _records(journal, decisions, management_order, poll):
    rows = defaultdict(list)
    stored=0
    for i,line in enumerate(journal.splitlines()):
        if i%4096==0:
            poll()
        if MARKER not in line:
            continue
        kind,_,payload = line.partition(MARKER)[2].partition("|")
        width = _WIDTHS.get(kind,0)
        values = payload.rstrip("\r\n").split("|",width-1)
        if not width or len(values)!=width:
            raise ValueError(f"Registro de carteira inválido em {kind}.")
        if decisions.consume(kind,values):
            continue
        stored+=1
        if stored>500000:
            raise ValueError("O diário ultrapassa 500 mil registros transacionais nesta revisão. Preserve o arquivo.")
        rows[kind].append(values)
        if kind in ("PROTECT","CLOSE"):
            management_order.append((kind,values))
    return rows


def _journal(common, output, name, checksum):
    if not re.fullmatch(r"HDKPR2\.[0-9A-Fa-f]+_RESERVATIONS\.state", name) or not re.fullmatch(r"[a-f0-9]{64}", checksum):
        return None
    origin = common / name
    target = output / "portfolio.state"
    if target.is_symlink():
        return None
    if not target.exists():
        if origin.is_symlink() or not origin.is_file() or origin.resolve().parent != common.resolve():
            return None
        with origin.open("rb") as src,target.open("xb") as dst:
            shutil.copyfileobj(src,dst)
    sha = ultra_market._sha(target)
    return dict(file=target.name,sha256=sha,matches=sha==checksum)


def _report_orders(html, orders, symbol, tick, step):
    def atoms(text, unit):
        return _atoms(text.replace(",", ".") or "0", unit)

    matched = set()
    for row in _ROW.findall(html):
        cells = [unescape(_TAG.sub("", cell)).strip() for cell in _CELL.findall(row)]
        if len(cells) != 11 or not _TIME.fullmatch(cells[0]) or not _TIME.fullmatch(cells[8]):
            continue
        ticket = int(cells[1])
        if ticket in matched or ticket not in orders:
            return dict(status="diverged", ticket=ticket, field="ticket")
        _, _, _, msc, kind, state, initial, remaining, price, stop, target = orders[ticket]
        initial, remaining = _atoms(initial, step), _atoms(remaining, step)
        when = datetime.fromtimestamp(int(msc) // 1000, timezone.utc).strftime("%Y.%m.%d %H:%M:%S")
        values = dict(symbol=(symbol, cells[2]), order_type=({"0": "buy", "1": "sell"}[kind], cells[3].lower()),
                      volume=((initial, initial - remaining), tuple(atoms(q, step) for q in cells[4].split("/"))),
                      price=(_atoms(price, tick), atoms(cells[5], tick)), sl=(_atoms(stop, tick), atoms(cells[6], tick)),
                      tp=(_atoms(target, tick), atoms(cells[7], tick)), done=(when, cells[8]),
                      state=("filled" if state == "4" else state, cells[9].lower()))
        for field, (expected, observed) in values.items():
            if expected != observed:
                return dict(status="diverged", ticket=ticket, field=field, expected=expected, observed=observed)
        matched.add(ticket)
    if matched != orders.keys():
        return dict(status="diverged", field="missing_orders", tickets=sorted(orders.keys() - matched))
    return dict(status="report_matches", orders=len(matched))


def latency(rows, performance):
    """Limite superior do percentil por classe, conferido contra contagens e tempo total."""
    hist = [{}, {}]
    for row in rows:
        kind,index,n = map(int,row)
        if kind not in (0,1) or index not in range(1002) or n <= 0 or index in hist[kind]:
            raise ValueError("Classe de latência inválida ou repetida.")
        hist[kind][index] = n
    result, lower, upper = {}, 0, 0
    for name, bins, width, samples in (
            ("tick", hist[0], 10, performance["ticks"]-performance["bars"]),
            ("bar", hist[1], 100, performance["bars"])):
        worst = performance[name+"_max_us"]
        if (sum(bins.values()) != samples or max(bins,default=0) != min(1001,(worst+width-1)//width)
                or samples == 0 and worst != 0):
            raise ValueError("A cobertura dos tempos do Expert diverge dos ciclos.")
        count = 0
        report = dict(samples=samples, width_us=width)
        for index,n in sorted(bins.items()):
            top = min(index*width,worst) if index <= 1000 else worst
            bottom = max(0,(index-1)*width+1)
            lower += bottom*n
            upper += top*n
            count += n
            for pct in (50,95,99):
                if 100*count >= pct*samples:
                    report.setdefault(f"p{pct}_upper_us",top)
        if bins:
            lower += worst - max(0,(max(bins)-1)*width+1)
        result[name] = report
    if not lower <= performance["total_us"] <= upper:
        raise ValueError("Tempo acumulado incompatível com a distribuição de latência.")
    return result


def equity_sample(rows, window, deposit, final):
    if len(rows) != 1:
        raise ValueError("Falta a medição única do patrimônio.")
    n, high, start, low, at, last = map(int, rows[0])
    if not (n == 2*window["ticks"] and high >= start >= deposit > 0 and low <= start and
            last == final and high >= last and last*start >= low*high and
            (at == 0 if low == start else window["start_msc"] <= at <= window["last_msc"])):
        raise ValueError("Patrimônio incompatível com a fita, o depósito ou o fechamento.")
    return dict(samples=n, peak_cents=high, from_cents=start, trough_cents=low, at_msc=at,
                last_cents=last, drawdown=(start-low)/start)


def _envelope(bundle, rows, check):
    plan = bundle["preset"]["policy"]
    settings = plan["basis"]["settings"]
    limits = plan["deadlines_us"]
    check(rows["PACKAGE"]==[[bundle["package_sha256"],str(bundle["package_size"]),bundle["binding"]]],"preset_file")
    expected = [plan["leverage"],plan["cap_pct"],settings["commission_per_lot"],settings["slippage_points"],
                limits["bar"],limits["tick"]]
    check(len(rows["POLICY"])==1 and list(map(Decimal,rows["POLICY"][0]))==[Decimal(str(v)) for v in expected],"policy")
    if len(rows["PERFORMANCE"])!=1 or len(rows["MARGIN"])!=1:
        raise ValueError("Faltam medidas do ciclo e da margem do Tester.")
    ticks,bars,total,worst,bar_max,tick_max,late_bars,late_ticks,reads,computed,cached=map(int,rows["PERFORMANCE"][0])
    check(ticks==bundle["window"]["ticks"] and 0<bars==reads<=ticks and
          0<=bar_max<=worst<=total and 0<=tick_max<=worst==max(bar_max,tick_max)
          and total<=ticks*worst and 0<=late_bars<=bars and 0<=late_ticks<=ticks-bars, "cycle_coverage")
    check(not late_ticks and not late_bars and bar_max<=limits["bar"] and tick_max<=limits["tick"],"deadline")
    participants=len(bundle["slots"])
    groups=len(plan["index"]["groups"])
    check(computed>0 and cached>=0 and computed%groups==0 and computed//groups<=bars and
          computed*participants==groups*(computed+cached),"signal_reuse")
    performance=dict(ticks=ticks,bars=bars,total_us=total,max_us=worst,bar_max_us=bar_max,tick_max_us=tick_max,
                     late_bars=late_bars,late_ticks=late_ticks,reads=reads,computed=computed,cached=cached,limits=limits)
    if "latency_schema" in bundle or rows["LATENCY"]:
        check(bundle.get("latency_schema")=="upper_us_v1", "latency_schema")
        try:
            performance["latency"] = latency(rows["LATENCY"], performance)
        except ValueError:
            check(False, "latency_coverage")
    *money,count = rows["MARGIN"][0]
    peak,free,exposed,gross = (_atoms(v,Decimal(".01")) for v in money)
    check(int(count)==ticks and min(peak,free,exposed,gross)>=0,"margin")
    margin=dict(peak_cents=peak,lowest_free_cents=free,maximum_planned_risk_cents=exposed,
                maximum_required_cents=gross)
    return performance,margin


def _reservations(bundle, rows, plans, check):
    cap=Decimal(str(bundle["portfolio_cap_pct"]))/100
    ratios={str(slot["magic"]): Decimal(slot["inputs"]["InpRiskPct"])/100 for slot in bundle["slots"]}
    seen={}
    rounded=0
    for magic,msc,*fields in rows["BUDGET"]:
        before,lot,risk,room,available,exposed,margin,gross,balance,equity=map(Decimal,fields)
        tolerance=Decimal(".01")
        if not all(n.is_finite() for n in (before,lot,risk,room,available,exposed,margin,gross,balance,equity)):
            raise ValueError("O orçamento não permite valores não finitos.")
        check((magic,msc) not in seen and magic in ratios and 0<lot<=before and min(gross,exposed)>=0
              and min(risk,margin,balance,equity)>0 and risk<=min(room,available)+tolerance
              and risk<=balance*ratios.get(magic,0)+tolerance and risk+exposed<=balance*cap+tolerance
              and gross+margin+risk+exposed<=Decimal(".8")*min(balance,equity)+tolerance,
              "risk_and_margin")
        seen[magic,msc] = lot, risk, balance, equity, margin
        rounded+=int(lot<before)
    check(len(plans)==len(rows["PLAN"]) and all((k[0],k[1]) in seen for k in plans),"missing_reservation")
    for (magic,msc,_), fields in plans.items():
        if (magic,msc) in seen:
            lot,risk,balance,equity,required = seen[magic,msc]
            requested, _, _, _, planned, cash, current, free = map(Decimal,fields)
            check((lot,risk,balance,equity)==(requested,planned,cash,current)
                  and required<=free and min(planned,cash,current)>0, "reservation_plan")
    return dict(checked=len(seen),volume_reduced=rounded)


def compare(bundle, tape, agent_journal, tester_html, common, output, *, reference, poll=lambda:None):
    management_order = []
    rows = _records(agent_journal,reference,management_order,poll)
    if len(rows["ACCOUNT"]) != 1 or len(rows["FINAL"]) != 1 or rows["FINAL"][0][0] != bundle["binding"]:
        raise ValueError("A conta e o fechamento do journal não confirmam a mesma tentativa.")
    issues = []

    def check(condition, code):
        if not condition and code not in issues:
            issues.append(code)

    performance,margin = _envelope(bundle, rows, check)
    check(stop_checks(rows["ENTRY"],rows["STOPCHECK"]),"stop_quote")
    check(tape["status"]=="tick_stream_matches" and tape["binding"]==bundle["binding"]
          and tape["manifest_hash"]==bundle["manifest_hash"] and tape["observed_ticks"]==bundle["window"]["ticks"],
          "complete_tape")
    symbol, deposit, tick_size, volume_step = rows["ACCOUNT"][0]
    tick, step, cent = Decimal(tick_size), Decimal(volume_step), Decimal("0.01")
    _, cash, equity, positions, pending, peak, settled, audited, journal, checksum, reason = rows["FINAL"][0]
    final = dict(cash=_atoms(cash, cent), equity=_atoms(equity, cent), open_positions=int(positions),
                 pending_orders=int(pending), settled=settled == "1", audit_confirmed=audited == "1", reason=reason)
    if "equity_schema" in bundle or rows["EQUITY"]:
        check(bundle.get("equity_schema") == "before_after_cents_v1", "equity_schema")
        try:
            performance["equity"] = equity_sample(rows["EQUITY"], bundle["window"], _atoms(deposit,cent),
                                                    final["equity"])
        except ValueError:
            check(False, "equity_coverage")
    state_file = _journal(common, output, journal, checksum) if final["audit_confirmed"] else None
    check(state_file and state_file["matches"], "portfolio_journal")
    if profile := ultra_reservations.profile(bundle,rows,output,state_file,check):
        performance["journal"]=profile
    check(tape["quotes_exact"] and tape["account_margin_mode"] == 2, "real_tick_stream")
    check(symbol == bundle["symbol"] and _atoms(deposit, cent) == bundle.get("ultra7", {}).get("deposit_cents", 100000) and tick > 0 and step > 0, "account_contract")
    expected = {str(row["magic"]): row["key"] for row in bundle["slots"]}
    if "preset_sha256" in bundle:
        check(rows["PRESET"] == [[bundle["preset_sha256"], str(bundle["preset_version"]), bundle["manifest_hash"],
                                  bundle["source_closure_sha256"], bundle["binary_sha256"]]], "preset_binding")
        check(rows["INPUTS"] == [[str(row["magic"]), row["preset_sha256"], row["inputs_sha256"]]
                                 for row in bundle["slots"]], "module_inputs")
    check([(magic, key, bound) for magic, key, bound, _ in rows["OWNER"]]
          == [(magic, key, "1") for magic, key in expected.items()], "owner_bindings")
    rules = {r[0]: r[1:] for r in rows["RULES"]}
    check(rules.keys() == expected.keys() and len(rows["RULES"]) == len(expected), "owner_rules")
    decisions, signals, raw_signals = reference.decisions, reference.signals, reference.raw_signals
    synchronized = reference.finish()
    check(synchronized["complete"] and performance["computed"]+performance["cached"]==synchronized["bars"],
          "decision_coverage")
    observed_orders = {int(o[0]): o for o in rows["ORDER"]}
    deals = list(_deals(rows["DEAL"], tick, step))
    if window := bundle.get("window"):
        check(rows["BOUNDARY"] == [[str(window["last_msc"]), str(window["ticks"]), "0", "0"]]
              and all(window["start_msc"] <= d["msc"] <= window["last_msc"] for d in deals), "window_settlement")
    deal_by_ticket = {d["ticket"]: d for d in deals}
    check(len(observed_orders) == len(rows["ORDER"]) and len(deal_by_ticket) == len(deals), "unique_tickets")
    observed_entries = Counter()
    plans = {(row[0], row[1], row[2]): row[3:] for row in rows["PLAN"]}
    responses = {row[4]: row for row in rows["RESPONSE"] if row[4] != "0"}
    deal_events = {row[0]: row[1:] for row in rows["DEAL_EVENT"]}
    reservations=_reservations(bundle, rows, plans, check)
    check(len(responses)==sum(r[4]!="0" for r in rows["RESPONSE"]) and
          len(deal_events)==len(rows["DEAL_EVENT"])==len(deals),"unique_responses")
    openings = defaultdict(Counter)
    refusals = defaultdict(Counter)
    for magic, msc, direction, state, attempts, retcode, order, deal, qty, entry_reason in rows["ENTRY"]:
        check(magic in expected and direction in ("0","1") and int(attempts) in (0, 1)
              and state in ("1","2","4"), "entry_scope")
        check(state=="4" or (int(attempts)==0 and entry_reason and
              entry_reason not in ("ultra:calculo","ultra:cotacao","ultra:posicao","ultra:exposicao",
                                   "ultra:aguarda_conciliacao")), "failed_entry")
        if state in ("4", "5"):
            fill = deal_by_ticket.get(int(deal))
            check(fill and fill["entry"] == "DEAL_ENTRY_IN" and fill["order"] == int(order)
                  and str(fill["owner"]) == magic and fill["type"] == ("DEAL_TYPE_BUY" if direction == "0" else "DEAL_TYPE_SELL")
                  and int(msc) == fill["msc"] and fill["steps"] == _atoms(qty, step), "observed_fill")
            plan = plans.get((magic, msc, direction))
            response = responses.get(deal)
            check(plan and response and response[0] == magic and response[3] == order and response[6] == retcode
                  and _atoms(plan[0], step) == _atoms(qty, step) and Decimal(plan[-1]) > 0, "plan_and_mt5_response")
            observed_entries[int(deal)] += 1
        else:
            refusals[magic][entry_reason or retcode] += 1
    closed_deals = defaultdict(list)
    active, sides, owners = {}, {}, {}
    replay_peak, partials = 0, Counter()
    for deal in sorted(deals, key=lambda d: (d["msc"], d["ticket"])):
        position, magic = deal["position"], str(deal["owner"])
        order = observed_orders.get(deal["order"])
        event = deal_events.get(str(deal["ticket"]))
        check(event == [str(deal["order"]), str(position)], "deal_notification")
        is_buy = deal["type"] == "DEAL_TYPE_BUY"
        check(deal["steps"] > 0 and position > 0 and magic in expected
              and deal["type"] in ("DEAL_TYPE_BUY", "DEAL_TYPE_SELL"), "owned_deal")
        check(order and order[1:3] == [magic, str(position)] and int(order[4]) == (0 if is_buy else 1)
              and order[5] == "4" and _atoms(order[6], step) >= deal["steps"] and _atoms(order[7], step) == 0,
              "order_deal_link")
        if deal["entry"] == "DEAL_ENTRY_IN":
            check(observed_entries[deal["ticket"]] == 1, "entry_request_link")
            check(deal["sl"] > 0 and (deal["sl"] < deal["price"] if is_buy else deal["sl"] > deal["price"])
                  and (deal["tp"] == 0 or (deal["tp"] > deal["price"] if is_buy else deal["tp"] < deal["price"]))
                  and order and _atoms(order[9], tick) == deal["sl"] and _atoms(order[10], tick) == deal["tp"],
                  "initial_stop_target")
            check(position not in owners and not any(owners[pos]==magic for pos in active), "position_owner")
            active[position] = active.get(position, 0) + deal["steps"]
            owners[position], sides[position] = magic, is_buy
            openings[magic]["deals"] += 1
            replay_peak = max(replay_peak, len(active))
        else:
            check(deal["entry"] == "DEAL_ENTRY_OUT" and position in active and owners.get(position) == magic
                  and sides.get(position) != is_buy and active.get(position, 0) >= deal["steps"], "close_position_link")
            if position in active:
                active[position] -= deal["steps"]
                if active[position] == 0:
                    del active[position]
                else:
                    partials[magic] += 1
            closed_deals[position].append(deal)
            openings[magic][deal["cause"]] += 1
    check({d["order"] for d in deals} == observed_orders.keys(), "all_orders_accounted")
    raw_sequences = [(d["msc"],d["ticket"]) for d in deals]
    check(raw_sequences==sorted(raw_sequences),"deal_order")
    protects, closes = defaultdict(Counter), defaultdict(Counter)
    protections = defaultdict(list)
    management = defaultdict(list)
    for record_type, row in management_order:
        magic, msc, position, kind, before, requested, after, ok, recorded, reason = row
        at, owner_position = int(msc), int(position)
        event = dict(tick_msc=at, position=owner_position, action=kind, acknowledged=ok == "1",
                     recorded=recorded == "1", reason=reason)
        check(event["acknowledged"] and event["recorded"], "failed_management")
        if record_type == "PROTECT":
            if event["acknowledged"]:
                side = sides.get(owner_position)
                check(event["recorded"] and owners.get(owner_position) == magic and side is not None
                      and _atoms(after, tick) > 0
                      and (Decimal(after) > Decimal(before) if side else Decimal(after) < Decimal(before)),
                      "confirmed_protection")
                protects[magic][kind] += 1
                protections[owner_position].append((at, _atoms(before, tick), _atoms(after, tick)))
            event.update(previous_sl=before, requested_sl=requested, observed_sl=after)
        else:
            if event["acknowledged"]:
                reduction = _atoms(before, step) - _atoms(after, step)
                out = closed_deals[owner_position]
                check(event["recorded"] and owners.get(owner_position) == magic and reduction > 0
                      and sum(d["steps"] for d in out if d["msc"] == at) == reduction, "confirmed_management_close")
                closes[magic][kind] += 1
            event.update(previous_volume=before, requested_volume=requested, observed_volume=after)
        management[magic].append(event)
    brackets = {}
    for deal in sorted(deals, key=lambda d: (d["msc"], d["ticket"])):
        position = deal["position"]
        if deal["entry"] == "DEAL_ENTRY_IN":
            brackets.setdefault(position, (deal["sl"], deal["tp"]))
        elif position in brackets and deal["cause"] in ("DEAL_REASON_SL", "DEAL_REASON_TP"):
            original_sl, target = brackets[position]
            effective = original_sl
            for applied, before, after in protections[position]:
                if applied > deal["msc"]:
                    break
                check(effective == before, "protection_chain")
                effective = after
            check(deal["sl"] == effective and deal["tp"] == target and
                  (effective > 0 if deal["cause"] == "DEAL_REASON_SL" else target > 0), "exit_bracket")
    check(replay_peak >= int(peak) and bool(rows["PEAK"]) == (int(peak) > 0), "simultaneous_positions")
    for _, count, magics in rows["PEAK"]:
        at_peak = magics.split(",")
        check(len(set(at_peak)) == int(count) and set(at_peak) <= expected.keys(), "concurrent_owners")
    check(final["settled"] and final["open_positions"] == final["pending_orders"] == 0 and not active, "settled_portfolio")
    cash_from_deals = _atoms(deposit, cent) + sum(sum(d[k] for k in ("commission", "fee", "swap", "profit")) for d in deals)
    check(cash_from_deals == final["cash"] == final["equity"], "cash_and_equity")
    report = compare_report({"specification": {"tick_size": str(tick), "volume_step": str(step)}},
                            {"cycles": [{"deals": deals}], "platform_account": {"symbol": symbol, "cash": _atoms(deposit, cent)},
                             "platform_final": final}, tester_html)
    check(report["status"] == "report_matches", "tester_report")
    report_orders = _report_orders(tester_html, observed_orders, symbol, tick, step)
    check(report_orders["status"] == "report_matches", "tester_report_orders")
    counts_by_owner = Counter(row[1] for row in observed_orders.values())
    owners_result = [dict(key=key, magic=int(magic), evaluated_bars=decisions[magic], signal_bars=signals[magic],
                          raw_signal_bars=raw_signals[magic], orders=counts_by_owner[magic],
                          rules=rules.get(magic), entries=openings[magic].pop("deals", 0),
                          exits=dict(openings[magic]), partials=partials[magic], refused=dict(refusals[magic]),
                          protections=dict(protects[magic]), managed_closes=dict(closes[magic]), management=management[magic])
                     for magic, key in expected.items()]
    conditions = {str(d["position"]):reference.filled[d["ticket"]] for d in deals
                  if d["entry"] == "DEAL_ENTRY_IN" and d["ticket"] in reference.filled}
    check(len(conditions) == len(reference.filled), "condition_ticket")
    status = ("portfolio_diverged" if issues else "portfolio_matches" if int(peak)>=2 else "portfolio_without_overlap")
    return dict(status=status,issues=issues,filled_conditions=conditions,performance=performance,exposure=margin,reservations=reservations,
                synchronization=synchronized,tick_comparison=tape,owners=owners_result,portfolio_state=state_file,
                totals=dict(orders=len(observed_orders),deals=len(deals),partials=sum(partials.values())),
                peak=dict(on_tick=int(peak),chronological=replay_peak,samples=rows["PEAK"]),
                final=final,report_comparison=report,report_orders=report_orders,deals=deals,
                economic_approval=False,activation_authorized=False,
                observations=dict(plans=len(plans),responses=len(rows["RESPONSE"]),deal_events=len(deal_events),
                                  preset=rows["PRESET"],package=rows["PACKAGE"],boundary=rows["BOUNDARY"]),
                units=dict(tick_size=str(tick),volume_step=str(step),cash_unit="0.01 "+bundle["account_currency"]))
