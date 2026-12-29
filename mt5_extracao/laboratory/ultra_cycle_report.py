"""Uma linha por variante. Somente para ciclos de Gradiente já conciliados no Tester."""
from collections import defaultdict
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
import numpy as np

from ..composition.ultra_gradients import FORWARD
from . import ultra_market
from .ultra_grid_audit import require


def _money(value):
    return int(value.quantize(Decimal(1), rounding=ROUND_HALF_UP))


def _mean(values):
    return round(sum(values)/len(values), 2) if values else None


def _add(group, name, cents):
    item = group.setdefault(name, dict(count=0, net=0, wins=0, losses=0))
    item["count"] += 1
    item["net"] += cents
    item["wins"] += int(cents > 0)
    item["losses"] += int(cents < 0)


def summarize(plan, rows, deals, folder, check):
    data = np.memmap(Path(folder)/"market"/"ticks.bin", mode="r", dtype=ultra_market.TICK)
    return aggregate(plan, rows, deals, data, check)


def aggregate(plan, rows, deals, data, check):
    terms = plan["basis"]["terms"]
    costs = plan["demo_costs"]
    step = Decimal(str(terms["volume_step"]))
    value = Decimal(str(terms["tick_value"]))*step*100
    slip = value*Decimal(str(costs["slippage_points"]))
    commission = Decimal(str(costs["commission_per_lot"]))*step*100
    charged = {d["position"] for d in deals if d["commission"] or d["fee"]}
    by_position = defaultdict(list)
    for d in sorted(deals, key=lambda d: (d["msc"],d["ticket"])):
        by_position[d["position"]].append(d)
    reasons = {(int(r[0]),int(r[1]),int(r[2])):r[3] for r in rows["CLOSE"] if r[7]=="1"}
    ends = {(int(m),int(c)):(int(k),why) for m,_,k,c,_,why in rows["GRIDEND"]}
    parts = defaultdict(list)
    for r in rows.get("GRIDPART",()):
        require(len(r)==9, "registro de parcial incompleto")
        parts[int(r[0]),int(r[3]),int(r[4])].append(tuple(int(r[i]) for i in (2,1,5,6,7)))
    groups = defaultdict(lambda:defaultdict(list))
    for row in rows["GRIDFILL"]:
        r = list(map(int,row))
        groups[r[0]][r[3]].append(r)
    result = []
    for route in plan["routes"]:
        if "gradient" not in route:
            continue
        owner = route["magic"]
        spec = route["gradient"]
        rules = route.get("gradient_preset", {}).get("operational")
        initial = "Inicial"
        if rules:
            from ..composition.gradient_options import LABELS
            initial += " · "+LABELS["entry"][rules["entry"]["mode"]]
        entries, exits, samples = {}, {}, []
        closed_cycles = []
        cash = peak = dd = native = stressed = max_lots = min_lots = 0
        high = low = peak_count = adds = prior = 0
        for cycle, fills in sorted(groups[owner].items(), key=lambda pair:pair[1][0][2]):
            check()
            first, last = fills[0][2], ends[owner,cycle][0]
            require(prior<=first<=last<=len(data), "ordem dos ciclos")
            prior = last
            side = fills[0][8]
            events = defaultdict(list)
            before = cash
            peak_count = max(peak_count,len(fills))
            adds += len(fills)-1
            for fill in fills:
                leg, pos = fill[4:6]
                trades = by_position[pos]
                require(trades and trades[0]["entry"]=="DEAL_ENTRY_IN", "entrada ausente")
                incoming = trades[0]
                basis = remaining = net = 0
                previous_tick = first
                confirmed = parts[owner,cycle,pos]
                for i,d in enumerate(trades):
                    amount = sum(d[key] for key in ("profit","commission","fee","swap"))
                    native += amount
                    if pos not in charged:
                        amount -= _money(commission*d["steps"])
                    stressed += amount-_money(slip*d["steps"])
                    net += amount
                    if not i:
                        basis, remaining = amount, d["steps"]
                        k, change = fill[2], remaining
                    else:
                        change = -d["steps"]
                        require(d["entry"]=="DEAL_ENTRY_OUT" and 0 < -change <= remaining,
                                "volume da saída")
                        if remaining==-change:
                            k = last
                        else:
                            require(confirmed, "parcial sem registro de execução")
                            k, msc, prior_units, reduction, residual = confirmed.pop(0)
                            require((msc,prior_units,reduction,residual)==
                                    (d["msc"],remaining,-change,remaining+change),
                                    "horário ou volume da parcial")
                        share = _money(Decimal(basis)*(-change)/remaining)
                        basis -= share
                        remaining += change
                        cause = {"DEAL_REASON_SL":"Stop loss","DEAL_REASON_TP":"Take profit"}.get(d["cause"])
                        reason = cause or reasons.get((owner,d["msc"],pos)) or ends[owner,cycle][1]
                        if rules and reason=="op_time":
                            reason="Prazo em minutos"
                        _add(exits, "Parcial" if remaining else reason, amount+share)
                    require(previous_tick<=k<=last and d["msc"]==int(data[k-1]["time_msc"]), "tick de execução")
                    previous_tick = k
                    events[k].append((change, incoming["price"], amount))
                require(not remaining, "posição em aberto")
                kind = (initial if not leg else "Reposição" if leg>spec["levels"] else
                        "Adição a favor" if spec["mode"] in FORWARD else "Adição contra")
                _add(entries, kind+(" · Compra" if side==1 else " · Venda"),net)
            # Amostra a posição antes e depois dos negócios de cada tick, com o lado de liquidação.
            qty = weighted = 0
            start = first
            quote = data["bid" if side>0 else "ask"]
            for k in sorted(events):
                if qty:
                    prices = np.rint(quote[start-1:k]/float(terms["tick_size"])).astype("int64")
                    floating = np.rint((prices*qty-weighted)*side*float(value)).astype("int64")
                    high, low = max(high,int(floating.max())), min(low,int(floating.min()))
                    equity = cash+floating
                    peaks = np.maximum(peak,np.maximum.accumulate(equity))
                    dd, peak = max(dd,int((peaks-equity).max())),int(peaks[-1])
                for change, price, amount in events[k]:
                    cash += amount
                    qty += change
                    weighted += change*price
                max_lots, min_lots = max(max_lots,side*qty), min(min_lots,side*qty)
                start = k
            require(not qty and not weighted, "liquidação do ciclo")
            dd, peak = max(dd,peak-cash),max(peak,cash)
            duration = int(data[last-1]["time_msc"])-int(data[first-1]["time_msc"])
            samples.append((cash-before,duration))
            closed_cycles.append([int(data[last-1]["time_msc"]), int(side), cash-before])
        winners = [n for n,_ in samples if n>0]
        losers = [n for n,_ in samples if n<0]
        for group in (entries,exits):
            require(sum(item["net"] for item in group.values())==cash,"atribuição por método")
        result.append(dict(strategy=route["strategy"],mode=spec["mode"],owner=owner,
            preset=route["gradient_preset"]["signature"],cycles=len(samples),adds=adds,peak=peak_count,
            wins=len(winners),losses=len(losers),flat=len(samples)-len(winners)-len(losers),
            gain=_mean(winners),loss=_mean(losers),avg_ms=_mean([t for _,t in samples]),
            win_ms=_mean([t for n,t in samples if n>0]),loss_ms=_mean([t for n,t in samples if n<0]),
            pf=sum(winners)/-sum(losers) if losers else None,
            win_rate=len(winners)*100/len(samples) if samples else None,
            gross_win=sum(winners),gross_loss=sum(losers),net=cash,native=native,stressed=stressed,
            max_buy=float(step*max_lots),max_sell=float(step*min_lots),mfe=high,mae=low,dd=dd,
            closed_cycles=closed_cycles, rules=route["gradient_preset"].get("operational"),
            entries=entries,exits=exits))
    require(not any(parts.values()), "registro de parcial sem negócio")
    totals = {key:sum(row[key] for row in result) for key in
              ("cycles","wins","losses","flat","net","adds","native","stressed")}
    totals["peak"] = max((row["peak"] for row in result),default=0)
    return dict(totals=totals,symbol=plan["symbol"],timeframe=plan["timeframe"],start=plan["start_msc"],
                currency=terms["currency"],deposit=plan["deposit_cents"],rows=result,
                estimated=True,economic_approval=False,activation_authorized=False)
