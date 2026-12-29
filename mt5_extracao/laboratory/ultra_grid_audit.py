"""Conferência do Gradiente contra a fita, o contrato assinado e os negócios do Tester."""
from bisect import bisect_left
from collections import defaultdict
from decimal import Decimal
from math import floor
from pathlib import Path

import numpy as np

from ..composition import ultra_gradients as grid
from ..experiments.schema import digest
from ..presets import ultra_gradient
from . import ultra_market, ultra_session, ultra_ao_ac

KINDS=("GRIDPART","GRIDRISK","GRIDFILL","GRIDMOVE","GRIDORDER","GRIDEND","GRIDVETO","GRIDFAULT")


def require(ok, field):
    if not ok:
        raise ValueError("Gradiente inconsistente em "+field)


def stride(spec, tick, point, rates, times, bar):
    if spec["mode"] not in grid.ATR:
        return floor(spec["distance"]*point/tick+.5)
    end=bisect_left(times,bar)
    require(end>=1500,"aquecimento")
    previous=None
    for _,o,h,l,c,*_ in rates[end-1500:end]:
        high,low=float(h),float(l)
        tr=high-low
        if previous is None:
            atr=tr
        else:
            tr=max(tr,abs(high-previous),abs(low-previous))
            atr=tr*(1/14)+(1-1/14)*atr
        previous=float(c)
    return floor(atr*spec["distance"]/1000/tick+.5)


def budget(row, bp, cap):
    own,limit,total,balance,gross,equity,held,current,same=map(Decimal,row[4:])
    require(all(n.is_finite() and n>=0 for n in (own,limit,total,balance,gross,equity,held,current,same)) and
            0<current<=own<=limit and current+held<=total and same<=held and current+same<=own and
            own<=balance*bp/10000 and total<=balance*Decimal(str(cap))/100 and
            gross+total<=min(balance,equity)*Decimal(".8"),"risco ou margem")


def inspect(plan,rows,deals,folder,check):
    from .ultra_diagnostic import PERIODS
    period=PERIODS[plan.get("timeframe","M5")]
    session=ultra_session.verify(plan)
    owners={int(r["magic"]):r for r in plan["routes"] if "gradient" in r}
    require(owners and not rows["GRIDFAULT"] and plan["purpose"]=="diagnostic_only","contrato")
    for route in owners.values():
        ultra_gradient.check(route)
    terms=plan["basis"]["terms"]
    tick=float(terms["tick_size"])
    step=Decimal(str(terms["volume_step"]))
    data=np.memmap(Path(folder)/"market"/"ticks.bin",mode="r",dtype=ultra_market.TICK)
    rates=rows["RATE"]
    times=[int(r[0]) for r in rates]
    opened,closed={},{}
    remaining={}
    reductions={}
    orders={}
    maximum=0
    names={int(r["magic"]):r["strategy"] for r in plan["routes"]}
    active,peaks=defaultdict(int),defaultdict(int)
    for d in sorted(deals,key=lambda item:(item["msc"],item["ticket"])):
        pos=d["position"]
        require(d["owner"] in names,"responsável")
        name=names[d["owner"]]
        if d["entry"]=="DEAL_ENTRY_IN":
            require(pos not in opened and d["steps"]>0,"posição duplicada")
            opened[pos]=d
            remaining[pos]=d["steps"]
            active[name]+=1
            peaks[name]=max(peaks[name],active[name])
            maximum=max(maximum,len(remaining))
        else:
            require(d["entry"]=="DEAL_ENTRY_OUT" and pos in remaining and
                    d["owner"]==opened[pos]["owner"] and 0<d["steps"]<=remaining[pos],"saída")
            remaining[pos]-=d["steps"]
            if remaining[pos]>0 and d["owner"] in owners:
                require(pos not in reductions,"parcial repetida")
                reductions[pos]=(d["owner"],d["msc"],d["steps"],remaining[pos],d["price"])
            if remaining[pos]==0:
                closed[pos]=d["msc"]
                del remaining[pos]
                active[name]-=1
    require(not remaining,"saldo aberto")
    for r in rows["GRIDORDER"]:
        deal=int(r[7])
        require(deal>0 and deal not in orders and r[3:5]==["4","1"],"envio")
        orders[deal]=r
    bills={}
    for r in rows["GRIDRISK"]:
        key=tuple(map(int,r[:4]))
        require(key[0] in owners and key not in bills,"orçamento duplicado")
        budget(r,owners[key[0]]["gradient_preset"]["risk_bp"],plan["cap_pct"])
        bills[key]=r
    end={}
    reasons={}
    for m,msc,k,cycle,n,reason in rows["GRIDEND"]:
        key=int(m),int(cycle)
        require(key not in end and reason and 1<=int(k)<=len(data) and
                int(data[int(k)-1]["time_msc"])==int(msc),"encerramento")
        reasons[key]=reason
        end[key]=(int(msc),int(k),int(n))
    shifts=defaultdict(list)
    for m,msc,k,cycle,sl,why in rows["GRIDMOVE"]:
        key=int(m),int(cycle)
        require(key in end and 1<=int(k)<=end[key][1] and int(data[int(k)-1]["time_msc"])==int(msc),"proteção")
        shifts[key].append((int(k),int(sl),why))
    groups=defaultdict(list)
    seen=set()
    for row in rows["GRIDFILL"]:
        fields=list(map(int,row))
        magic,msc,k,cycle,i,pos,order,deal,side,level,fill,units,avg,stop,target,gap,anchor=fields
        require(magic in owners and pos in opened and pos not in seen and side in (-1,1),"posse")
        d=opened[pos]
        require((magic,msc,order,deal,fill,units,stop)==tuple(d[key] for key in
                ("owner","msc","order","ticket","price","steps","sl")) and
                d["type"]==("DEAL_TYPE_BUY" if side>0 else "DEAL_TYPE_SELL"),"negócio")
        require((magic,msc,k,i) in bills,"risco ausente")
        bills.pop((magic,msc,k,i))
        if i:
            sent=orders.pop(deal,None)
            require(sent and (int(sent[0]),int(sent[1]),int(sent[2]),int(sent[6]))==(magic,msc,int(side<0),order)
                    and Decimal(sent[8])==units*step,"volume")
        seen.add(pos)
        groups[magic,cycle].append(fields)
    require(not orders and not bills and set(groups)==set(end) and
            seen=={pos for pos,d in opened.items() if d["owner"] in owners},"cobertura")
    stats={str(m):dict(strategy=r["strategy"],mode=r["gradient"]["mode"],cycles=0,adds=0,
                       replacements=0,peak=0,moves=0,vetoes=0) for m,r in owners.items()}
    vetoes={}
    for m,msc,k,cycle,i,reason in rows["GRIDVETO"]:
        key=int(m),int(cycle)
        require(key in groups and key not in vetoes and reason and 1<=int(k)<=len(data) and
                int(msc)==int(data[int(k)-1]["time_msc"]),"veto")
        vetoes[key]=(int(k),int(i))
        stats[m]["vetoes"]+=1
    parts=defaultdict(list)
    for row in rows["GRIDPART"]:
        m,msc,k,cycle,pos,before,taken,left,mark=map(int,row)
        key=m,cycle
        require(key in groups and before==taken+left and
                reductions.pop(pos,None)==(m,msc,taken,left,mark) and 1<=k<=end[key][1] and
                msc==int(data[k-1]["time_msc"]),"comprovante parcial")
        parts[key].append((k,pos,before,taken,left,mark))
    require(not reductions,"redução não declarada")
    for key,fills in groups.items():
        check()
        m,cycle=key
        spec=owners[m]["gradient"]
        report=stats[str(m)]
        report["cycles"]+=1
        report["peak"]=max(report["peak"],len(fills))
        report["adds"]+=len(fills)-1
        report["moves"]+=len(shifts[key])
        root=fills[0]
        a=root[2]
        last,b,n=end[key]
        require(1<=a<=b<=len(data) and root[4]==0 and root[5]==cycle and len(fills)==n and
                all(closed[r[5]]==last for r in fills),"ciclo")
        if session:
            require(session.decide(root[1]//1000,0)["allowed"],"horário da entrada inicial")
        if owners[m]["strategy"]==ultra_ao_ac.KEY:
            audit_deadline(root[1],last,b,data,reasons[key])
            require(not shifts[key] and not parts[key] and root[14]==0,"perfil AO/AC")
            mark=round(float(data[b-1]["bid" if root[8]>0 else "ask"])/tick)
            touched=(mark-root[13])*root[8]<=0
            require(touched==(reasons[key] in ("saida de nivel","stop coletivo")),"stop AO/AC")
        size=stride(spec,tick,float(terms["point"]),rates,times,root[1]//(period*1000)*period)
        if spec["mode"]==grid.CONTROL:
            require(size==root[15]==0 and n==1 and root[14]==0,"entrada única")
        else:
            require(size==root[15]>0,"ATR ou passo")
        minimum=max(float(terms.get(field,0)) for field in ("stops_level","freeze_level"))*float(terms["point"])+tick
        replay(spec,fills,shifts[key],vetoes.get(key),b,data,tick,report,check,minimum,parts[key],
               max(1,int(Decimal(str(terms.get("volume_min",step)))/step)))
    return dict(participants=stats,peak_by_strategy=dict(peaks),cycles=len(groups),fills=len(seen),peak=maximum,
                coverage=digest({name:rows[name] for name in KINDS}),activation_authorized=False,
                economic_approval=False)


def audit_deadline(opened, closed, index, data, reason):
    deadline = opened + ultra_ao_ac.DURATION_MS
    require(index == 1 or int(data[index-2]["time_msc"]) < deadline, "prazo excedido")
    if reason == "prazo 15 min":
        require(closed >= deadline, "prazo antecipado")
    else:
        require(reason in ("saida de nivel", "stop coletivo") or
                (reason == "fim da fita" and index == len(data)), "saída fora do perfil AO/AC")


def protection_ready(mark, price, side, minimum):
    """A mesma fronteira de ponto flutuante que ModifySL usa antes do envio."""
    return price<=mark-minimum if side>0 else price>=mark+minimum


def replay(spec, fills, moves, veto, end, data, tick, report, check, minimum=None, parts=(), min_steps=1):
    """Reproduz toques até a saída. Usa a ordem dos ticks mesmo em milissegundos iguais."""
    root=fills[0]
    first,side,origin,stop,gap=root[2],root[8],root[10],root[13],root[15]
    anchor=origin
    def ready(level):
        return protection_ready(raw,float(Decimal(str(tick))*level),side,tick if minimum is None else minimum)
    control = grid.validate_cycle(spec)["mode"]==grid.CONTROL
    require(first<=end and (gap==0 if control else gap>0) and (origin-stop)*side>0,"âncora")
    offset=(floor(abs(origin-stop)*spec["target_milli_r"]/1000+.5) if spec["target_milli_r"]
            else abs(root[14]-origin) if root[14] else 0)
    schedule=[(0,0,-1,1)] if control else grid.legs(spec)
    unit,rest=divmod(root[11],schedule[0][3])
    require(unit>0 and not rest,"vetor de lotes")
    quantity=weighted=0
    opened={}
    changes=defaultdict(list)
    for k,new,why in moves:
        require(first<=k<=end,"horário da proteção")
        changes[k].append((new,why))
    retired=False
    reduced=False
    partial=spec.get("partial")
    target=0
    for k in range(first,end+1):
        if k%4096==0:
            check()
        quote=data[k-1]
        raw=float(quote["bid" if side>0 else "ask"])
        mark=round(raw/tick)
        price=round(float(quote["ask" if side>0 else "bid"])/tick)
        if k<end:
            require((mark-stop)*side>0,"stop já tocado")
            require(not target or (target-mark)*side>0,"alvo já tocado")
        if (partial and not retired and len(opened)>=2 and (k<end or parts and parts[0][0]==k)
                and (target-mark)*side>0 and (mark-stop)*side>0
                and (mark-avg)*side*1000>=abs(origin-root[13])*partial["trigger_milli_r"]):
            expected=[]
            for row in fills[:len(opened)]:
                units=row[11]
                taken=units*partial["fraction_bp"]//10000
                expected.append((k,row[5],units,taken,units-taken,mark))
            if all(min(e[3],e[4])>=min_steps for e in expected):
                require(sorted(parts)==sorted(expected),"redução proporcional")
                reduced=retired=True
                report["partial_cycles"]=report.get("partial_cycles",0)+1
                report["partial_tickets"]=report.get("partial_tickets",0)+len(parts)
        for new,why in changes[k]:
            if why in ("trailing","move_guard"):
                require((new-stop)*side>0 and (mark-new)*side>0,"stop do sinal")
                stop=new
        if not retired and (k<end or k==first):
            for i,rank,parent,weight in schedule:
                if i in opened or (i and (k==first or parent not in opened)):
                    continue
                level=anchor+rank*gap*side
                if i:
                    direction=1 if spec["mode"] in grid.FORWARD and i<=spec["levels"] else -1
                    if (price-level)*side*direction<0:
                        continue
                    if veto==(k,i):
                        retired=True
                        break
                require(len(opened)<len(fills),"toque sem execução")
                row=fills[len(opened)]
                quantity+=weight*unit
                weighted+=weight*unit*price
                avg=(weighted+(quantity-1 if side==1 else 0))//quantity
                target=((avg if spec["mode"]=="gradiente_vetor" else origin)+side*offset) if offset else 0
                require(row[1]==int(quote["time_msc"]) and row[2]==k and row[4]==i and
                        row[8:]==[side,level,price,weight*unit,avg,stop,target,gap,anchor],
                        "nível, preço médio ou alvo")
                opened[i]=price
                if i>spec["levels"]:
                    report["replacements"]+=1
        expected=[]
        if first<k<end and not retired:
            if spec["mode"]=="gradiente_reancorado" and len(opened)==1:
                shift=(mark-anchor)*side//gap
                new=stop+side*gap*shift
                if shift>0 and ready(new):
                    expected.append((new,"grid_anchor"))
            elif spec["mode"]=="gradiente_direcional":
                refs=[p for p in list(opened.values())[:-1] if (mark-p)*side>0 and (p-stop)*side>0]
                if refs and ready(refs[-1]):
                    expected.append((refs[-1],"grid_pyramid"))
        actual=[(p,w) for p,w in changes[k] if w not in ("trailing","move_guard")]
        require(actual==expected,"movimentos esperados")
        for new,why in actual:
            require((new-stop)*side>0 and (mark-new)*side>0,"proteção do conjunto")
            if why=="grid_anchor":
                shift=side*gap*((mark-anchor)*side//gap)
                require(spec["mode"]=="gradiente_reancorado" and len(opened)==1 and new==stop+shift,"reancoragem")
                anchor+=shift
            else:
                refs=[p for p in list(opened.values())[:-1] if (mark-p)*side>0 and (p-stop)*side>0]
                require(why=="grid_pyramid" and spec["mode"]=="gradiente_direcional" and
                        refs and new==refs[-1],"pirâmide")
            stop=new
    require(len(opened)==len(fills) and reduced==bool(parts) and retired==(veto is not None or reduced),"cobertura de níveis")
