"""Registro prospectivo do Ultra. O relógio da janela é o do servidor MT5."""
from collections import Counter
from dataclasses import asdict
from decimal import Decimal, ROUND_CEILING
from datetime import date, datetime, timedelta, timezone
import json

from sqlalchemy import text

from ..analytics import datasets
from ..experiments import exposure, store
from ..experiments.schema import digest
from ..robots import tester_history, ultra_attempts
from ..strategies import session_statistics
from . import champion_portfolio as portfolio

DAY = 86400000


def window(start, end):
    a,b = date.fromisoformat(start), date.fromisoformat(end)
    if a.isoformat() != start or b.isoformat() != end or not 30 <= (b-a).days <= 730:
        raise ValueError("Use de 30 a 730 dias, com fim exclusivo.")
    return tuple((d-date(1970,1,1)).days*DAY for d in (a,b))


def design(plan):
    """Ignora IDs da amostra. Inclui ordem dos gatilhos, gestão e motor."""
    routes = []
    for route in plan["routes"]:
        item = {k:route[k] for k in ("strategy","priority","parameters","orientation","operations",
                                     "inputs","risk_pct","source","units")}
        for field in ("robot","source_fingerprint"):
            if field in route:
                item[field] = route[field]
        if "pool" in route:
            item["pool"] = {k:route["pool"][k] for k in ("rule","fields","constants","axes")}
        routes.append(item)
    basis = {k:plan["basis"][k] for k in ("settings","terms","currency","model","costs") if k in plan["basis"]}
    return digest([routes, basis, {k:plan[k] for k in ("symbol","timeframe","deposit_cents","cap_pct",
                    "deadlines_us","study_contract","margin_buffer_pct","hours","max_spread_points")}])


def _events(conn, kind, scope):
    rows = conn.execute(text("SELECT event_id,payload_json FROM _experiment_events "
                             "WHERE kind=:kind AND request_id=:scope ORDER BY event_seq"),
                        dict(kind=kind,scope=scope))
    for key, raw in rows:
        value = json.loads(raw)
        if key != kind+":"+digest(value):
            raise ValueError("Registro prospectivo alterado.")
        yield value


def register(db, plan, start, end, *, next_end=None):
    """As duas reservas são atômicas inclusive quando a segunda data já foi exposta."""
    if plan.get("purpose")=="diagnostic_only":
        raise ValueError("Um diagnóstico não pode abrir reserva de validação econômica.")
    scope = digest([plan["symbol"],plan["timeframe"]])
    with store.transaction(db) as conn:
        first = _reserve(conn,plan,scope,start,end)
        if next_end is None:
            return first
        second = _reserve(conn,plan,scope,end,next_end)
        return dict(design=first["design"],reservations=[first,second],
                    economic_approval=False,activation_authorized=False)


def _reserve(conn,plan,scope,start,end):
    a,b = window(start,end)
    if a < plan["end_msc"] or a < (datetime.now(timezone.utc).date()+timedelta(days=2)-date(1970,1,1)).days*DAY:
        raise ValueError("Registre uma janela futura, a partir de depois de amanhã, após o estudo.")
    previous = list(_events(conn,"ultra_reserve",scope))
    for item in previous:
        if item["plan"] == plan["plan_sha256"] and (a,b)==(item["start"],item["end"]):
            return item
        if a < item["end"] and item["start"] < b:
            raise ValueError("Janela já reservada para este ativo e tempo.")
    exposure.ensure_unseen(conn, plan["symbol"], {"holdout":dict(
        first=start, last=(date.fromisoformat(end)-timedelta(days=1)).isoformat())})
    family = len(previous)+1
    policy = session_statistics.Protocol(family=family, draws=min(100000,max(2000,40*family)))
    record = dict(plan=plan["plan_sha256"], design=design(plan), scope=scope, start=a, end=b,
                  policy=asdict(policy), economic_approval=False, activation_authorized=False)
    store.event(conn,"ultra_reserve:"+digest(record),plan["basis"]["protocol"],scope,"ultra_reserve",record)
    return record


def statistics(plan, days, positions, policy, check, *, deals=None):
    """Resultados realizados, incluindo todos os dias observados sem encerramento."""
    cash = peak = plan["deposit_cents"]
    pnl, sides = Counter(), Counter()
    draw = 0.
    wins = losses = 0
    for row in sorted(positions,key=lambda r:r["exit_msc"]):
        day = row["exit_msc"]//DAY
        if day not in days or row["entry_msc"]//DAY not in days or row["side"] not in (-1,1):
            raise ValueError("Posição sem cobertura no manifesto da janela.")
        net = row["net"]
        sides[row["side"]] += 1
        wins += max(net,0)
        losses -= min(net,0)
    cashflows = ([(r["exit_msc"], r["net"]) for r in positions] if deals is None else
                 [(d["msc"], sum(d[k] for k in ("profit","commission","fee","swap"))) for d in deals])
    if sum(net for at,net in cashflows) != wins-losses:
        raise ValueError("Os negócios não fecham o saldo das posições na reserva.")
    for stamp,net in sorted(cashflows,key=lambda r:r[0]):
        if stamp//DAY not in days:
            raise ValueError("Preenchimento sem cobertura na reserva.")
        pnl[stamp//DAY] += net
        cash += net
        peak = max(peak,cash)
        draw = max(draw,1-cash/peak)
    returns = []
    cash = plan["deposit_cents"]
    for day in sorted(days):
        # A ruína reprova e consome a janela, inclusive no cenário adverso.
        returns.append(pnl[day]/cash if cash > 0 else -1.)
        cash += pnl[day]
    block = session_statistics.bootstrap(returns,policy,check=check)
    checks = dict(sample=len(days)>=policy.min_sessions and len(positions)>=policy.min_trades,
                  activity=len({r["entry_msc"]//DAY for r in positions})>=policy.min_active_sessions,
                  directions=min(sides[1],sides[-1])>=policy.min_by_side,
                  profit=wins>losses and wins>=policy.min_pf*losses,
                  drawdown=draw<=policy.max_drawdown and block["dd_p95"] is not None and
                           block["dd_p95"]<=policy.max_drawdown,
                  confidence=block["ci"] is not None and block["ci"][0]>0,
                  significance=block["p_adjusted"] is not None and block["p_adjusted"]<=policy.alpha)
    return dict(checks=checks, passed=all(checks.values()), block=block, net_cents=wins-losses,
                realized_drawdown=draw, positions=len(positions), economic_approval=False, activation_authorized=False)


def evaluate_scenarios(plan, days, positions, policy, check, comparison):
    """Mantém as decisões e volumes. Debita o cenário adverso em cada negócio."""
    terms = plan["basis"]["terms"]
    cents = Decimal(100)*Decimal(str(terms["tick_value"]))*Decimal(str(terms["volume_step"]))
    if not cents.is_finite() or cents <= 0:
        raise ValueError("Contrato sem valor positivo por tick e passo de volume.")
    deals = comparison["deals"]
    result = statistics(plan, days, positions, policy, check, deals=deals)
    penalty, stressed = Counter(), []
    for i,d in enumerate(deals):
        if i%1024 == 0:
            check()
        fees = sum(max(-d[k],0) for k in ("commission","fee","swap"))
        extra = (Decimal(str(policy.adverse_cost_factor))-1)*fees + cents*policy.extra_slippage_ticks*d["steps"]
        cost = int(extra.to_integral_value(rounding=ROUND_CEILING))
        penalty[d["position"]] += cost
        stressed.append(dict(d,fee=d["fee"]-cost))
    adjusted = [dict(r, net=r["net"]-penalty[r["position"]]) for r in positions]
    adverse = statistics(plan, days, adjusted, policy, check, deals=stressed)
    equity = comparison["performance"]["equity"]
    result["checks"].update(floating=equity["drawdown"] <= policy.max_drawdown, adverse=adverse["passed"])
    result.update(adverse=adverse, equity=equity, passed=all(result["checks"].values()))
    return result


def assess(db, config, attempt, check):
    item = ultra_attempts.read(db,attempt)
    from . import ultra_replay
    replay = ultra_replay.verify(db, config, item["plan"], check)
    if attempt != replay["attempts"][0]:
        raise ValueError("Selecione a tentativa mais recente do par conferido.")
    receipt = ultra_attempts.evidence(db,config,item)
    plan = portfolio.read(db,item["plan"])
    scope = digest([plan["symbol"],plan["timeframe"]])
    with db.engine.connect() as conn:
        matches = [r for r in _events(conn,"ultra_reserve",scope) if
                   (r["start"],r["end"],r["design"]) == (plan["start_msc"],plan["end_msc"],design(plan))]
    if len(matches)!=1 or datetime.now(timezone.utc).timestamp()*1000 < plan["end_msc"]+DAY:
        raise ValueError("É preciso encerrar uma janela pré-registrada com as mesmas regras e custos.")
    reservation, gap = matches[0], receipt.get("attribution") or {}
    if (item["state"] != "verified" or receipt["status"] != "portfolio_matches" or
            receipt["preset"]["policy"] != plan or gap.get("differences") != {} or not gap.get("journal_verified")):
        raise ValueError("A janela exige um passe íntegro com posições equivalentes.")
    check()
    source = datasets.load(db,plan["basis"]["manifest"])
    if tester_history.digest_python(source) != plan["basis"]["history"]:
        raise ValueError("Histórico da janela alterado.")
    days = {tester_history.epoch(t)//86400 for t in source.bars.time}
    positions = [r["native"] for r in gap["positions"]]
    if not days or min(days)*DAY < reservation["start"] or max(days)*DAY >= reservation["end"]:
        raise ValueError("Manifesto fora da janela registrada.")
    result = evaluate_scenarios(plan, days, positions, session_statistics.Protocol(**reservation["policy"]),
                                check, receipt["comparison"])
    result["conditions"] = condition_totals(plan, gap["positions"])
    result.update(replay=replay, attempt=attempt, receipt=item["receipt"], reservation=digest(reservation), design=reservation["design"],
                  original=reservation["plan"], plan=item["plan"], start=reservation["start"], end=reservation["end"])
    check()
    with store.transaction(db) as conn:
        for old in _events(conn,"ultra_assessed",scope):
            if old["reservation"]==result["reservation"]:
                if old != result:
                    raise ValueError("A reserva já tem outro resultado. Preserve a primeira medição.")
                return old
        store.event(conn,"ultra_assessed:"+digest(result),plan["basis"]["protocol"],scope,"ultra_assessed",result)
    return result


def condition_totals(plan, positions):
    """Vínculo por dono e ordinal dentro do grupo, estável entre janelas."""
    keys, by_owner = {}, {}
    for i,route in enumerate(plan["routes"]):
        members = route.get("pool",{}).get("members")
        ids = [m[0] for m in members] if members else [None]
        by_owner[i] = {value:f"{i+1}.{j+1}" for j,value in enumerate(ids)}
        for key in by_owner[i].values():
            keys[key] = dict(n=0, net_cents=0)
    for pair in positions:
        native = pair["native"]
        owner = native["owner"]
        lookup = by_owner[owner]
        index = None if None in lookup else pair["study"]["condition"]
        if index not in lookup:
            raise ValueError("Condição sem vínculo com o participante.")
        row = keys[lookup[index]]
        row["n"] += 1
        row["net_cents"] += native["net"]
    return keys


def trajectory(windows, identifiers):
    """Cada classe é uma decisão de pesquisa. Sem envio ou mudança de preset ativo."""
    states = {key:dict(state="observando", consecutive=0) for key in identifiers}
    good, suspended = 0, False
    for result in windows:
        if result is None:
            good = 0
            suspended = True
        elif result["passed"]:
            good += 1
            if good >= 2:
                suspended = False
        else:
            good, suspended = 0, True
        for key, state in states.items():
            row = result and result["conditions"].get(key)
            if not result or not result["passed"] or not row or row["net_cents"] < 0:
                state.update(state="suspensa", consecutive=0)
            elif not row["n"] or not row["net_cents"]:
                state.update(state="suspensa" if state["state"]=="suspensa" else "sem amostra", consecutive=0)
            else:
                state["consecutive"] += 1
                if state["consecutive"] >= 2:
                    state["state"] = "requalificada para pesquisa"
    counts = Counter(s["state"] for s in states.values())
    status = ("suspensa" if suspended or counts["suspensa"] else
              "requalificada para pesquisa" if good >= 2 and counts["requalificada para pesquisa"]==len(states)
              else "observando")
    return dict(state=status, conditions=states, counts=dict(counts), windows=len(windows),
                economic_approval=False, activation_authorized=False)


def monitor(db, plan, attempts):
    scope, version = digest([plan["symbol"],plan["timeframe"]]), design(plan)
    with db.engine.connect() as conn:
        all_windows = list(_events(conn,"ultra_reserve",scope))
        reservations = sorted((r for r in all_windows if r["design"]==version),
                              key=lambda r:r["start"])
        reports = {r["reservation"]:r for r in _events(conn,"ultra_assessed",scope) if r["design"]==version}
    now = datetime.now(timezone.utc).timestamp()*1000
    closed = [reports.get(digest(r)) for r in reservations if r["end"]+DAY <= now]
    result = trajectory(closed, condition_totals(plan,[]))
    last = next((a for a in attempts if a["state"] != "ready" and a["state"] != "preparing"), None)
    if last and last["state"] != "verified":
        result["state"] = "suspensa"
        result["technical"] = last["state"]
    result["suggested"] = calendar(plan["end_msc"],all_windows,now)
    result["reservations"] = [dict(start=r["start"],end=r["end"],evaluated=digest(r) in reports,
                                   review_after=r["end"]+DAY,
                                   phase="avaliada" if digest(r) in reports else
                                   "agendada" if now<r["start"] else "em curso" if now<r["end"] else
                                   "aguardando fechamento" if now<r["end"]+DAY else "aguardando avaliação")
                              for r in reservations]
    return result


def calendar(end_msc, reservations, now):
    """Sugestão editável. A transação ainda verifica qualquer exposição antes de gravar."""
    start = max([int(now//DAY)+2, (end_msc+DAY-1)//DAY] + [item["end"]//DAY for item in reservations])
    return {key:(date(1970,1,1)+timedelta(days=start+offset)).isoformat()
            for key,offset in (("start",0),("end",90),("next_end",180))}
