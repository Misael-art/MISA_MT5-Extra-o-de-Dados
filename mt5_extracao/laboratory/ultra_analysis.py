"""Comparações de pesquisa a volumes fixos. Não autorizam operações."""
from collections import Counter, defaultdict
import heapq
from itertools import combinations
from math import sqrt

from ..experiments import store
from ..experiments.schema import digest
from ..timeframes import parse
from . import champion_portfolio as portfolio
from .portfolio_attribution import _project


def outcome(plan, trades):
    result = _project(plan, trades, True)
    rows = result["rows"]
    committed = risk_peak = 0
    open_risk = []
    for row in rows:
        while open_risk and open_risk[0][0] <= row["entry_msc"]:
            committed -= heapq.heappop(open_risk)[1]
        committed += row["risk_cents"]
        heapq.heappush(open_risk, (row["exit_msc"],row["risk_cents"]))
        risk_peak = max(risk_peak, committed)
    return dict(net_cents=sum(r["net"] for r in rows), n=len(rows),
                drawdown_cents=result["realized_drop_cents"], peak_risk_cents=risk_peak,
                peak_margin_cents=result["peak_margin"]), rows


def analyze(db, robots, ident, guard, progress):
    saved = portfolio.read(db, ident)
    size = saved.get("shared", {}).get("origins", len(saved["routes"]))
    required = 2*size + len(saved["routes"]) + 2
    if guard.limits.max_jobs and guard.limits.max_jobs < required:
        raise ValueError(f"Reserve orçamento para até {required} verificações.")
    trades, alternatives = [], {}
    plan = portfolio.reproduce(db, robots, ident, guard=guard, progress=progress,
                               alternatives=alternatives, collected=trades)
    sources = plan["routes"]
    if "shared" in plan:
        sources = portfolio.read(db, plan["shared"]["catalogue"], include_catalogue=True)["routes"]
    width = (parse(plan["timeframe"]).minutes or 0)*60000
    book = [dict(r, condition=r.get("condition",r["owner"])) for r in trades]
    full, accepted = outcome(plan, book)
    if full["net_cents"] != plan["study"]["full"]["net_cents"]:
        raise ValueError("O saldo de referência mudou.")
    active = Counter(r["condition"] for r in accepted)
    first = Counter(r["condition"] for r in book)
    ranking = []
    for i, source in enumerate(sources):
        guard.check()
        if i % 25 == 0:
            progress(f"Medindo condição {i+1} de {size}…")
        reduced, substitutions = full, 0
        if first[i]:
            other = []
            for row in book:
                if row["condition"] != i:
                    other.append(row)
                elif alternatives:
                    # Só a retirada prévia muda a prioridade. Uma recusa não chama outra entrada.
                    nxt = alternatives.get((row["owner"], row["entry_msc"]//width))
                    if nxt is not None:
                        other.append(nxt)
                        substitutions += 1
            other.sort(key=lambda r:(r["entry_msc"], r["owner"], r["seq"]))
            reduced, _ = outcome(plan, other)
        ranking.append(dict(index=i, run=source["origin"], strategy=source["strategy"],
                            precedences=first[i], accepted=active[i], substitutions=substitutions,
                            without=reduced, contribution_cents=full["net_cents"]-reduced["net_cents"]))
    return dict(plan=ident, full=full, conditions=ranking, evidence=digest([ident, ranking]),
                allocation=allocation(plan, accepted),
                economic_approval=False, activation_authorized=False, independent_test=False)


def allocation(plan, rows):
    """Distribuição das entradas aceitas. Dias sem realização em toda a carteira ficam fora."""
    series = [Counter() for _ in plan["routes"]]
    risk, times = Counter(), defaultdict(set)
    days = set()
    for row in rows:
        i, day = row["owner"], row["exit_msc"]//86400000
        days.add(day)
        series[i][day] += row["net"]
        risk[i] += row["risk_cents"]
        times[i].add((row["entry_msc"],row.get("side")))
    pairs = []
    for i,j in combinations(range(len(series)), 2):
        x,y = series[i],series[j]
        n = len(days)
        covariance = n*sum(v*y[t] for t,v in x.items()) - sum(x.values())*sum(y.values())
        variance = [n*sum(v*v for v in a.values())-sum(a.values())**2 for a in (x,y)]
        scale = sqrt(variance[0]*variance[1])
        pairs.append(dict(left=i, right=j, same_entries=len(times[i] & times[j]),
                          correlation=covariance/scale if scale and n >= 3 else None))
    return dict(days=len(days), pairs=pairs,
                risk_cents=[risk[i] for i in range(len(series))], total_cents=sum(risk.values()))


def _reduced(db, robots, original, keep, guard, progress):
    """Recompõe a partir dos pacotes. Prioridades podem mudar ao sair o líder do grupo."""
    from ..composition import ultra_groups
    source = original["request"]
    if "shared" in original:
        cat = portfolio.read(db, original["shared"]["catalogue"], include_catalogue=True)
        source = dict(cat["request"], subset=keep)
        reduced = portfolio.compose(db, robots, source, guard=guard, progress=progress)
        if ultra_groups.shared(reduced["routes"]):
            guard.check()
            request = dict(action="ultra_grouped", catalogue=portfolio.save(db, reduced))
        else:
            participants = [r for r in portfolio._roster(portfolio.options(db, source["run_id"])["items"])
                            if r["run"] in keep]
            request = dict(action="ultra_compose", run_id=source["run_id"], signature=source["signature"],
                           participants=participants)
    else:
        request = dict(source, participants=[r for r in source["participants"] if r["run"] in keep])
    trades = []
    request.update(cap_pct=float(original["cap_pct"]))
    new = portfolio.compose(db, robots, request, guard=guard, progress=progress, collected=trades)
    if new["basis"] != original["basis"]:
        raise ValueError("Mudança de janela ou contrato na carteira reduzida.")
    return new, outcome(new, trades)[0]


def optimize(db, robots, ident, guard, progress):
    """Busca local determinística. Aumenta o líquido sem elevar perda realizada ou pico de margem."""
    current, path = ident, []
    spent = 0
    while True:
        plan = portfolio.read(db, current)
        n = plan.get("shared", {}).get("origins", len(plan["routes"]))
        spent += 4*n + 2*len(plan["routes"]) + 3
        if guard.limits.max_jobs and spent > guard.limits.max_jobs:
            if not path:
                raise ValueError(f"Reserve até {spent} cálculos para a primeira redução.")
            reason = "Orçamento atingido. Retome pela última carteira."
            break
        report = analyze(db, robots, current, guard, progress)
        base = report["full"]
        owners = len(plan["routes"])
        pooled = {member[1] for r in plan["routes"] if "pool" in r for member in r["pool"]["members"]}
        candidates = [r for r in report["conditions"] if (owners > 2 or r["run"] in pooled)
                      and r["contribution_cents"] < 0 and r["without"]["n"]
                      and all(r["without"][k] <= base[k] for k in ("drawdown_cents","peak_margin_cents","peak_risk_cents"))]
        if not candidates:
            reason = "Sem outra retirada elegível com pelo menos dois responsáveis."
            break
        # Entre ganhos iguais, preferir menor exposição e remover a rota mais redundante.
        redundancy = Counter()
        for pair in report["allocation"]["pairs"]:
            if pair["correlation"] is not None and pair["correlation"] > 0:
                for owner in (pair["left"], pair["right"]):
                    redundancy[owner] += pair["correlation"] * pair["same_entries"]
        owners_by_run = {identifier:i for i,r in enumerate(plan["routes"])
                         for identifier in ([m[1] for m in r["pool"]["members"]] if "pool" in r else [r["origin"]])}
        drop = min(candidates, key=lambda r:(r["contribution_cents"], r["without"]["peak_risk_cents"],
                                            -redundancy[owners_by_run[r["run"]]], r["index"]))
        keep = [r["run"] for r in report["conditions"] if r is not drop]
        reduced, measured = _reduced(db, robots, plan, keep, guard, progress)
        if (measured["net_cents"] <= base["net_cents"] or
                any(measured[k] > base[k] for k in ("drawdown_cents","peak_margin_cents","peak_risk_cents"))):
            reason = "O ganho não se confirmou com as novas prioridades."
            break
        guard.check()
        parent = current
        current = portfolio.save(db, reduced)
        step = dict(run=drop["run"], before=base, after=measured, plan=current, parent=parent,
                    evidence=report["evidence"])
        with store.transaction(db) as conn:
            store.event(conn, "ultra_reduction:"+digest(step), plan["basis"]["protocol"], parent,
                        "ultra_reduction", step)
        path.append(step)
    return dict(original=ident, plan=current, steps=path, reason=reason, activation_authorized=False,
                economic_approval=False, independent_test=False)
