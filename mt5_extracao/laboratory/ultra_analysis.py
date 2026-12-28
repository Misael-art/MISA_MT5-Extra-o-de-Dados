"""Comparações de pesquisa a volumes fixos. Não autorizam operações."""
from collections import Counter

from ..experiments.schema import digest
from ..timeframes import parse
from . import champion_portfolio as portfolio
from .portfolio_attribution import _project


def outcome(plan, trades):
    result = _project(plan, trades, True)
    rows = result["rows"]
    peak = cash = plan["deposit_cents"]
    draw = 0
    # A fila do projetor liquida empates pela ordem das admissões.
    for row in sorted(rows, key=lambda r:r["exit_msc"]):
        cash += row["net"]
        peak = max(peak, cash)
        draw = max(draw, peak - cash)
    return dict(net_cents=cash-plan["deposit_cents"], n=len(rows), drawdown_cents=draw,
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
                economic_approval=False, activation_authorized=False, independent_test=False)
