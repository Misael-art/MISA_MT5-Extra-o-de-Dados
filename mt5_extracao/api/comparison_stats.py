"""Recortes comparáveis de ciclos encerrados. A UI apenas formata os valores."""
from __future__ import annotations

import math
from collections import defaultdict
from datetime import date, datetime, timedelta

from mt5_extracao import profit_factor
from .studies import StudyError

LIMIT = 12
MOMENTS = {"signal": "Evento do sinal", "close": "Fechamento da barra", "next": "Próxima barra",
           "touch": "Toque da ordem", "unknown": "Sem registro"}


def require(ok, message="Dados de operação incompletos ou inconsistentes. Confira a origem."):
    if not ok:
        raise StudyError("comparacao_invalida", message)


def day(value):
    return date.fromisoformat(str(value)[:10])


def boundaries(start, end, interval):
    """Semana civil de segunda a domingo, sem deslocar o relógio da fonte."""
    require(interval in ("day", "week", "month"), "Agrupamento inválido.")
    require(start <= end, "A data inicial precisa anteceder ou coincidir com a final.")
    ranges = []
    cursor = start
    while cursor <= end:
        if interval == "month":
            from calendar import monthrange
            last = cursor.replace(day=monthrange(cursor.year, cursor.month)[1])
        else:
            last = cursor + timedelta(days=min((end-cursor).days, 6-cursor.weekday() if interval == "week" else 0))
        ranges.append((cursor, min(last, end)))
        require(len(ranges) <= 1000, "Mais de 1.000 intervalos. Agrupe por mês ou reduza o período.")
        if last >= end:
            break
        cursor = last + timedelta(days=1)
    return ranges


def event(when, direction, pnl, *, high=None, low=None, dd=None):
    """Limites e queda intraciclo são relativos ao saldo na abertura do ciclo."""
    stamp = datetime.fromisoformat(str(when))
    require(type(direction) is int and direction in (-1, 0, 1))
    values = [pnl] if high is low is dd is None else [pnl, high, low, dd]
    require(all(type(x) in (int, float) and math.isfinite(x) and abs(x) < 1e18 for x in values))
    if len(values) == 4:
        require(high >= max(0, pnl) and low <= min(0, pnl) and
                max(-low, high-pnl) <= dd + 1e-7 and dd <= high-low+1e-7)
    return stamp, direction, pnl, high, low, dd


def stats(events):
    if not events:
        return dict(count=0, net=None, rate=None, pf=None, dd=None, no_loss=False)
    values = [row[2] for row in events]
    pf = profit_factor.fields(values)
    require(pf["profit_factor_status"] != "invalid_pnl")
    peak = cash = worst = 0
    for _, _, net, high, low, dd in events:
        # O pico da operação pode ter vindo depois da mínima. A queda interna é observada.
        if dd is not None:
            worst = max(worst, dd, peak - (cash + low))
            peak = max(peak, cash + high)
        cash += net
        peak = max(peak, cash)
        worst = max(worst, peak-cash)
    return dict(count=len(values), net=math.fsum(values), rate=sum(x > 0 for x in values)*100/len(values),
                pf=pf["profit_factor"], no_loss=not pf["losses"] and pf["gross_profit"] > 0, dd=worst)


def series(item, trades, ranges, side):
    require(type(side) is int and side in (-1, 0, 1), "Selecione compras, vendas ou ambas.")
    require(len(trades) == item["count"], "Livro incompleto. Confira a quantidade de operações da execução.")
    if item.get("net") is not None:
        require(math.isclose(math.fsum(t[2] for t in trades), item["net"], abs_tol=.005, rel_tol=1e-8),
                "O líquido das operações diverge do resumo. Reabra o livro para conferir.")
    if side:
        require(all(t[1] for t in trades), "Há operações sem lado registrado. Selecione compras e vendas.")
    start, end = day(item["start"]), day(item["end"])
    require(all(start <= row[0].date() <= end for row in trades),
            "Há encerramentos fora do período declarado pela execução. Confira as datas da origem.")
    by_day = defaultdict(list)
    for t in sorted(trades, key=lambda row: row[0]):
        if not side or t[1] == side:
            by_day[t[0].date()].append(t)
    points, selected = [], []
    for first, last in ranges:
        if first > end or last < start:
            points.append(None)
            continue
        group = []
        for n in range((last-first).days+1):
            group.extend(by_day.get(first + timedelta(days=n), ()))
        selected.extend(group)
        points.append(dict(stats(group), partial=first < start or last > end))
    basis = "intraciclo" if selected and all(t[5] is not None for t in selected) else "fechamentos"
    return dict(id=item["id"], side=side, totals=stats(selected), points=points, basis=basis)
