"""Projeção de operações a partir dos fatos nativos da conta (MT5 Plus §18.1.4, §14, §18.1.7).

    ops = projection.operations(deals)        # uma operação por position_id, apontando para os deals
    data = projection.performance(ops)        # métricas do `trade_analytics.stats` + recorte declarado
    cal = projection.calendar(ops)            # resultado por dia do servidor, agrupado pela saída

As fórmulas de acerto, fator de lucro, payoff e expectativa são as de `trade_analytics.stats.metrics`
(`METRIC_VERSION`), sem recálculo aqui. O que esta camada acrescenta é declarado no resultado:

- operação = deals de compra/venda com o mesmo ``position_id``; fechada quando o volume de saída cobre o de
  entrada. Reversão em netting (entrada INOUT) fica marcada: a atribuição do resultado entre as duas pernas é
  parcial e declarada, não inventada;
- resultado líquido = Σ (lucro + swap + comissão + taxa) dos deals, com os sinais que o MT5 gravou;
- dia do calendário = data do relógio do servidor na saída (o MT5 grava ``time`` no horário do servidor);
  a sessão do instrumento (dossiê) ainda não é usada, e isso aparece no recorte;
- sequências ordenadas por saída e, no empate, pelo último ticket.
"""
from __future__ import annotations

import datetime as _dt
import math
from collections import OrderedDict

TRADE_TYPES = {0: "compra", 1: "venda"}
ENTRY_IN, ENTRY_OUT, ENTRY_INOUT, ENTRY_OUT_BY = 0, 1, 2, 3
CASH_TYPES = {2: "saldo", 3: "crédito", 4: "cobrança", 5: "correção", 6: "bônus", 7: "comissão",
              8: "comissão diária", 9: "comissão mensal", 12: "juros", 15: "dividendo", 16: "dividendo franqueado",
              17: "imposto"}
MANUAL_MAGIC = 0


def _f(value):
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _order_key(deal):
    return (int(deal.get("time_msc") or (deal.get("time") or 0) * 1000), int(deal.get("ticket") or 0))


def server_date(epoch_seconds) -> str:
    return _dt.datetime.fromtimestamp(int(epoch_seconds), _dt.timezone.utc).date().isoformat()


def operations(deals) -> list:
    trade = [d for d in deals if d.get("type") in TRADE_TYPES and d.get("position_id") not in (None, 0)]
    groups = OrderedDict()
    for deal in sorted(trade, key=_order_key):
        groups.setdefault(int(deal["position_id"]), []).append(deal)
    out = []
    for position_id, items in groups.items():
        entries = [d for d in items if d.get("entry") in (ENTRY_IN, ENTRY_INOUT)]
        exits = [d for d in items if d.get("entry") in (ENTRY_OUT, ENTRY_INOUT, ENTRY_OUT_BY)]
        first = entries[0] if entries else items[0]
        in_volume = sum(_f(d.get("volume")) or 0.0 for d in items if d.get("entry") == ENTRY_IN)
        out_volume = sum(_f(d.get("volume")) or 0.0 for d in items if d.get("entry") in (ENTRY_OUT, ENTRY_OUT_BY))
        reversal = any(d.get("entry") == ENTRY_INOUT for d in items)
        parts = [(_f(d.get("profit")), _f(d.get("swap")), _f(d.get("commission")), _f(d.get("fee"))) for d in items]
        valid = all(p is not None for p, *_ in parts)
        gross = sum(p or 0.0 for p, *_ in parts)
        swap = sum(s or 0.0 for _, s, _, _ in parts)
        commission = sum(c or 0.0 for _, _, c, _ in parts)
        fee = sum(f or 0.0 for *_, f in parts)
        closed = bool(exits) and (reversal or out_volume + 1e-9 >= in_volume)
        last = items[-1]
        out.append({
            "position_id": position_id, "symbol": first.get("symbol"), "side": TRADE_TYPES.get(first.get("type")),
            "magic": int(first.get("magic") or 0), "volume": in_volume,
            "entry_time": int(first.get("time") or 0), "entry_price": _f(first.get("price")),
            "exit_time": int(last.get("time") or 0) if closed else None,
            "exit_price": _f(last.get("price")) if closed else None,
            "exit_order": _order_key(last) if closed else None,
            "gross": gross, "swap": swap, "commission": commission, "fee": fee,
            "costs": commission + fee + swap, "net": gross + swap + commission + fee if valid else None,
            "status": "fechada" if closed else "aberta", "reversal": reversal, "pnl_valid": valid,
            "deals": [int(d["ticket"]) for d in items]})
    return out


def cash_flows(deals) -> list:
    return [{"ticket": d.get("ticket"), "time": d.get("time"), "kind": CASH_TYPES.get(d.get("type"), str(d.get("type"))),
             "amount": _f(d.get("profit")), "comment": d.get("comment")}
            for d in deals if d.get("type") in CASH_TYPES]


def _closed(ops):
    return sorted((o for o in ops if o["status"] == "fechada" and o["pnl_valid"]), key=lambda o: o["exit_order"])


def _streaks(pnl):
    best = {"wins": 0, "losses": 0}
    run_w = run_l = 0
    for value in pnl:
        run_w = run_w + 1 if value > 0 else 0
        run_l = run_l + 1 if value < 0 else 0
        best["wins"], best["losses"] = max(best["wins"], run_w), max(best["losses"], run_l)
    return best


def _metrics(closed) -> dict:
    from mt5_extracao.trade_analytics import stats
    pnl = [o["net"] for o in closed]
    if not pnl:
        base = {"n": 0}
    else:
        base = stats.metrics(pnl)
        base.pop("max_drawdown_pct", None)     # exige capital declarado (§14.2); não há capital aqui
    cumulative, peak, drawdown = 0.0, 0.0, 0.0
    for value in pnl:
        cumulative += value
        peak = max(peak, cumulative)
        drawdown = max(drawdown, peak - cumulative)
    base.update({"gross": sum(o["gross"] for o in closed), "costs": sum(o["costs"] for o in closed),
                 "commission": sum(o["commission"] for o in closed), "fee": sum(o["fee"] for o in closed),
                 "swap": sum(o["swap"] for o in closed), "drawdown_trade_money": drawdown,
                 "wins": sum(1 for v in pnl if v > 0), "losses": sum(1 for v in pnl if v < 0),
                 "zeros": sum(1 for v in pnl if v == 0), "streaks": _streaks(pnl),
                 "small_sample": len(pnl) < stats.MIN_TRADES, "min_trades": stats.MIN_TRADES,
                 "metric_version": stats.METRIC_VERSION})
    return base


SCOPE = ("Operações = deals com o mesmo position_id; resultado líquido = lucro + swap + comissão + taxa como o MT5 "
         "gravou; acerto (win_rate) = ganhadoras ÷ total, contrato atual (D16 pendente); fator de lucro com status; "
         "drawdown em moeda pela curva por operação fechada; sem capital declarado não há percentuais (§14.2).")


def performance(ops, start: int | None = None, end: int | None = None, magics=None, symbols=None) -> dict:
    selected = [o for o in ops if (start is None or (o["exit_time"] or o["entry_time"]) >= start)
                and (end is None or (o["exit_time"] or o["entry_time"]) <= end)
                and (not magics or o["magic"] in magics) and (not symbols or o["symbol"] in symbols)]
    closed = _closed(selected)
    by_magic = OrderedDict()
    for op in closed:
        by_magic.setdefault(op["magic"], []).append(op)
    ranking = []
    for magic, items in by_magic.items():
        row = _metrics(items)
        row.update({"magic": magic, "label": "Manual (magic 0)" if magic == MANUAL_MAGIC else f"Magic {magic}",
                    "origin": "manual" if magic == MANUAL_MAGIC else "automático",
                    "last_exit": items[-1]["exit_time"], "symbols": sorted({o["symbol"] for o in items})})
        ranking.append(row)
    ranking.sort(key=lambda r: r.get("net", 0.0), reverse=True)
    curve, cumulative = [], 0.0
    for op in closed:
        cumulative += op["net"]
        curve.append({"time": op["exit_time"], "value": round(cumulative, 10), "position_id": op["position_id"]})
    return {"scope": SCOPE, "summary": _metrics(closed), "ranking": ranking, "curve": curve,
            "open": [o for o in selected if o["status"] == "aberta"],
            "invalid": [o["position_id"] for o in selected if not o["pnl_valid"]],
            "reversals": sum(1 for o in selected if o["reversal"]),
            "operations": sorted(selected, key=lambda o: (o["exit_time"] or o["entry_time"]), reverse=True)}


def calendar(ops) -> dict:
    days = OrderedDict()
    for op in _closed(ops):
        day = server_date(op["exit_time"])
        cell = days.setdefault(day, {"date": day, "n": 0, "net": 0.0, "gross": 0.0, "costs": 0.0, "wins": 0,
                                     "losses": 0, "magics": set(), "symbols": set()})
        cell["n"] += 1
        cell["net"] += op["net"]
        cell["gross"] += op["gross"]
        cell["costs"] += op["costs"]
        cell["wins"] += op["net"] > 0
        cell["losses"] += op["net"] < 0
        cell["magics"].add(op["magic"])
        cell["symbols"].add(op["symbol"])
    months = OrderedDict()
    for cell in days.values():
        month = months.setdefault(cell["date"][:7], {"month": cell["date"][:7], "n": 0, "net": 0.0, "days": 0})
        month["n"] += cell["n"]
        month["net"] += cell["net"]
        month["days"] += 1
        cell["magics"], cell["symbols"] = sorted(cell["magics"]), sorted(cell["symbols"])
    return {"grouping": "saída", "clock": "servidor (horário gravado pelo MT5)",
            "session_note": "Dia = data do servidor na saída; a sessão do instrumento (dossiê) ainda não é usada.",
            "days": list(days.values()), "months": list(months.values())}
