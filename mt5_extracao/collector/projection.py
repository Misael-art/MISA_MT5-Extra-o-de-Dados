"""Projeção de operações a partir dos fatos nativos da conta (MT5 Plus §18.1.4, §14, §18.1.7).

    ops = projection.operations(deals)        # uma operação por position_id, apontando para os deals
    data = projection.performance(ops)        # métricas do `trade_analytics.stats` + recorte declarado
    cal = projection.calendar(ops)            # resultado por dia do relógio do MT5, agrupado pela saída

As fórmulas de acerto, fator de lucro, payoff e expectativa são as de `trade_analytics.stats.metrics`
(`METRIC_VERSION`), sem recálculo aqui. O que esta camada acrescenta é declarado no resultado:

- operação = deals de compra/venda com o mesmo ``position_id``, percorridos em ordem com o saldo de volume
  assinado. Estados: ``fechada`` (entrada vista na janela e saldo zerado), ``aberta`` (saldo restante, inclusive
  depois de saídas parciais) e ``incompleta`` (falta cobertura ou atribuição: motivo em ``reasons``);
- **só ``fechada`` entra em totais, ranking, curva, sequências e Calendário.** Incompletas e abertas aparecem
  contadas, com motivo, e o resultado realizado de saídas parciais de posições abertas fica fora;
- reversão em netting (deal INOUT) completa = uma operação com duas pernas e resultado somado (o total é exato;
  a divisão entre as pernas não é feita). Reversão com o saldo novo ainda aberto é incompleta: o INOUT mistura
  o resultado da perna fechada com o custo da perna nova;
- resultado líquido = Σ (lucro + swap + comissão + taxa) dos deals, com os sinais que o MT5 gravou. Campo ausente
  nunca vale zero: torna a operação incompleta;
- deals de uma posição com magics (origens) distintos não são atribuídos a nenhum deles: incompleta;
- deal com correção financeira recebida e ainda sem decisão (``pending_revisions`` de
  ``account_facts.load_deals``) torna a operação incompleta (``fato_em_revisao``): o total afetado não é
  certificado enquanto houver dúvida. Deal com revisão aplicada entra com o valor vigente e é listado em
  ``revised_deals``;
- dia do calendário = data do ``time`` do deal de saída como o MT5 entrega. Pela convenção do projeto
  (`robots.layout.server_offset_hours`) esse relógio é o do servidor da corretora escrito como se fosse UTC;
  isso não foi conferido num terminal real nesta entrega e a sessão do instrumento (dossiê) não é usada;
- sequências ordenadas por saída e, no empate, pelo último ticket.
"""
from __future__ import annotations

import datetime as _dt
import math
from collections import Counter, OrderedDict

TRADE_TYPES = {0: "compra", 1: "venda"}
ENTRY_IN, ENTRY_OUT, ENTRY_INOUT, ENTRY_OUT_BY = 0, 1, 2, 3
CASH_TYPES = {2: "saldo", 3: "crédito", 4: "cobrança", 5: "correção", 6: "bônus", 7: "comissão",
              8: "comissão diária", 9: "comissão mensal", 12: "juros", 15: "dividendo", 16: "dividendo franqueado",
              17: "imposto"}
MANUAL_MAGIC = 0
EPSILON = 1e-9
CLOSED, OPEN, INCOMPLETE = "fechada", "aberta", "incompleta"
REASONS = {
    "entrada_fora_da_janela": "saída sem entrada coberta pelos deals lidos (posição anterior à janela)",
    "saida_maior_que_entrada": "volume de saída maior que o de entrada coberto",
    "sentido_inconsistente": "deal no sentido que não reduz nem aumenta o saldo esperado",
    "volume_invalido": "volume ausente, zero ou não numérico",
    "reversao_com_saldo_aberto": "reversão (INOUT) com o saldo novo ainda aberto: resultado da perna fechada não "
                                 "separável do custo da perna nova",
    "lucro_ausente": "lucro ausente em deal",
    "custo_ausente": "custo ausente em deal",
    "origens_distintas": "deals da mesma posição com magics distintos: sem atribuição a uma origem",
    "simbolos_distintos": "deals da mesma posição com símbolos distintos",
    "fato_em_revisao": "correção de deal recebida do terminal aguardando decisão: total não certificado",
}


def _f(value):
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _order_key(deal):
    return (int(deal.get("time_msc") or (deal.get("time") or 0) * 1000), int(deal.get("ticket") or 0))


def server_date(epoch_seconds) -> str:
    """Data do relógio que o MT5 grava no deal (servidor escrito como UTC; ver docstring do módulo)."""
    return _dt.datetime.fromtimestamp(int(epoch_seconds), _dt.timezone.utc).date().isoformat()


def _walk(items):
    """Percorre os deals da posição com o saldo assinado (compra +, venda −). Devolve o estado do percurso."""
    reasons, net, in_volume, out_volume, legs, reversal = [], 0.0, 0.0, 0.0, 1, False

    def add(code, detail=""):
        if not any(r["code"] == code and r["detail"] == detail for r in reasons):
            reasons.append({"code": code, "message": REASONS[code] + (f" ({detail})" if detail else ""),
                            "detail": detail})

    for index, deal in enumerate(items):
        sign = 1.0 if deal.get("type") == 0 else -1.0
        volume, entry = _f(deal.get("volume")), deal.get("entry")
        if volume is None or volume <= 0:
            add("volume_invalido", f"deal {deal.get('ticket')}")
            continue
        if entry == ENTRY_IN:
            if abs(net) > EPSILON and (net > 0) != (sign > 0):
                add("sentido_inconsistente", f"deal {deal.get('ticket')}")
            net += sign * volume
            in_volume += volume
        elif entry in (ENTRY_OUT, ENTRY_OUT_BY, ENTRY_INOUT):
            if abs(net) <= EPSILON:
                add("entrada_fora_da_janela")
                continue
            if (net > 0) == (sign > 0):
                add("sentido_inconsistente", f"deal {deal.get('ticket')}")
                continue
            if entry == ENTRY_INOUT:
                if volume <= abs(net) + EPSILON:
                    add("sentido_inconsistente", f"reversão {deal.get('ticket')} sem saldo novo")
                out_volume += min(volume, abs(net))
                in_volume += max(0.0, volume - abs(net))
                reversal, legs = True, legs + 1
                net += sign * volume
            else:
                if volume > abs(net) + EPSILON:
                    add("saida_maior_que_entrada")
                    net = 0.0
                    out_volume += volume
                    continue
                net += sign * volume
                out_volume += volume
        else:
            add("sentido_inconsistente", f"entrada desconhecida {entry!r}")
        if index == 0 and entry != ENTRY_IN and not any(r["code"] == "entrada_fora_da_janela" for r in reasons):
            add("entrada_fora_da_janela")
    return reasons, add, (0.0 if abs(net) <= EPSILON else net), in_volume, out_volume, legs, reversal


def operations(deals) -> list:
    pending_by_position = {}
    trade = []
    for deal in deals:
        is_trade = deal.get("type") in TRADE_TYPES and deal.get("position_id") not in (None, 0)
        if is_trade:
            trade.append(deal)
        if deal.get("pending_revisions"):
            positions = set(deal.get("pending_positions", ()))
            if is_trade:
                positions.add(deal["position_id"])
            for position in positions:
                pending_by_position.setdefault(int(position), set()).add(str(deal["ticket"]))
    groups = OrderedDict()
    for deal in sorted(trade, key=_order_key):
        groups.setdefault(int(deal["position_id"]), []).append(deal)
    out = []
    for position_id, items in groups.items():
        reasons, add, open_net, in_volume, out_volume, legs, reversal = _walk(items)
        missing_costs = sorted({name for d in items for name in ("commission", "swap", "fee") if _f(d.get(name)) is None})
        if any(_f(d.get("profit")) is None for d in items):
            add("lucro_ausente")
        if missing_costs:
            add("custo_ausente", ", ".join(missing_costs))
        magics = sorted({int(d.get("magic") or 0) for d in items})
        symbols = sorted({d.get("symbol") or "" for d in items})
        if len(magics) > 1:
            add("origens_distintas")
        if len(symbols) > 1:
            add("simbolos_distintos")
        if open_net and reversal and not reasons:
            add("reversao_com_saldo_aberto")
        pending = sorted(pending_by_position.get(position_id, ()))
        if pending:
            add("fato_em_revisao", "deal " + ", ".join(pending))
        status = INCOMPLETE if reasons else (OPEN if open_net else CLOSED)
        valid = not any(r["code"] in ("lucro_ausente", "custo_ausente") for r in reasons)
        amounts = {name: sum(_f(d.get(name)) or 0.0 for d in items) if valid else None
                   for name in ("profit", "swap", "commission", "fee")}
        first, last = items[0], items[-1]
        closed = status == CLOSED
        costs = None if not valid else amounts["commission"] + amounts["fee"] + amounts["swap"]
        out.append({
            "position_id": position_id, "symbol": first.get("symbol"), "side": TRADE_TYPES.get(first.get("type")),
            "magic": int(first.get("magic") or 0), "magics": magics, "volume": in_volume, "out_volume": out_volume,
            "open_volume": abs(open_net), "partial": status == OPEN and out_volume > EPSILON,
            "entry_time": int(first.get("time") or 0), "entry_price": _f(first.get("price")),
            "exit_time": int(last.get("time") or 0) if closed else None,
            "exit_price": _f(last.get("price")) if closed else None,
            "exit_order": _order_key(last) if closed else None,
            "gross": amounts["profit"], "swap": amounts["swap"], "commission": amounts["commission"],
            "fee": amounts["fee"], "costs": costs,
            # ``net`` só existe para a operação fechada; ``realized`` é a soma do que os deals lidos já realizaram
            "net": (amounts["profit"] + costs) if valid and closed else None,
            "realized": (amounts["profit"] + costs) if valid else None,
            "status": status, "reasons": reasons, "reversal": reversal, "legs": legs, "pnl_valid": valid,
            "duration_s": (int(last.get("time") or 0) - int(first.get("time") or 0)) if closed else None,
            "deals": [int(d["ticket"]) for d in items],
            "revised_deals": [int(d["ticket"]) for d in items if d.get("revision")]})
    return out


def cash_flows(deals) -> list:
    return [{"ticket": d.get("ticket"), "time": d.get("time"), "kind": CASH_TYPES.get(d.get("type"), str(d.get("type"))),
             "amount": None if d.get("pending_revisions") else _f(d.get("profit")), "comment": d.get("comment")}
            for d in deals if d.get("type") in CASH_TYPES]


def _closed(ops):
    return sorted((o for o in ops if o["status"] == CLOSED and o["net"] is not None), key=lambda o: o["exit_order"])


def _excluded(ops) -> dict:
    counts = Counter(o["status"] for o in ops if o["status"] != CLOSED)
    return {OPEN: counts.get(OPEN, 0), INCOMPLETE: counts.get(INCOMPLETE, 0)}


def _streaks(pnl):
    best = {"wins": 0, "losses": 0}
    run_w = run_l = 0
    for value in pnl:
        run_w = run_w + 1 if value > 0 else 0
        run_l = run_l + 1 if value < 0 else 0
        best["wins"], best["losses"] = max(best["wins"], run_w), max(best["losses"], run_l)
    return best


def _metrics(closed) -> dict:
    from mt5_extracao.trade_analytics import METRIC_VERSION, MIN_TRADES
    pnl = [o["net"] for o in closed]
    if not pnl:
        base = {"n": 0, "win_rate_decided": None, "metric_version": METRIC_VERSION}
    else:
        from mt5_extracao.trade_analytics import stats
        base = stats.metrics(pnl)
        base.pop("max_drawdown_pct", None)     # exige capital declarado (§14.2); não há capital aqui
    cumulative, peak, drawdown = 0.0, 0.0, 0.0
    for value in pnl:
        cumulative += value
        peak = max(peak, cumulative)
        drawdown = max(drawdown, peak - cumulative)
    base["drawdown_current_money"] = peak - cumulative
    base.update({"gross": sum(o["gross"] for o in closed), "costs": sum(o["costs"] for o in closed),
                 "commission": sum(o["commission"] for o in closed), "fee": sum(o["fee"] for o in closed),
                 "swap": sum(o["swap"] for o in closed), "drawdown_trade_money": drawdown,
                 "wins": sum(1 for v in pnl if v > 0), "losses": sum(1 for v in pnl if v < 0),
                 "zeros": sum(1 for v in pnl if v == 0), "streaks": _streaks(pnl),
                 "small_sample": len(pnl) < MIN_TRADES, "min_trades": MIN_TRADES})
    return base


SCOPE = ("Operações = deals com o mesmo position_id; só operações fechadas com entrada e custos cobertos entram nos "
         "totais (incompletas e abertas ficam contadas à parte, com motivo); resultado líquido = lucro + swap + "
         "comissão + taxa como o MT5 gravou, campo ausente nunca vale zero; acerto sobre o total inclui as zeradas "
         "no denominador; acerto sobre decididas usa apenas ganhadoras e perdedoras; fator de lucro com status; "
         "drawdown em moeda pela curva por operação fechada; sem capital declarado não há percentuais (§14.2).")


ORIGINS = ("manual", "automático")


def select(ops, start: int | None = None, end: int | None = None, magics=None, symbols=None, origin=None) -> list:
    """O recorte de Performance: período pela saída (ou entrada, se aberta), magics, ativos e origem por magic
    (``manual`` = magic 0; ``automático`` = os demais)."""
    if origin is not None and origin not in ORIGINS:
        raise ValueError(f"origem desconhecida: {origin} (use {', '.join(ORIGINS)})")

    def matches(op):
        # Uma posição mista continua incompleta. O mesmo magic precisa satisfazer os dois filtros.
        if not magics and origin is None:
            return True
        return any((not magics or value in magics) and
                   (origin is None or (value == MANUAL_MAGIC) == (origin == "manual"))
                   for value in (op.get("magics") or (op["magic"],)))

    return [o for o in ops if (start is None or (o["exit_time"] or o["entry_time"]) >= start)
            and (end is None or (o["exit_time"] or o["entry_time"]) <= end)
            and (not symbols or o["symbol"] in symbols) and matches(o)]


def performance(ops, start: int | None = None, end: int | None = None, magics=None, symbols=None,
                origin=None) -> dict:
    selected = select(ops, start, end, magics, symbols, origin)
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
    by_curve, running = OrderedDict(), {}
    for op in closed:
        cumulative += op["net"]
        curve.append({"time": op["exit_time"], "value": round(cumulative, 10), "position_id": op["position_id"]})
        running[op["magic"]] = running.get(op["magic"], 0.0) + op["net"]
        by_curve.setdefault(op["magic"], []).append({"time": op["exit_time"], "value": round(running[op["magic"]], 10),
                                                     "position_id": op["position_id"]})
    incomplete = [o for o in selected if o["status"] == INCOMPLETE]
    # curves_by_magic: a mesma curva por operação fechada, separada pela origem; somadas reproduzem a consolidada.
    # daily: o resultado por dia do Calendário (data da saída no relógio do MT5) sobre o mesmo recorte.
    return {"scope": SCOPE, "summary": _metrics(closed), "ranking": ranking, "curve": curve,
            "curves_by_magic": [{"magic": magic, "points": points} for magic, points in by_curve.items()],
            "daily": calendar(closed)["days"], "by_symbol": _groups(closed, "symbol", str),
            "open": [o for o in selected if o["status"] == OPEN],
            "incomplete": [{"position_id": o["position_id"], "symbol": o["symbol"], "magics": o["magics"],
                            "reasons": o["reasons"], "deals": o["deals"]} for o in incomplete],
            "incomplete_count": len(incomplete),
            "incomplete_reasons": dict(Counter(r["code"] for o in incomplete for r in o["reasons"])),
            "reversals": sum(1 for o in selected if o["reversal"] and o["status"] == CLOSED),
            "operations": sorted(selected, key=lambda o: (o["exit_time"] or o["entry_time"]), reverse=True)}


GROUPINGS = {"saída": "exit_time", "entrada": "entry_time"}


def _day_key(grouping):
    if grouping not in GROUPINGS:
        raise ValueError(f"agrupamento desconhecido: {grouping} (use {', '.join(GROUPINGS)})")
    return GROUPINGS[grouping]


def calendar(ops, grouping: str = "saída") -> dict:
    """Resultado por dia do relógio do MT5, agrupado pela saída (padrão) ou pela entrada das operações fechadas.

    Cada dia traz n, líquido, bruto, custos, ganhos, perdas, zeradas e a dispersão (melhor e pior operação)."""
    key = _day_key(grouping)
    days = OrderedDict()
    for op in sorted(_closed(ops), key=lambda o: (o[key], o["exit_order"])):
        day = server_date(op[key])
        cell = days.setdefault(day, {"date": day, "n": 0, "net": 0.0, "gross": 0.0, "costs": 0.0, "wins": 0,
                                     "losses": 0, "zeros": 0, "best": op["net"], "worst": op["net"],
                                     "magics": set(), "symbols": set()})
        cell["n"] += 1
        cell["net"] += op["net"]
        cell["gross"] += op["gross"]
        cell["costs"] += op["costs"]
        cell["wins"] += op["net"] > 0
        cell["losses"] += op["net"] < 0
        cell["zeros"] += op["net"] == 0
        cell["best"], cell["worst"] = max(cell["best"], op["net"]), min(cell["worst"], op["net"])
        cell["magics"].add(op["magic"])
        cell["symbols"].add(op["symbol"])
    months, years = OrderedDict(), OrderedDict()
    for cell in days.values():
        month = months.setdefault(cell["date"][:7], {"month": cell["date"][:7], "n": 0, "net": 0.0, "costs": 0.0,
                                                     "days": 0, "positive_days": 0, "negative_days": 0})
        year = years.setdefault(cell["date"][:4], {"year": cell["date"][:4], "n": 0, "net": 0.0, "costs": 0.0,
                                                   "days": 0, "positive_days": 0, "negative_days": 0})
        for bucket in (month, year):
            bucket["n"] += cell["n"]
            bucket["net"] += cell["net"]
            bucket["costs"] += cell["costs"]
            bucket["days"] += 1
            bucket["positive_days"] += cell["net"] > 0
            bucket["negative_days"] += cell["net"] < 0
        cell["magics"], cell["symbols"] = sorted(cell["magics"]), sorted(cell["symbols"])
    return {"grouping": grouping, "clock": CLOCK, "excluded": _excluded(ops),
            "days": list(days.values()), "months": list(months.values()), "years": list(years.values())}


def _groups(items, field, label):
    out = OrderedDict()
    for op in items:
        g = out.setdefault(op[field], {"key": op[field], "label": label(op[field]), "n": 0, "net": 0.0, "gross": 0.0,
                                       "costs": 0.0, "wins": 0, "losses": 0})
        g["n"] += 1
        g["net"] += op["net"]
        g["gross"] += op["gross"]
        g["costs"] += op["costs"]
        g["wins"] += op["net"] > 0
        g["losses"] += op["net"] < 0
    return sorted(out.values(), key=lambda g: g["net"], reverse=True)


def calendar_day(ops, date: str, grouping: str = "saída") -> dict:
    """O dia do Calendário aberto: métricas, resultado por robô (magic) e por ativo, curva por operação fechada na
    ordem de saída e as operações; abertas e incompletas que tocam o dia ficam contadas à parte."""
    key = _day_key(grouping)
    items = [o for o in _closed(ops) if server_date(o[key]) == date]
    curve, cumulative = [], 0.0
    for op in items:
        cumulative += op["net"]
        curve.append({"time": op["exit_time"], "value": round(cumulative, 10), "position_id": op["position_id"]})
    touching = [o for o in ops if o["status"] != CLOSED
                and any(t and server_date(t) == date for t in (o["entry_time"], o["exit_time"]))]
    return {"date": date, "grouping": grouping, "clock": CLOCK, "summary": _metrics(items),
            "by_magic": _groups(items, "magic", lambda m: "Manual (magic 0)" if m == MANUAL_MAGIC else f"Magic {m}"),
            "by_symbol": _groups(items, "symbol", str), "curve": curve, "operations": items,
            "excluded": {OPEN: sum(o["status"] == OPEN for o in touching),
                         INCOMPLETE: sum(o["status"] == INCOMPLETE for o in touching)}}


CLOCK = {"basis": "time do deal como o MT5 entrega", "assumed": "relógio do servidor da corretora escrito como UTC",
         "verified_on_terminal": False, "instrument_session": False,
         "note": "Dia = data do time do deal de saída (ou de entrada, no agrupamento pela entrada). Pela convenção do "
                 "projeto é o relógio do servidor da corretora; não conferido num terminal real nesta entrega. A sessão "
                 "do instrumento (dossiê) não é usada. Só operações fechadas entram; abertas e incompletas ficam "
                 "contadas fora."}
