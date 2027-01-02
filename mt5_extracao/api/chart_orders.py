"""Ordens por preço no diário de SIM. Nenhum canal de execução nativo."""
from __future__ import annotations

import uuid
from datetime import datetime, timezone

from mt5_extracao.robots.entry_calendar import EntryCalendar

from . import simulation as sim

KINDS = {"market": "Mercado", "market_next_open": "Próxima abertura SIM",
         "limit": "Limit", "stop": "Stop", "stop_limit": "Stop Limit"}
MODES = {"hedging": "Hedging", "netting": "Netting", "exchange": "Exchange"}
VALIDITY = {"gtc": "Até cancelar", "minute": "1 minuto", "hour": "1 hora", "day": "Fim do dia UTC"}
POLICIES = {
    "ponto_fixo": ("Stop e alvo em preço", ""),
    "alvo_r": ("Alvo em R", "Múltiplo do risco inicial"),
    "break_even": ("Break-even", "Avanço em pontos até a entrada"),
    "trailing_points": ("Trailing em pontos", "Distância em pontos"),
    "trailing_atr": ("Trailing por ATR de SIM", "Múltiplo da média de 3 variações"),
    "trailing_barras": ("Trailing por barras de SIM", "Barras anteriores"),
    "time_exit": ("Saída por tempo", "Minutos em posição"),
    "session_exit": ("Fim do dia SIM", ""),
    "signal_exit": ("Saída por sinal oposto de SIM", ""),
    "signal_guard": ("Stop do sinal de SIM", "Folga além da barra anterior"),
}
FIELDS = {"chart.place": {"kind", "side", "level", "limit_price", "volume", "stop", "target",
                           "account_mode", "validity", "method", "parameter"},
          "chart.move": {"field", "price"}, "chart.resize": {"volume"}, "chart.close": {"volume"}}


def catalog():
    from mt5_extracao.composition.registry import MODULE_PARAMETERS
    from mt5_extracao.trade_analytics.execution.modes import MODES as lab
    # A habilitação depende da implementação no diário. Nunca herdar autorização do catálogo.
    return dict(kinds=KINDS, modes=MODES, validity=VALIDITY, policies=POLICIES,
                manifest="sim.chart.v1",
                research={**{k: m.name for k, m in lab.items() if k not in POLICIES or m.study_only},
                          "linear_gradient": "Gradiente linear", "gradient_lot_vector": "Gradiente com vetor de lotes",
                          "harmonic_cash": "Gradiente harmônico à vista"},
                modules={k: list(v) for k, v in MODULE_PARAMETERS.items()})


def _check(ok, reason):
    if not ok:
        raise sim.SimulationError(reason)


def _sign(item):
    return 1 if item["side"] == "compra" else -1


def _price(value):
    _check(type(value) is int and sim.valid_price(value), "Preço fora dos ticks de SIM.")
    return value


def _risk(item):
    chart = item["chart"]
    if sim.MARKET.get():
        plan = item.get("protection", {})
        stops = [leg.get("stop", plan.get("stop")) for leg in plan.get("legs", [{}])]
        if None in stops:
            return sim.LIMIT
        distance = max(0, *[(_reference(item) - s) * _sign(item) for s in stops])
        return distance + 2 * sim.COMMISSION
    if item["pending"] and chart["kind"] in ("stop", "market_next_open"):
        return sim.MAX_PRICE - sim.MIN_PRICE + 2 * sim.COMMISSION
    price = item.get("entry_price", chart["limit_price"] if chart["kind"] == "stop_limit" else chart["level"])
    return (price - sim.MIN_PRICE if _sign(item) > 0 else sim.MAX_PRICE - price) + 2 * sim.COMMISSION


def _reference(item):
    chart = item["chart"]
    return item.get("entry_price", chart["limit_price"] if chart["kind"] == "stop_limit" else chart["level"])


def _validate_order(item, mark):
    order = item["chart"]
    side, kind = _sign(item), order["kind"]
    level = _price(order["level"])
    if kind == "stop_limit":
        _check((_price(order["limit_price"]) - level) * side < 0,
               "Stop Limit exige limite de retorno do outro lado do gatilho.")
    else:
        _check(order["limit_price"] is None, "O preço limite adicional é exclusivo de Stop Limit.")
    if item["pending"] and not order.get("after_fill") and not order.get("await_root"):
        if kind in ("market", "market_next_open"):
            _check(level == mark, "Confira a cotação atual.")
        elif kind == "limit" or item["triggered"]:
            _check((_reference(item) - mark) * side < 0, "Limite já negociável. Confira a cotação.")
        else:
            _check((level - mark) * side > 0, "O gatilho de stop precisa estar além da cotação.")
    limits = item.get("protection", {})
    ref = _reference(item) if item["pending"] else mark
    for name, direction in (("stop", -side), ("target", side)):
        value = limits.get(name)
        if value is not None:
            _check((_price(value) - ref) * direction > 0, "Stop ou alvo do lado incorreto do preço de referência.")
    item["risk_unit"] = _risk(item)
    if limits.get("legs"):
        _reprice_legs(item)


def check_owner(items, mode, scope, side):
    for other in items.values():
        if not (other["pending"] or other["open"]):
            continue
        existing = other.get("chart", {}).get("account_mode", "hedging")
        _check(existing == mode, "Encerre posições e pendências antes de trocar o modo da conta de SIM.")
        if mode != "hedging":
            _check(other.get("scope", sim.SCOPE) == scope and side == other["side"],
                   "Posse única em netting/exchange. Reduza ou encerre as pernas antes de inverter ou trocar a carteira.")


def consolidated(items):
    legs = [i for i in items.values() if i["open"] and i.get("chart", {}).get("account_mode") in ("netting", "exchange")]
    if not legs:
        return None
    first = legs[0]
    mode = first["chart"]["account_mode"]
    check_owner(items, mode, first["scope"], first["side"])
    volume = sum(i["open"] for i in legs)
    return dict(account_mode=mode, scope=first["scope"], side=first["side"], volume=volume,
                average=sum(i["entry_price"] * i["open"] for i in legs) / volume,
                positions=[i["position_id"] for i in legs])


def _calendar(data):
    _check(isinstance(data, dict) and set(data) == {"ranges", "weekdays", "month_days"},
           "Informe o calendário de entrada de SIM.")
    try:
        return EntryCalendar.from_dict(data)
    except ValueError as error:
        raise sim.SimulationError(str(error), 400) from error


def _allows(chart, now):
    if "calendar" not in chart:
        return True
    return _calendar(chart["calendar"]).allows(datetime.fromtimestamp(now // 1000, timezone.utc))


def _prices(events):
    if isinstance(events, sim._MarketJournal):
        return events.prices
    return [e["command"]["price"] for e in events if e["state"] == "COTACAO"]


def _policy(item, events, at_fill=False):
    order = item["chart"]
    method, parameter = order["method"], order["parameter"]
    ref, sign = _reference(item), _sign(item)
    protection = dict(item.get("protection", {}))
    if method == "alvo_r":
        _check(protection.get("stop") is not None, "Informe o stop para calcular o alvo em R.")
        distance = sign * (ref - protection["stop"])
        _check(distance > 0, "O stop inicial não define risco positivo.")
        protection["target"] = _price(ref + sign * distance * parameter)
    if method == "signal_guard" and not at_fill:
        bars = _prices(events)
        _check(bars, "Marque uma barra de SIM para definir o sinal.")
        protection["stop"] = _price(bars[-1] - sign * parameter)
    if method == "trailing_atr" and not at_fill:
        if sim.MARKET.get():
            _check(sim.MARKET.get()["atr"], "ATR indisponível para este recorte.")
            return
        _check(len(_prices(events)) >= 4, "ATR de SIM requer quatro cotações confirmadas.")
    if protection:
        item["protection"] = protection


def _attach_plan(item, targets):
    ref = _reference(item)
    position = dict(item, pending=0, open=item["pending"], entry_price=ref)
    stop = item.get("protection", {}).get("stop")
    item["protection"] = sim._exit_plan(position, {"deal": None, "command": {"price": ref}}, stop, targets)


def _reprice_legs(item):
    plan = item["protection"]
    # Os preços absolutos continuam armados mesmo quando um salto atravessa uma saída.
    # A varredura de proteções seguinte liquida os níveis cruzados no mesmo commit.
    basis = dict(item, entry_price=_reference(item))
    legs = [dict(leg, stop_net=sim._net_at_price(basis, leg["volume"], leg.get("stop", plan["stop"])),
                 target_net=sim._net_at_price(basis, leg["volume"], leg["price"])) for leg in plan["legs"]]
    item["protection"] = dict(plan, legs=legs, estimate=dict(
        plan["estimate"], risk=(item["pending"] + item["open"]) * item["risk_unit"],
        at_stops=sum(t["stop_net"] for t in legs), at_targets=sum(t["target_net"] for t in legs)))


def transition(data, items, deals, halted, seq, now, mark_event, limits, rules, profiles, events, *, grid=None):
    action, scope, uid = data["action"], data["scope"], data["intent_id"]
    mark = (mark_event["deal"] or mark_event["command"])["price"] if mark_event else sim.ENTRY
    item = items.get(uid)
    feed = sim.MARKET.get()
    if feed:
        buy = data["side"] == "compra" if not item and action == "chart.place" else (item or {}).get("side") == "compra"
        entering = action == "chart.place" or bool(item and item["pending"])
        mark = feed["ask" if buy == entering else "bid"]
    if action == "chart.place":
        _check(not halted and not item, "Entradas bloqueadas ou intenção já registrada.")
        for key, values in (("kind", KINDS), ("account_mode", MODES), ("validity", VALIDITY), ("method", POLICIES)):
            _check(isinstance(data[key], str) and data[key] in values, "Método, validade ou modo indisponível em SIM.")
        _check(type(data["parameter"]) is int and 1 <= data["parameter"] <= 60, "Parâmetro inteiro de 1 a 60.")
        check_owner(items, data["account_mode"], scope, data["side"])
        chart = {k: data[k] for k in ("kind", "account_mode", "validity", "method", "parameter", "level", "limit_price")}
        if "after_fill" in data:
            origin = items.get(data["after_fill"])
            _check(feed and feed["source"] in ("base", "terminal", "treino") and origin and origin.get("grid_id")
                   and origin["chart"]["kind"] == "stop" and origin["side"] == data["side"]
                   and origin["pending"] == data["volume"] and data["kind"] == "limit",
                   "Reposição sem ordem de origem.")
            chart["after_fill"] = data["after_fill"]
        if "calendar" in data:
            chart["calendar"] = _calendar(data["calendar"]).to_dict()
            _check(_allows(chart, now), "Fora do calendário de entrada UTC. Confira a janela de SIM.")
        chart["manifest"] = "sim.chart.v1"
        if feed:
            chart["bar_time"] = feed["bar"]["time"]
            chart["market"] = feed["symbol"]
        expiry = {"gtc": None, "minute": now + 60000, "hour": now + 3600000,
                  "day": (now // sim.DAY_MS + 1) * sim.DAY_MS}[chart["validity"]]
        item = dict(intent_id=uid, position_id=seq, scope=scope, order=seq, chart=chart, triggered=False,
                    side=data["side"], state="PENDENTE_SIM", open=0, filled=0, pending=data["volume"],
                    magic=profiles.get(scope, {}).get("magic", 0), expires_at=expiry)
        if data["stop"] is not None or data["target"] is not None:
            item["protection"] = dict(stop=data["stop"], target=data["target"])
        if data["stop"] is not None:
            _price(data["stop"])
        if data["target"] is not None:
            _price(data["target"])
        if grid:
            from .market_basket import arm
            arm(item, data, grid, items, events)
        else:
            _policy(item, events)
        if "targets" in data and not grid:
            _check(data["method"] == "ponto_fixo" and data["target"] is None,
                   "Use os alvos do plano de parciais com proteção por preços.")
            _attach_plan(item, data["targets"])
        items[uid] = item
    else:
        _check(item and item.get("chart") and item["scope"] == scope, "Ordem de gráfico ausente nesta carteira.")
        if action == "chart.close":
            _check(0 < data["volume"] <= item["open"], "Confira o saldo aberto.")
            return sim._closed(item, sim._deal(item, data["volume"], now, seq, len(deals) + 1, mark))
        if action in ("chart.move", "chart.resize"):
            field, price = data.get("field"), data.get("price")
            _check(item["pending"] or item["open"], "Ordem encerrada.")
            if item["pending"]:
                _check(not halted, "Alteração de pendência bloqueada.")
                _check(item["expires_at"] is None or now < item["expires_at"], "Prazo encerrado. Atualize a cotação.")
            if action == "chart.resize":
                _check(item["pending"] and not item["filled"] and item["pending"] != data["volume"],
                       "Escolha um novo volume para a entrada ainda sem execução.")
                item["pending"] = data["volume"]
            elif field in ("stop", "target"):
                _check(not item.get("protection", {}).get("legs"), "Edite o plano de saídas da posição.")
                _check(not (field == "target" and item["chart"]["method"] == "alvo_r"), "Alvo definido em R.")
                old = item.get("protection", {}).get(field)
                if field == "stop" and old is not None and item["open"] and item["chart"]["method"] in (
                        "break_even", "trailing_points", "trailing_atr", "trailing_barras"):
                    _check((price - old) * _sign(item) >= 0, "O stop gerenciado só pode avançar.")
                item["protection"] = {**item.get("protection", {}), field: price}
            else:
                _check(item["pending"] and item["chart"]["kind"] != "market_next_open" and
                       ((field == "level" and not item["triggered"]) or
                        (field == "limit_price" and item["chart"]["kind"] == "stop_limit")), "Nível não editável.")
                item["chart"] = {**item["chart"], field: price}
            if item.get("protection", {}).get("legs"):
                plan = item["protection"]
                rows = [{k: leg[k] for k in ("price", "percent", "stop") if k in leg} for leg in plan["legs"]]
                if "stop" in rows[0]:
                    item["protection"] = {}
                _attach_plan(item, rows)
            if item["chart"]["method"] == "alvo_r":
                _policy(item, events)
        elif action == "chart.allocate":
            from .market_basket import assign
            _check(feed and item.get("grid_id") and item["chart"].get("basket_targets"),
                   "Parcelamento fora da grade simulada.")
            assign(item, data["parts"], data["size"])
            return "AGENDA_DA_GRADE", item, None
        elif action == "chart.rebase":
            _check(feed and item["pending"] and item["chart"].get("grid_root"),
                   "Ajuste de nível fora da grade simulada.")
            item["chart"] = dict(item["chart"], level=data["level"], await_root=False)
            item["protection"] = dict(item["protection"], target=data["target"])
            try:
                _validate_order(item, mark)
                sim._admit_volume(items, deals, scope, now, sim._daily_loss(deals, now // sim.DAY_MS), rules, limits)
            except sim.SimulationError:
                item.update(pending=0, state="RECUSADA", reason="Nível incompatível após preencher a raiz.")
                item.pop("protection", None)
                return item["state"], item, None
            return "GRADE_RECALCULADA", item, None
        elif action == "chart.grid":
            # Ação interna sem rota de cliente. Mover pendência e proteção atomicamente.
            _check(feed and feed["source"] in ("base", "terminal", "treino") and item.get("grid_id"), "Grade fora da simulação.")
            old = item["risk_unit"]
            field = data["field"]
            if item["pending"] and item["chart"]["kind"] == "limit" and field == "stop":
                delta = data["price"] - item["protection"]["stop"]
                item["chart"] = {**item["chart"], "level": item["chart"]["level"] + delta}
            from .market_basket import adjust
            try:
                adjust(item, field, data["price"])
                _validate_order(item, mark)
                _check(item["risk_unit"] <= old, "Ajuste da grade aumentaria o risco.")
            except sim.SimulationError:
                if not item["pending"]:
                    raise
                item.update(pending=0, state="RECUSADA", reason="Adição incompatível com a nova proteção da cesta.")
                item.pop("protection", None)
                return item["state"], item, None
            return "GRADE_AJUSTADA", item, None
        elif action == "chart.expire":
            item.update(state="EXPIRADA", pending=0)
            item.pop("protection", None)
            return item["state"], item, None
        elif action == "chart.trigger":
            item.update(triggered=True, state="LIMITE_ATIVO")
            return item["state"], item, None
        elif action == "chart.fill":
            item.update(entry_price=mark, filled_at=now)
            item["risk_unit"] = _risk(dict(item, pending=0))
            if feed:
                try:
                    sim._admit_volume(items, deals, scope, now, sim._daily_loss(deals, now // sim.DAY_MS), rules, limits)
                except sim.SimulationError:
                    item.pop("entry_price")
                    item.pop("filled_at")
                    item.pop("protection", None)
                    item.update(state="RECUSADA", pending=0, reason="Salto excedeu o orçamento de SIM.")
                    return item["state"], item, None
            if item["chart"]["method"] == "alvo_r" and not item["chart"].get("grid_root"):
                if (mark - item["protection"]["stop"]) * _sign(item) > 0:
                    # Um salto pode deixar o alvo calculado fora do domínio fechado de SIM.
                    target = mark + (mark - item["protection"]["stop"]) * item["chart"]["parameter"]
                    if not sim.valid_price(target):
                        item.update(state="RECUSADA", pending=0)
                        item.pop("protection", None)
                        return item["state"], item, None
                    _policy(item, events, at_fill=True)
            if item.get("protection", {}).get("legs"):
                _reprice_legs(item)
            return sim._filled(item, sim._deal(item, item["pending"], now, seq, len(deals) + 1))
        elif action == "chart.tighten":
            if item.get("grid_id"):
                from .market_basket import adjust
                adjust(item, "stop", data["price"])
                item["risk_unit"] = _risk(item)
                if item["protection"].get("legs"):
                    _reprice_legs(item)
            else:
                item["protection"] = {**item.get("protection", {}), "stop": data["price"]}
            return "STOP_AJUSTADO", item, None
        else:
            raise sim.SimulationError("Transição de gráfico inválida.")
    _validate_order(item, mark)
    sim._admit_volume(items, deals, scope, now, sim._daily_loss(deals, now // sim.DAY_MS), rules, limits)
    return ("ALTERADA_SIM" if action in ("chart.move", "chart.resize") else item["state"]), item, None


def preview(path, data):
    """Submete apenas à transição em memória. A confirmação repete as travas na transação."""
    sim._validate(data)
    action = data["action"]
    _check(action in ("chart.place", "chart.move", "chart.resize", "chart.close"), "Prévia exclusiva do gráfico de SIM.")
    state = sim.run(path)
    _check(data["expected_seq"] == state["seq"] and state["reconciled"], "Atualize a revisão de SIM.")
    events = state["events"]
    items, deals, halted = sim._snapshot(events)
    previous = items.get(data["intent_id"], {})
    if action == "chart.place" or previous.get("pending"):
        _check(not state.get("pending_ownership"), "Confira a posse dos Experts.")
    now = sim.time.time_ns() // 1_000_000
    _, item, deal = sim._transition(None, data, items, deals, halted, state["seq"] + 1, now,
                                    sim._last_mark(events), sim._limits(events), sim._wallet_rules(events),
                                    sim._profiles(events), None, events)
    if deal:
        qty = deal["volume"]
        return dict(price=deal["price"], commission=-deal["commission"],
                    net=sim._net_at_price(item, qty, deal["price"]))
    levels = item.get("protection", {})
    volume = item["open"] + item["pending"]
    ref = _reference(item)
    basis = dict(item, entry_price=ref)
    net = {k: sim._net_at_price(basis, volume, levels[k]) for k in ("stop", "target") if levels.get(k) is not None}
    reserved, exposure = sim._risk(items.values())
    profile = sim._profiles(events).get(data["scope"], {})
    capital = profile.get("capital")
    if levels.get("legs"):
        net = dict(stop=levels["estimate"]["at_stops"], target=levels["estimate"]["at_targets"])
    cap = sim._limits(events).get(data["scope"], sim.LIMIT)
    free = sim._wallet_balance(items, deals, now // sim.DAY_MS, data["scope"], cap)
    account_free = sim.LIMIT - reserved - exposure - sim._daily_loss(deals, now // sim.DAY_MS)
    return dict(price=ref, stop=levels.get("stop"), target=levels.get("target"), net=net,
                legs=levels.get("legs", []), manifest=item["chart"].get("manifest"),
                stop_distance=abs(levels["stop"] - ref) if levels.get("stop") is not None else None,
                risk_pct=volume * item["risk_unit"] * 100 / capital if capital else None,
                risk=volume * item["risk_unit"], costs=2 * sim.COMMISSION * volume,
                available=min(account_free, free))


def _moving_stop(item, bars, price):
    method, n = item["chart"]["method"], item["chart"]["parameter"]
    sign = _sign(item)
    entry = item["entry_price"]
    if method == "break_even" and (price - entry) * sign >= n:
        return entry
    if method == "trailing_points":
        return price - sign * n
    if method == "trailing_atr" and sim.MARKET.get():
        atr = sim.MARKET.get()["atr"]
        return price - sign * n * atr if atr else None
    if method == "trailing_atr" and len(bars) >= 4:
        delta = sum(abs(b - a) for a, b in zip(bars[-4:-1], bars[-3:]))
        return price - sign * max(1, (n * delta + 2) // 3)
    if method == "trailing_barras" and len(bars) > n:
        return (min if sign > 0 else max)(bars[-n-1:-1])
    return None


def advance(db, events, parent, now, price, *, only_intent=None):
    """Uma marca de SIM é uma barra de um tick. Nenhum relógio externo é inferido."""
    items, deals, halted = sim._snapshot(events)
    chart_items = [i for uid, i in items.items() if i.get("chart") and (i["pending"] or i["open"])
                   and (only_intent is None or uid == only_intent)]
    if not chart_items:
        return
    from .simulation_robots import snapshots
    blocked = halted or any(r["state"] == "RECONCILIANDO" for r in snapshots(sim._account_events(events)).values())
    bars = _prices(events)
    is_tick = parent["action"] in ("mark", "chart.quote")
    closing = {}
    if is_tick:
        for item in chart_items:
            if not item.get("grid_id") or not item["open"]:
                continue
            order = item["chart"]
            method, n = order["method"], order["parameter"]
            if ((method == "time_exit" and now - item["filled_at"] >= n * 60000)
                    or (method == "session_exit" and now // sim.DAY_MS != item["filled_at"] // sim.DAY_MS)
                    or (method == "signal_exit" and len(bars)>1 and (bars[-1]-bars[-2])*_sign(item)<0)):
                closing[item["grid_id"]] = method
    for item in chart_items:
        uid = item["intent_id"]
        scope = item["scope"]
        order = item["chart"]
        sign = _sign(item)

        feed = sim.MARKET.get()
        if feed:
            price = feed["ask" if (sign > 0) == bool(item["pending"]) else "bid"]

        def append(action, reason, **values):
            child = dict(action=action, scope=scope, request_id=str(uuid.uuid4()), expected_seq=len(events),
                         intent_id=uid, **values)
            sim._append(db, events, child, now, parent=parent["request_id"], trigger=reason)

        group = item.get("grid_id")
        if group in closing:
            if item["open"]:
                append("exit", closing[group], price=price, volume=item["open"])
            elif item["pending"]:
                append("cancel", closing[group])
            continue
        if item["open"]:
            if not is_tick or group:  # Proteção conjunta em market_basket.protect após os fills.
                continue
            method, n = order["method"], order["parameter"]
            if ((method == "time_exit" and now - item["filled_at"] >= n * 60000)
                    or (method == "session_exit" and now // sim.DAY_MS != item["filled_at"] // sim.DAY_MS)
                    or (method == "signal_exit" and len(bars) > 1 and (price - bars[-2]) * sign < 0)):
                append("exit", method, price=price, volume=item["open"])
                continue
            levels = item.get("protection", {})
            if levels.get("legs"):
                continue
            stop = _moving_stop(item, bars, price)
            prior = levels.get("stop")
            if stop is not None and sim.valid_price(stop) and (
                    prior is None or (stop - prior) * sign > 0):
                append("chart.tighten", method, price=stop)
            continue
        if item["expires_at"] is not None and now >= item["expires_at"]:
            append("chart.expire", "validade")
            continue
        # A fotografia anterior ao tick impede que a mesma observação dispare a stop e o retorno.
        if order.get("grid_root") and not items[order["grid_root"]]["open"]:
            continue
        if order.get("after_fill") and not items[order["after_fill"]]["open"]:
            continue
        if blocked or not _allows(order, now):
            continue
        kind = order["kind"]
        if not is_tick and (kind != "market" or parent.get("intent_id") != uid):
            continue
        if kind == "market" and parent.get("intent_id") != uid:
            continue
        if feed and kind == "market_next_open" and feed["bar"]["time"] <= order["bar_time"]:
            continue
        if kind == "stop_limit" and not item["triggered"]:
            if (price - order["level"]) * sign >= 0:
                append("chart.trigger", "stop-limit")
            continue
        if kind in ("limit", "stop_limit") and (price - _reference(item)) * sign > 0:
            continue
        if kind == "stop" and (price - order["level"]) * sign < 0:
            continue
        append("chart.fill", kind)
