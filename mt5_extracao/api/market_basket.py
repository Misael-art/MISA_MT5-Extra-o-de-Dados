"""Dependências e parciais coletivas do gráfico SIM, sem qualquer interface com corretora."""
from collections import defaultdict
import uuid

from ..composition import ultra_gradients as gradients
from . import chart_orders as orders, simulation as sim
from .partials import _parts


def arm(item, data, grid, items, events):
    """Executada exclusivamente para ordens internas da mesma transação de SIM."""
    gid, plan = grid
    chart = item["chart"]
    sign = orders._sign(item)
    check = orders._check
    reference = orders._reference(item)
    if gid != item["intent_id"]:
        root = items[gid]
        check(root["grid_id"]==gid and root["side"]==item["side"] and root["scope"]==item["scope"],
              "Origem da grade incompatível.")
        chart["grid_root"] = gid
        chart["await_root"] = root["chart"]["kind"] != "market"
        chart["grid_offset"] = reference - orders._reference(root)
        # A cesta tem um único alvo e risco calculados na raiz.
        item["protection"] = dict(root["protection"])
        if root["chart"].get("basket_targets"):
            chart["basket_targets"] = root["chart"]["basket_targets"]
        return
    if chart["method"] == "alvo_r" and data["stop"] is None and "targets" in data:
        # Com stops individuais, o R da raiz parte da maior perda possível.
        targets = data["targets"]
        check(isinstance(targets, list) and targets and
              all(isinstance(t, dict) and sim.valid_price(t.get("stop")) for t in targets),
              "O alvo em R requer um stop comum ou um stop válido em cada parcial.")
        item["protection"] = dict(stop=min((t["stop"] for t in targets), key=lambda x: x * sign))
    orders._policy(item, events)
    levels = item.get("protection", {})
    if "targets" in data:
        check(data["target"] is None, "Use só os alvos das parciais para a cesta.")
        total = sum(plan["volumes"]) if "volumes" in plan else (
            1 + plan["levels"]*(2 if plan["mode"] == "gradiente_reposicao" else 1)) * data["volume"]
        preview = dict(item, pending=0, open=total, entry_price=reference)
        # O plano inteiro precisa caber em unidades inteiras, antes de expor a primeira.
        common = data["stop"]
        if (chart["method"] == "signal_guard" and isinstance(data["targets"], list)
                and all(isinstance(t,dict) and "stop" not in t for t in data["targets"])):
            common = levels["stop"]
        schedule = sim._exit_plan(preview, {"deal":None, "command":{"price":reference}},
                                  common, data["targets"])
        if chart["method"] == "alvo_r":
            check(schedule["target"] == levels["target"],
                  "O último alvo parcial deve coincidir com o alvo em R da cesta.")
        chart["basket_targets"] = data["targets"]
        floor = min((t.get("stop", schedule["stop"]) for t in data["targets"]), key=lambda x:x*sign)
        if chart["method"]=="signal_guard":
            floor = max(floor, levels["stop"], key=lambda x:x*sign)
        levels = item["protection"] = dict(stop=floor, target=schedule["target"])
    check(levels.get("stop") is not None, "Informe uma proteção inicial para a grade.")
    if chart["kind"] == "market":
        quote = sim.MARKET.get()
        mark = quote["bid" if sign>0 else "ask"]
        check((mark-levels["stop"])*sign>0, "O spread já atinge a proteção inicial. Confira os preços.")
    chart["grid_target"] = levels.get("target")
    chart["grid_basis"] = reference


def adjust(item, field, value):
    """Conservar a referência de cada parcial e nunca afrouxar uma proteção já armada."""
    levels = dict(item["protection"])
    prior = levels.get(field)
    if value == prior:
        return
    sign = orders._sign(item)
    if field == "stop" and prior is not None and (value-prior)*sign <= 0:
        return
    levels[field] = orders._price(value)
    if levels.get("legs"):
        if field == "target":
            legs = [dict(t, price=orders._price(t["price"]+value-prior)) for t in levels["legs"]]
        elif "stop" in levels["legs"][0]:
            legs = [dict(t, stop=max(t["stop"], value, key=lambda p:p*sign)) for t in levels["legs"]]
        else:
            legs = levels["legs"]
        levels["legs"] = legs
    item["protection"] = levels
    if levels.get("legs"):
        orders._reprice_legs(item)


def assign(item, parts, size):
    """Instalar apenas as unidades desta posição, com os preços do plano coletivo."""
    orders._check(item["open"] and sum(p["volume"] for p in parts)==item["open"],
                  "A distribuição das parciais difere do volume aberto.")
    levels = dict(item["protection"], legs=parts, estimate=dict(volume=item["open"],
                  fees=item["open"]*2*sim.COMMISSION, risk=item["open"]*item["risk_unit"]))
    item["protection"] = levels
    item["chart"] = dict(item["chart"], allocated_units=size)
    orders._reprice_legs(item)


def synchronize(db, events, parent, now):
    """A ordem principal precisa de um fill confirmado. Não usar a mesma marca para suas adições."""
    groups = defaultdict(list)
    items = sim._snapshot(events)[0]
    # A hora da fonte não identifica uma execução. Duas marcas no mesmo ms
    # continuam sendo eventos diferentes e não podem desfazer uma reancoragem.
    new_fills = {e["intent"]["intent_id"] for e in reversed(events[parent["expected_seq"]:])
                 if e.get("parent_request") == parent["request_id"] and
                 e["command"]["action"] == "chart.fill" and e.get("deal")}
    for item in items.values():
        if item.get("grid_id"):
            groups[item["grid_id"]].append(item)
    for gid, group in groups.items():
        root = items[gid]
        if not root["open"]:
            continue
        chart = root["chart"]
        sign = orders._sign(root)

        def append(item, action, reason, **fields):
            command = dict(action=action, intent_id=item["intent_id"], scope=item["scope"],
                           expected_seq=len(events), request_id=str(uuid.uuid4()), **fields)
            sim._append(db, events, command, now, parent=parent["request_id"], trigger=reason)

        if chart.get("grid_basis") is not None and gid in new_fills:
            # O retorno de stop-limit e o salto de abertura podem melhorar ou piorar
            # o fill. Reancorar sem autorizar aumento de risco ou nível já cruzado.
            for item in group:
                if not item["pending"] or "grid_offset" not in item["chart"]:
                    continue
                level = root["entry_price"] + item["chart"]["grid_offset"]
                target = root["protection"].get("target")
                if not item["chart"]["await_root"] and item["chart"]["level"] == level and item["protection"].get("target") == target:
                    continue
                append(item, "chart.rebase", "Âncora do preenchimento", level=level, target=target)
        targets = chart.get("basket_targets")
        if not targets or any(t["filled"] > t["open"] for t in group):
            continue
        opened = [t for t in group if t["open"]]
        total = sum(t["open"] for t in opened)
        if chart.get("allocated_units")==total:
            continue
        # Antes de completar a cesta, frações menores que uma unidade ficam
        # no alvo final. A prévia já validou a agenda sobre o volume planejado.
        amounts = _parts(total, [t["percent"] for t in targets])
        units = [index for index, qty in enumerate(amounts) for _ in range(qty)]
        # Recurso residual permanece na raiz sempre que possível.
        for item in reversed(opened):
            levels = item["protection"]
            offset = levels["target"]-targets[-1]["price"]
            order = units[:item["open"]]
            del units[:item["open"]]
            parts = []
            for index in sorted(set(order)):
                leg = targets[index]
                qty = order.count(index)
                part = dict(leg, number=index+1, price=orders._price(leg["price"]+offset),
                            volume=qty, remaining=qty)
                if "stop" in leg:
                    part["stop"] = max(levels["stop"],leg["stop"],key=lambda p:p*sign)
                parts.append(part)
            append(item, "chart.allocate", "Distribuição das parciais da cesta", parts=parts, size=total)


def protect(db, events, parent, now, quote):
    """Aplicar o stop móvel ao preço médio depois de todos os fills e das parciais do tick."""
    groups = defaultdict(list)
    for item in sim._snapshot(events)[0].values():
        if item.get("grid_id") and (item["open"] or item["pending"]):
            groups[item["grid_id"]].append(item)
    bars = orders._prices(events)
    for group in groups.values():
        opened = [item for item in group if item["open"]]
        if not opened:
            continue
        reference = opened[0]
        sign = orders._sign(reference)
        mark = quote["bid" if sign > 0 else "ask"]
        total = sum(item["open"] for item in opened)
        cost = sum(item["entry_price"] * item["open"] for item in opened)
        average = gradients.average(sign, cost, total)
        candidate = orders._moving_stop(dict(reference, entry_price=average), bars, mark)
        if candidate is None or not sim.valid_price(candidate) or (mark - candidate) * sign <= 0:
            continue
        for item in group:
            before = item["protection"]["stop"]
            if (candidate - before) * sign <= 0:
                continue
            data = dict(scope=item["scope"], request_id=str(uuid.uuid4()),
                        expected_seq=len(events), intent_id=item["intent_id"])
            reason = reference["chart"]["method"]
            if item["pending"] and (orders._reference(item) - candidate) * sign <= 0:
                data["action"] = "cancel"
                reason = "Stop da cesta ultrapassou o nível de adição"
            else:
                data.update(action="chart.tighten", price=candidate)
            sim._append(db, events, data, now, parent=parent["request_id"], trigger=reason)
