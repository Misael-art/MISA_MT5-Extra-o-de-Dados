"""Reconstrução local do preset e reprodução de fatos de um passe Ultra já encerrado."""
import json

from .ultra_audit import check_slot
from .. import profit_factor
from ..composition.ultra import slot_name
from ..composition.schema import canonical_json
from ..experiments.schema import digest

SCHEMA = "mt5x-carteira-campeoes/1"


def _require(condition):
    if not condition:
        raise ValueError("Confira as assinaturas, a ordem dos negócios e a conciliação do passe Ultra.")


def _integer(value):
    _require(type(value) is int and abs(value) < 2**53)
    return value


def _preset(receipt):
    old = receipt["preset"]
    plan = old["policy"]
    profile = old["profile"]
    market = profile["market"]
    _require(plan["schema"] == SCHEMA and plan["symbol"] == market["symbol"] == receipt["symbol"])
    _require(plan["plan_sha256"] == digest({k: v for k, v in plan.items() if k != "plan_sha256"}))
    _require(receipt["ultra7"]["plan_sha256"] == digest(plan))
    _require(market["snapshot_sha256"] == receipt["manifest_hash"] and len(receipt["manifest_hash"]) == 64)
    _require(2 <= len(plan["routes"]) == len(receipt["slots"]) <= 32)
    for route, slot in zip(plan["routes"], receipt["slots"]):
        _require(slot["key"] == (slot_name(route) if plan.get("variant") == "plus" else route["strategy"] + ":" + route["timeframe"])
                 and slot["magic"] == route["magic"] and slot["run_id"] == route["run_id"])
    # Contrato do ramo de carteiras congeladas de ultra_market_portfolio.export.
    # Somente o JSON. Não compilar Expert, abrir caminhos do recibo ou chamar o Tester.
    preset = dict(schema=SCHEMA, version=1, profile=dict(profile, modules=receipt["slots"]), policy=plan)
    preset["preset_sha256"] = digest(preset)
    _require(preset == old and preset["preset_sha256"] == receipt["preset_sha256"])
    stamp = receipt["comparison"]["observations"]["preset"]
    _require(len(stamp) == 1 and stamp[0][:3] == [preset["preset_sha256"], "1", receipt["manifest_hash"]])
    return preset


def replay(receipt):
    try:
        return _replay(receipt)
    except (IndexError, KeyError, TypeError, AttributeError, RecursionError, OverflowError) as error:
        raise ValueError("Recibo Ultra incompleto ou incompatível.") from error


def _replay(receipt):
    compare = receipt["comparison"]
    _require(receipt["mode"] == "portfolio" and receipt["status"] == compare["status"] == "portfolio_matches"
             and compare["issues"] == [])
    preset = _preset(receipt)
    plan = preset["policy"]
    currency = preset["profile"]["market"]["account"]["currency"]
    _require(compare["units"]["cash_unit"] == "0.01 " + currency and len(currency) == 3)
    initial = _integer(plan["deposit_cents"])
    _require(initial > 0 and initial == receipt["ultra7"]["deposit_cents"])
    slots = receipt["slots"]
    owners = compare["owners"]
    ids = {_integer(o["magic"]): i for i, o in enumerate(slots)}
    _require(len(ids) == len(slots) == len(owners))
    _require([(o["key"], o["magic"]) for o in owners] == [(s["key"], s["magic"]) for s in slots])
    _require(isinstance(compare["deals"], list) and 0 < len(compare["deals"]) <= 10000)
    start, end = _integer(plan["start_msc"]), _integer(plan["end_msc"])
    _require(0 < start < end < 8640000000000000)
    balances = [0] * len(ids)
    entries = [0] * len(ids)
    positions, tickets = {}, set()
    frames = [dict(time=start, net=0, open=0, balances=balances.copy(), entries=entries.copy(), ticket=None)]
    routes = plan["routes"]
    _require(len({r["run_id"] for r in routes}) == len(slots))
    checked = [check_slot(route, slot, i) for i, (route, slot) in enumerate(zip(routes, slots))]
    closed = [[] for _ in slots]
    running, finished = {}, set()
    sizes = [0] * len(slots)
    peak = peak_at = cash_top = cash_dd = 0
    for deal in compare["deals"]:
        ticket, time = _integer(deal["ticket"]), _integer(deal["msc"])
        _require(frames[-1]["time"] <= time < end and ticket > 0 and ticket not in tickets)
        tickets.add(ticket)
        pos, qty = _integer(deal["position"]), _integer(deal["steps"])
        index = ids[_integer(deal["owner"])]
        owner, prior = positions.get(pos, (index, 0))
        _require(pos not in finished and qty > 0 and owner == index and pos > 0)
        entering = deal["entry"] == "DEAL_ENTRY_IN"
        if entering:
            entries[index] += 1
        else:
            _require(deal["entry"] == "DEAL_ENTRY_OUT" and prior >= qty)
        delta = qty if entering else -qty
        if prior + delta:
            positions[pos] = (index, prior + delta)
        else:
            del positions[pos]
        balances[index] = _integer(balances[index] + delta)
        sizes[index] = max(sizes[index], balances[index])
        change = sum(_integer(deal[k]) for k in ("profit", "swap", "commission", "fee"))
        running[pos] = _integer(running.get(pos, 0) + change)
        if pos not in positions:
            closed[index].append(running.pop(pos))
            finished.add(pos)
        net = _integer(frames[-1]["net"] + change)
        cash_top = max(cash_top, net)
        cash_dd = max(cash_dd, cash_top - net)
        if len(positions) > peak:
            peak, peak_at = len(positions), len(frames)
        frames.append(dict(time=time, ticket=ticket, route=index, entering=entering, steps=qty,
                           net=net, open=len(positions), balances=balances.copy(), entries=entries.copy()))
    final = compare["final"]
    _require(not positions and final["settled"] is True and final["audit_confirmed"] is True
             and final["open_positions"] == final["pending_orders"] == 0
             and final["cash"] == final["equity"] == initial + frames[-1]["net"]
             and peak == compare["peak"]["chronological"] and entries == [x["entries"] for x in owners])
    blocked = [_integer(n) for o in owners for n in o["refused"].values()]
    _require(all(n >= 0 for n in blocked))
    attribution = []
    for i, pnl in enumerate(closed):
        attribution.append(dict(key=slots[i]["key"], run_id=routes[i]["run_id"], inputs_checked=checked[i],
                                undersampled=routes[i]["run_id"] in plan.get("study", {}).get("undersampled", []),
                                peak_steps=sizes[i], cycles=len(pnl), wins=sum(p > 0 for p in pnl), net=sum(pnl),
                                **profit_factor.fields(pnl)))
    _require(sum(item["net"] for item in attribution) == frames[-1]["net"])
    return dict(attribution=attribution, cash_dd=cash_dd, initial=initial, sha=preset["preset_sha256"], preset=canonical_json(preset), symbol=plan["symbol"],
                routes=[o["key"] for o in owners], currency=currency, start=start, end=end, peak=peak,
                peak_at=peak_at, frames=frames, blocked=sum(blocked))


def strict_json(raw):
    def unique(items):
        if len(dict(items)) != len(items):
            raise ValueError("Campo repetido.")
        return dict(items)
    return json.loads(raw, object_pairs_hook=unique)


def read_receipt(raw):
    return replay(strict_json(raw))
