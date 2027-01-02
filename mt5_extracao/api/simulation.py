"""Ensaio local do Plus. Um contrato fictício, sem terminal ou canal de negociação.

O diário é a fonte das reservas, ordens e negócios. A confirmação perdida
fica em um recibo independente até conferência explícita. Cada ação, inclusive
a do executor fictício, passa pela mesma precondição dentro de BEGIN IMMEDIATE.
"""
from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import time
import uuid
from contextlib import closing
from contextvars import ContextVar
from pathlib import Path

from mt5_extracao.collector import projection

SCOPE = "sim-v1/isolada/QA/11/carteira-1/SIM"
PORTFOLIOS = (SCOPE, "sim-v1/isolada/QA/11/carteira-2/SIM")
ACCOUNT = "sim-v1/isolada/QA/11/conjunto/SIM"
ACCOUNT_ACTIONS = {"chart.quote", "robot.restart", "robot.pause_batch", "block_delivery", "halt", "resume", "mark"}
CAPITAL, LIMIT, ENTRY, COMMISSION = 10000, 60, 100, 1
MIN_PRICE, MAX_PRICE = 90, 110
DAY_MS = 86_400_000
UNIT_RISK = max(ENTRY - MIN_PRICE, MAX_PRICE - ENTRY) + 2 * COMMISSION
FIELDS = {
    "chart.quote": {"price"},
    "robot.restart": {"targets"}, "robot.pause_batch": {"targets"},
    "save_exit_preset": {"name", "revision", "source_seq"}, "apply_exit_preset": {"name", "revision"},
    "wallet_create": {"name", "code", "color", "magic", "capital"}, "wallet_archive": set(),
    "block_delivery": {"blocked_id"}, "manage_leg": {"leg_number", "breakeven", "trailing"},
    "wallet_limit": {"limit"}, "wallet_rules": {"max_volume", "require_stop"},
    "plan_exits": {"stop", "targets"}, "plan_stops": {"targets"}, "exit_leg": {"leg_number"},
    "protect": {"stop", "target"}, "lose_exit_ack": {"volume", "price"},
    "cancel_scope": set(), "exit_scope": set(),
    "mark": {"price"}, "reserve": {"volume", "side"}, "amend": {"volume"}, "accept": set(),
    "reject": set(), "expire": set(), "cancel": set(), "fill": {"volume"}, "lose_ack": {"volume"},
    "reconcile": set(), "exit": {"volume", "price"}, "halt": set(), "resume": set(),
}
# Conferir a conta inteira dentro da mesma transação que alteraria o risco.
ENTRY_ACTIONS = {"chart.place", "chart.resize", "reserve", "amend", "accept", "fill", "lose_ack",
                 "robot.reserve", "robot.start_reserved", "robot.start", "robot.resume"}
PENDING = {"PENDENTE_SIM", "LIMITE_ATIVO", "GRAVADA", "ACEITA", "PARCIAL"}
GROUP = {"cancel_scope", "exit_scope"}
# Exclusivos da carteira do gráfico. A boleta de cenários tem outra
# liquidação e continua exigindo o bloqueio no fluxo de emergência.
MARKET_GROUP = {"chart.cancel_all": set(), "chart.flatten": set(),
                "chart.reverse": {"stop_ticks", "target_ticks"}}
CONTROL = {"wallet_limit", "wallet_rules", "wallet_create", "wallet_archive"} | ACCOUNT_ACTIONS | GROUP


class SimulationError(ValueError):
    def __init__(self, message, status=409):
        super().__init__(message)
        self.status = status


# Contexto limitado à requisição autenticada do gráfico. O contrato SIM original
# continua com seus limites fixos. Nenhum campo HTTP habilita este contexto.
MARKET = ContextVar("simulation_market", default=None)


def valid_price(value):
    return type(value) is int and (1 <= value <= 10**12 if MARKET.get() else MIN_PRICE <= value <= MAX_PRICE)


def _validate(data):
    from .simulation_robots import ACTIONS
    from .chart_orders import FIELDS as chart_fields
    if not isinstance(data, dict):
        raise SimulationError("Informe o comando da simulação.", 400)
    action = data.get("action")
    group = MARKET_GROUP if MARKET.get() else {}
    if not isinstance(action, str) or action not in FIELDS and action not in ACTIONS and action not in chart_fields and action not in group:
        raise SimulationError("Ação de simulação desconhecida.", 400)
    fields = next(mapping[action] for mapping in (FIELDS, chart_fields, ACTIONS, group) if action in mapping)
    required = {"action", "request_id", "scope", "expected_seq"} | fields
    if action == "chart.place":
        required.update({"calendar", "targets"}.intersection(data))
    if action == "reserve" and ("stop" in data or "target" in data):
        required.update(("stop", "target"))
    if action not in CONTROL and action not in group and (action not in ACTIONS or action == "robot.reserve"):
        required.add("intent_id")
    scopes = (SCOPE, ACCOUNT) if action in ACCOUNT_ACTIONS else PORTFOLIOS
    if set(data) != required or data["scope"] not in scopes or type(data["expected_seq"]) is not int:
        raise SimulationError("Escopo ou campos inválidos. Use apenas a carteira simulada.", 400)
    if action == "block_delivery" and data["blocked_id"] == data["request_id"]:
        raise SimulationError("Informe o identificador do pedido anterior.", 400)
    for key in ("request_id", "intent_id", "blocked_id", "deployment_id"):
        if key in data:
            try:
                value = uuid.UUID(str(data[key]))
                if value.version != 4 or str(value) != data[key]:
                    raise ValueError
            except ValueError:
                raise SimulationError("Identificador de simulação inválido.", 400)
    if action == "wallet_create":
        _profile_fields(data)
    if action in ("save_exit_preset", "apply_exit_preset"):
        name = data["name"]
        if (not isinstance(name, str) or not name.isprintable() or name.strip() != name or not 1 <= len(name) <= 48
                or any(type(data[key]) is not int or not 1 <= data[key] <= 2**53 - 1
                       for key in ("source_seq", "revision") if key in data)):
            raise SimulationError("Confira o nome, a revisão e a origem do preset de saídas.", 400)
    if action == "wallet_rules" and (type(data["require_stop"]) is not bool
                                     or type(data["max_volume"]) is not int or not 1 <= data["max_volume"] <= 5):
        raise SimulationError("Informe um volume máximo de 1 a 5 e a regra de stop da carteira.", 400)
    if "side" in data and data["side"] not in ("compra", "venda"):
        raise SimulationError("Lado inválido.", 400)
    for key, low, high in (("limit", 0, LIMIT), ("leg_number", 1, 5), ("volume", 1, 5), ("price", MIN_PRICE, MAX_PRICE),
                           ("stop", MIN_PRICE, MAX_PRICE), ("target", MIN_PRICE, MAX_PRICE)):
        if action == "chart.place" and key in ("stop", "target") and data[key] is None:
            continue
        if key in ("price", "stop", "target") and key in data and valid_price(data[key]):
            continue
        if key in data and (type(data[key]) is not int or not low <= data[key] <= high):
            raise SimulationError(f"{key} deve ser inteiro entre {low} e {high}.", 400)


def _risk(items):
    return (sum(i["pending"] * i.get("risk_unit", UNIT_RISK) for i in items),
            sum(i["open"] * i.get("risk_unit", UNIT_RISK) for i in items))


def _daily_loss(deals, day):
    # Cada posição de SIM preserva seu preço de execução e a comissão por unidade.
    # O volume ainda aberto já tem a comissão de ida reservada no UNIT_RISK.
    return sum(max(0, -d["profit"] - d["commission"] + COMMISSION * d["volume"])
               for d in deals if d["entry"] == 1 and d["time_msc"] // DAY_MS == day)


def _deal(item, volume, now, seq, ticket, price=None):
    entry = item.get("entry_price", ENTRY)
    closing_position = price is not None
    sell = item["side"] == "venda"
    return dict(intent_id=item["intent_id"], order=seq if closing_position else item["order"],
                position_id=item["position_id"], ticket=ticket, symbol="SIM", magic=item.get("magic", 0),
                type=int(sell != closing_position), entry=int(closing_position),
                time=now // 1000, time_msc=now, price=price if closing_position else entry, volume=volume,
                profit=(price - entry) * (-1 if sell else 1) * volume if closing_position else 0,
                commission=-COMMISSION * volume, fee=0, swap=0, source="simulacao")


def _net_at_price(item, volume, price):
    start = _deal(item, volume, 0, 1, 1)
    end = _deal(item, volume, 0, 2, 2, price)
    return end["profit"] + start["commission"] + end["commission"]


def protection_levels():
    """Prévia estática do contrato SIM, com a mesma comissão e o mesmo negócio da execução."""
    levels = {}
    for side in ("compra", "venda"):
        item = dict(side=side, intent_id=None, order=None, position_id=None)
        rows = []
        for price in range(MIN_PRICE, MAX_PRICE + 1):
            if price == ENTRY:
                continue
            kind = "stop" if (price < ENTRY) == (side == "compra") else "target"
            amounts = []
            for volume in range(1, 6):
                amounts.append(dict(volume=volume, net=_net_at_price(item, volume, price)))
            rows.append(dict(price=price, kind=kind, results=amounts, distance=abs(price - ENTRY)))
        levels[side] = rows
    return levels


def _protection(data, side, price, entry=ENTRY):
    direction = 1 if side == "compra" else -1
    if not all((data["stop"] - p) * direction < 0 < (data["target"] - p) * direction
               for p in (entry, price)):
        raise SimulationError("Confira o lado. Entrada e cotação precisam ficar entre stop e alvo.")
    return dict(stop=data["stop"], target=data["target"])


def _exit_plan(item, mark_event, stop, targets):
    from .partials import allocation
    if not item["open"] or item["pending"] or not mark_event:
        raise SimulationError("Aguarde a execução ou cancele o saldo de entrada. Use apenas posição confirmada.")
    if _managed(item):
        raise SimulationError("Preserve as saídas com gestão ativa até encerrar o saldo protegido.")
    individual = stop is None
    keys = {"price", "percent", "stop"} if individual else {"price", "percent"}
    if (not isinstance(targets, list) or not 1 <= len(targets) <= 5
            or any(not isinstance(t, dict) or set(t) != keys or
                   not valid_price(t["price"]) for t in targets)):
        raise SimulationError("Informe de um a cinco alvos com preço inteiro no intervalo de SIM.", 400)
    price = (mark_event["deal"] or mark_event["command"])["price"]
    sign = 1 if item["side"] == "compra" else -1
    previous = price
    for row in targets:
        if (row["price"] - previous) * sign <= 0:
            raise SimulationError("Os alvos precisam avançar a favor da posição, além da cotação.")
        limit = row["stop"] if individual else stop
        if not valid_price(limit):
            raise SimulationError("Cada stop deve ser um preço inteiro no intervalo de SIM.", 400)
        _protection(dict(stop=limit, target=row["price"]), item["side"], price, item.get("entry_price", ENTRY))
        previous = row["price"]
    try:
        amounts = allocation(item["open"], [t["percent"] for t in targets], step=1, minimum=1, maximum=5)
    except ValueError as exc:
        raise SimulationError(str(exc), 400) from None
    if individual:
        # Envelope conservador para leitores anteriores. O simulador verifica cada perna.
        stop = max((t["stop"] for t in targets), key=lambda value: sign * value)
    legs = [dict(t, number=n, volume=int(q), remaining=int(q))
            for n, (t, q) in enumerate(zip(targets, amounts), 1)]
    for leg in legs:
        leg["stop_net"] = _net_at_price(item, leg["volume"], leg.get("stop", stop))
        leg["target_net"] = _net_at_price(item, leg["volume"], leg["price"])
    # Estimativas da revisão armada, sem liberar a reserva conservadora diante de saltos.
    return dict(stop=stop, target=previous, legs=legs,
                estimate=dict(
                    volume=item["open"], fees=item["open"] * 2 * COMMISSION,
                    risk=item["open"] * item.get("risk_unit", UNIT_RISK),
                    at_stops=sum(t["stop_net"] for t in legs),
                    at_targets=sum(t["target_net"] for t in legs)))


def _preset_versions(events, data):
    """Os eventos da carteira são a biblioteca. Não se altera uma revisão já emitida."""
    for event in events:
        command = event["command"]
        if (command["action"] == "save_exit_preset" and command["scope"] == data["scope"]
                and command["name"].casefold() == data["name"].casefold()):
            yield event


def _save_exit_preset(events, data, item):
    versions = list(_preset_versions(events, data))
    if len(versions) + 1 != data["revision"] or versions and versions[0]["command"]["name"] != data["name"]:
        raise SimulationError("Confira o nome e a próxima revisão do preset nesta carteira.")
    seq = data["source_seq"]
    if seq > len(events):
        raise SimulationError("Plano de origem ausente.")
    source = events[seq - 1]["command"]
    if (source["action"] not in ("plan_stops", "plan_exits") or source["scope"] != data["scope"]
            or source["intent_id"] != item["intent_id"]):
        raise SimulationError("Escolha um plano de saídas confirmado nesta posição.")
    return "PRESET_SALVO", item, None


def _compile_exits(events, data, item, mark_event):
    if data["action"] != "apply_exit_preset":
        return _exit_plan(item, mark_event, data.get("stop"), data["targets"])
    saved = next((e for e in _preset_versions(events, data)
                  if e["command"]["revision"] == data["revision"] and e["command"]["name"] == data["name"]), None)
    if not saved:
        raise SimulationError("Revisão do preset ausente nesta carteira.")
    source = events[saved["command"]["source_seq"] - 1]
    if source["intent"]["side"] != item["side"]:
        raise SimulationError("O lado da posição diverge do preset.")
    # Copiar só os parâmetros de origem. O compilador verifica de novo cotação, saldo e custos.
    params = source["command"]
    plan = _exit_plan(item, mark_event, params.get("stop"), params["targets"])
    plan["preset"] = dict(name=data["name"], revision=data["revision"], source_seq=source["seq"], saved_seq=saved["seq"])
    return plan


def preview_exits(config_path, command):
    _validate(command)
    if command["action"] not in ("plan_exits", "plan_stops", "apply_exit_preset"):
        raise SimulationError("A prévia aceita somente um plano de saídas.", 400)
    result = run(config_path)
    if result["seq"] != command["expected_seq"] or not result["reconciled"]:
        raise SimulationError("Atualize a posição antes de conferir os alvos.")
    for item in result["intents"]:
        if item["intent_id"] == command["intent_id"] and item.get("scope", SCOPE) == command["scope"]:
            return _compile_exits(result["events"], command, item, _last_mark(result["events"]))
    raise SimulationError("Posição ausente nesta carteira.")


def _last_mark(events):
    if MARKET.get():
        return next((e for e in reversed(events) if e["state"] == "COTACAO"), None)
    return next((e for e in reversed(events) if e["deal"] or e["state"] == "COTACAO"), None)


class _MarketJournal(list):
    """Índices do diário verificado. A lista mantém a sequência completa e todos os preços."""
    def __init__(self, events):
        super().__init__(events)
        self.prices = []
        self.accounting = []
        self._quoted = False
        for event in events:
            self._index(event)

    def _index(self, event):
        quoted = event["state"] == "COTACAO"
        if quoted:
            self.prices.append(event["command"]["price"])
        # Entre efeitos no saldo, só a marca final altera o patrimônio
        # corrente. Manter a marca que precede cada execução e cada comando.
        pure = (quoted and not event["intent"] and not event["deal"] and
                event["command"]["action"] == "chart.quote" and event["command"]["scope"] == SCOPE
                and "deployment" not in event and "plan" not in event)
        if pure and self._quoted:
            self.accounting[-1] = event
        else:
            self.accounting.append(event)
        self._quoted = pure

    def append(self, event):
        super().append(event)
        self._index(event)


def _account_events(events):
    return events.accounting if isinstance(events, _MarketJournal) else events


def _limits(events):
    return {e["command"]["scope"]: e["command"]["limit"] for e in _account_events(events)
            if e["command"]["action"] == "wallet_limit"}


def _wallet_rules(events):
    return {e["command"]["scope"]: e["command"] for e in _account_events(events) if e["command"]["action"] == "wallet_rules"}


def _profiles(events):
    profiles = {}
    for event in _account_events(events):
        data = event["command"]
        if data["action"] == "wallet_create":
            profiles[data["scope"]] = {k: data[k] for k in ("name", "code", "magic", "capital", "color")}
        elif data["action"] == "wallet_archive":
            profiles[data["scope"]]["archived"] = True
    return profiles


def _profile_fields(data):
    if (not isinstance(data["name"], str) or not data["name"].isprintable()
            or not 1 <= len(data["name"]) <= 48 or data["name"].strip() != data["name"]):
        raise SimulationError("Use um nome de 1 a 48 caracteres sem espaços nas extremidades.", 400)
    if not isinstance(data["code"], str) or not re.fullmatch("[A-Z][A-Z0-9]{0,7}", data["code"]):
        raise SimulationError("Use de 1 a 8 letras maiúsculas ou dígitos, começando por letra.", 400)
    if not isinstance(data["color"], str) or not re.fullmatch("#[0-9a-fA-F]{6}", data["color"]):
        raise SimulationError("Cor inválida para a carteira simulada.", 400)
    if type(data["magic"]) is not int or not 1 <= data["magic"] <= 2147483647:
        raise SimulationError("O magic de SIM deve ser um inteiro positivo até 2147483647.", 400)
    if data["capital"] is not None and (type(data["capital"]) is not int or data["capital"] <= 0):
        raise SimulationError("Informe capital inicial inteiro positivo ou deixe em branco.", 400)


def _profile_action(data, profiles, items):
    scope = data["scope"]
    own = [item for item in items.values() if item.get("scope", SCOPE) == scope]
    if data["action"] == "wallet_archive":
        if scope not in profiles:
            raise SimulationError("A carteira ainda não tem identificação própria.")
        if any(item["open"] or item["pending"] for item in own):
            raise SimulationError("Encerre o saldo aberto e cancele as pendências antes de arquivar.")
        return "CARTEIRA_ARQUIVADA", None, None
    if scope in profiles or own:
        raise SimulationError("A identidade não pode ser atribuída sobre uma carteira com histórico.")
    for profile in profiles.values():
        if profile["magic"] == data["magic"]:
            raise SimulationError("O magic já está reservado por outra carteira da simulação.")
        if profile["code"] == data["code"] or profile["name"].casefold() == data["name"].casefold():
            raise SimulationError("Nome ou sigla em uso na simulação.")
    assigned = sum(p["capital"] or 0 for p in profiles.values())
    if assigned + (data["capital"] or 0) > CAPITAL:
        raise SimulationError("A soma do capital inicial informado excede o capital da conta simulada.")
    return "CARTEIRA_CRIADA", None, None


def _wallet_usage(items, scope):
    active = [i for i in items.values() if i.get("scope", SCOPE) == scope and (i["pending"] or i["open"])]
    return sum(i["pending"] + i["open"] for i in active), any(i.get("protection", {}).get("stop") is None for i in active)


def _check_wallet_rules(items, scope, rule, *, changing=False):
    used, unprotected = _wallet_usage(items, scope)
    if used > rule["max_volume"]:
        raise SimulationError(f"O volume conjunto de pendências e posições seria {used}. "
                              f"Máximo da carteira simulada {rule['max_volume']}.")
    if rule["require_stop"] and unprotected:
        if changing:
            raise SimulationError("Há pendência ou posição sem proteção nesta carteira simulada.")
        raise SimulationError("Esta carteira tem stop obrigatório. Proteja desde a primeira execução.")


def _wallet_balance(items, deals, day, scope, limit):
    own = {uid: item for uid, item in items.items() if item.get("scope", SCOPE) == scope}
    spent = _daily_loss((d for d in deals if d["intent_id"] in own), day)
    return limit - spent - sum(_risk(own.values()))


def _managed(item):
    return any(leg["remaining"] and leg.get("management") for leg in item.get("protection", {}).get("legs", []))


def _managed_leg(item, number):
    leg = next((leg for leg in item.get("protection", {}).get("legs", [])
                if leg["number"] == number and leg["remaining"]), None)
    if not leg or "stop" not in leg or item["pending"]:
        raise SimulationError("A gestão exige saldo aberto e um stop individual na saída.")
    return leg


def _replace_legs(item, legs):
    plan = dict(item["protection"], legs=legs)
    if "stop" in legs[0]:
        sign = 1 if item["side"] == "compra" else -1
        plan["stop"] = max((leg["stop"] for leg in legs if leg["remaining"]), key=lambda level: sign * level)
    item["protection"] = plan


def _replace_leg(item, updated):
    # As revisões anteriores compartilham a lista até a primeira alteração.
    _replace_legs(item, [updated if leg["number"] == updated["number"] else leg
                         for leg in item["protection"]["legs"]])


def _manage_leg(item, data, mark_event):
    leg = _managed_leg(item, data["leg_number"])
    if leg.get("management"):
        raise SimulationError("A saída já tem gestão ativa. Preserve o stop vigente.")
    sign = 1 if item["side"] == "compra" else -1
    mark = (mark_event["deal"] or mark_event["command"])["price"]
    entry = item.get("entry_price", ENTRY)
    until = sign * (leg["price"] - entry)
    rules = {}
    for name, fields in (("breakeven", {"trigger", "lock"}), ("trailing", {"trigger", "distance", "step"})):
        rule = data[name]
        if rule is None:
            continue
        if (not isinstance(rule, dict) or set(rule) != fields
                or any(type(v) is not int or not (0 if k == "lock" else 1) <= v <= MAX_PRICE - ENTRY
                       for k, v in rule.items())):
            raise SimulationError("Use pontos inteiros de 1 a 10 na gestão. A trava permite zero.", 400)
        if not sign * (mark - entry) < rule["trigger"] < until:
            raise SimulationError("O gatilho deve ficar além da cotação atual e antes do alvo.")
        if name == "breakeven" and rule["lock"] >= rule["trigger"]:
            raise SimulationError("A trava deve ser menor que o gatilho do breakeven.", 400)
        rules[name] = rule
    if not rules:
        raise SimulationError("Escolha breakeven ou trailing para a saída.", 400)
    _replace_leg(item, dict(leg, management=rules))


def _tightening(leg, sign, price, entry=ENTRY):
    """Pontos de SIM desde a entrada. A grade de passos começa no disparo do trailing."""
    gain = (price - entry) * sign
    best = (leg["stop"] - entry) * sign
    reason = None
    rules = leg.get("management", {})
    be = rules.get("breakeven")
    if be and gain >= be["trigger"] and be["lock"] > best:
        best, reason = be["lock"], "breakeven"
    trail = rules.get("trailing")
    if trail and gain >= trail["trigger"]:
        level = gain - (gain - trail["trigger"]) % trail["step"] - trail["distance"]
        if level > best:
            best, reason = level, "trailing"
    if reason:
        return dict(previous=leg["stop"], stop=entry + best * sign, reason=reason)


def _transition(db, data, items, deals, halted, seq, now, mark_event, limits, rules, profiles, leg_number, events, *, starting=None, grid=None):
    action = data["action"]
    # O estado de bloqueio é reconhecido também pela versão anterior.
    if action in ("block_delivery", "halt"):
        return "BLOQUEADA", None, None
    uncertain = next((i for i in items.values() if i["state"] == "INCERTA"), None)
    if uncertain and (action != "reconcile" or uncertain["intent_id"] != data.get("intent_id")):
        raise SimulationError("Confirmação incerta. Confira o recibo antes de prosseguir.")
    scope = data["scope"]
    profile = profiles.get(scope)
    if profile and profile.get("archived") and action not in ACCOUNT_ACTIONS:
        raise SimulationError("Carteira arquivada. Consulte os recibos preservados.")
    if action in ("wallet_create", "wallet_archive"):
        from .simulation_robots import check_wallet
        check_wallet(data, events)
        return _profile_action(data, profiles, items)
    if action == "wallet_rules":
        current = rules.get(scope, {})
        if (current.get("max_volume", 5), current.get("require_stop", False)) == (data["max_volume"], data["require_stop"]):
            raise SimulationError("A carteira já tem estas regras.")
        _check_wallet_rules(items, scope, data, changing=True)
        return "REGRAS_DEFINIDAS", None, None
    if action == "wallet_limit":
        if data["limit"] == limits.get(scope, LIMIT):
            raise SimulationError("O limite da carteira já tem esse valor.")
        if _wallet_balance(items, deals, now // DAY_MS, scope, data["limit"]) < 0:
            raise SimulationError("O limite da carteira deve cobrir perdas do dia, reservas e posições.")
        return "LIMITE_DEFINIDO", None, None
    if action in ("mark", "chart.quote"):
        if action == "mark" and not any(i["open"] or (i.get("chart") and i["pending"]) for i in items.values()):
            raise SimulationError("Não há posição simulada para marcar.")
        return "COTACAO", None, None
    if action == "resume":
        return "LIBERADA", None, None
    if action.startswith("chart."):
        from .chart_orders import transition
        return transition(data, items, deals, halted, seq, now, mark_event, limits, rules, profiles, events, grid=grid)
    owner = None
    if action in ("robot.reserve", "robot.start_reserved"):
        from .simulation_robots import admit, snapshots
        # A reserva inicial não é aceite. O aceite verifica a confirmação de atividade.
        owner = starting or admit(snapshots(events), data["deployment_id"], scope, now)
        if any(i.get("deployment_id") == data["deployment_id"] and (i["open"] or i["pending"])
               for i in items.values()):
            raise SimulationError("O roteiro de SIM admite uma unidade por Expert. Confira a posição anterior.")
        data = {**data, **owner["inputs"]}
        action = "reserve"
    if halted and action in ("reserve", "amend", "accept", "fill", "lose_ack"):
        raise SimulationError("Novas entradas estão bloqueadas na simulação.")
    spent = _daily_loss(deals, now // DAY_MS)
    if action in ("accept", "fill", "lose_ack") and scope in rules:
        _check_wallet_rules(items, scope, rules[scope])
    if action in ("accept", "fill", "lose_ack") and spent + sum(_risk(items.values())) > LIMIT:
        raise SimulationError("Limite diário excedido. Cancele o saldo pendente antes de prosseguir.")
    uid = data["intent_id"]
    item = items.get(uid)
    if item and item.get("scope", SCOPE) != data["scope"]:
        raise SimulationError("Intenção de outra carteira simulada.")
    if item and item.get("deployment_id") and action in ("accept", "fill", "lose_ack", "amend"):
        from .simulation_robots import admit, snapshots
        admit(snapshots(events), item["deployment_id"], scope, now)
        if action == "amend":
            raise SimulationError("Volume fixo na revisão do Expert simulado.")
    qty = data.get("volume")
    if item and item.get("chart") and action in ("accept", "reject", "amend", "fill", "lose_ack", "protect"):
        raise SimulationError("Use os níveis do gráfico. A execução depende da cotação de SIM.")
    if action == "reserve":
        from .chart_orders import check_owner
        check_owner(items, "hedging", scope, data["side"])
        if item:
            raise SimulationError("A intenção já existe. Consulte o diário.")
        item = dict(intent_id=uid, side=data["side"], pending=qty, open=0, filled=0,
                    expires_at=now + 5000, state="GRAVADA", order=None, position_id=seq)
        if owner:
            item.update(magic=owner["magic"], deployment_id=owner["deployment_id"], inputs_sha=owner["inputs_sha"])
            # A avaliação só explica a revisão que o operador viu. A admissão é sempre recalculada.
            previous = events[-1]
            decision = previous.get("decision")
            if (decision and decision["eligible"] and decision["inputs_sha"] == owner["inputs_sha"]
                    and previous["command"]["deployment_id"] == owner["deployment_id"]
                    and previous["command"]["scope"] == scope and previous["time_msc"] // DAY_MS == now // DAY_MS):
                item["decision_id"] = previous["command"]["request_id"]
        elif profile:
            item["magic"] = profile["magic"]
        if data["scope"] != SCOPE:
            item["scope"] = data["scope"]
        if "stop" in data:
            item["protection"] = _protection(data, item["side"], ENTRY)
        items[uid] = item
    elif not item:
        raise SimulationError("Intenção desconhecida.")
    elif action == "save_exit_preset":
        return _save_exit_preset(events, data, item)
    elif action in ("plan_exits", "plan_stops", "apply_exit_preset"):
        item["protection"] = _compile_exits(events, data, item, mark_event)
        return "PROTEGIDA", item, None
    elif action == "protect":
        if item.get("protection", {}).get("legs"):
            raise SimulationError("Confira novamente o plano de saídas.")
        if not item["open"] or item["pending"] or not mark_event:
            raise SimulationError("Proteção exige posição aberta sem saldo pendente.")
        price = (mark_event["deal"] or mark_event["command"])["price"]
        item["protection"] = _protection(data, item["side"], price)
        return "PROTEGIDA", item, None
    elif action == "manage_leg":
        _manage_leg(item, data, mark_event)
        return "GESTAO_ATIVA", item, None
    elif action == "tighten_stop":
        # Comando interno. Não consta de FIELDS e nunca é aceito na API.
        leg = _managed_leg(item, leg_number)
        price = (mark_event["deal"] or mark_event["command"])["price"]
        change = _tightening(leg, 1 if item["side"] == "compra" else -1, price, item.get("entry_price", ENTRY))
        if not change or data["change"] != change:
            raise SimulationError("Ajuste de stop divergente da cotação.")
        net = _net_at_price(item, leg["volume"], change["stop"])
        _replace_leg(item, dict(leg, stop=change["stop"], stop_net=net))
        return "STOP_AJUSTADO", item, None
    elif action == "exit_leg":
        legs = item.get("protection", {}).get("legs", [])
        remaining = next((leg["remaining"] for leg in legs if leg["number"] == leg_number), 0)
        if not remaining or not mark_event or item["pending"] or remaining > item["open"]:
            raise SimulationError("Saída sem saldo disponível nesta posição. Confira o plano vigente.")
        price = (mark_event["deal"] or mark_event["command"])["price"]
        return _closed(item, _deal(item, remaining, now, seq, len(deals) + 1, price), leg_number)
    elif action in ("exit", "lose_exit_ack") and 0 < qty <= item["open"] and not item["pending"]:
        deal = _deal(item, qty, now, seq, len(deals) + 1, data["price"])
        if action == "exit":
            return _closed(item, deal, leg_number)
        item["exit_price"] = data["price"]
        return _unconfirmed(db, item, deal, seq)
    elif action == "reconcile" and item["state"] == "INCERTA":
        row = db.execute("SELECT payload FROM receipts WHERE intent_id=? AND seq=?",
                         (uid, item["receipt_seq"])).fetchone()
        if not row:
            raise SimulationError("Sem prova de execução. A intenção continua incerta.")
        deal = json.loads(row[0])
        if deal != _deal(item, item["receipt_volume"], item["receipt_time"], item["receipt_seq"],
                         len(deals) + 1, item.get("exit_price")):
            raise SimulationError("Recibo divergente. A intenção continua incerta.")
        if "exit_price" in item:
            del item["exit_price"]
            return _closed(item, deal)
        return _filled(item, deal)
    elif item["state"] not in PENDING:
        raise SimulationError("Ação incompatível com a situação da intenção.")
    elif action == "cancel":
        item.update(state="CANCELADA", pending=0)
    elif action == "expire":
        # O temporizador do cliente não decide a situação financeira. O serviço
        # confirma o prazo com seu próprio relógio e nunca executa uma entrada.
        if item["state"] != "GRAVADA" or item.get("chart") or now < item["expires_at"]:
            raise SimulationError("Prazo ainda não confirmado como encerrado. Releia o diário.")
        item.update(state="EXPIRADA", pending=0)
    elif item["state"] == "GRAVADA" and action in ("accept", "reject"):
        if now >= item["expires_at"]:
            item.update(state="EXPIRADA", pending=0)
        elif action == "reject":
            item.update(state="RECUSADA", pending=0)
        else:
            item.update(state="ACEITA", order=seq)
    elif item["state"] == "ACEITA" and action == "amend":
        item["pending"] = qty
    elif item["state"] in ("ACEITA", "PARCIAL") and action in ("fill", "lose_ack") and qty <= item["pending"]:
        deal = _deal(item, qty, now, seq, len(deals) + 1)
        if action == "fill":
            return _filled(item, deal)
        return _unconfirmed(db, item, deal, seq)
    else:
        raise SimulationError("Transição ou volume incompatível com o saldo da intenção.")
    if not item["pending"] and not item["open"]:
        item.pop("protection", None)
    if action in ("reserve", "amend"):
        _admit_volume(items, deals, scope, now, spent, rules, limits)
    return item["state"], item, None


def _admit_volume(items, deals, scope, now, spent, rules, limits):
    reserved, exposure = _risk(items.values())
    if scope in rules:
        _check_wallet_rules(items, scope, rules[scope])
    if spent + reserved + exposure > LIMIT:
        raise SimulationError(f"A reserva ultrapassa o limite conjunto da carteira simulada. "
                              f"Perdas {spent}, reserva {reserved}, exposição {exposure}, limite {LIMIT}.")
    if (scope in limits
            and _wallet_balance(items, deals, now // DAY_MS, scope, limits[scope]) < 0):
        raise SimulationError("A reserva ultrapassa o limite da carteira simulada.")


def _check_activation(robot, items, deals, events, now):
    # Não duplicar o compromisso da intenção já existente ao retomar um roteiro pausado.
    if any(i.get("deployment_id") == robot["deployment_id"] and (i["pending"] or i["open"])
           for i in items.values()):
        return
    scope = robot["scope"]
    projected = items.copy()
    projected[None] = dict(scope=scope, pending=robot["inputs"]["volume"], open=0,
                           protection=robot["inputs"])
    _admit_volume(projected, deals, scope, now, _daily_loss(deals, now // DAY_MS),
                  _wallet_rules(events), _limits(events))


def _unconfirmed(db, item, deal, seq):
    db.execute("INSERT INTO receipts VALUES (?,?,?)", (item["intent_id"], seq, json.dumps(deal)))
    item.update(state="INCERTA", receipt_seq=seq, receipt_time=deal["time_msc"], receipt_volume=deal["volume"])
    return item["state"], item, None


def _closed(item, deal, leg_number=None):
    if leg_number is not None:
        levels = item.get("protection", {}).get("legs", [])
        if not any(t["number"] == leg_number and t["remaining"] == deal["volume"] for t in levels):
            raise SimulationError("Saldo do alvo incompatível com a saída.")
    item["open"] -= deal["volume"]
    if not item["open"]:
        item.pop("protection", None)
    elif item.get("protection", {}).get("legs"):
        # Também em uma saída manual ou recuperada, consumir primeiro os alvos mais próximos.
        # Reconstruir a lista para preservar os cortes de eventos anteriores.
        legs = []
        debit = deal["volume"]
        for leg in item["protection"]["legs"]:
            amount = min(debit, leg["remaining"]) if leg_number in (None, leg["number"]) else 0
            legs.append(dict(leg, remaining=leg["remaining"] - amount))
            debit -= amount
        if debit or sum(leg["remaining"] for leg in legs) != item["open"]:
            raise SimulationError("Volume restante incompatível com a posição.")
        _replace_legs(item, legs)
    item["state"] = "SAIDA_PARCIAL" if item["open"] else "ENCERRADA"
    return item["state"], item, deal


def _filled(item, deal):
    qty = deal["volume"]
    item["pending"] -= qty
    item["open"] += qty
    item["filled"] += qty
    item["state"] = "PARCIAL" if item["pending"] else "EXECUTADA"
    return item["state"], item, deal


def _snapshot(events):
    items, deals, halted = {}, [], False
    for event in _account_events(events):
        item = event["intent"]
        if item:
            items[item["intent_id"]] = item.copy()
        elif event["state"] in ("BLOQUEADA", "LIBERADA"):
            halted = event["state"] == "BLOQUEADA"
        if event["deal"]:
            deals.append(event["deal"])
    return items, deals, halted


def _valuation(events, items, reserved, exposure, realized, perf):
    # O contrato SIM negocia em unidades inteiras. A última execução (ou
    # marcação explícita) vale para todas as posições do mesmo instrumento.
    last = _last_mark(events)
    mark = (last["deal"] or last["command"])["price"] if last else None
    certain = all(i["state"] != "INCERTA" for i in items)
    balance = CAPITAL + realized
    projected = {op["position_id"]: op["open_volume"] for op in perf["open"]}
    for item in items:
        if projected.pop(item["position_id"], 0) != item["open"]:
            raise SimulationError("Volume divergente entre o diário e a posição projetada.")
        item["floating"] = None
        if certain and item["open"]:
            liquidation = MARKET.get()["ask"] if MARKET.get() and item["side"] == "venda" else mark
            item["floating"] = (liquidation - item.get("entry_price", ENTRY)) * item["open"] * (1 if item["side"] == "compra" else -1)
    if projected:
        raise SimulationError("Posição simulada sem intenção correspondente.")
    floating = sum(i["floating"] or 0 for i in items) if certain else None
    return dict(reconciled=certain, realized=realized, balance=balance, mark=mark,
                marked_at=last["time_msc"] if last else None, floating=floating,
                equity=balance + floating if certain else None, remaining=LIMIT - reserved - exposure)


def _confirmed_curve(events):
    """Conferência independente por fluxo de caixa e saldo assinado de SIM."""
    cash, units, basis = CAPITAL, 0, 0
    short, quote = 0, None
    points = [dict(seq=0, equity=CAPITAL, balance=CAPITAL, mark=None)]
    for event in events:
        deal = event["deal"]
        if deal:
            signed = deal["volume"] * (1 if deal["type"] == 0 else -1)
            units += signed
            basis += signed * event["intent"].get("entry_price", ENTRY)
            cash += deal["commission"] - signed * deal["price"]
            mark = deal["price"]
        elif event["state"] == "COTACAO":
            mark = event["command"]["price"]
        else:
            continue
        spread_cost = 0
        if MARKET.get():
            if event["state"] == "COTACAO":
                quote = event["command"]["quote"]
            if deal and event["intent"]["side"] == "venda":
                short -= signed
            mark = quote["bid"]
            spread_cost = short * (quote["ask"] - mark)
        points.append(dict(seq=event["seq"], equity=cash + units * mark - spread_cost,
                           balance=cash + basis, mark=mark))
    return points


def _previews(available, enabled):
    # Mesmo contrato e limite da transação. A prévia não consome reserva.
    return [dict(volume=n, reservation=n * UNIT_RISK, risk_pct=n * UNIT_RISK * 100 / CAPITAL,
                 fees=2 * COMMISSION * n, remaining=available - n * UNIT_RISK,
                 allowed=enabled and n * UNIT_RISK <= available) for n in range(1, 6)]


def _digest(result):
    payload = json.dumps(result, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _portfolios(items, deals, day, reconciled):
    """Duas carteiras fictícias na mesma conta. Sem duplicar capital nem saldo elegível."""
    rows = []
    for index, scope in enumerate(PORTFOLIOS, 1):
        own = {uid: item for uid, item in items.items() if item.get("scope", SCOPE) == scope}
        leg = [deal for deal in deals if deal["intent_id"] in own]
        reserved, exposed = _risk(own.values())
        rows.append(dict(wallet=index, scope=scope, reserved=reserved, exposure=exposed,
                         daily_loss=_daily_loss(leg, day),
                         realized=sum(d["profit"] + d["commission"] for d in leg),
                         floating=sum(i["floating"] or 0 for i in own.values()) if reconciled else None))
    return rows


def _cash_days(deals, calendar, balance):
    """Fluxo por negócio confirmado em SIM, independente do dia de fechamento da posição."""
    rows = {}
    for deal in deals:
        day = projection.server_date(deal["time"])
        row = rows.setdefault(day, dict(date=day, gross=0, commissions=0, cash=0, closed=0, loss=0, tickets=[]))
        row["gross"] += deal["profit"]
        row["commissions"] += deal["commission"]
        row["tickets"].append(deal["ticket"])
        row["loss"] += _daily_loss((deal,), deal["time_msc"] // DAY_MS)
    for day in calendar["days"]:
        if day["date"] not in rows:
            raise SimulationError("Dia de encerramento sem negócio confirmado.")
        rows[day["date"]]["closed"] = day["net"]
    running = CAPITAL
    for key in sorted(rows):
        row = rows[key]
        row["cash"] = row["gross"] + row["commissions"]
        running += row["cash"]
        row["balance"] = running
    if running != balance:
        raise SimulationError("Saldo diário divergente dos negócios simulados.")
    return [rows[key] for key in sorted(rows)]


def _result(events, *, cut=None, defer_digest=False):
    items, deals, halted = _snapshot(events)
    reserved, exposure = _risk(items.values())
    ops = projection.operations(deals)
    perf = projection.performance(ops)
    calendar = projection.calendar(ops)
    realized = sum(d["profit"] + d["commission"] for d in deals)
    if (sum(o["realized"] for o in ops) != realized or perf["incomplete_count"]
            or sum(d["net"] for d in calendar["days"]) != perf["summary"].get("net", 0)):
        raise SimulationError("Divergência na projeção dos negócios simulados.")
    valuation = _valuation(events, list(items.values()), reserved, exposure, realized, perf)
    # Só a resposta interna de marcação consome o patrimônio final sem a
    # curva. Recibos, cortes e dossiês usam a série original ponto a ponto.
    passive = defer_digest and MARKET.get() and not cut
    curve = _confirmed_curve(_account_events(events) if passive else events)
    if (curve[-1]["balance"] != valuation["balance"]
            or valuation["reconciled"] and curve[-1]["equity"] != valuation["equity"]):
        raise SimulationError("Fluxo de caixa divergente dos negócios confirmados.")
    enabled = valuation["reconciled"] and not halted
    result = dict(environment="SIMULACAO", scope=SCOPE, seq=len(events), events=events,
                halted=halted, intents=list(items.values()), deals=deals, performance=perf, calendar=calendar,
                reserved=reserved, exposure=exposure, risk_limit=LIMIT, unit_risk=UNIT_RISK,
                **valuation, equity_curve=curve, capital=CAPITAL, entry=ENTRY, commission=COMMISSION,
                min_price=MIN_PRICE, max_price=MAX_PRICE)
    if any("deployment" in event for event in _account_events(events)):
        from .simulation_robots import snapshots
        result["deployments"] = list(snapshots(_account_events(events)).values())
        pending = [r["deployment_id"] for r in result["deployments"] if r["state"] == "RECONCILIANDO"]
        if pending:
            enabled = False
            result["pending_ownership"] = pending
    # Preserva dossiês de antes do orçamento diário, sem aplicar suas prévias a comandos.
    if cut and len(cut) == 2:
        legacy = {**result, "previews": _previews(valuation["remaining"], enabled)}
        if _digest(legacy) == cut[1]:
            return {**legacy, "digest": cut[1]}
    last_day = events[-1]["time_msc"] // DAY_MS if events else 0
    today = last_day if MARKET.get() else time.time_ns() // 1_000_000 // DAY_MS
    day = max(today, last_day)
    if cut:
        day = cut[2] if len(cut) == 3 else last_day
    if not last_day <= day <= max(today, last_day):
        raise SimulationError("Dia de risco fora do período da simulação.")
    spent = _daily_loss(deals, day)
    remaining = max(0, LIMIT - reserved - exposure - spent)
    result.update(risk_day=day, daily_loss=spent, remaining=remaining,
                  previews=_previews(remaining, enabled))
    # Dossiês já emitidos sem prévias de alteração devem conservar o mesmo hash.
    if cut and _digest(result) == cut[1]:
        return {**result, "digest": cut[1]}
    limits = _limits(events)
    rules = _wallet_rules(events)
    usage = {s: _wallet_usage(items, s) for s in PORTFOLIOS} if rules else {}
    committed = {scope: -_wallet_balance(items, deals, day, scope, 0) for scope in PORTFOLIOS}
    balances = {scope: cap - committed[scope] for scope, cap in limits.items()}
    if any(value < 0 for value in balances.values()):
        raise SimulationError("Saldo abaixo do limite da carteira. Confira os eventos simulados.")
    amendments = {}
    for uid, item in items.items():
        if item["state"] != "ACEITA":
            continue
        # Somente a reserva desta pendência é substituída pela nova quantidade.
        account_free = LIMIT - spent - reserved - exposure
        available = min(account_free, balances.get(item.get("scope", SCOPE), LIMIT)) + item["pending"] * UNIT_RISK
        options = _previews(available, enabled)
        scope = item.get("scope", SCOPE)
        for row in options:
            if scope in rules and usage[scope][0] - item["pending"] + row["volume"] > rules[scope]["max_volume"]:
                row.update(allowed=False, reason="Volume acima do máximo da carteira.")
            if row["volume"] == item["pending"]:
                row["allowed"] = False
        amendments[uid] = options
    if amendments:
        result["amendments"] = amendments
    multiple = any(e["command"]["scope"] == PORTFOLIOS[1] for e in _account_events(events))
    profiles = _profiles(events)
    # O magic não nulo foi reservado exclusivamente para esta boleta manual de SIM.
    by_magic = {profile["magic"]: profile for profile in profiles.values()}
    for record in perf["ranking"]:
        who = by_magic.get(record["magic"])
        if who:
            record.update(origin="manual", label=f"{who['code']} · {who['name']}")
    if multiple or limits or rules or profiles:
        result["scope"] = ACCOUNT if multiple else SCOPE
        rows = _portfolios(items, deals, day, valuation["reconciled"])
        for key in ("exposure", "reserved", "daily_loss", "realized", "floating"):
            if result[key] is not None and sum(row[key] for row in rows) != result[key]:
                raise SimulationError("Saldo das carteiras divergente do total da conta simulada.")
        if limits or rules or profiles:
            for row in rows:
                scope = row["scope"]
                available = min(remaining, balances.get(scope, LIMIT))
                row.update(limit=limits.get(scope, LIMIT), available=available,
                           previews=_previews(available, enabled))
                if scope in profiles:
                    profile = profiles[scope]
                    capital = profile["capital"]
                    archived = profile.get("archived", False)
                    pct = 100 * row["realized"] / capital if capital and valuation["reconciled"] else None
                    row.update(profile=profile, archived=archived, return_pct=pct)
                    for preview in row["previews"]:
                        if archived:
                            preview.update(allowed=False, reason="Carteira arquivada.")
                        if capital:
                            preview["wallet_risk_pct"] = 100 * preview["reservation"] / capital
                if rules:
                    used, unprotected = usage[scope]
                    rule = rules.get(scope, {})
                    row.update(max_volume=rule.get("max_volume", 5), require_stop=rule.get("require_stop", False),
                               volume_used=used, unprotected=unprotected)
                    for preview in row["previews"]:
                        if used + preview["volume"] > row["max_volume"]:
                            preview.update(allowed=False, reason="Volume acima do máximo da carteira.")
            result["previews"] = rows[0]["previews"]
        result["portfolios"] = rows
    if cut and _digest(result) == cut[1]:
        return {**result, "digest": cut[1]}
    result["wallet_commitments"] = committed
    # Recibos emitidos antes da abertura de caixa por dia mantêm o conteúdo original.
    if cut and _digest(result) == cut[1]:
        return {**result, "digest": cut[1]}
    result["cash_days"] = _cash_days(deals, calendar, valuation["balance"])
    if any(i.get("chart") for i in items.values()):
        from .chart_orders import consolidated
        result["net_position"] = consolidated(items)
    # Até aqui é possível conferir o dossiê anterior às prévias detalhadas de alteração.
    if cut and amendments and _digest(result) == cut[1]:
        return {**result, "digest": cut[1]}
    for uid, choices in amendments.items():
        item = items[uid]
        capital = profiles.get(item.get("scope", SCOPE), {}).get("capital")
        plan = item.get("protection")
        for option in choices:
            if capital:
                option["wallet_risk_pct"] = 100 * option["reservation"] / capital
            if plan:
                option["protection"] = dict(
                    stop_distance=abs(plan["stop"] - ENTRY), target_distance=abs(plan["target"] - ENTRY),
                    stop_net=_net_at_price(item, option["volume"], plan["stop"]),
                    target_net=_net_at_price(item, option["volume"], plan["target"]))
    # O hash do dossiê completo é sob demanda na marcação passiva do gráfico.
    # Os selos de cada registro, a reconciliação e os cortes continuam obrigatórios.
    result["digest"] = None if passive else _digest(result)
    return result


def _fingerprint(seq, request_id, payload):
    return hashlib.sha256(f"{seq}\n{request_id}\n{payload}".encode()).hexdigest()


def _read_journal(db, *, after=0, through=2**63 - 1, limit=-1, migrate=False):
    """Verificação local contra corrupção acidental. Não é uma assinatura externa."""
    sealed = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='journal_checks'").fetchone()
    end = db.execute("SELECT COALESCE(MAX(seq),0) FROM journal").fetchone()[0]
    if sealed:
        last = db.execute("SELECT COALESCE(MAX(seq),0) FROM journal_checks").fetchone()[0]
        if last != end:
            raise SimulationError("Lacuna no fim do diário simulado. Verifique a cópia de recuperação.")
    elif migrate:
        # Bases anteriores recebem a primeira referência na próxima ação válida.
        # A migração e o novo evento pertencem à mesma transação.
        db.execute("CREATE TABLE journal_checks (seq INTEGER PRIMARY KEY, digest TEXT NOT NULL)")
    select = ("SELECT j.seq,j.request_id,j.payload,c.digest FROM journal j "
              "LEFT JOIN journal_checks c ON c.seq=j.seq" if sealed else
              "SELECT j.seq,j.request_id,j.payload,NULL FROM journal j")
    rows = db.execute(select + " WHERE j.seq>? AND j.seq<=? ORDER BY j.seq LIMIT ?", (after, through, limit))
    events = []
    for index, (seq, request_id, payload, digest) in enumerate(rows, after + 1):
        if seq != index:
            raise SimulationError("Lacuna na sequência do diário simulado.")
        try:
            event = json.loads(payload)
            command = event["command"]
            if (event["seq"] != seq or command["request_id"] != request_id or command["scope"] not in (*PORTFOLIOS, ACCOUNT)
                    or not isinstance(payload, str)):
                raise ValueError
        except (KeyError, TypeError, ValueError):
            raise SimulationError("Identidade ou conteúdo divergente no diário simulado.") from None
        reference = _fingerprint(seq, request_id, payload)
        if sealed and reference != digest:
            raise SimulationError("Conteúdo divergente no diário simulado. Verifique a cópia de recuperação.")
        if migrate and not sealed:
            db.execute("INSERT INTO journal_checks VALUES (?,?)", (seq, reference))
        events.append(event)
    return events


def service_clock():
    """Relógio do diário, fora do conteúdo e do hash de fotografias."""
    return time.time_ns() // 1_000_000


def run(config_path, command=None, *, cut=None):
    """O arquivo fica ao lado da configuração resolvida, independente da base habitual."""
    path = Path(config_path).resolve().with_suffix(".plus-simulation.sqlite3")
    if cut is not None and (command is not None or not 1 <= cut[0] < 2**63):
        raise SimulationError("Corte de simulação inválido.", 400)
    if command is not None:
        _validate(command)
    if path.is_symlink():
        raise SimulationError("O diário de simulação não pode ser um link.")
    if command is None and not path.exists():
        if cut is not None:
            raise SimulationError("Diário do dossiê indisponível.")
        return _result([])
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("BEGIN IMMEDIATE" if command is not None else "BEGIN")
        if command is not None:
            # Um primeiro comando recusado não pode deixar um arquivo sem schema.
            if db.execute("PRAGMA application_id").fetchone()[0] == 0:
                if db.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone():
                    raise SimulationError("O arquivo pertence a outra base.")
                db.execute("PRAGMA application_id = 0x53494D31")
            if db.execute("PRAGMA application_id").fetchone()[0] != 0x53494D31:
                raise SimulationError("Arquivo incompatível com o simulador.")
            db.execute("CREATE TABLE IF NOT EXISTS journal (seq INTEGER PRIMARY KEY, request_id TEXT UNIQUE, "
                       "payload TEXT NOT NULL)")
            db.execute("CREATE TABLE IF NOT EXISTS receipts (intent_id TEXT, seq INTEGER, payload TEXT NOT NULL, "
                       "PRIMARY KEY (intent_id,seq))")
            db.commit()
            db.execute("BEGIN IMMEDIATE")
        if db.execute("PRAGMA application_id").fetchone()[0] != 0x53494D31:
            raise SimulationError("O arquivo não contém o diário do simulador.")
        events = _read_journal(db, through=cut[0] if cut else 2**63 - 1, migrate=command is not None)
        if cut is not None:
            snapshot = _result(events, cut=cut)
            if (len(events), snapshot["digest"]) != cut[:2]:
                raise SimulationError("A revisão ou o conteúdo do dossiê diverge do corte solicitado.")
            return snapshot
        if command is not None:
            request_id = command["request_id"]
            previous = next((e for e in events if e["command"]["request_id"] == request_id), None)
            if previous:
                if _digest(previous["command"]) != _digest(command):
                    raise SimulationError("Identificador reutilizado com dados diferentes.")
                return _result(events)
            # A decisão e a chegada tardia concorrem pelo mesmo BEGIN IMMEDIATE.
            # Um bloqueio não pode apagar ou mudar um pedido já confirmado.
            blocked = {e["command"]["blocked_id"] for e in events if e["command"]["action"] == "block_delivery"}
            if request_id in blocked:
                raise SimulationError("Pedido com entrega bloqueada. Consulte o diário.")
            if command["action"] == "block_delivery":
                uid = command["blocked_id"]
                if uid in blocked or any(e["command"]["request_id"] == uid for e in events):
                    raise SimulationError("Pedido já registrado. Releia o diário.")
            if command["expected_seq"] != len(events):
                raise SimulationError("A simulação mudou. Releia o diário antes de confirmar.")
            now = service_clock()
            if events and now < events[-1]["time_msc"]:
                raise SimulationError("Relógio anterior ao último evento. Confira a hora do sistema.")
            if command["action"] in ENTRY_ACTIONS or (command["action"] == "chart.move" and
                    _snapshot(events)[0].get(command["intent_id"], {}).get("pending")):
                from .simulation_robots import snapshots
                if any(r["state"] == "RECONCILIANDO" for r in snapshots(events).values()):
                    raise SimulationError("Confira a posse de todos os Experts da conta antes de admitir entradas.")
            if command["action"] in ACCOUNT_ACTIONS:
                multiple = any(e["command"]["scope"] == PORTFOLIOS[1] for e in events)
                if command["scope"] != (ACCOUNT if multiple else SCOPE):
                    raise SimulationError("Confirme o escopo da conta simulada.")
            if command["action"] == "robot.restart":
                _restart_host(db, events, command, now)
            elif command["action"] == "robot.pause_batch":
                _request_pauses(db, events, command, now)
            elif command["action"] in GROUP:
                _emergency(db, events, command, now)
            else:
                _append(db, events, command, now)
                if command["action"] == "robot.stop_policy" and command["policy"] == "flatten":
                    _flatten_expert(db, events, command, now)
                confirmed = events[-1]["deal"]
                market = command["action"] == "chart.place" and command["kind"] == "market"
                if command["action"] in ("mark", "chart.quote") or confirmed or market:
                    from .chart_orders import advance
                    price = confirmed["price"] if confirmed else command["level"] if market else command["price"]
                    # Uma cotação liquida primeiro proteções existentes. A nova entrada
                    # pode cruzar sua própria proteção se houver um salto de preço.
                    _protect_positions(db, events, command, now, price)
                    count = len(events)
                    advance(db, events, command, now, price)
                    if len(events) > count:
                        _protect_positions(db, events, command, now, price)
        return _result(events)


def _append(db, events, command, now, *, parent=None, affected=None, trigger=None, leg_number=None, grid=None, exit_preset=None):
    seq = len(events) + 1
    if command["action"] in ("exit_leg", "manage_leg"):
        leg_number = command["leg_number"]
    deployment = decision = None
    if command["action"] == "robot.restart":
        state, item, deal = "REINICIO_SIMULADO", None, None
    elif command["action"] == "robot.pause_batch":
        state, item, deal = "PAUSAS_SOLICITADAS", None, None
    elif command["action"] == "robot.decision":
        from .simulation_robots import assess
        decision = assess(command, events, now, *_snapshot(events))
        state, item, deal = "AVALIADA", None, None
    elif command["action"].startswith("robot.") and command["action"] != "robot.reserve":
        from .simulation_robots import transition
        items, deals, halted = _snapshot(events)
        deployment = transition(command, events, now, items, halted, _profiles(events))
        if command["action"] in ("robot.start", "robot.resume") or (
                command["action"] in ("robot.ack", "robot.restore") and deployment["state"] == "ATIVO"):
            try:
                _check_activation(deployment, items, deals, events, now)
            except SimulationError as exc:
                if command["action"] != "robot.restore":
                    raise
                # O recibo de posse é válido mesmo sem margem para retomar.
                deployment.update(state="PAUSADO", restore_reason=str(exc))
        state, item, deal = deployment["state"], None, None
        if command["action"] == "robot.start_reserved":
            _, item, _ = _transition(db, command, items, deals, halted, seq, now, _last_mark(events),
                                     _limits(events), _wallet_rules(events), _profiles(events), None,
                                     events, starting=deployment)
    elif affected is None:
        items, deals, halted = _snapshot(events)
        expired = items.get(command.get("intent_id")) if command["action"] == "expire" else None
        released = _risk([expired])[0] if expired is not None else None
        state, item, deal = _transition(db, command, items, deals, halted, seq, now, _last_mark(events),
                                       _limits(events), _wallet_rules(events), _profiles(events), leg_number, events, grid=grid)
    else:
        state = {"chart.reverse": "POSICAO_INVERTIDA", "chart.flatten": "CARTEIRA_ZERADA",
                 "chart.cancel_all": "PENDENCIAS_CANCELADAS", "cancel_scope": "PENDENCIAS_CANCELADAS"
                 }.get(command["action"], "POSICOES_ENCERRADAS")
        item = deal = None
    event = dict(seq=seq, time_msc=now, command=command, state=state, intent=item, deal=deal)
    if command["action"] == "expire":
        event["released_reservation"] = released
    if exit_preset:
        item["exit_preset"] = exit_preset
    if grid:
        item["grid_id"], event["plan"] = grid
    if decision:
        event["decision"] = decision
    if item and item.get("deployment_id") and not item["open"] and not item["pending"]:
        from .simulation_robots import snapshots
        owner = snapshots(events)[item["deployment_id"]]
        if owner["state"] == "GERINDO":
            deployment = dict(owner, state="PARANDO", observed_at=now)
    if deployment:
        event["deployment"] = deployment
    if parent:
        event["parent_request"] = parent
    if trigger:
        event["trigger"] = trigger
    if leg_number is not None:
        event["leg_number"] = leg_number
    if affected is not None:
        event["affected"] = affected
    payload = json.dumps(event)
    db.execute("INSERT INTO journal VALUES (?,?,?)", (seq, command["request_id"], payload))
    db.execute("INSERT INTO journal_checks VALUES (?,?)", (seq, _fingerprint(seq, command["request_id"], payload)))
    events.append(event)


def _protect_positions(db, events, command, now, price):
    """Toda execução confirmada, inclusive entrada a 100, pode cruzar um stop móvel."""
    items, _, _ = _snapshot(events)
    for uid, item in items.items():
        levels = item.get("protection")
        if not levels or not item["open"]:
            continue
        sign = 1 if item["side"] == "compra" else -1
        if MARKET.get():
            price = MARKET.get()["bid" if sign > 0 else "ask"]
        legs = levels.get("legs")
        if legs and "stop" in legs[0]:
            # Primeiro o stop mais próximo. Todos usam o preço efetivamente informado.
            stops = sorted(legs, key=lambda leg: -sign * leg["stop"])
            exits = [(f"stop {leg['number']}", leg["remaining"], leg["number"]) for leg in stops
                     if leg["remaining"] and (price - leg["stop"]) * sign <= 0]
        elif levels.get("stop") is not None and (price - levels["stop"]) * sign <= 0:
            exits = [("stop", item["open"], None)]
        else:
            exits = []
        if not exits and legs:
            exits = [(f"alvo {leg['number']}", leg["remaining"], leg["number"]) for leg in legs
                     if leg["remaining"] and (price - leg["price"]) * sign >= 0]
        if not legs and levels.get("target") is not None and (price - levels["target"]) * sign >= 0:
            exits = [("alvo", item["open"], None)]
        # Excluir as saídas já cruzadas. Cada saída sobrevivente só pode apertar o stop.
        closing = {number for _, _, number in exits}
        for leg in legs or ():
            if not leg["remaining"] or leg["number"] in closing or not leg.get("management"):
                continue
            change = _tightening(leg, sign, price, item.get("entry_price", ENTRY))
            if change:
                adjustment = dict(request_id=str(uuid.uuid4()), intent_id=uid, scope=item.get("scope", SCOPE),
                                  expected_seq=len(events), action="tighten_stop", change=change)
                _append(db, events, adjustment, now, parent=command["request_id"], leg_number=leg["number"])
        if not exits:
            continue
        if item["pending"]:
            cancel = dict(request_id=str(uuid.uuid4()), intent_id=uid, scope=item.get("scope", SCOPE),
                          expected_seq=len(events), action="cancel")
            _validate(cancel)
            _append(db, events, cancel, now, parent=command["request_id"], trigger=exits[0][0])
        for trigger, volume, number in exits:
            child = dict(request_id=str(uuid.uuid4()), intent_id=uid, scope=item.get("scope", SCOPE),
                         expected_seq=len(events), action="exit", price=price, volume=volume)
            _validate(child)
            _append(db, events, child, now, parent=command["request_id"], trigger=trigger, leg_number=number)


def _restart_host(db, events, command, now):
    from .simulation_robots import snapshots
    prior = [r for r in snapshots(events).values() if r["state"] != "PARADO"]
    if any(r["state"] not in ("ATIVO", "PAUSADO") for r in prior):
        raise SimulationError("Reconcilie os pedidos de controle antes de ensaiar o reinício.")
    expected = [{k: r[k] for k in ("deployment_id", "scope", "inputs_sha", "state")} for r in prior]
    if not prior or command["targets"] != expected:
        raise SimulationError("Confira a lista e o estado dos Experts antes do reinício simulado.")
    for robot in prior:
        child = dict(action="robot.disconnected", deployment_id=robot["deployment_id"], scope=robot["scope"],
                     expected_seq=len(events), request_id=str(uuid.uuid4()))
        _append(db, events, child, now, parent=command["request_id"])
    _append(db, events, command, now, affected=len(prior))


def _request_pauses(db, events, command, now):
    """O lote vincula a lista inteira. Cada implantação precisa do próprio recibo."""
    from .simulation_robots import observed, snapshots
    active = [r for r in snapshots(events).values() if observed(r, now) == "ATIVO"]
    expected = [{key: r[key] for key in ("deployment_id", "scope", "inputs_sha")} for r in active]
    if not expected or command["targets"] != expected:
        raise SimulationError("A lista de Experts ativos mudou. Confira o escopo e confirme novamente.")
    for target in expected:
        child = dict(request_id=str(uuid.uuid4()), action="robot.pause", scope=target["scope"],
                     expected_seq=len(events), deployment_id=target["deployment_id"])
        _validate(child)
        _append(db, events, child, now, parent=command["request_id"])
    _append(db, events, command, now, affected=len(expected))


def _flatten_expert(db, events, command, now):
    # A transição validou a identidade e a unicidade do saldo na mesma transação.
    items, _, _ = _snapshot(events)
    item = items[command["intent_id"]]
    for field, action in (("pending", "cancel"), ("open", "exit")):
        if not item[field]:
            continue
        child = dict(request_id=str(uuid.uuid4()), intent_id=item["intent_id"], scope=command["scope"],
                     expected_seq=len(events), action=action)
        if action == "exit":
            mark = _last_mark(events)
            if not mark:
                raise SimulationError("Sem preço para encerrar a posição.")
            child.update(price=(mark["deal"] or mark["command"])["price"], volume=item["open"])
        _validate(child)
        _append(db, events, child, now, parent=command["request_id"])


def _emergency(db, events, command, now):
    """Somente SIM. Cada efeito e o recibo de grupo são publicados na mesma transação."""
    state = _result(events)
    if not state["halted"]:
        raise SimulationError("Bloqueie novas entradas simuladas antes da ação coletiva.")
    if not state["reconciled"]:
        raise SimulationError("Execução incerta. Confira o recibo antes da ação coletiva.")
    closing_positions = command["action"] == "exit_scope"
    own = [i for i in state["intents"] if i.get("scope", SCOPE) == command["scope"]]
    if closing_positions and any(i["pending"] for i in own):
        raise SimulationError("Cancele as pendências antes de encerrar as posições da simulação.")
    targets = [i for i in own if i["open" if closing_positions else "pending"]]
    if not targets:
        raise SimulationError("Nenhum saldo elegível na carteira simulada.")
    for item in targets:
        child = dict(request_id=str(uuid.uuid4()), intent_id=item["intent_id"], scope=command["scope"],
                     expected_seq=len(events), action="exit" if closing_positions else "cancel")
        if closing_positions:
            child.update(price=state["mark"], volume=item["open"])
        _validate(child)
        _append(db, events, child, now, parent=command["request_id"])
    _append(db, events, command, now, affected=len(targets))


def since(config_path, cursor):
    """Lê no máximo 64 eventos confirmados. O próximo lote parte do último entregue."""
    path = Path(config_path).resolve().with_suffix(".plus-simulation.sqlite3")
    if path.is_symlink():
        raise SimulationError("Diário de simulação inválido.")
    if not path.exists():
        return [], cursor != 0, 0
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db, db:
        db.execute("BEGIN")
        if db.execute("PRAGMA application_id").fetchone()[0] != 0x53494D31:
            raise SimulationError("Origem do diário divergente.")
        end = db.execute("SELECT COALESCE(MAX(seq),0) FROM journal").fetchone()[0]
        gap = cursor > end
        start = 0 if gap else cursor
        items = _read_journal(db, after=start, limit=64)
        if len(items) != min(64, end - start):
            raise SimulationError("Lacuna na sequência do diário simulado.")
        return items, gap, start + len(items)
