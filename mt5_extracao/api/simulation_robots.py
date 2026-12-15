"""Anfitrião fictício SIM. Só reproduz um cenário de recibos e três conjuntos fixos de inputs.

Não lê binários, fontes ou contas do terminal. Não tem conexão com o executor nativo.
As solicitações não valem como confirmação, inclusive depois de reabrir a interface.
"""
from __future__ import annotations

from datetime import datetime, timezone

from mt5_extracao.robots.entry_calendar import EntryCalendar
from .simulation import PORTFOLIOS, SimulationError, _digest

PULSE_MS = 30_000
SIM_SLOTS = 10  # D15 no ensaio de uma instância, sem sessões portáteis.
ACTIONS = {"robot." + name: {"deployment_id"} for name in ("start", "pause", "resume", "stop", "reserve")}
ACTIONS["robot.stop_policy"] = {"deployment_id", "intent_id", "inputs_sha", "policy"}
ACTIONS["robot.revision"] = {"deployment_id", "preset_revision"}
ACTIONS["robot.start_reserved"] = {"deployment_id", "fingerprint", "inputs_sha", "intent_id"}
ACTIONS["robot.restore"] = {"deployment_id", "control_id", "inputs_sha", "fingerprint", "inventory"}
ACTIONS["robot.decision"] = {"deployment_id"}
ACTIONS["robot.register"] = {"deployment_id", "magic", "preset_revision"}
for _name in ("ack", "heartbeat"):
    ACTIONS["robot." + _name] = {"deployment_id", "fingerprint", "inputs_sha", "control_id"}
REQUESTS = {
    "robot.start": ({"PARADO"}, "INICIANDO"),
    "robot.pause": ({"ATIVO", "DESCONHECIDO", "TRAVADO"}, "PAUSANDO"),
    "robot.resume": ({"PAUSADO"}, "RETOMANDO"),
    "robot.stop": ({"ATIVO", "PAUSADO", "TRAVADO", "DESCONHECIDO", "ERRO"}, "PARANDO"),
}
CONFIRMED = {"INICIANDO": "ATIVO", "PAUSANDO": "PAUSADO", "RETOMANDO": "ATIVO", "PARANDO": "PARADO"}
PRESETS = {
    1: dict(side="compra", volume=1, stop=95, target=105),
    2: dict(side="venda", volume=1, stop=105, target=95),
}
FINGERPRINT = _digest(["SIM Controle", "roteiro de entrada única", 1, PRESETS])


# Preservar as assinaturas dos dois roteiros sem calendário.
NIGHT = EntryCalendar(((1320, 120),), (4,), tuple(range(1, 32)))
NIGHT_FINGERPRINT = _digest(["SIM Controle", 3, PRESETS[1], NIGHT.to_dict()])


def window_open(robot, now):
    if "entry_calendar" not in robot:
        return True
    clock = datetime.fromtimestamp(now // 1000, tz=timezone.utc)
    return EntryCalendar.from_dict(robot["entry_calendar"]).allows(clock)


def observed(robot, now):
    state = robot["state"]
    if now < robot["observed_at"]:
        return "DESCONHECIDO"
    if now >= robot["observed_at"] + PULSE_MS:
        if state in CONFIRMED:
            return "ERRO"
        if state == "ATIVO":
            return "DESCONHECIDO"
    return state


def snapshots(events):
    robots = {}
    for event in events:
        row = event.get("deployment")
        if row:
            robots[row["deployment_id"]] = row
        elif event["state"] == "BLOQUEADA":
            for uid, robot in robots.items():
                if robot["state"] == "RECONCILIANDO":
                    robots[uid] = dict(robot, restore_state="PAUSADO")
                elif robot["state"] != "PARADO":
                    robots[uid] = dict(robot, state="TRAVADO", observed_at=event["time_msc"])
    return robots


def deployment_capacity(rows):
    # Só o recibo final da parada ou um cadastro ainda sem início deixa uma vaga.
    used = sum(row["state"] != "PARADO" for row in rows)
    return dict(used=used, limit=SIM_SLOTS, available=max(0, SIM_SLOTS - used))


def _collision(magic, robots, profiles):
    for row in (*profiles.values(), *robots.values()):
        if row["magic"] == magic:
            raise SimulationError(f"Magic {magic} reservado em SIM por {row['name']}.")


def _register(data, now, robots, profiles):
    uid, magic, rev = data["deployment_id"], data["magic"], data["preset_revision"]
    if type(magic) is not int or not 1 <= magic <= 2147483647 or type(rev) is not int or rev not in (*PRESETS, 3):
        raise SimulationError("Confira o magic e a revisão do roteiro de simulação.", 400)
    if uid in robots:
        raise SimulationError("Implantação já registrada. A revisão é imutável.")
    _collision(magic, robots, profiles)
    scope = data["scope"]
    inputs = PRESETS[1 if rev == 3 else rev].copy()
    evidence = [scope, uid, magic, rev, inputs]
    options = {}
    if rev == 3:
        options["entry_calendar"] = NIGHT.to_dict()
        evidence.append(options["entry_calendar"])
    return dict(deployment_id=uid, scope=scope, name=f"SIM Controle {magic}", magic=magic,
                preset_revision=rev, inputs=inputs, **options,
                fingerprint=NIGHT_FINGERPRINT if rev == 3 else FINGERPRINT,
                inputs_sha=_digest(evidence), state="PARADO",
                observed_at=now, pulse_ms=PULSE_MS, heartbeat=None, control_id=None)


def _get(robots, uid, scope):
    robot = robots.get(uid)
    if not robot or robot["scope"] != scope or scope not in PORTFOLIOS:
        raise SimulationError("Implantação ausente nesta carteira de SIM.")
    return robot


def admit(robots, uid, scope, now):
    robot = _get(robots, uid, scope)
    if observed(robot, now) != "ATIVO":
        raise SimulationError("Confirme o estado ativo e o sinal de vida do Expert simulado.")
    if not window_open(robot, now):
        raise SimulationError("Fora da janela de entrada em UTC. Cancelamento e gestão continuam disponíveis.")
    return robot


def check_wallet(data, events):
    robots = snapshots(events)
    if data["action"] == "wallet_create":
        _collision(data["magic"], robots, {})
    if data["action"] == "wallet_archive" and any(
            r["scope"] == data["scope"] and r["state"] != "PARADO" for r in robots.values()):
        raise SimulationError("Pare os Experts desta carteira antes de arquivar.")


def transition(data, events, now, items, halted, profiles):
    if any(item["state"] == "INCERTA" for item in items.values()):
        raise SimulationError("Confira o recibo incerto antes de comandar o Expert.")
    scope, uid, action = data["scope"], data["deployment_id"], data["action"]
    if profiles.get(scope, {}).get("archived"):
        raise SimulationError("Carteira arquivada.")
    robots = snapshots(events)
    if action == "robot.register":
        return _register(data, now, robots, profiles)
    robot = _get(robots, uid, scope)
    state = observed(robot, now)
    if action == "robot.disconnected":
        # Evento interno gerado pelo reinício da instância, nunca aceito como comando do cliente.
        if halted or robot["state"] not in ("ATIVO", "PAUSADO"):
            raise SimulationError("Implantação incompatível com a recuperação.")
        return dict(robot, state="RECONCILIANDO", restore_state=robot["state"],
                    heartbeat=None, observed_at=now, control_id=data["request_id"])
    if action == "robot.stop_policy":
        policy = data["policy"]
        if policy not in ("manage", "flatten") or state not in ("ATIVO", "PAUSADO", "TRAVADO", "DESCONHECIDO", "ERRO"):
            raise SimulationError("Política de parada incompatível com o estado do Expert.")
        positions = [i for i in items.values() if i.get("deployment_id") == uid and (i["pending"] or i["open"])]
        if len(positions) != 1:
            raise SimulationError("Confira a posse e o saldo antes de parar.")
        item = positions[0]
        if (item["intent_id"] != data["intent_id"] or item.get("scope", PORTFOLIOS[0]) != scope
                or item.get("magic") != robot["magic"] or item.get("inputs_sha") != robot["inputs_sha"]
                or data["inputs_sha"] != robot["inputs_sha"]):
            raise SimulationError("Confira a identidade e a revisão da posição deste Expert.")
        if policy == "manage" and (item["pending"] or not item["open"] or not item.get("protection")):
            raise SimulationError("Para manter a gestão, cancele as pendências e confira a proteção.")
        return dict(robot, state="GERINDO" if policy == "manage" else "PARANDO",
                    stop_policy=policy, control_id=data["request_id"], observed_at=now)
    if action == "robot.revision":
        # A parada anterior tem recibo próprio. Nenhuma autorização acompanha os inputs novos.
        if state != "PARADO" or any(i.get("deployment_id") == uid and (i["open"] or i["pending"])
                                     for i in items.values()):
            raise SimulationError("Troque a revisão somente com o Expert PARADO e sem saldo ou posição.")
        if data["preset_revision"] == robot["preset_revision"]:
            raise SimulationError("O Expert já está configurado com essa revisão.")
        others = {key: row for key, row in robots.items() if key != uid}
        return _register(dict(data, magic=robot["magic"]), now, others, profiles)
    if action == "robot.start_reserved":
        if robot["inputs_sha"] != data["inputs_sha"] or robot["fingerprint"] != data["fingerprint"]:
            raise SimulationError("Confira a assinatura e os inputs antes de reservar.")
        if not window_open(robot, now):
            raise SimulationError("Fora da janela de entrada em UTC.")
        action = "robot.start"
    if action in REQUESTS:
        allowed, following = REQUESTS[action]
        if state not in allowed or halted and action in ("robot.start", "robot.resume"):
            raise SimulationError("Transição incompatível com o estado do Expert simulado.")
        if action == "robot.start":
            capacity = deployment_capacity(robots.values())
            if not capacity["available"]:
                raise SimulationError(f"Implantações em SIM: {capacity['used']} de {capacity['limit']}. "
                                      "Confirme a parada de outro roteiro para liberar uma vaga.")
        if action == "robot.stop" and any(i.get("deployment_id") == uid and (i["pending"] or i["open"])
                                          for i in items.values()):
            raise SimulationError("Cancele o saldo pendente e encerre a posição deste Expert antes de parar.")
        return dict(robot, state=following, observed_at=now, control_id=data["request_id"])
    if not robot["control_id"] or data["control_id"] != robot["control_id"]:
        raise SimulationError("Recibo de outro pedido de controle. Confira o diário.")
    if data["inputs_sha"] != robot["inputs_sha"] or data["fingerprint"] != robot["fingerprint"]:
        raise SimulationError("Assinatura ou recibo de inputs divergente no simulador.")
    if action == "robot.restore":
        if state != "RECONCILIANDO" or halted:
            raise SimulationError("Sem recuperação pendente para este roteiro.")
        inventory = []
        for item in items.values():
            if not item["open"] and not item["pending"]:
                continue
            if item.get("deployment_id") != uid and item.get("magic") != robot["magic"]:
                continue
            if (item.get("deployment_id") != uid or item.get("magic") != robot["magic"]
                    or item.get("inputs_sha") != robot["inputs_sha"] or item.get("scope", PORTFOLIOS[0]) != scope):
                raise SimulationError("Posse ambígua. Nenhum saldo será transferido.")
            inventory.append({k: item[k] for k in ("intent_id", "position_id", "magic", "open", "pending", "inputs_sha")})
        if _digest(data["inventory"]) != _digest(inventory):
            raise SimulationError("O inventário simulado diverge da posição ou da pendência.")
        restored = robot.copy()
        restored["state"] = restored.pop("restore_state")
        return dict(restored, observed_at=now, heartbeat=now, receipt_id=data["request_id"])
    if action == "robot.ack" and state == "PARANDO" and any(
            i.get("deployment_id") == uid and (i["open"] or i["pending"]) for i in items.values()):
        raise SimulationError("A parada depende da confirmação do saldo zerado.")
    if action == "robot.ack" and state in CONFIRMED:
        following = CONFIRMED[state]
    elif action == "robot.heartbeat" and state in ("ATIVO", "DESCONHECIDO"):
        following = "ATIVO"
    else:
        raise SimulationError("Recibo fora do prazo ou incompatível com o pedido.")
    if halted and following == "ATIVO":
        raise SimulationError("Entradas bloqueadas.")
    confirmed = dict(robot, state=following, observed_at=now, heartbeat=now, receipt_id=data["request_id"])
    if following in ("ATIVO", "PARADO"):
        confirmed.pop("restore_reason", None)
    return confirmed



def monitor_rows(data):
    """Fluxo diário confirmado e risco por implantação. Somente no retrato corrente."""
    from .simulation import DAY_MS, _risk
    groups = {r["deployment_id"]: [] for r in data["deployments"]}
    owners = {}
    for item in data["intents"]:
        uid = item.get("deployment_id")
        if uid:
            groups[uid].append(item)
            owners[item["intent_id"]] = uid
    rows = {}
    for uid, items in groups.items():
        reserved, exposure = _risk(items)
        rows[uid] = dict(reserved=reserved, exposure=exposure, cash=0 if data["reconciled"] else None,
                         pending=sum(i["pending"] for i in items), open=sum(i["open"] for i in items))
    for deal in data["deals"]:
        uid = owners.get(deal["intent_id"])
        if uid and data["reconciled"] and deal["time_msc"] // DAY_MS == data["risk_day"]:
            rows[uid]["cash"] += deal["profit"] + deal["commission"]
    return rows



def assess(command, events, now, items, deals, halted):
    """Avaliação solicitada pelo operador, sem sinal de mercado nem reserva."""
    from .simulation import _check_activation, _profiles
    uid, scope = command["deployment_id"], command["scope"]
    robots = snapshots(events)
    robot = _get(robots, uid, scope)
    if _profiles(events).get(scope, {}).get("archived"):
        raise SimulationError("Carteira arquivada.")
    if any(i["state"] == "INCERTA" for i in items.values()):
        raise SimulationError("Confira o recibo incerto antes de avaliar.")
    state = observed(robot, now)
    held = any(i.get("deployment_id") == uid and (i["pending"] or i["open"]) for i in items.values())
    reasons = []
    if any(r["state"] == "RECONCILIANDO" for r in robots.values()):
        reasons.append("Confira a posse de todos os Experts da conta.")
    if not window_open(robot, now):
        reasons.append("Fora da janela de entrada em UTC.")
    if state != "ATIVO":
        reasons.append("Sem confirmação de atividade.")
    if halted:
        reasons.append("Entradas bloqueadas na conta.")
    if held:
        reasons.append("Já existe uma pendência ou posição do roteiro.")
    else:
        try:
            _check_activation(robot, items, deals, events, now)
        except SimulationError as exc:
            reasons.append(str(exc))
    return dict(name=robot["name"], state=state, eligible=not reasons, reasons=reasons,
                side=robot["inputs"]["side"], inputs_sha=robot["inputs_sha"],
                preset_revision=robot["preset_revision"], signal="roteiro_ficticio")
