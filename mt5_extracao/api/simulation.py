"""Ensaio local do Plus. Um contrato fictício, sem terminal ou canal de negociação.

O diário é a fonte das reservas, ordens e negócios. A confirmação perdida
fica em um recibo independente até conferência explícita. Cada ação, inclusive
a do executor fictício, passa pela mesma precondição dentro de BEGIN IMMEDIATE.
"""
from __future__ import annotations

import json
import sqlite3
import time
import uuid
from contextlib import closing
from pathlib import Path

from mt5_extracao.collector import projection

SCOPE = "sim-v1/isolada/QA/11/carteira-1/SIM"
CAPITAL, LIMIT, ENTRY, COMMISSION = 10000, 60, 100, 1
MIN_PRICE, MAX_PRICE = 90, 110
UNIT_RISK = max(ENTRY - MIN_PRICE, MAX_PRICE - ENTRY) + 2 * COMMISSION
FIELDS = {
    "reserve": {"volume", "side"}, "amend": {"volume"}, "accept": set(),
    "reject": set(), "cancel": set(), "fill": {"volume"}, "lose_ack": {"volume"},
    "reconcile": set(), "exit": {"volume", "price"}, "halt": set(), "resume": set(),
}
PENDING = {"GRAVADA", "ACEITA", "PARCIAL"}
CONTROL = {"halt", "resume"}


class SimulationError(ValueError):
    def __init__(self, message, status=409):
        super().__init__(message)
        self.status = status


def _validate(data):
    if not isinstance(data, dict):
        raise SimulationError("Informe o comando da simulação.", 400)
    action = data.get("action")
    if not isinstance(action, str) or action not in FIELDS:
        raise SimulationError("Ação de simulação desconhecida.", 400)
    required = {"action", "request_id", "scope", "expected_seq"} | FIELDS[action]
    if action not in CONTROL:
        required.add("intent_id")
    if set(data) != required or data["scope"] != SCOPE or type(data["expected_seq"]) is not int:
        raise SimulationError("Escopo ou campos inválidos. Use apenas a carteira simulada.", 400)
    for key in ("request_id", "intent_id"):
        if key in data:
            try:
                value = uuid.UUID(str(data[key]))
                if value.version != 4 or str(value) != data[key]:
                    raise ValueError
            except ValueError:
                raise SimulationError("Identificador de simulação inválido.", 400)
    if "side" in data and data["side"] not in ("compra", "venda"):
        raise SimulationError("Lado inválido.", 400)
    for key, low, high in (("volume", 1, 5), ("price", MIN_PRICE, MAX_PRICE)):
        if key in data and (type(data[key]) is not int or not low <= data[key] <= high):
            raise SimulationError(f"{key} deve ser inteiro entre {low} e {high}.", 400)


def _risk(items):
    return (sum(i["pending"] for i in items) * UNIT_RISK,
            sum(i["open"] for i in items) * UNIT_RISK)


def _deal(item, volume, now, seq, ticket, price=None):
    closing_position = price is not None
    sell = item["side"] == "venda"
    return dict(intent_id=item["intent_id"], order=seq if closing_position else item["order"],
                position_id=item["position_id"], ticket=ticket, symbol="SIM", magic=0,
                type=int(sell != closing_position), entry=int(closing_position),
                time=now // 1000, time_msc=now, price=price if closing_position else ENTRY, volume=volume,
                profit=(price - ENTRY) * (-1 if sell else 1) * volume if closing_position else 0,
                commission=-COMMISSION * volume, fee=0, swap=0, source="simulacao")


def _transition(db, data, items, deals, halted, seq, now):
    action = data["action"]
    if action == "halt":
        return "BLOQUEADA", None, None
    uncertain = next((i for i in items.values() if i["state"] == "INCERTA"), None)
    if uncertain and (action != "reconcile" or uncertain["intent_id"] != data.get("intent_id")):
        raise SimulationError("Confirmação incerta. Confira o recibo antes de prosseguir.")
    if action == "resume":
        return "LIBERADA", None, None
    if halted and action in ("reserve", "amend", "accept", "fill", "lose_ack"):
        raise SimulationError("Novas entradas estão bloqueadas na simulação.")
    uid = data["intent_id"]
    item = items.get(uid)
    qty = data.get("volume")
    if action == "reserve":
        if item:
            raise SimulationError("A intenção já existe. Consulte o diário.")
        item = dict(intent_id=uid, side=data["side"], pending=qty, open=0, filled=0,
                    expires_at=now + 5000, state="GRAVADA", order=None, position_id=seq)
        items[uid] = item
    elif not item:
        raise SimulationError("Intenção desconhecida.")
    elif action == "exit" and 0 < qty <= item["open"] and not item["pending"]:
        item["open"] -= qty
        deal = _deal(item, qty, now, seq, len(deals) + 1, data["price"])
        return ("SAIDA_PARCIAL" if item["open"] else "ENCERRADA"), item, deal
    elif action == "reconcile" and item["state"] == "INCERTA":
        row = db.execute("SELECT payload FROM receipts WHERE intent_id=? AND seq=?",
                         (uid, item["receipt_seq"])).fetchone()
        if not row:
            raise SimulationError("Sem prova de execução. A intenção continua incerta.")
        deal = json.loads(row[0])
        if deal != _deal(item, item["receipt_volume"], item["receipt_time"], item["receipt_seq"], len(deals) + 1):
            raise SimulationError("Recibo divergente. A intenção continua incerta.")
        return _filled(item, deal)
    elif item["state"] not in PENDING:
        raise SimulationError("Ação incompatível com a situação da intenção.")
    elif action == "cancel":
        item.update(state="CANCELADA", pending=0)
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
        db.execute("INSERT INTO receipts VALUES (?,?,?)", (uid, seq, json.dumps(deal)))
        item.update(state="INCERTA", receipt_seq=seq, receipt_time=now, receipt_volume=qty)
    else:
        raise SimulationError("Transição ou volume incompatível com o saldo da intenção.")
    reserved, exposure = _risk(items.values())
    if reserved + exposure > LIMIT:
        raise SimulationError("A reserva ultrapassa o limite conjunto da carteira simulada.")
    return item["state"], item, None


def _filled(item, deal):
    qty = deal["volume"]
    item["pending"] -= qty
    item["open"] += qty
    item["filled"] += qty
    item["state"] = "PARCIAL" if item["pending"] else "EXECUTADA"
    return item["state"], item, deal


def _snapshot(events):
    items, deals, halted = {}, [], False
    for event in events:
        item = event["intent"]
        if item:
            items[item["intent_id"]] = item.copy()
        else:
            halted = event["state"] == "BLOQUEADA"
        if event["deal"]:
            deals.append(event["deal"])
    return items, deals, halted


def _result(events):
    items, deals, halted = _snapshot(events)
    reserved, exposure = _risk(items.values())
    ops = projection.operations(deals)
    perf = projection.performance(ops)
    calendar = projection.calendar(ops)
    realized = sum(d["profit"] + d["commission"] for d in deals)
    if (sum(o["realized"] for o in ops) != realized or perf["incomplete_count"]
            or sum(d["net"] for d in calendar["days"]) != perf["summary"].get("net", 0)):
        raise SimulationError("Divergência na projeção dos negócios simulados.")
    return dict(environment="SIMULACAO", scope=SCOPE, seq=len(events), events=events,
                halted=halted, intents=list(items.values()), deals=deals, performance=perf, calendar=calendar,
                reserved=reserved, exposure=exposure, risk_limit=LIMIT, unit_risk=UNIT_RISK,
                balance=CAPITAL + realized, capital=CAPITAL, entry=ENTRY, commission=COMMISSION,
                min_price=MIN_PRICE, max_price=MAX_PRICE)


def run(config_path, command=None):
    """O arquivo fica ao lado da configuração resolvida, independente da base habitual."""
    path = Path(config_path).resolve().with_suffix(".plus-simulation.sqlite3")
    if command is not None:
        _validate(command)
    if path.is_symlink():
        raise SimulationError("O diário de simulação não pode ser um link.")
    if command is None and not path.exists():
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
        events = [json.loads(row[0]) for row in db.execute("SELECT payload FROM journal ORDER BY seq")]
        if any(e["seq"] != index or e["command"]["scope"] != SCOPE for index, e in enumerate(events, 1)):
            raise SimulationError("Sequência ou origem do diário divergente.")
        if command is not None:
            request_id = command["request_id"]
            previous = next((e for e in events if e["command"]["request_id"] == request_id), None)
            if previous:
                if previous["command"] != command:
                    raise SimulationError("Identificador reutilizado com dados diferentes.")
                return _result(events)
            if command["expected_seq"] != len(events):
                raise SimulationError("A simulação mudou. Releia o diário antes de confirmar.")
            now = time.time_ns() // 1_000_000
            if events and now < events[-1]["time_msc"]:
                raise SimulationError("Relógio anterior ao último evento. Confira a hora do sistema.")
            seq = len(events) + 1
            state, item, deal = _transition(db, command, *_snapshot(events), seq, now)
            event = dict(seq=seq, time_msc=now, command=command, state=state, intent=item, deal=deal)
            db.execute("INSERT INTO journal VALUES (?,?,?)", (seq, request_id, json.dumps(event)))
            events.append(event)
        return _result(events)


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
        rows = db.execute("SELECT payload FROM journal WHERE seq > ? ORDER BY seq LIMIT 64", (start,))
        items = [json.loads(row[0]) for row in rows]
        if (len(items) != min(64, end - start)
                or any(e["seq"] != index or e["command"]["scope"] != SCOPE
                       for index, e in enumerate(items, start + 1))):
            raise SimulationError("Lacuna na sequência do diário simulado.")
        return items, gap, start + len(items)
