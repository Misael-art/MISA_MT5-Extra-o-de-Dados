"""F19-PESQ-16. Replay manual, sem ponte, com estoque integralizado em centavos."""
from __future__ import annotations

import base64
import csv
import hashlib
import io
import json
import re
import sqlite3
import uuid
import zipfile
import zlib
from contextlib import closing
from datetime import date, time
from pathlib import Path

from ..analytics.harmonic_bands import preview
from .chart_orders import _check as check
from .simulation import SimulationError

LOT = 100
MAX_BYTES = 12_000_000


def _integer(value, low, high):
    check(type(value) is int and low <= value <= high, f"Use um inteiro de {low} a {high}.")
    return value


def _parse(value):
    check(isinstance(value, str) and 0 < len(value) <= 5_600_000, "Selecione um ZIP de até 4 MiB.")
    try:
        archive = base64.b64decode(value, validate=True)
        with zipfile.ZipFile(io.BytesIO(archive)) as z:
            check(len(z.infolist()) == 1, "Use um arquivo diário por instrumento.")
            member = z.infolist()[0]
            check(member.file_size <= MAX_BYTES and member.compress_type in (0, 8),
                  "Arquivo de negócios grande ou compactação incompatível.")
            with z.open(member) as src:
                raw = src.read(MAX_BYTES + 1)
        check(len(raw) <= MAX_BYTES, "Arquivo acima do limite.")
        reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig")), delimiter=";")
        check(reader.fieldnames and len(set(reader.fieldnames)) == len(reader.fieldnames), "Cabeçalho inválido.")
        tape, ids, cancelled = [], set(), set()
        symbol = day = None
        for row in reader:
            if not symbol:
                symbol = row["CodigoInstrumento"]
                day = date.fromisoformat(row["DataNegocio"]).isoformat()
                check(re.fullmatch(r"[A-Z]{4}[3456]", symbol), "Use uma ação à vista em lote padrão da B3.")
            check(row["CodigoInstrumento"] == symbol and row["DataNegocio"] == day == row["DataReferencia"]
                  and row["TipoSessaoPregao"] == "1" and None not in row, "Fita com ativos, datas ou sessões incompatíveis.")
            ticket = _integer(int(row["CodigoIdentificadorNegocio"]), 1, 2**53 - 1)
            if row["AcaoAtualizacao"] != "0":
                cancelled.add(ticket)
                continue
            t = row["HoraFechamento"]
            check(re.fullmatch("[0-9]{9}", t) and ticket not in ids, "Horário inválido ou negócio repetido.")
            time(int(t[:2]), int(t[2:4]), int(t[4:6]))
            ids.add(ticket)
            m = re.fullmatch(r"([0-9]{1,7}),([0-9]{2})0*", row["PrecoNegocio"])
            check(m, "Preço incompatível com o passo de R$ 0,01.")
            price = _integer(int(m[1] + m[2]), 1, 10**9)
            qty = _integer(int(row["QuantidadeNegociada"]), 1, 10**9)
            tape.append((t, ticket, price, qty))
            check(len(tape) <= 150000, "Até 150 mil negócios por sessão.")
        valid = sorted(r for r in tape if r[1] not in cancelled)
        check(len(valid) > 1, "Fita vazia ou insuficiente.")
        return symbol, day, hashlib.sha256(raw).hexdigest(), valid
    except (ValueError, KeyError, TypeError, RuntimeError, EOFError, OverflowError, csv.Error,
            zipfile.BadZipFile, zlib.error) as exc:
        if isinstance(exc, SimulationError):
            raise
        raise SimulationError("Esperado ZIP diário NEGOCIOSAVISTA da B3, sem edição.") from exc


def _arm(state, data):
    check(not state["orders"], "Uma grade por sessão. Importe novamente para outro ensaio.")
    price = state["price"]
    low = _integer(data["low"], 1, price - 1)
    levels = _integer(data["levels"], 1, 12)
    cash = _integer(data["cash"], 1, 10**11)
    fee = _integer(data["fee"], 0, 100000)
    sell = _integer(data["sell"], 1, 100)
    try:
        bands = preview([low, price], levels)["levels"]
    except ValueError as exc:
        raise SimulationError(str(exc)) from exc
    budget = cash // levels
    for n, limit in enumerate(bands[1:]):
        qty = budget // (limit * LOT + fee) * LOT
        check(LOT <= qty <= 10_000_000, "Cada parcela deve financiar de 1 a 100 mil lotes com taxas.")
        state["orders"].append(dict(level=n+1, limit=limit, target=bands[n], quantity=qty,
                                    bought=0, sold=0, remaining=qty, closing=False))
    state.update(initial=cash, cash=cash, fee=fee, sell=sell, equity=cash, low=low, budget=budget)


def _fill(s, row, buy, amount):
    cost = amount // LOT * s["fee"]
    diff = amount if buy else -amount
    s["shares"] += diff
    s["cash"] -= diff * s["price"] + cost
    check(s["cash"] >= 0 and s["shares"] >= 0, "Saldo insuficiente.")
    row["bought" if buy else "sold"] += amount
    if buy:
        row["remaining"] -= amount
    s["fills"].append(dict(pos=s["cursor"], side="Compra" if buy else "Venda", level=row["level"], amount=amount,
                           price=s["price"], ticket=s["ticket"], time=s["time"], fee=cost,
                           cash=s["cash"], shares=s["shares"]))


def _advance(s, tape):
    for pos, stamp, ticket, price, size in tape:
        s.update(cursor=pos, time=stamp, ticket=ticket, price=price)
        available = size // LOT * LOT
        before = len(s["fills"])
        # Uma impressão não serve aos dois lados nem pode fornecer mais que o volume observado.
        for row in reversed(s["orders"]):
            if not available:
                break
            desired = row["bought"] if s.get("liquidate") else row["bought"] * s["sell"] // (LOT*100) * LOT
            if desired > row["sold"] and (s.get("liquidate") or price >= row["target"]):
                amount = min(available, desired - row["sold"])
                row.update(closing=True, remaining=0)
                _fill(s, row, False, amount)
                available -= amount
        if before == len(s["fills"]) and not s.get("liquidate"):
            for row in s["orders"]:
                if available and row["remaining"] and price <= row["limit"]:
                    amount = min(available, row["remaining"])
                    _fill(s, row, True, amount)
                    available -= amount
        s["equity"] = s["cash"] + price * s["shares"]
        if before != len(s["fills"]):
            break


def replay(config_path, data):
    check(isinstance(data, dict), "Ação inválida.")
    op = data.get("op")
    extra = dict(latest=set(), load={"archive", "start"}, arm={"low", "levels", "cash", "fee", "sell"},
                 next={"count"}, liquidate=set(), read=set())
    check(isinstance(op, str) and op in extra, "Comando fora do replay.")
    fields = {"op"} if op in ("load", "latest") else {"op", "run"} if op == "read" else {"op", "run", "seq"}
    check(set(data) == fields | extra[op], "Confira o comando de replay.")
    if op == "load":
        symbol, day, digest, rows = _parse(data["archive"])
        start = _integer(data["start"], 1, len(rows)-1)
    path = Path(config_path).resolve().with_name("harmonic-sim.sqlite3")
    check(not path.is_symlink(), "Diário inválido.")
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        db.execute("CREATE TABLE IF NOT EXISTS tape(hash TEXT, pos INTEGER, stamp TEXT, ticket INTEGER,"
                   " price INTEGER, size INTEGER, PRIMARY KEY(hash,pos)) WITHOUT ROWID")
        db.execute("CREATE TABLE IF NOT EXISTS runs(id TEXT PRIMARY KEY, payload TEXT)")
        db.execute("CREATE TABLE IF NOT EXISTS actions(id TEXT, seq INTEGER, payload TEXT, PRIMARY KEY(id,seq))")
        if op == "load":
            if not db.execute("SELECT 1 FROM tape WHERE hash=?", (digest,)).fetchone():
                db.executemany("INSERT INTO tape VALUES(?,?,?,?,?,?)",
                               ((digest, n, *row) for n, row in enumerate(rows, 1)))
            stamp, ticket, price, _ = rows[start-1]
            s = dict(run=uuid.uuid4().hex, seq=0, symbol=symbol, day=day, digest=digest, total=len(rows),
                     cursor=start, price=price, time=stamp, ticket=ticket, shares=0, cash=0, equity=0,
                     orders=[], fills=[])
        else:
            if op == "latest":
                recent = db.execute("SELECT id FROM runs ORDER BY rowid DESC LIMIT 1").fetchone()
                check(recent, "Sem sessões anteriores nesta base.")
                data, op = dict(run=recent[0]), "read"
            check(isinstance(data["run"], str), "Sessão inválida.")
            row = db.execute("SELECT payload FROM runs WHERE id=?", (data["run"],)).fetchone()
            check(row, "Sessão ausente nesta base.")
            s = json.loads(row[0])
            if op != "read":
                check(type(data["seq"]) is int and data["seq"] == s["seq"], "Sessão alterada. Releia antes de prosseguir.")
                check(s["cursor"] < s["total"], "Fim da fita. Saldo remanescente marcado, sem venda presumida.")
                if op == "arm":
                    _arm(s, data)
                elif op == "liquidate":
                    check(s["orders"] and not s.get("liquidate"), "Sem grade ativa.")
                    s["liquidate"] = True
                    for item in s["orders"]:
                        item.update(remaining=0, closing=True)
                else:
                    n = _integer(data["count"], 1, 500)
                    _advance(s, db.execute("SELECT pos,stamp,ticket,price,size FROM tape WHERE hash=? AND pos>? "
                                           "ORDER BY pos LIMIT ?", (s["digest"], s["cursor"], n)))
                s["seq"] += 1
        if op != "read":
            log = {k: v for k, v in data.items() if k != "archive"}
            log.update(cursor=s["cursor"], digest=s["digest"], cash=s["cash"], shares=s["shares"])
            db.execute("INSERT INTO actions VALUES(?,?,?)", (s["run"], s["seq"], json.dumps(log)))
            db.execute("INSERT OR REPLACE INTO runs VALUES(?,?)", (s["run"], json.dumps(s)))
        history = db.execute("SELECT pos,price FROM tape WHERE hash=? AND pos<=? ORDER BY pos DESC LIMIT 180",
                             (s["digest"], s["cursor"])).fetchall()
        return dict(s, history=[list(row) for row in reversed(history)])
