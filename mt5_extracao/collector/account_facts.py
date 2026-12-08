"""Fatos nativos da conta (MT5 Plus §18.1.4): deals como o MT5 registrou, com identidade e proveniência.

    facts.ensure_schema(engine)
    added = facts.ingest_deals(engine, login, server, deals, source="terminal")
    rows = facts.load_deals(engine, login, server)

Chave natural ``login + servidor + ticket``; reingestão é idempotente e nenhum campo original é descartado
(``raw_json`` guarda o deal inteiro). Tabela nova e aditiva (INV-6). O ``_trade_ledger`` da pesquisa não é
tocado. As operações são **projeções** (`collector.projection`), nunca gravadas por cima dos fatos.
"""
from __future__ import annotations

import datetime as _dt
import json
import logging
import threading

from sqlalchemy.exc import IntegrityError
from sqlalchemy import (BigInteger, Column, Float, Integer, MetaData, String, Table, Text, and_, insert, inspect,
                        select)

log = logging.getLogger(__name__)

DEALS_TABLE = "_mt5p_account_deals"
SCHEMA_VERSION = 1
_metadata = MetaData()
deals = Table(
    DEALS_TABLE, _metadata,
    Column("login", BigInteger, primary_key=True, autoincrement=False),
    Column("server", String(128), primary_key=True),
    Column("ticket", BigInteger, primary_key=True, autoincrement=False),
    Column("order_ticket", BigInteger), Column("time", BigInteger), Column("time_msc", BigInteger),
    Column("type", Integer), Column("entry", Integer), Column("magic", BigInteger),
    Column("position_id", BigInteger), Column("reason", Integer), Column("volume", Float), Column("price", Float),
    Column("commission", Float), Column("swap", Float), Column("profit", Float), Column("fee", Float),
    Column("symbol", String(64)), Column("comment", String(64)), Column("external_id", String(64)),
    Column("raw_json", Text), Column("source", String(32)), Column("ingested_at", String(32)),
    Column("schema_version", Integer),
)


_schema_lock = threading.Lock()
_write_lock = threading.Lock()


def ensure_schema(engine) -> None:
    """Cria a tabela na primeira gravação (aditiva). Leituras nunca criam tabela."""
    with _schema_lock:
        _metadata.create_all(engine, tables=[deals])


def _exists(engine) -> bool:
    return inspect(engine).has_table(DEALS_TABLE)


def _number(value, cast=float):
    try:
        return None if value is None else cast(value)
    except (TypeError, ValueError):
        return None


def ingest_deals(engine, login, server, rows, source: str = "terminal") -> int:
    """Grava deals ainda não conhecidos; devolve quantos entraram. Não altera nem apaga os existentes."""
    login, server = int(login), str(server)
    rows = [row for row in rows or [] if row.get("ticket") is not None]
    if not rows:
        return 0
    ensure_schema(engine)
    with _write_lock:
        try:
            return _ingest(engine, login, server, rows, source)
        except IntegrityError:          # outro processo gravou os mesmos tickets entre a leitura e a gravação
            log.info("Fatos da conta %s@%s: corrida com outra gravação; relendo os tickets conhecidos.", login, server)
            return _ingest(engine, login, server, rows, source)


def _ingest(engine, login, server, rows, source) -> int:
    now = _dt.datetime.now(_dt.timezone.utc).isoformat(timespec="seconds")
    with engine.begin() as connection:
        known = {value for (value,) in connection.execute(
            select(deals.c.ticket).where(and_(deals.c.login == login, deals.c.server == server)))}
        fresh = []
        for row in rows:
            ticket = int(row["ticket"])
            if ticket in known:
                continue
            known.add(ticket)
            fresh.append({
                "login": login, "server": server, "ticket": ticket,
                "order_ticket": _number(row.get("order"), int), "time": _number(row.get("time"), int),
                "time_msc": _number(row.get("time_msc"), int), "type": _number(row.get("type"), int),
                "entry": _number(row.get("entry"), int), "magic": _number(row.get("magic"), int),
                "position_id": _number(row.get("position_id"), int), "reason": _number(row.get("reason"), int),
                "volume": _number(row.get("volume")), "price": _number(row.get("price")),
                "commission": _number(row.get("commission")), "swap": _number(row.get("swap")),
                "profit": _number(row.get("profit")), "fee": _number(row.get("fee")),
                "symbol": (row.get("symbol") or "")[:64], "comment": (row.get("comment") or "")[:64],
                "external_id": (row.get("external_id") or "")[:64],
                "raw_json": json.dumps(row, sort_keys=True, default=str), "source": source[:32],
                "ingested_at": now, "schema_version": SCHEMA_VERSION})
        if fresh:
            connection.execute(insert(deals), fresh)
    log.info("Fatos da conta %s@%s: %d deal(s) novo(s) de %d lido(s).", login, server, len(fresh), len(rows))
    return len(fresh)


def load_deals(engine, login, server) -> list:
    if not _exists(engine):
        return []
    with engine.connect() as connection:
        result = connection.execute(
            select(deals).where(and_(deals.c.login == int(login), deals.c.server == str(server)))
            .order_by(deals.c.time_msc, deals.c.ticket))
        out = []
        for row in result.mappings():
            item = dict(row)
            item["order"] = item.pop("order_ticket")
            out.append(item)
        return out


def accounts(engine) -> list:
    """Contas com fatos gravados (para ler sem terminal conectado)."""
    if not _exists(engine):
        return []
    from sqlalchemy import func
    with engine.connect() as connection:
        return [{"login": login, "server": server, "deals": count, "last_time": last}
                for login, server, count, last in connection.execute(
                    select(deals.c.login, deals.c.server, func.count(), func.max(deals.c.time))
                    .group_by(deals.c.login, deals.c.server))]
