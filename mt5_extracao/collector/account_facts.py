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
from sqlalchemy import (JSON, BigInteger, Column, Float, Index, Integer, MetaData, String, Table, Text, and_,
                        insert, inspect, select)

log = logging.getLogger(__name__)

DEALS_TABLE = "_mt5p_account_deals"
SYNC_TABLE = "_mt5p_account_sync"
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


syncs = Table(
    SYNC_TABLE, _metadata,
    Column("id", Integer, primary_key=True),
    Column("login", BigInteger, nullable=False),
    Column("server", String(128), nullable=False),
    Column("instance", String(64), nullable=False),
    Column("observed_at_utc", String(32), nullable=False),
    Column("window_start", String(32), nullable=False),
    Column("window_end", String(32), nullable=False),
    Column("days", Integer, nullable=False),
    Column("state", String(16), nullable=False),
    Column("read", Integer, nullable=False),
    Column("added", Integer, nullable=False),
    Column("incomplete_count", Integer, nullable=False),
    Column("incomplete_reasons", JSON, nullable=False),
    Index("ix_mt5p_account_sync_scope", "login", "server", "observed_at_utc", "id"),
)

_schema_lock = threading.Lock()
_write_lock = threading.Lock()


def ensure_schema(engine, *, with_sync=False) -> None:
    """Cria a tabela na primeira gravação (aditiva). Leituras nunca criam tabela."""
    with _schema_lock:
        _metadata.create_all(engine, tables=[deals, syncs] if with_sync else [deals])


def _exists(engine) -> bool:
    return inspect(engine).has_table(DEALS_TABLE)


def _number(value, cast=float):
    try:
        return None if value is None else cast(value)
    except (TypeError, ValueError):
        return None


def ingest_deals(engine, login, server, rows, source: str = "terminal", *, receipt=None) -> int:
    """Grava deals inéditos e, se presente, o recibo da mesma leitura na mesma transação."""
    login, server = int(login), str(server)
    rows = [row for row in rows or [] if row.get("ticket") is not None]
    if not rows and receipt is None:
        return 0
    ensure_schema(engine, with_sync=receipt is not None)
    with _write_lock:
        try:
            return _ingest(engine, login, server, rows, source, receipt)
        except IntegrityError:          # outro processo gravou os mesmos tickets entre a leitura e a gravação
            log.info("Fatos da conta %s@%s: corrida com outra gravação; relendo os tickets conhecidos.", login, server)
            return _ingest(engine, login, server, rows, source, receipt)


def _ingest(engine, login, server, rows, source, receipt) -> int:
    now = _dt.datetime.now(_dt.timezone.utc).isoformat(timespec="seconds")
    with engine.begin() as connection:
        known = set()
        if rows:
            known = set(connection.execute(
                select(deals.c.ticket).where(and_(deals.c.login == login, deals.c.server == server))).scalars())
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
        if receipt is not None:
            connection.execute(insert(syncs).values(**receipt, login=login, server=server, added=len(fresh)))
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


def latest_sync(engine, login, server) -> dict | None:
    """Última leitura observada, independentemente do total acumulado na base."""
    if not inspect(engine).has_table(SYNC_TABLE):
        return None
    with engine.connect() as connection:
        row = connection.execute(select(syncs).where(syncs.c.login == login, syncs.c.server == server)
                                 .order_by(syncs.c.observed_at_utc.desc(), syncs.c.id.desc()).limit(1)).mappings().first()
    if row is None:
        return None
    return {"instance": row["instance"], "observed_at_utc": row["observed_at_utc"],
            "window": {"from": row["window_start"], "to": row["window_end"], "days": row["days"]},
            "state": row["state"], "read": row["read"], "added": row["added"],
            "incomplete_count": row["incomplete_count"], "incomplete_reasons": row["incomplete_reasons"]}


def accounts(engine) -> list:
    """Contas com deals ou uma sincronização confirmada, inclusive uma leitura vazia."""
    if not _exists(engine):
        return []
    from sqlalchemy import func
    with engine.connect() as connection:
        known = {(login, server): {"login": login, "server": server, "deals": count, "last_time": last}
                 for login, server, count, last in connection.execute(
                     select(deals.c.login, deals.c.server, func.count(), func.max(deals.c.time))
                     .group_by(deals.c.login, deals.c.server))}
        if inspect(connection).has_table(SYNC_TABLE):
            for login, server in connection.execute(select(syncs.c.login, syncs.c.server).distinct()):
                known.setdefault((login, server), {"login": login, "server": server, "deals": 0, "last_time": None})
    return [known[key] for key in sorted(known)]
