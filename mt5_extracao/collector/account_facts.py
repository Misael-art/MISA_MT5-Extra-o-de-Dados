"""Fatos nativos da conta (MT5 Plus §18.1.4): deals como o MT5 registrou, com identidade e proveniência.

    facts.ensure_schema(engine)
    added = facts.ingest_deals(engine, login, server, deals, source="terminal")
    rows = facts.load_deals(engine, login, server)

Chave natural ``login + servidor + ticket``; reingestão é idempotente e nenhum campo original é descartado
(``raw_json`` guarda o deal inteiro). Tabela nova e aditiva (INV-6). O ``_trade_ledger`` da pesquisa não é
tocado. As operações são **projeções** (`collector.projection`), nunca gravadas por cima dos fatos.

Um ticket já gravado que chega de novo é comparado campo a campo com o valor vigente (o fato original ou a revisão
aplicada) e classificado em (``_mt5p_account_deal_revisions``, aditiva):

- **retransmissão**: igual ao vigente; nada muda;
- **metadado**: difere só em comentário, identificador externo, motivo ou campo nativo sem coluna; fica registrado
  (``registrada``) e não altera totais;
- **correção financeira**: difere em lucro, custos, volume, preço, sentido, entrada, posição, magic, símbolo, ordem
  ou horário. Fica ``pendente`` e a operação afetada sai dos totais (``fato_em_revisao`` em
  ``collector.projection``) até uma decisão explícita (``resolve_revision``): ``aplicar`` (o valor observado passa a
  vigorar; outra revisão aplicada do mesmo ticket fica ``substituida``), ``rejeitar`` (mantém o vigente) ou
  ``reabrir``. A última chegada nunca vence sozinha. O fato original não é reescrito; cada revisão guarda o deal
  observado, a origem, a recepção, quantas vezes foi vista e o histórico de decisões
  (``_mt5p_account_deal_resolutions``).

A leitura incremental consulta só os tickets do lote recebido (em blocos), não o histórico inteiro da conta.

Ordens históricas (``history_orders_get``, ``_mt5p_account_orders``) são gravadas quando pedidas, na mesma transação
dos deals, com o recibo próprio da consulta (``_mt5p_account_order_sync``). São ordens já finalizadas no MT5: não são
as pendentes atuais (``orders_get``), nem os negócios executados (deals), nem intenções do operador. Uma ordem
conhecida que volta diferente não é sobrescrita: o recibo conta a divergência e guarda os tickets afetados. Só uma
consulta saudável (``ok`` ou ``vazio``) e com a mesma conta antes e depois grava recibo; falha ou indisponibilidade
não vira cobertura.
"""
from __future__ import annotations

import datetime as _dt
import hashlib
import json
import logging
import math
import threading

from sqlalchemy.exc import IntegrityError
from sqlalchemy import (JSON, BigInteger, Column, Float, ForeignKey, Index, Integer, MetaData, String, Table, Text,
                        UniqueConstraint, and_, insert, inspect, select, update)

log = logging.getLogger(__name__)

DEALS_TABLE = "_mt5p_account_deals"
SYNC_TABLE = "_mt5p_account_sync"
ORDERS_TABLE = "_mt5p_account_orders"
ORDER_SYNC_TABLE = "_mt5p_account_order_sync"
REVISIONS_TABLE = "_mt5p_account_deal_revisions"
RESOLUTIONS_TABLE = "_mt5p_account_deal_resolutions"
SCHEMA_VERSION = 1
REVISION_SCHEMA_VERSION = 1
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

orders = Table(
    ORDERS_TABLE, _metadata,
    Column("login", BigInteger, primary_key=True, autoincrement=False),
    Column("server", String(128), primary_key=True),
    Column("ticket", BigInteger, primary_key=True, autoincrement=False),
    Column("sort_time_msc", BigInteger, nullable=False),     # conclusão, senão criação (ms do servidor); -1 = sem horário
    Column("raw_json", Text, nullable=False),                # ordem como o MT5 entregou
    Column("source", String(32), nullable=False),
    Column("instance", String(64), nullable=False),
    Column("ingested_at", String(32), nullable=False),
    Column("schema_version", Integer, nullable=False),
    Index("ix_mt5p_account_orders_scope", "login", "server", "sort_time_msc", "ticket"),
)

order_syncs = Table(
    ORDER_SYNC_TABLE, _metadata,
    Column("id", Integer, primary_key=True),
    Column("login", BigInteger, nullable=False),
    Column("server", String(128), nullable=False),
    Column("instance", String(64), nullable=False),
    Column("observed_at_utc", String(40), nullable=False),
    Column("window_start", String(32), nullable=False),
    Column("window_end", String(32), nullable=False),
    Column("days", Integer, nullable=False),
    Column("state", String(16), nullable=False),             # ok | vazio (só consultas saudáveis gravam recibo)
    Column("read", Integer, nullable=False),
    Column("added", Integer, nullable=False),
    Column("divergent", Integer, nullable=False),
    Column("divergent_tickets", JSON, nullable=False),
    Index("ix_mt5p_account_order_sync_scope", "login", "server", "observed_at_utc", "id"),
)

revisions = Table(
    REVISIONS_TABLE, _metadata,
    Column("id", Integer, primary_key=True),
    Column("login", BigInteger, nullable=False),
    Column("server", String(128), nullable=False),
    Column("ticket", BigInteger, nullable=False),
    Column("kind", String(16), nullable=False),              # financeiro | metadado
    Column("state", String(16), nullable=False),             # pendente, aplicada, rejeitada, substituida, registrada
    Column("fingerprint", String(64), nullable=False),       # valores observados normalizados (sha-256)
    Column("fields", JSON, nullable=False),                  # [{field, current, observed}] frente ao vigente
    Column("observed", JSON, nullable=False),                # valores normalizados observados, por coluna
    Column("raw_json", Text, nullable=False),                # deal observado inteiro
    Column("source", String(32), nullable=False),
    Column("received_at", String(32), nullable=False),
    Column("sync_observed_at", String(40)),                  # recibo da leitura que trouxe a revisão, quando houver
    Column("last_seen_at", String(32), nullable=False),
    Column("seen_count", Integer, nullable=False),
    Column("schema_version", Integer, nullable=False),
    UniqueConstraint("login", "server", "ticket", "fingerprint", name="uq_mt5p_deal_revision_observed"),
    Index("ix_mt5p_deal_revision_scope", "login", "server", "state", "ticket"),
)

resolutions = Table(
    RESOLUTIONS_TABLE, _metadata,
    Column("id", Integer, primary_key=True),
    Column("revision_id", Integer, ForeignKey(f"{REVISIONS_TABLE}.id"), nullable=False),
    Column("decision", String(16), nullable=False),          # aplicar | rejeitar | reabrir | substituir
    Column("from_state", String(16), nullable=False),
    Column("to_state", String(16), nullable=False),
    Column("reason", Text, nullable=False),
    Column("actor", String(64), nullable=False),
    Column("decided_at", String(32), nullable=False),
    Index("ix_mt5p_deal_resolution_revision", "revision_id", "id"),
)

# Colunas comparadas: as que mudam a projeção (financeiras) e as que só descrevem o deal (metadados).
FINANCIAL_FIELDS = ("order_ticket", "time", "time_msc", "type", "entry", "magic", "position_id", "volume", "price",
                    "commission", "swap", "profit", "fee", "symbol")
METADATA_FIELDS = ("reason", "comment", "external_id")
COMPARED_FIELDS = FINANCIAL_FIELDS + METADATA_FIELDS
_RAW_MAPPED = {"ticket", "order", "time", "time_msc", "type", "entry", "magic", "position_id", "reason", "volume",
               "price", "commission", "swap", "profit", "fee", "symbol", "comment", "external_id"}
PENDING, APPLIED, REJECTED, SUPERSEDED, RECORDED = "pendente", "aplicada", "rejeitada", "substituida", "registrada"
FINANCIAL, METADATA = "financeiro", "metadado"
DECISIONS = {"aplicar": ({PENDING}, APPLIED), "rejeitar": ({PENDING}, REJECTED),
             "reabrir": ({APPLIED, REJECTED, SUPERSEDED}, PENDING)}
_CHUNK = 900                      # abaixo do limite histórico de 999 parâmetros do SQLite

_schema_lock = threading.Lock()
_write_lock = threading.Lock()


class RevisionError(ValueError):
    """Decisão recusada: ``code`` em ``revisao_inexistente``, ``parametro_invalido`` ou ``estado_incompativel``."""

    def __init__(self, code, message):
        super().__init__(message)
        self.code = code


def ensure_schema(engine, *, with_sync=False, with_orders=False) -> None:
    """Cria as tabelas na primeira gravação (aditivas). Leituras nunca criam tabela."""
    with _schema_lock:
        tables = [deals, revisions, resolutions] + ([syncs] if with_sync else []) + \
                 ([orders, order_syncs] if with_orders else [])
        _metadata.create_all(engine, tables=tables)


def _exists(engine) -> bool:
    return inspect(engine).has_table(DEALS_TABLE)


def ingest_deals(engine, login, server, rows, source: str = "terminal", *, receipt=None) -> int:
    """Grava deals inéditos e, se presente, o recibo da mesma leitura na mesma transação. Devolve os novos."""
    return ingest(engine, login, server, rows, source, receipt=receipt)["added"]


def ingest(engine, login, server, rows, source: str = "terminal", *, receipt=None, order_rows=None,
           order_receipt=None) -> dict:
    """Como ``ingest_deals``, devolvendo também a classificação dos tickets já conhecidos.

    ``{"added", "retransmitted", "metadata", "financial", "known"}``: novos, iguais ao vigente, revisões de metadado
    novas, correções financeiras novas (pendentes) e revisões já registradas vistas de novo. Com ``order_receipt``
    (consulta de ordens históricas saudável), grava também as ordens e o recibo delas na mesma transação e acrescenta
    ``"orders": {"added", "divergent"}``.
    """
    login, server = int(login), str(server)
    rows = [row for row in rows or [] if row.get("ticket") is not None]
    if not rows and receipt is None and order_receipt is None:
        return _summary()
    ensure_schema(engine, with_sync=receipt is not None, with_orders=order_receipt is not None)
    order_rows = [row for row in order_rows or [] if row.get("ticket") is not None]
    with _write_lock:
        try:
            return _ingest(engine, login, server, rows, source, receipt, order_rows, order_receipt)
        except IntegrityError:          # outro processo gravou os mesmos tickets entre a leitura e a gravação
            log.info("Fatos da conta %s@%s: corrida com outra gravação; relendo os tickets conhecidos.", login, server)
            return _ingest(engine, login, server, rows, source, receipt, order_rows, order_receipt)


def _summary(**values):
    return {"added": 0, "retransmitted": 0, "metadata": 0, "financial": 0, "known": 0, **values}


def _number(value, cast=float):
    try:
        number = None if value is None else cast(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return None if isinstance(number, float) and not math.isfinite(number) else number


def _record(row, login, server, source, now) -> dict:
    return {
        "login": login, "server": server, "ticket": int(row["ticket"]),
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
        "ingested_at": now, "schema_version": SCHEMA_VERSION}


def _extras(raw_json) -> dict:
    """Campos nativos sem coluna própria (o MT5 pode acrescentar campos novos)."""
    try:
        raw = json.loads(raw_json or "{}")
    except ValueError:
        return {}
    return {key: value for key, value in raw.items() if key not in _RAW_MAPPED} if isinstance(raw, dict) else {}


def _same(a, b) -> bool:
    if a is None or b is None:
        return a is None and b is None
    if isinstance(a, float) or isinstance(b, float):
        try:
            return math.isclose(float(a), float(b), rel_tol=1e-12, abs_tol=1e-9)
        except (TypeError, ValueError):
            return False
    return a == b


def _values(record) -> dict:
    return {name: record.get(name) for name in COMPARED_FIELDS}


def _fingerprint(values, extras) -> str:
    canonical = json.dumps({"values": values, "extras": extras}, sort_keys=True, default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _diff(current, current_extras, observed, observed_extras) -> list:
    fields = [{"field": name, "current": current.get(name), "observed": observed.get(name)}
              for name in COMPARED_FIELDS if not _same(current.get(name), observed.get(name))]
    for key in sorted(set(current_extras) | set(observed_extras)):
        if current_extras.get(key) != observed_extras.get(key):
            fields.append({"field": f"raw:{key}", "current": current_extras.get(key),
                           "observed": observed_extras.get(key)})
    return fields


def _chunks(values, size=_CHUNK):
    values = list(values)
    for index in range(0, len(values), size):
        yield values[index:index + size]


def _stored(connection, login, server, tickets) -> dict:
    """Fato original e revisões de cada ticket do lote: só os tickets pedidos, em blocos."""
    known = {}
    columns = [deals.c.ticket, deals.c.raw_json]         # as colunas comparadas derivam deste JSON (``_record``)
    revision_cols = [revisions.c.id, revisions.c.ticket, revisions.c.state, revisions.c.fingerprint,
                     revisions.c.observed, revisions.c.raw_json]
    has_revisions = inspect(connection).has_table(REVISIONS_TABLE)
    for chunk in _chunks(sorted(tickets)):
        for row in connection.execute(select(*columns).where(
                and_(deals.c.login == login, deals.c.server == server, deals.c.ticket.in_(chunk)))).mappings():
            known[row["ticket"]] = {"row": row, "revisions": {}}
        if has_revisions:
            for row in connection.execute(select(*revision_cols).where(and_(
                    revisions.c.login == login, revisions.c.server == server, revisions.c.ticket.in_(chunk)))
                    .order_by(revisions.c.id)).mappings():
                if row["ticket"] in known:
                    known[row["ticket"]]["revisions"][row["fingerprint"]] = dict(row)
    return known


def _effective(entry):
    """Deal vigente de um ticket conhecido (valores, campos extras, JSON): a revisão aplicada ou o original."""
    applied = [r for r in entry["revisions"].values() if r["state"] == APPLIED]
    if applied:
        revision = max(applied, key=lambda r: r["id"])
        return revision["observed"], _extras(revision["raw_json"]), revision["raw_json"]
    raw = entry["row"]["raw_json"]
    try:
        original = json.loads(raw)
    except ValueError:
        original = {}
    return _values(_record({**original, "ticket": 0}, 0, "", "", "")), _extras(raw), raw


def _ingest(engine, login, server, rows, source, receipt, order_rows=(), order_receipt=None) -> dict:
    now = _dt.datetime.now(_dt.timezone.utc).isoformat(timespec="seconds")
    sync_at = (receipt or {}).get("observed_at_utc")
    summary = _summary()
    with engine.begin() as connection:
        known = _stored(connection, login, server, {int(row["ticket"]) for row in rows}) if rows else {}
        fresh, created, bumps = [], [], {}
        for row in rows:
            ticket = int(row["ticket"])
            entry = known.get(ticket)
            if entry is not None and not any(r["state"] == APPLIED for r in entry["revisions"].values()):
                raw = json.dumps(row, sort_keys=True, default=str)
                if raw == entry["row"]["raw_json"]:          # caminho rápido: o mesmo deal, byte a byte
                    summary["retransmitted"] += 1
                    continue
            record = _record(row, login, server, source, now)
            if entry is None:
                fresh.append(record)
                known[ticket] = {"row": record, "revisions": {}}
                continue
            observed, observed_extras = _values(record), _extras(record["raw_json"])
            current, current_extras, _ = _effective(entry)
            fields = _diff(current, current_extras, observed, observed_extras)
            if not fields:
                summary["retransmitted"] += 1
                continue
            fingerprint = _fingerprint(observed, observed_extras)
            seen = entry["revisions"].get(fingerprint)
            if seen is not None:
                if "id" in seen:
                    bumps[seen["id"]] = bumps.get(seen["id"], 0) + 1
                else:                                    # repetida no mesmo lote, ainda não gravada
                    seen["values"]["seen_count"] += 1
                summary["known"] += 1
                continue
            kind = FINANCIAL if any(f["field"] in FINANCIAL_FIELDS for f in fields) else METADATA
            values = {"login": login, "server": server, "ticket": ticket, "kind": kind,
                      "state": PENDING if kind == FINANCIAL else RECORDED, "fingerprint": fingerprint,
                      "fields": fields, "observed": observed, "raw_json": record["raw_json"], "source": source[:32],
                      "received_at": now, "sync_observed_at": sync_at, "last_seen_at": now, "seen_count": 1,
                      "schema_version": REVISION_SCHEMA_VERSION}
            created.append(values)
            entry["revisions"][fingerprint] = {"ticket": ticket, "state": values["state"], "fingerprint": fingerprint,
                                               "observed": observed, "raw_json": record["raw_json"], "values": values}
            summary["financial" if kind == FINANCIAL else "metadata"] += 1
        if created:
            connection.execute(insert(revisions), created)
            for values in created[:20]:
                log.warning("Fatos da conta %s@%s: ticket %s chegou com %s diferente do vigente (%s, %s).", login,
                            server, values["ticket"], ", ".join(f["field"] for f in values["fields"]), values["kind"],
                            values["state"])
            if len(created) > 20:
                log.warning("Fatos da conta %s@%s: mais %d revisão(ões) registrada(s) nesta leitura.", login, server,
                            len(created) - 20)
        for increment in sorted(set(bumps.values())):
            for chunk in _chunks(sorted(i for i, n in bumps.items() if n == increment)):
                connection.execute(update(revisions).where(revisions.c.id.in_(chunk))
                                   .values(seen_count=revisions.c.seen_count + increment, last_seen_at=now))
        if fresh:
            connection.execute(insert(deals), fresh)
        if receipt is not None:
            connection.execute(insert(syncs).values(**receipt, login=login, server=server, added=len(fresh)))
        if order_receipt is not None:
            summary["orders"] = _ingest_orders(connection, login, server, order_rows, source, order_receipt, now)
    summary["added"] = len(fresh)
    log.info("Fatos da conta %s@%s: %d deal(s) novo(s) de %d lido(s); %d retransmitido(s), %d metadado(s), "
             "%d correção(ões) financeira(s) nova(s).", login, server, len(fresh), len(rows), summary["retransmitted"],
             summary["metadata"], summary["financial"])
    return summary


def _order_time(row):
    for name, scale in (("time_done_msc", 1), ("time_done", 1000), ("time_setup_msc", 1), ("time_setup", 1000)):
        value = _number(row.get(name), int)
        if value:
            return value * scale
    return -1


def _ingest_orders(connection, login, server, rows, source, receipt, now) -> dict:
    """Ordens inéditas e recibo da consulta; ordem conhecida que volta diferente é contada, nunca sobrescrita."""
    candidates = {}
    for row in rows:
        candidates.setdefault(int(row["ticket"]), json.dumps(row, sort_keys=True, default=str))
    known = {}
    for chunk in _chunks(sorted(candidates)):
        known.update(connection.execute(select(orders.c.ticket, orders.c.raw_json).where(and_(
            orders.c.login == login, orders.c.server == server, orders.c.ticket.in_(chunk)))).all())
    fresh, divergent = [], []
    for ticket, raw in candidates.items():
        if ticket not in known:
            fresh.append({"login": login, "server": server, "ticket": ticket,
                          "sort_time_msc": _order_time(json.loads(raw)), "raw_json": raw, "source": source[:32],
                          "instance": str(receipt["instance"])[:64], "ingested_at": now,
                          "schema_version": SCHEMA_VERSION})
        elif known[ticket] != raw:
            divergent.append(ticket)
    if fresh:
        connection.execute(insert(orders), fresh)
    if divergent:
        log.warning("Ordens históricas %s@%s: %d ordem(ns) conhecida(s) voltaram diferentes (%s); original mantido.",
                    login, server, len(divergent), ", ".join(map(str, sorted(divergent)[:20])))
    connection.execute(insert(order_syncs).values(**receipt, login=login, server=server, added=len(fresh),
                                                  divergent=len(divergent),
                                                  divergent_tickets=sorted(divergent)[:200]))
    return {"added": len(fresh), "divergent": len(divergent)}


def latest_order_sync(engine, login, server) -> dict | None:
    if not inspect(engine).has_table(ORDER_SYNC_TABLE):
        return None
    with engine.connect() as connection:
        row = connection.execute(select(order_syncs).where(and_(
            order_syncs.c.login == int(login), order_syncs.c.server == str(server)))
            .order_by(order_syncs.c.observed_at_utc.desc(), order_syncs.c.id.desc()).limit(1)).mappings().first()
    if row is None:
        return None
    return {"instance": row["instance"], "observed_at_utc": row["observed_at_utc"],
            "window": {"from": row["window_start"], "to": row["window_end"], "days": row["days"]},
            "state": row["state"], "read": row["read"], "added": row["added"], "divergent": row["divergent"],
            "divergent_tickets": row["divergent_tickets"]}


def order_history(engine, login, server, *, limit=250, cursor=None) -> dict | None:
    """Página de ordens históricas, mais recentes primeiro, com cursor estável (horário, ticket).

    ``None`` quando a conta nunca teve uma consulta de ordens confirmada. ``cursor`` é o ``next`` da página anterior;
    a paginação por chave não pula nem repete ordens quando novas chegam entre as páginas.
    """
    sync = latest_order_sync(engine, login, server)
    if sync is None:
        return None
    from sqlalchemy import func, or_
    login, server = int(login), str(server)
    scope = and_(orders.c.login == login, orders.c.server == server)
    query = select(orders).where(scope)
    if cursor is not None:
        when, ticket = cursor
        query = query.where(or_(orders.c.sort_time_msc < when,
                                and_(orders.c.sort_time_msc == when, orders.c.ticket < ticket)))
    with engine.connect() as connection:
        total = connection.execute(select(func.count()).select_from(orders).where(scope)).scalar_one()
        rows = list(connection.execute(query.order_by(orders.c.sort_time_msc.desc(), orders.c.ticket.desc())
                                       .limit(limit + 1)).mappings())
    page = rows[:limit]
    items = [{**json.loads(row["raw_json"]), "ticket": row["ticket"],
              "provenance": {"source": row["source"], "instance": row["instance"], "ingested_at_utc": row["ingested_at"],
                             "time_known": row["sort_time_msc"] >= 0}} for row in page]
    following = f"{page[-1]['sort_time_msc']}:{page[-1]['ticket']}" if len(rows) > limit else None
    return {"items": items, "total": total, "next": following, "last_sync": sync}


def load_deals(engine, login, server, *, effective=True) -> list:
    """Deals da conta. Com ``effective`` (padrão), a revisão aplicada substitui os valores do original e o deal
    informa ``revision`` (o original dos campos trocados) e ``pending_revisions`` (correções sem decisão)."""
    if not _exists(engine):
        return []
    login, server = int(login), str(server)
    with engine.connect() as connection:
        result = connection.execute(
            select(deals).where(and_(deals.c.login == login, deals.c.server == server))
            .order_by(deals.c.time_msc, deals.c.ticket))
        out = [dict(row) for row in result.mappings()]
        by_ticket = {}
        if effective and inspect(connection).has_table(REVISIONS_TABLE):
            for row in connection.execute(select(revisions).where(and_(
                    revisions.c.login == login, revisions.c.server == server, revisions.c.kind == FINANCIAL,
                    revisions.c.state.in_((PENDING, APPLIED)))).order_by(revisions.c.id)).mappings():
                by_ticket.setdefault(row["ticket"], []).append(dict(row))
    for item in out:
        for revision in by_ticket.get(item["ticket"], ()):
            if revision["state"] == PENDING:
                item.setdefault("pending_revisions", []).append(revision["id"])
            else:
                changed = {f["field"] for f in revision["fields"] if not f["field"].startswith("raw:")}
                item["revision"] = {"id": revision["id"], "received_at": revision["received_at"],
                                    "source": revision["source"],
                                    "original": {name: item[name] for name in sorted(changed) if name in item}}
                item.update({name: revision["observed"].get(name) for name in COMPARED_FIELDS})
        item["order"] = item.pop("order_ticket")
    if effective:
        out.sort(key=lambda d: (d["time_msc"] if d["time_msc"] is not None else -1, d["ticket"]))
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


def _revision_dict(row, history) -> dict:
    return {"id": row["id"], "login": row["login"], "server": row["server"], "ticket": row["ticket"],
            "kind": row["kind"], "state": row["state"], "fields": row["fields"], "source": row["source"],
            "received_at": row["received_at"], "sync_observed_at": row["sync_observed_at"],
            "last_seen_at": row["last_seen_at"], "seen_count": row["seen_count"],
            "position_id": (row["observed"] or {}).get("position_id"), "history": history}


def _history(connection, ids) -> dict:
    out = {}
    for chunk in _chunks(sorted(ids)):
        for row in connection.execute(select(resolutions).where(resolutions.c.revision_id.in_(chunk))
                                      .order_by(resolutions.c.id)).mappings():
            out.setdefault(row["revision_id"], []).append(
                {"decision": row["decision"], "from": row["from_state"], "to": row["to_state"],
                 "reason": row["reason"], "actor": row["actor"], "at": row["decided_at"]})
    return out


def _revisions_by(engine, *conditions, limit=200) -> list:
    with engine.connect() as connection:
        rows = [dict(r) for r in connection.execute(select(revisions).where(and_(*conditions))
                                                    .order_by(revisions.c.id.desc()).limit(limit)).mappings()]
        history = _history(connection, [r["id"] for r in rows]) if rows else {}
    return [_revision_dict(row, history.get(row["id"], [])) for row in rows]


def list_revisions(engine, login, server, *, state=None, limit=200) -> list:
    """Revisões da conta, mais novas primeiro, com o histórico de decisões. Leitura não cria tabela."""
    if not inspect(engine).has_table(REVISIONS_TABLE):
        return []
    conditions = [revisions.c.login == int(login), revisions.c.server == str(server)]
    if state:
        conditions.append(revisions.c.state == state)
    return _revisions_by(engine, *conditions, limit=limit)


def revision_summary(engine, login, server, *, limit=50) -> dict:
    """Contagem por estado e as correções financeiras pendentes (as que suspendem a certificação dos totais)."""
    empty = {"pending": 0, "applied": 0, "rejected": 0, "superseded": 0, "metadata": 0, "pending_items": []}
    if not inspect(engine).has_table(REVISIONS_TABLE):
        return empty
    from sqlalchemy import func
    with engine.connect() as connection:
        counts = dict(connection.execute(select(revisions.c.state, func.count()).where(and_(
            revisions.c.login == int(login), revisions.c.server == str(server))).group_by(revisions.c.state)).all())
    names = {PENDING: "pending", APPLIED: "applied", REJECTED: "rejected", SUPERSEDED: "superseded",
             RECORDED: "metadata"}
    summary = {**empty, **{names[state]: count for state, count in counts.items() if state in names}}
    if summary["pending"] and limit:
        summary["pending_items"] = list_revisions(engine, login, server, state=PENDING, limit=limit)
    return summary


def resolve_revision(engine, revision_id, login, server, decision, reason, actor="operador") -> dict:
    """Decide uma correção financeira da conta indicada: ``aplicar``, ``rejeitar`` ou ``reabrir``, com motivo.

    A revisão de outra conta é tratada como inexistente. Aplicar uma revisão marca outra já aplicada no mesmo ticket
    como ``substituida``. Tudo numa transação; o histórico de decisões nunca é apagado.
    """
    if decision not in DECISIONS:
        raise RevisionError("parametro_invalido", "decision deve ser aplicar, rejeitar ou reabrir.")
    reason = (reason or "").strip()
    if not 3 <= len(reason) <= 500:
        raise RevisionError("parametro_invalido", "Informe o motivo da decisão (3 a 500 caracteres).")
    if not inspect(engine).has_table(REVISIONS_TABLE):
        raise RevisionError("revisao_inexistente", "Revisão inexistente nesta conta.")
    allowed, target = DECISIONS[decision]
    now = _dt.datetime.now(_dt.timezone.utc).isoformat(timespec="seconds")
    actor = (actor or "operador")[:64]
    with _write_lock, engine.begin() as connection:
        row = connection.execute(select(revisions).where(and_(
            revisions.c.id == int(revision_id), revisions.c.login == int(login),
            revisions.c.server == str(server)))).mappings().first()
        if row is None:
            raise RevisionError("revisao_inexistente", "Revisão inexistente nesta conta.")
        if row["kind"] != FINANCIAL:
            raise RevisionError("estado_incompativel", "Alteração de metadado não altera totais e não pede decisão.")
        if row["state"] not in allowed:
            raise RevisionError("estado_incompativel",
                                f"A revisão está {row['state']}; {decision} vale para {', '.join(sorted(allowed))}.")
        moved = connection.execute(update(revisions).where(and_(revisions.c.id == row["id"],
                                                                revisions.c.state == row["state"]))
                                   .values(state=target))
        if moved.rowcount != 1:                      # outro leitor decidiu entre a leitura e a gravação
            raise RevisionError("estado_incompativel", "A revisão mudou de estado durante a decisão; recarregue.")
        records = [{"revision_id": row["id"], "decision": decision, "from_state": row["state"], "to_state": target,
                    "reason": reason, "actor": actor, "decided_at": now}]
        if target == APPLIED:
            for other in connection.execute(select(revisions.c.id).where(and_(
                    revisions.c.login == row["login"], revisions.c.server == row["server"],
                    revisions.c.ticket == row["ticket"], revisions.c.state == APPLIED,
                    revisions.c.id != row["id"]))).scalars().all():
                connection.execute(update(revisions).where(revisions.c.id == other).values(state=SUPERSEDED))
                records.append({"revision_id": other, "decision": "substituir", "from_state": APPLIED,
                                "to_state": SUPERSEDED, "reason": f"substituída pela revisão {row['id']}",
                                "actor": actor, "decided_at": now})
        connection.execute(insert(resolutions), records)
    log.warning("Fatos da conta %s@%s: revisão %s do ticket %s %s → %s (%s).", login, server, row["id"],
                row["ticket"], row["state"], target, decision)
    return _revisions_by(engine, revisions.c.id == row["id"])[0]
