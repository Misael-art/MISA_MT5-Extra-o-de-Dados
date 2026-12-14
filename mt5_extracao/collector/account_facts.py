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
"""
from __future__ import annotations

import datetime as _dt
import hashlib
import json
import logging
import math
from contextlib import contextmanager

from sqlalchemy import (JSON, BigInteger, Column, Float, ForeignKey, Index, Integer, MetaData, String, Table, Text,
                        UniqueConstraint, and_, func, insert, inspect, or_, select, update)

from . import projection

log = logging.getLogger(__name__)

DEALS_TABLE = "_mt5p_account_deals"
SYNC_TABLE = "_mt5p_account_sync"
REVISIONS_TABLE = "_mt5p_account_deal_revisions"
RESOLUTIONS_TABLE = "_mt5p_account_deal_resolutions"
SCHEMA_VERSION = 1
REVISION_SCHEMA_VERSION = 2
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

decision_contexts = Table(
    "_mt5p_account_deal_decision_contexts", _metadata,
    Column("resolution_id", Integer, ForeignKey(f"{RESOLUTIONS_TABLE}.id"), primary_key=True, autoincrement=False),
    Column("version", String(64), nullable=False),
    Column("basis", JSON, nullable=False),
    Column("fields", JSON, nullable=False),
    Column("impact", JSON, nullable=False),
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

class RevisionError(ValueError):
    """Decisão recusada com código de erro estável para a API."""

    def __init__(self, code, message):
        super().__init__(message)
        self.code = code


@contextmanager
def _write_transaction(engine, scope):
    """Serializa coleta e decisão por conta, inclusive entre instâncias da API."""
    with engine.begin() as connection:
        if connection.dialect.name == "sqlite":
            connection.exec_driver_sql("BEGIN IMMEDIATE")
        elif connection.dialect.name == "postgresql":
            key = hashlib.sha256(json.dumps(["mt5p-facts", *scope]).encode()).digest()[:8]
            connection.execute(select(func.pg_advisory_xact_lock(int.from_bytes(key, "big", signed=True))))
        yield connection


@contextmanager
def _read_transaction(engine):
    with engine.connect() as connection:
        if connection.dialect.name == "postgresql":
            connection.execution_options(isolation_level="REPEATABLE READ")
        with connection.begin():
            if connection.dialect.name == "sqlite":
                connection.exec_driver_sql("BEGIN")
            yield connection


def ensure_schema(engine, *, with_sync=False) -> None:
    """Cria as tabelas na primeira gravação (aditivas). Leituras nunca criam tabela."""
    tables = [deals, revisions, resolutions, decision_contexts] + ([syncs] if with_sync else [])
    inspector = inspect(engine)
    if not all(inspector.has_table(table.name) for table in tables):
        with _write_transaction(engine, ("schema",)) as connection:
            _metadata.create_all(connection, tables=tables)


def _exists(engine) -> bool:
    return inspect(engine).has_table(DEALS_TABLE)


def ingest_deals(engine, login, server, rows, source: str = "terminal", *, receipt=None) -> int:
    """Grava deals inéditos e, se presente, o recibo da mesma leitura na mesma transação. Devolve os novos."""
    return ingest(engine, login, server, rows, source, receipt=receipt)["added"]


def ingest(engine, login, server, rows, source: str = "terminal", *, receipt=None) -> dict:
    """Como ``ingest_deals``, devolvendo também a classificação dos tickets já conhecidos.

    ``{"added", "retransmitted", "metadata", "financial", "known"}``: novos, iguais ao vigente, revisões de metadado
    novas, correções financeiras novas (pendentes) e revisões já registradas vistas de novo.
    """
    login, server = int(login), str(server)
    rows = [row for row in rows or [] if row.get("ticket") is not None]
    if not rows and receipt is None:
        return _summary()
    ensure_schema(engine, with_sync=receipt is not None)
    return _ingest(engine, login, server, rows, source, receipt)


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
                     revisions.c.kind, revisions.c.observed, revisions.c.raw_json, revisions.c.fields]
    for chunk in _chunks(sorted(tickets)):
        for row in connection.execute(select(*columns).where(
                and_(deals.c.login == login, deals.c.server == server, deals.c.ticket.in_(chunk)))).mappings():
            known[row["ticket"]] = {"row": row, "revisions": []}
        for row in connection.execute(select(*revision_cols).where(and_(
                revisions.c.login == login, revisions.c.server == server, revisions.c.ticket.in_(chunk)))
                .order_by(revisions.c.id)).mappings():
            if row["ticket"] in known:
                known[row["ticket"]]["revisions"].append(dict(row))
    return known


def _applied(entry):
    return next((r for r in reversed(entry["revisions"]) if r["state"] == APPLIED), None)


def _effective(entry):
    """Deal vigente de um ticket conhecido (valores, campos extras, JSON): a revisão aplicada ou o original."""
    revision = _applied(entry)
    if revision is not None:
        return revision["observed"], _extras(revision["raw_json"]), revision["raw_json"]
    raw = entry["row"]["raw_json"]
    try:
        original = json.loads(raw)
    except ValueError:
        original = {}
    return _values(_record({**original, "ticket": 0}, 0, "", "", "")), _extras(raw), raw


def _financial_values(values):
    return {name: values.get(name) for name in FINANCIAL_FIELDS}


def _same_financial(left, right):
    return all(_same(left.get(name), right.get(name)) for name in FINANCIAL_FIELDS)


def _rejected_bases(connection, known):
    ids = [rev["id"] for entry in known.values() for rev in entry["revisions"] if rev["state"] == REJECTED]
    bases = {}
    for chunk in _chunks(ids):
        query = (select(resolutions.c.revision_id, decision_contexts.c.basis)
                 .select_from(resolutions.outerjoin(decision_contexts))
                 .where(resolutions.c.revision_id.in_(chunk), resolutions.c.decision == "rejeitar")
                 .order_by(resolutions.c.id))
        bases.update(connection.execute(query).all())
    return bases


def _matching_revision(entry, kind, observed, extras, current, rejected_bases):
    for previous in reversed(entry["revisions"]):
        if previous["kind"] != kind:
            continue
        if kind == METADATA:
            if not _diff(previous["observed"], _extras(previous["raw_json"]), observed, extras):
                return previous
            continue
        if not _same_financial(previous["observed"], observed):
            continue
        if previous["state"] == PENDING:
            return previous
        if previous["state"] == REJECTED:
            basis = rejected_bases.get(previous["id"])
            if basis is None:
                # Decisões v1 guardavam a comparação inicial. Preserve a rejeição nesse contexto conhecido.
                basis = {**previous["observed"], **{f["field"]: f["current"] for f in previous["fields"]}}
            return previous if _same_financial(basis, current) else None
        # O horário do deal identifica o evento negociado, não a versão dos seus valores no broker.
        # Ao reaparecer conteúdo substituído, a leitura do terminal não prova que seja anterior.
        return None
    return None


def _ingest(engine, login, server, rows, source, receipt) -> dict:
    now = _dt.datetime.now(_dt.timezone.utc).isoformat(timespec="seconds")
    sync_at = (receipt or {}).get("observed_at_utc")
    summary = _summary()
    with _write_transaction(engine, (login, server)) as connection:
        known = _stored(connection, login, server, {int(row["ticket"]) for row in rows}) if rows else {}
        rejected_bases = _rejected_bases(connection, known)
        fresh, created, bumps = [], [], {}
        for row in rows:
            ticket = int(row["ticket"])
            entry = known.get(ticket)
            if entry is not None and _applied(entry) is None:
                raw = json.dumps(row, sort_keys=True, default=str)
                if raw == entry["row"]["raw_json"]:          # caminho rápido: o mesmo deal, byte a byte
                    summary["retransmitted"] += 1
                    continue
            record = _record(row, login, server, source, now)
            if entry is None:
                fresh.append(record)
                known[ticket] = {"row": record, "revisions": []}
                continue
            observed, observed_extras = _values(record), _extras(record["raw_json"])
            current, current_extras, _ = _effective(entry)
            fields = _diff(current, current_extras, observed, observed_extras)
            if not fields:
                summary["retransmitted"] += 1
                continue
            kind = FINANCIAL if any(f["field"] in FINANCIAL_FIELDS for f in fields) else METADATA
            seen = _matching_revision(entry, kind, observed, observed_extras, current, rejected_bases)
            if seen is not None:
                if "id" in seen:
                    bumps[seen["id"]] = bumps.get(seen["id"], 0) + 1
                else:                                    # repetida no mesmo lote, ainda não gravada
                    seen["values"]["seen_count"] += 1
                summary["known"] += 1
                continue
            fingerprint = _fingerprint(observed, observed_extras)
            if any(r["fingerprint"] == fingerprint for r in entry["revisions"]):
                # A chave legada é única por ticket. Diferencie o próximo ciclo sem alterar o esquema antigo.
                last_id = max(r["id"] for r in entry["revisions"] if "id" in r)
                fingerprint = hashlib.sha256(f"{fingerprint}:{last_id}".encode()).hexdigest()
            values = {"login": login, "server": server, "ticket": ticket, "kind": kind,
                      "state": PENDING if kind == FINANCIAL else RECORDED, "fingerprint": fingerprint,
                      "fields": fields, "observed": observed, "raw_json": record["raw_json"], "source": source[:32],
                      "received_at": now, "sync_observed_at": sync_at, "last_seen_at": now, "seen_count": 1,
                      "schema_version": REVISION_SCHEMA_VERSION}
            created.append(values)
            entry["revisions"].append({**values, "values": values})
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
    summary["added"] = len(fresh)
    log.info("Fatos da conta %s@%s: %d deal(s) novo(s) de %d lido(s); %d retransmitido(s), %d metadado(s), "
             "%d correção(ões) financeira(s) nova(s).", login, server, len(fresh), len(rows), summary["retransmitted"],
             summary["metadata"], summary["financial"])
    return summary


def load_deals(engine, login, server, *, effective=True) -> list:
    """Deals da conta. Com ``effective`` (padrão), a revisão aplicada substitui os valores do original e o deal
    informa ``revision`` (o original dos campos trocados) e ``pending_revisions`` (correções sem decisão)."""
    if not _exists(engine):
        return []
    with _read_transaction(engine) as connection:
        return _load_deals(connection, int(login), str(server), effective=effective)


def _load_deals(connection, login, server, *, effective=True, positions=None, ticket=None):
    query = select(deals).where(deals.c.login == login, deals.c.server == server)
    by_ticket = {}
    if effective and inspect(connection).has_table(REVISIONS_TABLE):
        active = select(revisions).where(
            revisions.c.login == login, revisions.c.server == server, revisions.c.kind == FINANCIAL,
            revisions.c.state.in_((PENDING, APPLIED))).order_by(revisions.c.id)
        for row in connection.execute(active).mappings():
            by_ticket.setdefault(row["ticket"], []).append(row)
    if positions is None:
        out = [dict(row) for row in connection.execute(query.order_by(deals.c.time_msc, deals.c.ticket)).mappings()]
    else:
        selected = {ticket} | {
            key for key, changes in by_ticket.items()
            if any(r["observed"].get("position_id") in positions for r in changes)
        }
        out = [dict(row) for row in connection.execute(query.where(deals.c.position_id.in_(positions))).mappings()]
        selected.difference_update(item["ticket"] for item in out)
        for chunk in _chunks(selected):
            out.extend(dict(row) for row in connection.execute(query.where(deals.c.ticket.in_(chunk))).mappings())
    for item in out:
        for revision in by_ticket.get(item["ticket"], ()):
            if revision["state"] == PENDING:
                item.setdefault("pending_revisions", []).append(revision["id"])
                proposal = revision["observed"]
                if proposal.get("type") in projection.TRADE_TYPES and proposal.get("position_id"):
                    item.setdefault("pending_positions", []).append(proposal["position_id"])
            else:
                changed = [name for name in COMPARED_FIELDS if not _same(item[name], revision["observed"].get(name))]
                item["revision"] = {"id": revision["id"], "received_at": revision["received_at"],
                                    "source": revision["source"],
                                    "original": {name: item[name] for name in changed}}
                item.update({name: revision["observed"].get(name) for name in COMPARED_FIELDS})
        item["order"] = item.pop("order_ticket")
    if effective:
        out.sort(key=lambda d: (d["time_msc"] if d["time_msc"] is not None else -1, d["ticket"]))
    return out


def latest_sync(engine, login, server) -> dict | None:
    """Última leitura observada, independentemente do total acumulado na base."""
    with engine.connect() as connection:
        return _latest_sync(connection, int(login), str(server))


def _latest_sync(connection, login, server):
    if not inspect(connection).has_table(SYNC_TABLE):
        return None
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


def _revision_dict(row, history, fields=None) -> dict:
    return {"id": row["id"], "login": row["login"], "server": row["server"], "ticket": row["ticket"],
            "kind": row["kind"], "state": row["state"], "fields": row["fields"] if fields is None else fields,
            "source": row["source"],
            "received_at": row["received_at"], "sync_observed_at": row["sync_observed_at"],
            "last_seen_at": row["last_seen_at"], "seen_count": row["seen_count"],
            "position_id": (row["observed"] or {}).get("position_id"), "history": history}


def _history(connection, ids) -> dict:
    out = {}
    query = select(resolutions)
    has_context = inspect(connection).has_table(decision_contexts.name)
    if has_context:
        query = query.add_columns(decision_contexts.c.version, decision_contexts.c.fields,
                                  decision_contexts.c.impact).select_from(resolutions.outerjoin(decision_contexts))
    for chunk in _chunks(sorted(ids)):
        for row in connection.execute(query.where(resolutions.c.revision_id.in_(chunk))
                                      .order_by(resolutions.c.id)).mappings():
            item = {"decision": row["decision"], "from": row["from_state"], "to": row["to_state"],
                    "reason": row["reason"], "actor": row["actor"], "at": row["decided_at"]}
            if has_context and row["version"]:
                item.update(version=row["version"], fields=row["fields"], impact=row["impact"])
            out.setdefault(row["revision_id"], []).append(item)
    return out


def _revisions_by(engine, *conditions, limit=200) -> list:
    with _read_transaction(engine) as connection:
        return _list_revisions(connection, *conditions, limit=limit)


def _list_revisions(connection, *conditions, limit):
    rows = connection.execute(select(revisions).where(*conditions).order_by(revisions.c.id.desc()).limit(limit)).mappings().all()
    if not rows:
        return []
    history = _history(connection, [r["id"] for r in rows])
    pending = [r for r in rows if r["state"] == PENDING]
    known = _stored(connection, pending[0]["login"], pending[0]["server"],
                    {r["ticket"] for r in pending}) if pending else {}
    return [_revision_dict(r, history.get(r["id"], []),
                           _live_fields(known[r["ticket"]], r) if r["ticket"] in known and r["state"] == PENDING else None)
            for r in rows]


def _live_fields(entry, row):
    current, extras, _ = _effective(entry)
    return _diff(current, extras, row["observed"], _extras(row["raw_json"]))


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
    with _read_transaction(engine) as connection:
        return _revision_summary(connection, int(login), str(server), limit=limit)


def _revision_summary(connection, login, server, *, limit=50):
    empty = {"pending": 0, "applied": 0, "rejected": 0, "superseded": 0, "metadata": 0, "pending_items": []}
    if not inspect(connection).has_table(REVISIONS_TABLE):
        return empty
    scope = (revisions.c.login == login, revisions.c.server == server)
    counts = dict(connection.execute(select(revisions.c.state, func.count()).where(*scope)
                                     .group_by(revisions.c.state)).all())
    names = {PENDING: "pending", APPLIED: "applied", REJECTED: "rejected", SUPERSEDED: "superseded",
             RECORDED: "metadata"}
    summary = {**empty, **{names[state]: count for state, count in counts.items() if state in names}}
    if summary["pending"] and limit:
        summary["pending_items"] = _list_revisions(connection, *scope, revisions.c.state == PENDING, limit=limit)
    return summary


def account_snapshot(engine, login, server) -> dict:
    """Uma única leitura consistente dos fatos, do recibo e das pendências exibidos juntos."""
    login, server = int(login), str(server)
    with _read_transaction(engine) as connection:
        rows = _load_deals(connection, login, server) if inspect(connection).has_table(DEALS_TABLE) else []
        return {"account": {"login": login, "server": server}, "deals": rows,
                "last_sync": _latest_sync(connection, login, server),
                "revisions": _revision_summary(connection, login, server)}


def _decision_row(connection, revision_id, login, server, decision):
    row = connection.execute(select(revisions).where(
        revisions.c.id == revision_id, revisions.c.login == login, revisions.c.server == server)).mappings().first()
    if row is None:
        raise RevisionError("revisao_inexistente", "Revisão inexistente nesta conta.")
    if row["kind"] != FINANCIAL:
        raise RevisionError("estado_incompativel", "Alteração de metadado não altera totais e não pede decisão.")
    allowed, _ = DECISIONS[decision]
    if row["state"] not in allowed:
        raise RevisionError("estado_incompativel",
                            f"A revisão está {row['state']}; {decision} vale para {', '.join(sorted(allowed))}.")
    return row


def _estimate(deal):
    profit, commission, fee, swap = (deal.get(k) for k in ("profit", "commission", "fee", "swap"))
    costs = commission + fee + swap if None not in (commission, fee, swap) else None
    return {"gross": profit, "costs": costs, "net": profit + costs if None not in (profit, costs) else None}


def _impact(connection, row, current):
    observed = row["observed"]
    positions = {d["position_id"] for d in (current, observed)
                 if d.get("type") in projection.TRADE_TYPES and d.get("position_id")}
    if not positions:
        return []
    rows = _load_deals(connection, row["login"], row["server"], positions=positions, ticket=row["ticket"])
    # As estimativas isolam o cenário, mesmo quando existam mais pendências nas posições envolvidas.
    estimates = [{k: v for k, v in d.items() if k not in ("pending_revisions", "pending_positions")} for d in rows]
    changed = [
        {**d, **observed, "order": observed.get("order_ticket")} if d["ticket"] == row["ticket"] else d
        for d in estimates
    ]

    def totals(deals_for_scenario):
        return {op["position_id"]: {name: op[name] for name in ("status", "gross", "costs", "net")}
                for op in projection.operations(deals_for_scenario) if op["position_id"] in positions}

    before, after = totals(estimates), totals(changed)
    return [{"position_id": pos, "current": before.get(pos), "proposed": after.get(pos)} for pos in sorted(positions)]


def _decision_snapshot(connection, row, decision):
    ticket, login, server = row["ticket"], row["login"], row["server"]
    entry = _stored(connection, login, server, {ticket})[ticket]
    current, extras, _ = _effective(entry)
    fields = _diff(current, extras, row["observed"], _extras(row["raw_json"]))
    impact = _impact(connection, row, current)
    transition = connection.execute(select(func.max(resolutions.c.id)).select_from(resolutions.join(revisions))
                                    .where(revisions.c.login == login, revisions.c.server == server,
                                           revisions.c.ticket == ticket)).scalar_one()
    evidence = {"fields": fields, "impact": impact,
                "deal_impact": {"current": _estimate(current), "proposed": _estimate(row["observed"])}}
    payload = [row["id"], row["state"], row["fingerprint"], transition, decision, current, evidence]
    version = hashlib.sha256(json.dumps(payload, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
    return {"version": version, **evidence}, _financial_values(current)


def _validate_decision(engine, decision):
    if not isinstance(decision, str) or decision not in DECISIONS:
        raise RevisionError("parametro_invalido", "decision deve ser aplicar, rejeitar ou reabrir.")
    if not inspect(engine).has_table(REVISIONS_TABLE):
        raise RevisionError("revisao_inexistente", "Revisão inexistente nesta conta.")


def preview_revision(engine, revision_id, login, server, decision) -> dict:
    """Abre uma vista consistente da proposta e do impacto estimado, sem gravar."""
    _validate_decision(engine, decision)
    with _read_transaction(engine) as connection:
        row = _decision_row(connection, int(revision_id), int(login), str(server), decision)
        evidence, _ = _decision_snapshot(connection, row, decision)
        history = _history(connection, [row["id"]])
        return {**_revision_dict(row, history.get(row["id"], [])), **evidence}


def resolve_revision(engine, revision_id, login, server, decision, reason, actor="operador", *,
                     expected_version=None) -> dict:
    """Decide uma correção financeira da conta indicada: ``aplicar``, ``rejeitar`` ou ``reabrir``, com motivo.

    A revisão de outra conta é tratada como inexistente. Aplicar uma revisão marca outra já aplicada no mesmo ticket
    como ``substituida``. Tudo numa transação; o histórico de decisões nunca é apagado.
    """
    reason = reason.strip() if isinstance(reason, str) else ""
    if not 3 <= len(reason) <= 500:
        raise RevisionError("parametro_invalido", "Informe o motivo da decisão (3 a 500 caracteres).")
    _validate_decision(engine, decision)
    if not isinstance(expected_version, str) or len(expected_version) != 64:
        raise RevisionError("precondicao_ausente", "Abra a confirmação atualizada antes de decidir.")
    _, target = DECISIONS[decision]
    now = _dt.datetime.now(_dt.timezone.utc).isoformat(timespec="seconds")
    actor = (actor or "operador")[:64]
    login, server = int(login), str(server)
    ensure_schema(engine)
    with _write_transaction(engine, (login, server)) as connection:
        row = _decision_row(connection, int(revision_id), login, server, decision)
        confirmed, basis = _decision_snapshot(connection, row, decision)
        if expected_version != confirmed["version"]:
            raise RevisionError("versao_desatualizada",
                                "O vigente ou o efeito da revisão mudou. Recarregue e confirme a proposta atualizada.")
        if decision == "aplicar" and not confirmed["fields"]:
            raise RevisionError("estado_incompativel", "A proposta coincide com o vigente. Use Manter vigente.")
        moved = connection.execute(update(revisions).where(and_(revisions.c.id == row["id"],
                                                                revisions.c.state == row["state"]))
                                   .values(state=target))
        if moved.rowcount != 1:                      # outro leitor decidiu entre a leitura e a gravação
            raise RevisionError("estado_incompativel", "A revisão mudou de estado durante a decisão; recarregue.")
        record = {"revision_id": row["id"], "decision": decision, "from_state": row["state"], "to_state": target,
                  "reason": reason, "actor": actor, "decided_at": now}
        resolution_id = connection.execute(insert(resolutions).values(**record)).inserted_primary_key[0]
        connection.execute(insert(decision_contexts).values(
            resolution_id=resolution_id, basis=basis, version=confirmed["version"],
            fields=confirmed["fields"], impact=confirmed["impact"]))
        if target == APPLIED:
            for other in connection.execute(select(revisions.c.id).where(and_(
                    revisions.c.login == row["login"], revisions.c.server == row["server"],
                    revisions.c.ticket == row["ticket"], revisions.c.state == APPLIED,
                    revisions.c.id != row["id"]))).scalars().all():
                connection.execute(update(revisions).where(revisions.c.id == other).values(state=SUPERSEDED))
                connection.execute(insert(resolutions).values(
                    revision_id=other, decision="substituir", from_state=APPLIED, to_state=SUPERSEDED,
                    reason=f"substituída pela revisão {row['id']}", actor=actor, decided_at=now))
        decided = _list_revisions(connection, revisions.c.id == row["id"], limit=1)[0]
    log.warning("Fatos da conta %s@%s: revisão %s do ticket %s %s → %s (%s).", login, server, row["id"],
                row["ticket"], row["state"], target, decision)
    return decided
