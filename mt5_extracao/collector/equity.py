"""Amostras confirmadas de account_info por conta e segundo de recepção UTC.

O instante do servidor não vem em account_info. Não atribuir o relógio
de um tick ou da máquina ao servidor. A leitura nunca cria tabela.
"""
from __future__ import annotations

import math
import time

from sqlalchemy import BigInteger, Column, Float, MetaData, String, Table, inspect, select

from .account_facts import _read_transaction, _write_transaction

VALUES = ("balance", "equity", "margin", "margin_free", "profit", "credit")
metadata = MetaData()
samples = Table(
    "_mt5p_equity_samples", metadata,
    Column("login", String(24), primary_key=True),
    Column("server", String(255), primary_key=True),
    Column("slot", BigInteger, primary_key=True),
    Column("instance", String(128), nullable=False),
    Column("currency", String(32), nullable=False),
    Column("received_ms", BigInteger, nullable=False),
    Column("server_ms", BigInteger),
    *(Column(name, Float, nullable=False) for name in VALUES),
)


writers = Table(
    "_mt5p_equity_writers", metadata,
    Column("login", String(24), primary_key=True),
    Column("server", String(255), primary_key=True),
    Column("owner", String(64), nullable=False),
    Column("expires_ms", BigInteger, nullable=False),
    Column("interval_s", BigInteger, nullable=False),
)


def _now():
    return time.time_ns() // 1_000_000


def _writer(scope):
    return (writers.c.login == scope["login"]) & (writers.c.server == scope["server"])


def _schema(engine):
    inspector = inspect(engine)
    if not all(inspector.has_table(t.name) for t in (samples, writers)):
        with _write_transaction(engine, ("schema",)) as conn:
            metadata.create_all(conn)


def claim(engine, scope, owner, interval):
    if type(interval) is not int or not 1 <= interval <= 60 or not owner:
        raise ValueError("Intervalo ou escritor inválido.")
    _schema(engine)
    with _write_transaction(engine, (scope["login"], scope["server"])) as conn:
        now = _now()
        row = conn.execute(select(writers).where(_writer(scope))).mappings().first()
        if row and now < row["expires_ms"]:
            raise ValueError("Já existe um escritor ativo nesta conta.")
        conn.execute(writers.delete().where(_writer(scope)))
        conn.execute(writers.insert().values(login=scope["login"], server=scope["server"], owner=owner,
                                             expires_ms=now + (interval + 15) * 1000, interval_s=interval))


def heartbeat(engine, scope, owner):
    with _write_transaction(engine, (scope["login"], scope["server"])) as conn:
        _renew(conn, scope, owner)


def release(engine, scope, owner):
    with _write_transaction(engine, (scope["login"], scope["server"])) as conn:
        conn.execute(writers.delete().where(_writer(scope), writers.c.owner == owner))


def _renew(conn, scope, owner):
    row = conn.execute(select(writers).where(_writer(scope))).mappings().first()
    now = _now()
    active = row and now < row["expires_ms"]
    if owner is None:
        if active:
            raise ValueError("Outro escritor está ativo nesta conta. Pause a coleta para gravar manualmente.")
        return
    if not active or row["owner"] != owner:
        raise ValueError("O escritor não mantém a reserva desta conta.")
    conn.execute(writers.update().where(_writer(scope), writers.c.owner == owner)
                 .values(expires_ms=now + (row["interval_s"] + 15) * 1000))


class SlotConflict(ValueError):
    """Outra leitura já ocupou este segundo."""


def identity(raw, instance="principal"):
    raw = raw or {}
    login, server, currency = raw.get("login"), raw.get("server"), raw.get("currency")
    if (type(login) is not int or not 0 < login < 2**64 or
            any(not isinstance(v, str) or not v.strip() or len(v) > length
                for v, length in ((server, 255), (currency, 32), (instance, 128)))):
        raise ValueError("Sem identidade de conta e moeda confirmadas.")
    return dict(login=str(login), server=server, currency=currency, instance=instance)


def _account(scope):
    return (samples.c.login == scope["login"]) & (samples.c.server == scope["server"])


def record(engine, scope, raw, received_ms, *, owner=None):
    if (type(received_ms) is not int or not 0 <= received_ms < 2**53
            or identity(raw, scope.get("instance")) != scope):
        raise ValueError("A conta ou o instante mudou durante a leitura.")
    if any(type(raw.get(k)) not in (float, int) or not math.isfinite(raw[k]) for k in VALUES):
        raise ValueError("Amostra incompleta. Confira saldo, patrimônio, crédito, margem e flutuante.")
    _schema(engine)
    slot = received_ms // 1000
    with _write_transaction(engine, (scope["login"], scope["server"])) as conn:
        _renew(conn, scope, owner)
        unit = conn.scalar(select(samples.c.currency).where(_account(scope)).limit(1))
        if unit is not None and unit != scope["currency"]:
            raise ValueError("A moeda diverge das amostras desta conta.")
        prior = conn.execute(select(samples).where(_account(scope), samples.c.slot == slot)).mappings().first()
        if prior is not None:
            if any(prior[k] != raw[k] for k in VALUES):
                raise SlotConflict("Já existe outra observação nesse segundo. Mantida a primeira amostra.")
            return False
        conn.execute(samples.insert().values(**scope, slot=slot, received_ms=received_ms, server_ms=None,
                                             **{name: raw[name] for name in VALUES}))
    return True


def history(engine, scope, limit=3600):
    if type(limit) is not int or not 1 <= limit <= 3600:
        raise ValueError("Janela inválida.")
    rows = []
    if inspect(engine).has_table(samples.name):
        with _read_transaction(engine) as conn:
            query = select(samples).where(_account(scope)).order_by(samples.c.slot.desc()).limit(limit + 1)
            rows = [dict(row) for row in conn.execute(query).mappings()][::-1]
    previous = None
    for row in rows:
        if row.pop("currency") != scope["currency"]:
            raise ValueError("A moeda da conta mudou. Confira a origem das amostras.")
        row.pop("login")
        row.pop("server")
        row["gap_before"] = 0 if previous is None else row["slot"] - previous - 1
        previous = row["slot"]
    more = len(rows) > limit
    rows = rows[-limit:]
    missing = sum(row["gap_before"] for row in rows[1:])
    return dict(scope=scope, items=rows, missing_seconds=missing, more=more,
                source="account_info", clock="recepcao_utc", latest=rows[-1] if rows else None)


def intraday(engine, scope, asof, hour):
    """Fatia fixa por instância. Até 3.600 pontos reais por leitura, inclusive os segundos ausentes."""
    if type(asof) is not int or not 86400 <= asof < 2**43 or type(hour) is not int or not 0 <= hour < 24:
        raise ValueError("Confira a janela de patrimônio nas últimas 24 horas.")
    end = asof - hour * 3600
    start = end - 3599
    rows = []
    if inspect(engine).has_table(samples.name):
        with _read_transaction(engine) as conn:
            query = (select(samples).where(_account(scope), samples.c.instance == scope["instance"],
                                           samples.c.slot.between(start, end)).order_by(samples.c.slot))
            rows = [dict(row) for row in conn.execute(query).mappings()]
    previous = start - 1
    for row in rows:
        if row.pop("currency") != scope["currency"]:
            raise ValueError("A moeda da conta mudou. Confira a origem das amostras.")
        row.pop("login")
        row.pop("server")
        row["gap_before"] = row["slot"] - previous - 1
        previous = row["slot"]
    return dict(scope=scope, items=rows, start=start, end=end, hour=hour, asof=asof,
                clock="recepcao_utc", missing_seconds=3600 - len(rows), latest=rows[-1] if rows else None)
