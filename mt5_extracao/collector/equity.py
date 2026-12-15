"""Amostras confirmadas de account_info por conta e segundo de recepção UTC.

O instante do servidor não vem em account_info. Não atribuir o relógio
de um tick ou da máquina ao servidor. A leitura nunca cria tabela.
"""
from __future__ import annotations

import math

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


def record(engine, scope, raw, received_ms):
    if (type(received_ms) is not int or not 0 <= received_ms < 2**53
            or identity(raw, scope.get("instance")) != scope):
        raise ValueError("A conta ou o instante mudou durante a leitura.")
    if any(type(raw.get(k)) not in (float, int) or not math.isfinite(raw[k]) for k in VALUES):
        raise ValueError("Amostra incompleta. Confira saldo, patrimônio, crédito, margem e flutuante.")
    if not inspect(engine).has_table(samples.name):
        with _write_transaction(engine, ("schema",)) as conn:
            metadata.create_all(conn)
    slot = received_ms // 1000
    with _write_transaction(engine, (scope["login"], scope["server"])) as conn:
        unit = conn.scalar(select(samples.c.currency).where(_account(scope)).limit(1))
        if unit is not None and unit != scope["currency"]:
            raise ValueError("A moeda diverge das amostras desta conta.")
        prior = conn.execute(select(samples).where(_account(scope), samples.c.slot == slot)).mappings().first()
        if prior is not None:
            if any(prior[k] != raw[k] for k in VALUES):
                raise ValueError("Já existe outra observação nesse segundo. Mantida a primeira amostra.")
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
