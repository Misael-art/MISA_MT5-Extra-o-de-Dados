"""Evidência Ultra da tríade robô × símbolo × timeframe, com modo de conta e custo.

O nome da estratégia não concede suporte. A fita sintética semeada só cobre
a tríade exata e diz que não representa um ativo de mercado. A exportação do
nome Ultra não usa ``PresetIdentity`` nem ``make_name``.
"""
from datetime import datetime, timezone

from sqlalchemy import inspect, text

TABLE = "_ultra_triad_evidence"
SYNTHETIC_LABEL = "Sintética M1. Não representa um ativo de mercado nem EURUSD."
SEEDED = (
    {"robot": "donchian", "symbol": "fita-sintetica", "timeframe": "M1",
     "account_mode": "hedging", "cost": "gestao_fixa_sintetica", "kind": "synthetic",
     "label": SYNTHETIC_LABEL},
    {"robot": "s09_reference", "symbol": "fita-sintetica", "timeframe": "M1",
     "account_mode": "hedging", "cost": "gestao_fixa_sintetica", "kind": "synthetic",
     "label": SYNTHETIC_LABEL},
)
_ABSENT = {"state": "sem evidência", "record": None}


def _has(db):
    try:
        return inspect(db.engine).has_table(TABLE)
    except Exception:
        return False


def _ensure(db):
    if getattr(db, "read_only", False):
        raise ValueError("Base somente leitura: a evidência Ultra não foi gravada.")
    with db.engine.begin() as conn:
        conn.execute(text(
            f"CREATE TABLE IF NOT EXISTS {TABLE} ("
            " robot TEXT NOT NULL, symbol TEXT NOT NULL, timeframe TEXT NOT NULL,"
            " account_mode TEXT NOT NULL, cost TEXT NOT NULL, kind TEXT NOT NULL,"
            " label TEXT NOT NULL, updated_at TEXT NOT NULL,"
            " PRIMARY KEY (robot, symbol, timeframe, account_mode, cost))"))


def _match(rows, account_mode, cost):
    found = list(rows)
    if account_mode is not None:
        found = [row for row in found if row["account_mode"] == account_mode]
    if cost is not None:
        found = [row for row in found if row["cost"] == cost]
    if len(found) != 1:
        return None
    return found[0]


def _seeded(robot, symbol, timeframe, account_mode, cost):
    rows = [dict(item) for item in SEEDED
            if item["robot"] == robot and item["symbol"] == symbol and item["timeframe"] == timeframe]
    return _match(rows, account_mode, cost)


def _stored(db, robot, symbol, timeframe, account_mode, cost):
    if db is None or not _has(db):
        return None
    with db.engine.connect() as conn:
        rows = conn.execute(text(
            f"SELECT robot, symbol, timeframe, account_mode, cost, kind, label FROM {TABLE} "
            "WHERE robot = :r AND symbol = :s AND timeframe = :t"),
            {"r": robot, "s": symbol, "t": timeframe}).mappings().all()
    return _match([dict(row) for row in rows], account_mode, cost)


def evidence_for(robot, symbol, timeframe, account_mode=None, cost=None, db=None):
    """DB primeiro, depois a semente da tríade exata. Outro símbolo não preenche a tríade."""
    record = _stored(db, robot, symbol, timeframe, account_mode, cost)
    if record is None:
        record = _seeded(robot, symbol, timeframe, account_mode, cost)
    if record is None:
        return dict(_ABSENT)
    if (record["robot"], record["symbol"], record["timeframe"]) != (robot, symbol, timeframe):
        return dict(_ABSENT)
    return {"state": "evidência", "record": record}


def triad_support(robot, symbol, timeframe, account_mode=None, cost=None, db=None):
    return evidence_for(robot, symbol, timeframe, account_mode=account_mode, cost=cost, db=db)


def market_triad(robot, symbol, timeframe, account_mode=None, cost=None, db=None):
    return evidence_for(robot, symbol, timeframe, account_mode=account_mode, cost=cost, db=db)["state"]


def record(db, robot, symbol, timeframe, *, account_mode, cost, kind="market", label=""):
    """Grava evidência de mercado (ou sintética explícita) da tríade informada."""
    if kind not in ("market", "synthetic"):
        raise ValueError("Tipo de evidência Ultra desconhecido.")
    for name, value in (("robô", robot), ("símbolo", symbol), ("timeframe", timeframe),
                        ("modo de conta", account_mode), ("custo", cost)):
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"Informe {name} da evidência Ultra.")
    _ensure(db)
    stamp = datetime.now(timezone.utc).isoformat()
    row = {"robot": robot, "symbol": symbol, "timeframe": timeframe, "account_mode": account_mode,
           "cost": cost, "kind": kind, "label": label or "", "updated_at": stamp}
    with db.engine.begin() as conn:
        conn.execute(text(
            f"INSERT INTO {TABLE} (robot, symbol, timeframe, account_mode, cost, kind, label, updated_at) "
            "VALUES (:robot, :symbol, :timeframe, :account_mode, :cost, :kind, :label, :updated_at) "
            "ON CONFLICT(robot, symbol, timeframe, account_mode, cost) DO UPDATE SET "
            "kind = excluded.kind, label = excluded.label, updated_at = excluded.updated_at"), row)
    return evidence_for(robot, symbol, timeframe, account_mode=account_mode, cost=cost, db=db)


def export_name(robot, symbol, timeframe, account_mode=None, cost=None, db=None):
    """Nome de arquivo com Ultra. Recusa a tríade sem evidência correspondente."""
    found = evidence_for(robot, symbol, timeframe, account_mode=account_mode, cost=cost, db=db)
    record_row = found.get("record") or {}
    triad = (record_row.get("robot"), record_row.get("symbol"), record_row.get("timeframe"))
    if found["state"] != "evidência" or triad != (robot, symbol, timeframe):
        raise ValueError("Ultra sem evidência da tríade: a exportação não acontece.")
    return f"Ultra__{robot}__{symbol}__{timeframe}.set"


def make_ultra_name(robot, symbol, timeframe, account_mode=None, cost=None, db=None):
    return export_name(robot, symbol, timeframe, account_mode=account_mode, cost=cost, db=db)
