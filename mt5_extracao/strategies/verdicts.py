"""Histórico de vereditos. O índice por tripla atende os leitores anteriores."""
from datetime import datetime, timezone
import json

from sqlalchemy import inspect, text
from mt5_extracao.experiments.schema import digest, encoded

DDL = """CREATE TABLE IF NOT EXISTS _strategy_verdicts (
    id TEXT PRIMARY KEY, subject TEXT, run_id TEXT, strategy TEXT NOT NULL, symbol TEXT NOT NULL,
    timeframe TEXT NOT NULL, kind TEXT NOT NULL, created_at TEXT NOT NULL, payload_json TEXT NOT NULL
)"""


def insert(conn, kind, symbol, tf, strategy, payload, *, subject=None, run_id=None, created_at=None):
    item = dict(version=1, kind=kind, run_id=run_id, subject=subject, symbol=symbol,
                timeframe=tf, strategy=strategy, payload=payload)
    key = digest(item)
    conn.execute(text("INSERT INTO _strategy_verdicts(id,subject,run_id,strategy,symbol,timeframe,kind,"
                      "created_at,payload_json) VALUES(:id,:subject,:run,:strategy,:symbol,:tf,:kind,:at,:data) "
                      "ON CONFLICT(id) DO NOTHING"), dict(id=key, subject=subject, run=run_id, symbol=symbol,
                      tf=tf, strategy=strategy, kind=kind, at=created_at or datetime.now(timezone.utc).isoformat(),
                      data=encoded(item)))
    return key


def snapshot_index(conn, symbol, tf, strategy):
    """Ao substituir um resumo na projeção de compatibilidade, preservar também o anterior."""
    conn.execute(text(DDL))
    previous = conn.execute(text("SELECT created_at,result_json FROM _strategy_validation WHERE symbol=:s "
                            "AND timeframe=:tf AND strategy=:k"), dict(s=symbol, tf=tf, k=strategy)).first()
    if previous:
        try:
            raw = json.loads(previous[1])
            encoded(raw)
        except (ValueError, TypeError):
            raw = dict(legacy_unreadable=previous[1])
        return insert(conn, "screen", symbol, tf, strategy, raw, created_at=previous[0])


def _record(row):
    entry = json.loads(row["payload_json"])
    if (digest(entry) != row["id"] or any(entry[k] != row[k] for k in (
            "subject", "run_id", "symbol", "timeframe", "strategy", "kind"))):
        raise ValueError("Veredito alterado ou desvinculado do ensaio original.")
    return dict(id=row["id"], created_at=row["created_at"], **entry)


def get(db, verdict_id):
    if inspect(db.engine).has_table("_strategy_verdicts"):
        with db.engine.connect() as conn:
            row = conn.execute(text("SELECT * FROM _strategy_verdicts WHERE id=:id"),
                               dict(id=verdict_id)).mappings().first()
        if row:
            return _record(row)
    raise ValueError("Veredito ausente. Selecione uma avaliação salva.")


def latest(db, *, run_id=None, symbol=None, tf=None, strategy=None, kind=None, limit=50):
    if not inspect(db.engine).has_table("_strategy_verdicts"):
        return []
    filters = {k: v for k, v in dict(run_id=run_id, symbol=symbol, timeframe=tf, strategy=strategy,
                                     kind=kind).items() if v is not None}
    where = (" WHERE " + " AND ".join(k+"=:"+k for k in filters)) if filters else ""
    query = "SELECT * FROM _strategy_verdicts" + where + " ORDER BY created_at DESC,id DESC"
    if limit is not None:
        query += " LIMIT :limit"
        filters["limit"] = limit
    with db.engine.connect() as conn:
        return [_record(row) for row in conn.execute(text(query), filters).mappings()]


def record(db, frozen, kind, result):
    from mt5_extracao.experiments.store import transaction
    r = frozen.record
    with transaction(db) as conn:
        conn.execute(text(DDL))
        return insert(conn, kind, r["symbol"], r["timeframe"], frozen.strategy.key,
                      result, run_id=r["run_id"], subject=frozen.subject)



def summaries(db, kinds, run_ids):
    """Último parecer de cada tipo por run. Não reter todos os livros no monitor."""
    if not kinds or not run_ids or not inspect(db.engine).has_table("_strategy_verdicts"):
        return {}
    from sqlalchemy import bindparam
    query = text(
        "SELECT v.* FROM _strategy_verdicts v JOIN ("
        "SELECT id, ROW_NUMBER() OVER (PARTITION BY run_id,kind ORDER BY created_at DESC,id DESC) rn "
        "FROM _strategy_verdicts WHERE kind IN :kinds AND run_id IN :runs) pick "
        "ON pick.id=v.id WHERE pick.rn=1"
    ).bindparams(bindparam("kinds", expanding=True), bindparam("runs", expanding=True))
    wanted = sorted(set(run_ids))
    result = {}
    with db.engine.connect() as conn:
        for start in range(0, len(wanted), 300):
            records = conn.execution_options(stream_results=True).execute(
                query, dict(kinds=tuple(kinds), runs=wanted[start:start+300]))
            for row in records.mappings():
                item = _record(row)
                summary = {key:item[key] for key in ("kind", "created_at", "subject", "id")}
                if item["kind"] == "parity":
                    summary["portfolio_eligible"] = item["payload"]["portfolio_eligible"] is True
                result.setdefault(item["run_id"], {})[item["kind"]] = summary
    return result
