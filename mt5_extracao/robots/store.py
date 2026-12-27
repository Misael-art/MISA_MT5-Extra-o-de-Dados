"""
Registro dos robôs importados pelo usuário (tabela interna `_robots`, criada sob demanda).

Só guarda o que não dá para redescobrir lendo as pastas: de onde o robô foi importado e em que
estágio ele está. Mudança de schema aditiva: bases antigas continuam abrindo.
"""
import json
import threading
from datetime import datetime
from typing import Dict

_CREATE = """
CREATE TABLE IF NOT EXISTS _robots (
    key TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    name TEXT,
    path TEXT,
    stage TEXT,
    meta_json TEXT,
    updated_at TEXT
)
"""


def _has_table(db) -> bool:
    from sqlalchemy import inspect
    return inspect(db.engine).has_table("_robots")


def load_records(db) -> Dict[str, dict]:
    """key -> registro (vazio se a tabela ainda não existir ou não houver banco)."""
    from sqlalchemy import text
    if db is None or getattr(db, "engine", None) is None or not _has_table(db):
        return {}
    with db.engine.connect() as conn:
        rows = conn.execute(text("SELECT key, kind, name, path, stage, meta_json, updated_at FROM _robots")).mappings()
        return {r["key"]: {**dict(r), "meta": json.loads(r["meta_json"] or "{}")} for r in rows}


def save_record(db, key: str, kind: str, name: str, path: str = "", stage: str = "", meta: dict = None) -> None:
    from sqlalchemy import text
    with db.engine.begin() as conn:
        conn.execute(text(_CREATE))
        conn.execute(text(
            "INSERT INTO _robots (key, kind, name, path, stage, meta_json, updated_at) "
            "VALUES (:k, :kind, :n, :p, :s, :m, :u) "
            "ON CONFLICT(key) DO UPDATE SET kind = excluded.kind, name = excluded.name, path = excluded.path, "
            "stage = excluded.stage, meta_json = excluded.meta_json, updated_at = excluded.updated_at"),
            {"k": key, "kind": kind, "n": name, "p": path, "s": stage,
             "m": json.dumps(meta or {}, ensure_ascii=False),
             "u": datetime.now().strftime("%Y-%m-%d %H:%M:%S")})


def delete_record(db, key: str) -> None:
    from sqlalchemy import text
    if _has_table(db):
        with db.engine.begin() as conn:
            conn.execute(text("DELETE FROM _robots WHERE key = :k"), {"k": key})


# --- execuções (backtests) ------------------------------------------------------------

_CREATE_RUNS = """
CREATE TABLE IF NOT EXISTS _robot_runs (
    run_id TEXT PRIMARY KEY,
    robot_key TEXT NOT NULL,
    source TEXT NOT NULL,
    symbol TEXT,
    timeframe TEXT,
    data_start TEXT,
    data_end TEXT,
    bars INTEGER,
    params_json TEXT,
    metrics_json TEXT,
    equity_json TEXT,
    created_at TEXT NOT NULL
)
"""
_RUN_COLUMNS = ("run_id", "robot_key", "source", "symbol", "timeframe", "data_start", "data_end", "bars",
                "params_json", "metrics_json", "equity_json", "created_at")
_SEARCH_COLUMNS = ("execution_digest", "summary_sha256")
_SUMMARY_COLUMNS = tuple(c for c in _RUN_COLUMNS if c != "equity_json") + ("trades_json",)


def _summary_digest(row):
    """Confere os bytes consultados na retomada. Curvas e trajetória têm conferência própria."""
    import hashlib
    values = [row[k] for k in _SUMMARY_COLUMNS]
    return hashlib.sha256(json.dumps(values, ensure_ascii=False, separators=(",", ":")).encode()).hexdigest()


_VALUATION_COLUMNS = ("account_balance_json", "floating_equity_json", "valuation_json",
                      "performance_equity_json", "account_cashflows_json")


# A bateria de backtests da interface grava de várias threads. Criar a tabela e acrescentar a coluna nova são
# "conferir e depois alterar": sem a trava, duas gravações simultâneas em uma base nova tentavam acrescentar a mesma
# coluna e uma delas falhava ("duplicate column name").
_SCHEMA_LOCK = threading.Lock()


def save_run(db, run: dict, *, control=None, book=None) -> None:
    """Grava um backtest: métricas e curva de capital (já reduzida a poucos pontos)."""
    from contextlib import nullcontext
    with (control.publication() if control is not None else nullcontext()), _SCHEMA_LOCK:
        if book is not None:
            from mt5_extracao.trade_analytics import ledger
            from mt5_extracao.trade_analytics.trajectories import store as observations
            ledger.ensure_table(db)
            observations._ensure(db)
        _save_run(db, run, control, book)


def _save_run(db, run: dict, control=None, book=None) -> None:
    from sqlalchemy import text
    if control is not None:
        control.check()
        getattr(control, "validate_run", lambda run: None)(run)
        provenance = getattr(control, "provenance", lambda: None)()
        if provenance is not None:
            run["metrics"]["backtest_scope"] = provenance
    from .timings import phase
    with phase("encode"):
        row = {"run_id": run["run_id"], "robot_key": run["robot_key"], "source": run["source"],
               "symbol": run["symbol"], "timeframe": run["timeframe"], "data_start": run["data_start"],
               "data_end": run["data_end"], "bars": int(run["bars"]),
               "params_json": json.dumps(run.get("params", {}), ensure_ascii=False),
               "metrics_json": json.dumps(run["metrics"], ensure_ascii=False),
               "equity_json": json.dumps(run["equity"]), "created_at": run["created_at"],
               "trades_json": json.dumps(run.get("trades", [])),
               "account_balance_json": json.dumps(run.get("account_balance"), allow_nan=False, separators=(",", ":")),
               "floating_equity_json": json.dumps(run.get("floating_equity"), allow_nan=False, separators=(",", ":")),
               "performance_equity_json": json.dumps(run.get("performance_equity"), allow_nan=False, separators=(",", ":")),
               "account_cashflows_json": json.dumps(run.get("account_cashflows"), allow_nan=False, separators=(",", ":")),
               "valuation_json": json.dumps(run.get("valuation"), ensure_ascii=False, allow_nan=False)}
    with db.engine.begin() as conn:
        conn.execute(text(_CREATE_RUNS))
        if not _has_trades_column(conn):          # base criada antes da T8.6: coluna nova, nada é apagado
            conn.execute(text("ALTER TABLE _robot_runs ADD COLUMN trades_json TEXT"))
        from sqlalchemy import inspect
        existing = {c["name"] for c in inspect(conn).get_columns("_robot_runs")}
        for column in _VALUATION_COLUMNS + _SEARCH_COLUMNS:
            if column not in existing:
                conn.execute(text(f"ALTER TABLE _robot_runs ADD COLUMN {column} TEXT"))
        # A procura exata não lê as operações de todas as variações desse robô.
        # Não atribuir identidade a registros anteriores ao índice.
        conn.execute(text("CREATE INDEX IF NOT EXISTS _robot_runs_execution ON _robot_runs "
                          "(execution_digest,created_at,run_id) WHERE execution_digest IS NOT NULL"))
        identity = run["metrics"].get("execution_identity") or {}
        row["execution_digest"] = (identity.get("digest") if run["source"] == "backtest" and
                                   identity.get("cache_eligible") is True and identity.get("version") == 1 else None)
        row["summary_sha256"] = _summary_digest(row)
        columns = _RUN_COLUMNS + ("trades_json",) + _VALUATION_COLUMNS + _SEARCH_COLUMNS
        conn.execute(text(f"INSERT INTO _robot_runs ({', '.join(columns)}) "
                          f"VALUES ({', '.join(':' + c for c in columns)})"), row)
        manifest_id = run["metrics"].get("data_manifest_id")
        if manifest_id is not None:
            from mt5_extracao.analytics import datasets
            datasets.bind(db, run["run_id"], manifest_id, connection=conn)
        if book is not None:
            from mt5_extracao.trade_analytics import importers
            snapshot, result = book
            with phase("ledger"):
                count = importers.record_python_run(db, run, result.trades, trajectory=result.trajectory,
                                                    publication=(conn, snapshot))
                if count != len(result.trades):
                    raise ValueError("O livro diverge das operações. O ensaio não foi publicado.")
        if control is not None:
            control.result("completed", conn=conn)


def save_native_input_receipt(db, run_id, receipt, *, artifact_directory, robot_key):
    """Anexa prova própria em tabela aditiva; não regrava métricas/trades do run."""
    from pathlib import Path
    from sqlalchemy import text
    encoded = json.dumps(receipt, ensure_ascii=False, sort_keys=True, allow_nan=False)
    with _SCHEMA_LOCK, db.engine.begin() as conn:
        row = conn.execute(text("SELECT robot_key,symbol,timeframe,metrics_json FROM _robot_runs "
                                "WHERE run_id=:id"), {"id": run_id}).mappings().one_or_none()
        metrics = json.loads(row["metrics_json"] or "{}") if row else {}
        if (row is None or row["robot_key"] != robot_key or row["symbol"] != receipt["symbol"]
                or row["timeframe"] != receipt["timeframe"] or not metrics.get("artifact_directory")
                or Path(metrics["artifact_directory"]).resolve() != Path(artifact_directory).resolve()
                or Path(artifact_directory).name != receipt["session"]):
            raise ValueError("Recibo não pertence à execução e ao diretório próprios; execute uma nova sessão isolada.")
        conn.execute(text("CREATE TABLE IF NOT EXISTS _native_input_receipts "
                          "(run_id TEXT PRIMARY KEY, receipt_json TEXT NOT NULL)"))
        old = conn.execute(text("SELECT receipt_json FROM _native_input_receipts WHERE run_id=:id"),
                           {"id": run_id}).scalar_one_or_none()
        if old is not None:
            if old != encoded:
                raise ValueError("Execução já possui outro recibo; preserve a prova anterior e crie nova sessão.")
            return
        conn.execute(text("INSERT INTO _native_input_receipts(run_id,receipt_json) VALUES(:id,:receipt)"),
                     {"id": run_id, "receipt": encoded})


def _has_trades_column(conn) -> bool:
    from sqlalchemy import inspect
    return any(c["name"] == "trades_json" for c in inspect(conn).get_columns("_robot_runs"))


def _headers(db, robot_key, *, limit=None, offset=0):
    from sqlalchemy import inspect, text
    if db is None or getattr(db, "engine", None) is None or not inspect(db.engine).has_table("_robot_runs"):
        return []
    sql = "SELECT run_id,robot_key,symbol,timeframe,source,data_start,data_end,created_at FROM _robot_runs"
    params = {}
    if robot_key is not None:
        sql += " WHERE robot_key = :k"
        params["k"] = robot_key
    sql += " ORDER BY created_at DESC,run_id DESC"
    if limit is not None:
        sql += " LIMIT :n OFFSET :o"
        params.update(n=limit, o=offset)
    with db.engine.connect() as conn:
        return [dict(r) for r in conn.execute(text(sql), params).mappings()]


def run_index(db, *, limit=50, offset=0, robot_key=None):
    """Página de metadados sem carregar curvas ou operações."""
    if type(limit) is not int or not 1 <= limit <= 100 or type(offset) is not int or not 0 <= offset <= 10_000_000:
        raise ValueError('Página exige limite1…100 e offset não negativo até10 milhões.')
    return _headers(db, robot_key, limit=limit, offset=offset)


def run_headers(db, robot_key=None):
    """Índice interno para contagens e seleção. A API pública continua paginada."""
    return _headers(db, robot_key)


def _read_metrics(row, trades):
    """Mantém a mesma precedência do livro na visão resumida e no detalhe."""
    from mt5_extracao import profit_factor
    metrics = json.loads(row.pop("metrics_json") or "{}")
    try:
        pnl = [t[1] for t in trades]
    except (TypeError, IndexError):
        pnl = None
    metrics.update(profit_factor.read_fields(metrics, pnl, metrics.get("trades")))
    return metrics


def available_runs(db, ids):
    """Somente os identificadores presentes. Não materializa livro ou curvas para contar resultados."""
    from sqlalchemy import bindparam, inspect, text
    items = list(dict.fromkeys(key for key in ids if key))
    if not items or not inspect(db.engine).has_table("_robot_runs"):
        return set()
    sql = text("SELECT run_id FROM _robot_runs WHERE run_id IN :keys").bindparams(bindparam("keys", expanding=True))
    found = set()
    with db.engine.connect() as conn:
        for start in range(0, len(items), 256):
            found.update(conn.execute(sql, {"keys": items[start:start+256]}).scalars())
    return found


def load_run_summaries(db, *, robot=None, symbol=None, timeframe=None, run_id=None, with_trades=False,
                       run_ids=None, reuse_digest=None, with_chart=False) -> list:
    """Leitura para catálogo, status e matriz. Não serve como recibo de execução.

    Confere o PF linha a linha. with_chart traz somente o gráfico reduzido
    para apresentação, fora do recibo de retomada. As séries financeiras
    completas e o pacote nativo continuam disponíveis em load_runs.
    """
    from sqlalchemy import inspect, text
    if db is None or getattr(db, "engine", None) is None or not inspect(db.engine).has_table("_robot_runs"):
        return []
    items = []
    with db.engine.connect() as conn:
        columns = [name for name in _RUN_COLUMNS if with_chart or name != "equity_json"]
        available = {c["name"] for c in inspect(conn).get_columns("_robot_runs")}
        if "trades_json" in available:
            columns.append("trades_json")
        verify = reuse_digest is not None or with_trades
        if verify:
            if not set(_SUMMARY_COLUMNS + _SEARCH_COLUMNS) <= available:
                return []
            columns.extend(_SEARCH_COLUMNS)
        filters = {k: v for k, v in dict(robot_key=robot, symbol=symbol, timeframe=timeframe, run_id=run_id).items()
                   if v is not None}
        where = " WHERE " + " AND ".join(f"{k} = :{k}" for k in filters) if filters else ""
        if reuse_digest is not None:
            filters["digest"] = reuse_digest
            where += (" AND" if where else " WHERE") + " execution_digest = :digest"
        if run_ids is not None:
            where += (" AND" if where else " WHERE") + " run_id IN :keys"
        limit = " LIMIT 1" if reuse_digest is not None else ""
        statement = text(f"SELECT {', '.join(columns)} FROM _robot_runs{where} ORDER BY created_at DESC, run_id DESC{limit}")
        if run_ids is not None:
            from sqlalchemy import bindparam
            statement = statement.bindparams(bindparam("keys", expanding=True))
            filters["keys"] = list(run_ids)
        rows = conn.execution_options(yield_per=32).execute(statement, filters)
        for record in rows.mappings():
            row = dict(record)
            if verify:
                stored = row.pop("summary_sha256")
                indexed = row.pop("execution_digest")
                if not stored or _summary_digest(row) != stored:
                    if reuse_digest is not None:
                        return []
                    raise ValueError("Resumo do checkpoint alterado. Confira o livro antes de retomar.")
            trades = json.loads(row.pop("trades_json", None) or "[]")
            row["metrics"] = _read_metrics(row, trades)
            if verify and indexed is not None and indexed != row["metrics"].get("execution_identity", {}).get("digest"):
                raise ValueError("Identidade do índice diverge do ensaio. Confira o histórico da execução.")
            if with_trades or with_chart:
                row["data_manifest_id"] = row["metrics"].get("data_manifest_id")
            if with_chart:
                row["equity"] = json.loads(row.pop("equity_json") or "[]")
                row["data_provenance_status"] = "frozen_reference" if row["data_manifest_id"] else "legacy_current_data"
            if with_trades:
                row["trades"] = trades
            row["params"] = json.loads(row.pop("params_json") or "{}")
            items.append(row)
    return items


def import_records(db, ids):
    """Lê livros antigos em grupos, inclusive os anteriores aos recibos de retomada.

    Fecha a conexão antes da escrita no ledger. Nenhuma curva é necessária
    para recuperar horário, volume, resultado, parâmetros e tempo da fonte.
    """
    from sqlalchemy import bindparam, text
    if not ids:
        return
    with db.engine.connect() as conn:
        trades = ", trades_json" if _has_trades_column(conn) else ""
    query = text(f"SELECT run_id,robot_key,symbol,timeframe,metrics_json,params_json{trades} "
                 "FROM _robot_runs WHERE run_id IN :keys ORDER BY created_at DESC,run_id DESC").bindparams(
                     bindparam("keys", expanding=True))
    for first in range(0, len(ids), 32):
        keys = ids[first:first+32]
        with db.engine.connect() as conn:
            rows = [dict(r) for r in conn.execute(query, {"keys": keys}).mappings()]
        if len(rows) != len(keys):
            raise ValueError("Uma execução saiu da base durante a importação. Atualize e repita.")
        for row in rows:
            row["trades"] = json.loads(row.pop("trades_json", None) or "[]")
            row["params"] = json.loads(row.pop("params_json") or "{}")
            row["metrics"] = json.loads(row.pop("metrics_json") or "{}")
            yield row


def load_runs(db, robot_key: str = None, *, run_id: str = None) -> list:
    """Execuções gravadas, a mais recente primeiro (lista vazia se a tabela ainda não existir)."""
    from sqlalchemy import inspect, text
    if db is None or getattr(db, "engine", None) is None or not inspect(db.engine).has_table("_robot_runs"):
        return []
    params = {}
    with db.engine.connect() as conn:
        existing = {c["name"] for c in inspect(conn).get_columns("_robot_runs")}
        columns = (_RUN_COLUMNS + (("trades_json",) if _has_trades_column(conn) else ()) +
                   tuple(c for c in _VALUATION_COLUMNS if c in existing))
        sql = f"SELECT {', '.join(columns)} FROM _robot_runs"
        where = []
        if robot_key:
            where.append("robot_key = :k")
            params["k"] = robot_key
        if run_id is not None:
            where.append("run_id = :r")
            params["r"] = run_id
        if where:
            sql += " WHERE " + " AND ".join(where)
        rows = [dict(r) for r in conn.execute(text(sql + " ORDER BY created_at DESC, run_id DESC"), params).mappings()]
        if rows and inspect(conn).has_table("_native_input_receipts"):
            from sqlalchemy import bindparam
            query = text("SELECT run_id,receipt_json FROM _native_input_receipts WHERE run_id IN :ids").bindparams(
                bindparam("ids", expanding=True))
            receipts = {r[0]: json.loads(r[1]) for r in conn.execute(query, {"ids": [r["run_id"] for r in rows]})}
            for row in rows:
                if row["run_id"] in receipts:
                    row["native_inputs"] = receipts[row["run_id"]]
    for row in rows:
        row["trades"] = json.loads(row.pop("trades_json", None) or "[]")      # [[horário, resultado, volume], ...]
        row["params"] = json.loads(row.pop("params_json") or "{}")
        row["metrics"] = _read_metrics(row, row["trades"])
        row["data_manifest_id"] = row["metrics"].get("data_manifest_id")
        row["data_provenance_status"] = "frozen_reference" if row["data_manifest_id"] else "legacy_current_data"
        row["equity"] = json.loads(row.pop("equity_json") or "[]")
        row["account_balance"] = json.loads(row.pop("account_balance_json", None) or "null")
        row["floating_equity"] = json.loads(row.pop("floating_equity_json", None) or "null")
        row["performance_equity"] = json.loads(row.pop("performance_equity_json", None) or "null")
        row["account_cashflows"] = json.loads(row.pop("account_cashflows_json", None) or "null")
        row["valuation"] = json.loads(row.pop("valuation_json", None) or "null") or {
            "version": 1, "status": "unavailable", "closed_curve_basis": "legacy_closed_results",
            "reason": "Registro sem trajetória patrimonial; refaça o backtest para medi-la.",
        }
    return rows


# --- bateria de segurança -------------------------------------------------------------

_CREATE_CHECKS = """
CREATE TABLE IF NOT EXISTS _robot_checks (
    check_id TEXT PRIMARY KEY,
    robot_key TEXT NOT NULL,
    preset TEXT,
    approved INTEGER NOT NULL,
    allows_real INTEGER NOT NULL,
    static_status TEXT,
    statistical_status TEXT,
    run_id TEXT,
    items_json TEXT,
    created_at TEXT NOT NULL
)
"""
# colunas acrescentadas depois (aditivas): código avaliado, e ativo e timeframe do backtest que deu a aprovação
_CHECK_EXTRA = ("fingerprint", "symbol", "timeframe")
_CHECK_COLUMNS = ("check_id", "robot_key", "preset", "approved", "allows_real", "static_status",
                  "statistical_status", "run_id", "items_json", "created_at")


def save_check(db, check: dict) -> None:
    """Grava o resultado de uma bateria (cada execução é uma linha; a mais recente é a que vale)."""
    from sqlalchemy import text
    row = {**{c: check.get(c) for c in _CHECK_COLUMNS}, "approved": int(check["approved"]),
           "allows_real": int(check["allows_real"]), "items_json": json.dumps(check["items"], ensure_ascii=False)}
    for extra in _CHECK_EXTRA:
        row[extra] = check.get(extra, "")
    with db.engine.begin() as conn:
        conn.execute(text(_CREATE_CHECKS))
        for extra in _CHECK_EXTRA:                 # base anterior: colunas novas, nada é apagado
            if not _has_column(conn, "_robot_checks", extra):
                conn.execute(text(f"ALTER TABLE _robot_checks ADD COLUMN {extra} TEXT"))
        columns = _CHECK_COLUMNS + _CHECK_EXTRA
        conn.execute(text(f"INSERT INTO _robot_checks ({', '.join(columns)}) "
                          f"VALUES ({', '.join(':' + c for c in columns)})"), row)


def _has_column(conn, table: str, column: str) -> bool:
    from sqlalchemy import inspect
    return any(c["name"] == column for c in inspect(conn).get_columns(table))


def load_checks(db, robot_key: str = None, *, runs=None) -> list:
    """Baterias gravadas, a mais recente primeiro (lista vazia se a tabela ainda não existir)."""
    from sqlalchemy import inspect, text
    if db is None or getattr(db, "engine", None) is None or not inspect(db.engine).has_table("_robot_checks"):
        return []
    params = {}
    with db.engine.connect() as conn:
        columns = _CHECK_COLUMNS + tuple(c for c in _CHECK_EXTRA if _has_column(conn, "_robot_checks", c))
        sql = f"SELECT {', '.join(columns)} FROM _robot_checks"
        if robot_key:
            sql += " WHERE robot_key = :k"
            params["k"] = robot_key
        rows = [dict(r) for r in conn.execute(text(sql + " ORDER BY created_at DESC, check_id DESC"), params).mappings()]
    # O catálogo pode trazer só cabeçalhos. Uma métrica ausente da consulta
    # não deve dispensar a conferência do PF da execução citada pela bateria.
    needed = {r["run_id"] for r in rows if r["run_id"]}
    run_metrics = {r["run_id"]: r["metrics"] for r in (runs or ())
                   if r["run_id"] in needed and "metrics" in r}
    missing = sorted(needed - run_metrics.keys())
    for start in range(0, len(missing), 100):
        records = load_run_summaries(db, robot=robot_key, run_ids=missing[start:start + 100])
        run_metrics.update({r["run_id"]: r["metrics"] for r in records})
    for row in rows:
        row["approved"], row["allows_real"] = bool(row["approved"]), bool(row["allows_real"])
        for extra in _CHECK_EXTRA:
            row[extra] = row.get(extra) or ""
        row["items"] = json.loads(row.pop("items_json") or "[]")
        metrics = run_metrics.get(row["run_id"])
        if metrics is not None and metrics.get("profit_factor") is None:
            from mt5_extracao import profit_factor
            row["approved_recorded"], row["allows_real_recorded"] = row["approved"], row["allows_real"]
            row["approved"] = row["allows_real"] = False
            row["statistical_status"] = "reprovada"
            row["items"].append({"group": "estatística", "id": "profit_factor_contract",
                                 "name": "PF definido na execução vinculada", "status": "falha", "icon": "✗",
                                 "detail": profit_factor.reason(metrics),
                                 "fix": "Rode novamente a validação/bateria com uma amostra adequada."})
    return rows
