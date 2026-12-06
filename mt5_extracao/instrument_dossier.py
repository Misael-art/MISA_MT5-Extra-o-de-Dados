"""Dossiê aditivo do instrumento: sessão, preenchimento, margem, moedas e apelidos.

Não entra em ``SPEC_FIELDS``. A especificação histórica continua fechada.
Uma base antiga abre sem estas tabelas. Abertura somente leitura não as cria.
Vencimento e rolagem são fatos de ``analytics.instruments``, nunca um calendário
embutido no analisador.
"""
import re
from datetime import datetime, timezone

from sqlalchemy import inspect, text

TABLE = "_instrument_dossier"
ALIAS = "_symbol_aliases"
FALLBACK_SESSION = ("09:00", "18:30")
_FIELDS = ("server", "filling_mode", "margin_initial", "margin_maintenance",
           "currency_base", "currency_margin", "trade_mode", "session_start", "session_end")
_HHMM = re.compile(r"^([01]\d|2[0-3]):([0-5]\d)$")


def _has(db, table):
    try:
        return inspect(db.engine).has_table(table)
    except Exception:
        return False


def _ensure(db):
    if getattr(db, "read_only", False):
        raise ValueError("Base somente leitura: o dossiê do instrumento não foi alterado.")
    with db.engine.begin() as conn:
        conn.execute(text(
            f"CREATE TABLE IF NOT EXISTS {TABLE} ("
            " symbol TEXT PRIMARY KEY, server TEXT NOT NULL DEFAULT '',"
            " filling_mode TEXT, margin_initial REAL, margin_maintenance REAL,"
            " currency_base TEXT, currency_margin TEXT, trade_mode TEXT,"
            " session_start TEXT, session_end TEXT, updated_at TEXT NOT NULL)"))
        conn.execute(text(
            f"CREATE TABLE IF NOT EXISTS {ALIAS} ("
            " alias TEXT NOT NULL, server TEXT NOT NULL DEFAULT '', canonical TEXT NOT NULL,"
            " updated_at TEXT NOT NULL, PRIMARY KEY (alias, server))"))


def _symbol(symbol):
    if not isinstance(symbol, str) or not symbol.strip():
        raise ValueError("Informe o símbolo do dossiê.")
    return symbol.strip()


def _clock(value, name):
    if not isinstance(value, str) or not _HHMM.match(value):
        raise ValueError(f"{name} da sessão precisa estar no formato HH:MM.")
    return value


def _row(db, symbol):
    if not _has(db, TABLE):
        return None
    with db.engine.connect() as conn:
        found = conn.execute(text(f"SELECT * FROM {TABLE} WHERE symbol = :s"), {"s": symbol}).mappings().fetchone()
    return dict(found) if found else None


def save(db, symbol, **fields):
    """Grava ou atualiza o dossiê. Sessão ausente não inventa 09:00–18:30 nesta linha."""
    symbol = _symbol(symbol)
    unknown = set(fields) - set(_FIELDS)
    if unknown:
        raise ValueError("Campo de dossiê desconhecido: " + ", ".join(sorted(unknown)))
    _ensure(db)
    current = _row(db, symbol) or {}
    row = {key: current.get(key) for key in _FIELDS}
    row.update(fields)
    row["server"] = str(row.get("server") or "")
    start, end = row.get("session_start"), row.get("session_end")
    if (start is None) != (end is None):
        raise ValueError("Sessão do símbolo precisa de início e fim (HH:MM).")
    if start is not None:
        row["session_start"] = _clock(start, "Início")
        row["session_end"] = _clock(end, "Fim")
        if row["session_start"] > row["session_end"]:
            raise ValueError("A sessão gravada começa e termina no mesmo dia (início até o fim).")
    for key in ("filling_mode", "trade_mode", "currency_base", "currency_margin"):
        if row.get(key) is not None:
            row[key] = str(row[key])
    stamp = datetime.now(timezone.utc).isoformat()
    cols = ("symbol", *_FIELDS, "updated_at")
    params = ", ".join(f":{c}" for c in cols)
    updates = ", ".join(f"{c} = excluded.{c}" for c in (*_FIELDS, "updated_at"))
    with db.engine.begin() as conn:
        conn.execute(text(
            f"INSERT INTO {TABLE} ({', '.join(cols)}) VALUES ({params}) "
            f"ON CONFLICT(symbol) DO UPDATE SET {updates}"),
            {"symbol": symbol, **row, "updated_at": stamp})
    return _row(db, symbol)


def session_window(db, symbol, fallback=FALLBACK_SESSION):
    """Sessão própria do símbolo. Sem linha, devolve o fallback (o pregão de [APP])."""
    row = _row(db, symbol) if symbol else None
    if row and row.get("session_start") and row.get("session_end"):
        return row["session_start"], row["session_end"]
    if not fallback or len(fallback) != 2:
        return FALLBACK_SESSION
    return fallback[0], fallback[1]


def resolved_session(db, symbol, config, fallback=FALLBACK_SESSION):
    """Fallback de [APP] quando o config existe; a sessão do símbolo prevalece."""
    if config is not None:
        fallback = (config.get("APP", "session_start", fallback=fallback[0]),
                    config.get("APP", "session_end", fallback=fallback[1]))
    return session_window(db, symbol, fallback)


def load(db, symbol, fallback=FALLBACK_SESSION):
    """Especificação já gravada mais o dossiê. Sem dossiê, a sessão é o fallback."""
    spec = db.get_symbol_spec(symbol) if hasattr(db, "get_symbol_spec") else None
    row = _row(db, symbol)
    if spec is None and row is None:
        return None
    start, end = session_window(db, symbol, fallback)
    merged = dict(spec or {})
    if row:
        for key in _FIELDS:
            if row.get(key) is not None:
                merged[key] = row[key]
    merged["symbol"] = symbol
    merged["session_start"], merged["session_end"] = start, end
    return merged


def extras_from_symbol_info(info):
    """Campos que ``SPEC_FIELDS`` não guarda. Sessão não é inferida do terminal."""
    def pick(*names):
        for name in names:
            if hasattr(info, name):
                value = getattr(info, name)
                if value not in (None, ""):
                    return value
        return None
    return {
        "filling_mode": pick("filling_mode"),
        "margin_initial": pick("margin_initial"),
        "margin_maintenance": pick("margin_maintenance"),
        "currency_base": pick("currency_base"),
        "currency_margin": pick("currency_margin"),
        "trade_mode": pick("trade_mode"),
    }


def remember_alias(db, alias, canonical_name, server=""):
    """Apelido → símbolo canônico. Gravado em maiúsculas. Servidor vazio vale para qualquer um."""
    alias = _symbol(alias).upper()
    canonical_name = _symbol(canonical_name).upper()
    server = str(server or "").strip()
    _ensure(db)
    stamp = datetime.now(timezone.utc).isoformat()
    with db.engine.begin() as conn:
        conn.execute(text(
            f"INSERT INTO {ALIAS} (alias, server, canonical, updated_at) VALUES (:a, :s, :c, :u) "
            "ON CONFLICT(alias, server) DO UPDATE SET canonical = excluded.canonical, "
            "updated_at = excluded.updated_at"),
            {"a": alias, "s": server, "c": canonical_name, "u": stamp})
    return canonical_name


def canonical(db, alias, server=""):
    """None quando não há apelido, para a autocorreção WIN/DOL/IND seguir o caminho atual."""
    if not alias or not _has(db, ALIAS):
        return None
    key = str(alias).strip().upper()
    server = str(server or "").strip()
    with db.engine.connect() as conn:
        rows = conn.execute(text(
            f"SELECT server, canonical FROM {ALIAS} WHERE alias = :a AND server IN (:s, '')"),
            {"a": key, "s": server}).fetchall()
    exact = [row for row in rows if row[0] == server and server != ""]
    chosen = exact[0] if exact else next((row for row in rows if row[0] == ""), None)
    return chosen[1] if chosen else None


def bind(connector, db):
    """Consulta a tabela de apelidos antes do remapeamento fixo do conector."""
    def alias_source(symbol):
        server_name = getattr(connector, "server_name", None)
        try:
            server = server_name() if callable(server_name) else ""
        except Exception:
            server = ""
        return canonical(db, symbol, server=server or "")
    connector.alias_source = alias_source
    return connector


def record_expiration(db, symbol, contract, *, source, known_at, valid_from, settlement="unknown"):
    from mt5_extracao.analytics import instruments
    return instruments.record(db, symbol, "expiration",
                              {"contract": contract, "settlement": settlement},
                              source=source, known_at=known_at, valid_from=valid_from)


def record_rollover(db, symbol, from_contract, to_contract, *, source, known_at, valid_from, method="none"):
    from mt5_extracao.analytics import instruments
    return instruments.record(
        db, symbol, "rollover",
        {"from_contract": from_contract, "to_contract": to_contract, "method": method},
        source=source, known_at=known_at, valid_from=valid_from)


def expiration(db, symbol, contract, *, known_at):
    from mt5_extracao.analytics import instruments
    return instruments.expiration(instruments.history(db, symbol), contract, known_at=known_at)


def rollovers(db, symbol):
    from mt5_extracao.analytics import instruments
    frame = instruments.history(db, symbol)
    if frame.empty:
        return frame
    return frame[frame.kind == "rollover"].reset_index(drop=True)
