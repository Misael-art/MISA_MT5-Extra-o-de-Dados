"""
Monta um timeframe maior a partir de uma base menor (M5 a partir de M1, H1 a partir de M5...), sem nova extração.

    built = resample_bars(m1_bars, Timeframe.M1, Timeframe.M5)
    summary = resample_symbol(db, "EURUSD", Timeframe.M1, [Timeframe.M5, Timeframe.H1])

As regras foram conferidas contra o MetaTrader 5 real (2026-10-12, EURUSD, duas semanas, MetaQuotes-Demo): as
barras M5, M15, H1, H4 e D1 montadas do M1 saíram IGUAIS às extraídas do MT5, barra a barra, em todas as colunas:
abertura da primeira barra, máxima, mínima, fechamento da última, soma do volume de ticks e do volume real, e
`spread` = o MENOR spread das barras que formam a barra maior. (O spread da barra do MT5 é o mínimo do período:
quem usa essa coluna como custo está usando o melhor caso; veja a T10.12 em docs/PLANO_DE_TRABALHO.md.)

Só de menor para maior, com o maior múltiplo do menor, até D1: semanal e mensal dependem do calendário da
corretora. O alinhamento é pelo relógio da base (horário da corretora, como as barras estão gravadas).
"""
import logging
from datetime import datetime
from typing import Iterable, List

import pandas as pd

from mt5_extracao.timeframes import Timeframe

log = logging.getLogger(__name__)

MAX_MINUTES = Timeframe.D1.minutes
COLUMNS = ("time", "open", "high", "low", "close", "tick_volume", "spread", "real_volume")
_CREATE = """
CREATE TABLE IF NOT EXISTS _resampled (
    symbol TEXT NOT NULL,
    timeframe TEXT NOT NULL,
    source_timeframe TEXT NOT NULL,
    bars INTEGER,
    data_start TEXT,
    data_end TEXT,
    created_at TEXT NOT NULL,
    PRIMARY KEY (symbol, timeframe)
)
"""


def check_pair(source: Timeframe, target: Timeframe) -> None:
    """Levanta ValueError, com o motivo, se `target` não pode ser montado a partir de `source`."""
    if target.minutes <= source.minutes:
        raise ValueError(f"{target.name} não é maior que {source.name}: só dá para montar um timeframe maior a partir "
                         "de um menor.")
    if target.minutes > MAX_MINUTES:
        raise ValueError(f"{target.name} não pode ser montado: semanal e mensal dependem do calendário da corretora. "
                         "Extraia esse timeframe direto do MT5.")
    if target.minutes % source.minutes:
        raise ValueError(f"{target.name} ({target.minutes} min) não é múltiplo de {source.name} ({source.minutes} min).")


def resample_bars(df: pd.DataFrame, source: Timeframe, target: Timeframe) -> pd.DataFrame:
    """Barras do timeframe `target` montadas das barras `source` (colunas time, open, high, low, close, ...)."""
    check_pair(source, target)
    if df is None or df.empty:
        return pd.DataFrame(columns=[c for c in COLUMNS if df is None or c in df.columns])
    data = df.copy()
    data["time"] = pd.to_datetime(data["time"])
    data = data.sort_values("time").drop_duplicates("time", keep="last")
    rules = {"open": "first", "high": "max", "low": "min", "close": "last", "tick_volume": "sum",
             "spread": "min", "real_volume": "sum"}
    rules = {column: rule for column, rule in rules.items() if column in data.columns}
    missing = [c for c in ("open", "high", "low", "close") if c not in rules]
    if missing:
        raise ValueError("Faltam colunas para montar as barras: " + ", ".join(missing))
    grouped = data.groupby(data["time"].dt.floor(f"{target.minutes}min"), sort=True)
    built = grouped.agg(rules).reset_index()
    return built[[c for c in COLUMNS if c in built.columns]]


def publish_origin(conn, table_name, series, row):
    """Serializa a primeira gravação com a verificação de origem, dentro da transação de preços."""
    from sqlalchemy import inspect, text
    symbol, tf = series
    table = conn.dialect.identifier_preparer.quote(table_name)
    if conn.dialect.name == "postgresql":
        mode = "SHARE ROW EXCLUSIVE" if row else "ROW EXCLUSIVE"
        conn.exec_driver_sql(f"LOCK TABLE {table} IN {mode} MODE")
    elif conn.dialect.name == "sqlite" and not conn.connection.driver_connection.in_transaction:
        conn.exec_driver_sql("BEGIN IMMEDIATE")
    if row:
        conn.execute(text(_CREATE))
    elif not inspect(conn).has_table("_resampled"):
        return
    previous = conn.execute(text(
        "SELECT source_timeframe FROM _resampled WHERE symbol=:s AND timeframe=:tf"),
        dict(s=symbol, tf=tf)).scalar_one_or_none()
    if row is None:
        if previous is not None:
            raise ValueError(f"{symbol} {tf} foi montada de {previous}. A série foi preservada.")
        return
    if (row.get("new_only") or previous != row["source_timeframe"]) and (previous is not None or
            conn.exec_driver_sql(f"SELECT 1 FROM {table} LIMIT 1").first()):
        raise ValueError(f"{symbol} {tf} já existe com outra origem. A série foi preservada.")
    conn.execute(text(
        "INSERT INTO _resampled (symbol, timeframe, source_timeframe, bars, data_start, data_end, created_at) "
        "VALUES (:symbol, :timeframe, :source_timeframe, :bars, :data_start, :data_end, :created_at) "
        "ON CONFLICT(symbol, timeframe) DO UPDATE SET source_timeframe = excluded.source_timeframe, "
        "bars = excluded.bars, data_start = excluded.data_start, data_end = excluded.data_end, "
        "created_at = excluded.created_at"),
        {**{k: row[k] for k in ("symbol", "timeframe", "source_timeframe", "bars", "data_start", "data_end")},
         "created_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S")})


def resample_symbol(db, symbol: str, source: Timeframe, targets: Iterable[Timeframe], start=None, end=None,
                    *, complete_only=False, new_only=False) -> List[dict]:
    """
    Monta e grava (upsert, como a extração) cada timeframe de `targets` a partir das barras `source` do símbolo.
    Devolve um resumo por timeframe. Os indicadores gravados na tabela de origem não são copiados.
    """
    targets = list(targets)
    for target in targets:
        check_pair(source, target)
    bars = db.load_ohlcv(symbol, source.label, start, end)
    if bars.empty:
        raise ValueError(f"Não há barras {source.name} de {symbol} na base" +
                         (" nesse período" if start or end else "") +
                         f". Extraia antes: mt5x extract --symbols {symbol} --tf {source.name} --from AAAA-MM-DD")
    summary = []
    known = origins(db)
    for target in targets:
        prior = known.get((symbol, target.name))
        if new_only and prior == source.name:
            raise ValueError(f"{symbol} {target.name} já existe. Revise o lote novamente.")
        if prior != source.name and (prior or not db.load_ohlcv(symbol, target.label, limit=1).empty):
            raise ValueError(f"{symbol} {target.name} já existe com outra origem. A série foi preservada.")
    for target in targets:
        built = resample_bars(bars, source, target)
        if complete_only:
            times = pd.DatetimeIndex(bars.time)
            if times.has_duplicates or not times.equals(times.floor(f"{source.minutes}min")):
                raise ValueError("Origem com horários repetidos ou desalinhados. Confira a série antes de montar.")
            counts = times.floor(f"{target.minutes}min").value_counts()
            built = built[built.time.map(counts).eq(target.minutes // source.minutes)]
            if built.empty:
                raise ValueError(f"Sem blocos completos para {target.name}. Amplie a origem em {source.name}.")
        row = {"symbol": symbol, "timeframe": target.name, "source_timeframe": source.name, "bars": int(len(built)),
               "source_bars": int(len(bars)), "data_start": str(built["time"].iloc[0]),
               "data_end": str(built["time"].iloc[-1])}
        if not db.save_ohlcv_data(symbol, target.label, built, resampled=dict(row, new_only=new_only)):
            raise RuntimeError(f"Não foi possível gravar as barras {target.name} de {symbol} (veja logs/).")
        summary.append(row)
        log.info(f"{symbol} {target.name}: {len(built)} barras montadas de {len(bars)} barras {source.name}")
    return summary


def origins(db) -> dict:
    """{(símbolo, timeframe): timeframe de origem} das séries montadas (vazio se nenhuma)."""
    from sqlalchemy import inspect, text
    if db is None or getattr(db, "engine", None) is None or not inspect(db.engine).has_table("_resampled"):
        return {}
    with db.engine.connect() as conn:
        return {(r[0], r[1]): r[2] for r in conn.execute(text("SELECT symbol, timeframe, source_timeframe FROM _resampled"))}
