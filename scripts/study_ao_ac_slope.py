"""Estudo descritivo EURUSD M1, em pontos. Não executa carteira nem registra aprovação."""
import argparse
import hashlib
import json
import sqlite3
from pathlib import Path

import numpy as np
import pandas as pd
from sqlalchemy import create_engine

from mt5_extracao.database_manager import DatabaseManager
from mt5_extracao.strategies.ao_ac_slope import MODES, slope_events
from mt5_extracao.timeframes import Timeframe


def read_bars(path, start, end):
    # O gerenciador inicializa tabelas de controle. Restrinja essa etapa à memória.
    db = DatabaseManager(db_path=":memory:")
    uri = Path(path).resolve().as_uri() + "?mode=ro"
    engine = create_engine("sqlite://", creator=lambda: sqlite3.connect(uri, uri=True))
    try:
        with engine.connect() as conn:
            return db.load_ohlcv("EURUSD", Timeframe.M1.label, start, end, connection=conn)
    finally:
        engine.dispose()
        db.close()


def outcomes(bars, events, mode, horizon):
    """Compra no ask, venda no bid. Nos dois sentidos só há uma perna no ask."""
    direction = events[mode]
    end = horizon + 1
    spread = bars.spread.shift(-1).where(direction.gt(0), bars.spread.shift(-end))
    delta = (bars.open.shift(-end) - bars.open.shift(-1)) * 100000
    gross = (delta * direction).round(8)
    complete = bars.time.shift(-end).sub(bars.time).eq(pd.Timedelta(minutes=end))
    keep = complete & direction.ne(0) & spread.ge(0) & np.isfinite(spread) & np.isfinite(gross)
    rows = pd.DataFrame(dict(day=bars.time.dt.date, block=bars.time.dt.hour // 4, age=events.age,
                             side=direction, gross=gross, net=gross - spread)).loc[keep]
    # O índice composto do pandas exige a mesma largura nos dois lados do join no Windows.
    return rows.astype({"block": "int64", "age": "int64", "side": "int64"})


def summary(rows):
    if rows.empty:
        return {"n": 0}
    # Reamostra dias inteiros para preservar a superposição intradiária.
    daily = rows.groupby("day").net.agg(["sum", "count"]).to_numpy()
    draws = np.random.default_rng(42).integers(len(daily), size=(2000, len(daily)))
    sums, counts = daily[draws].sum(axis=1).T
    interval = np.quantile(sums / counts, [.025, .975]).round(3).tolist() if len(daily) >= 10 else None
    return dict(n=len(rows), days=len(daily), gross=round(float(rows.gross.mean()), 3),
                after_spread=round(float(rows.net.mean()), 3), interval_days=interval,
                positive_pct=round(float(rows.net.gt(0).mean() * 100), 2),
                by_side={str(k): [len(g), round(float(g.net.mean()), 3)] for k, g in rows.groupby("side")})


def study(bars):
    if bars.empty:
        raise ValueError("Sem barras EURUSD M1 no recorte.")
    if not bars.time.dt.floor("min").equals(bars.time):
        raise ValueError("Exija barras alinhadas em minutos inteiros.")
    events = slope_events(bars)
    digest = hashlib.sha256(bars.to_csv(index=False, lineterminator="\n").encode()).hexdigest()
    result = dict(rows=len(bars), start=str(bars.time.iloc[0]), end=str(bars.time.iloc[-1]),
                  sha256=digest, zero_spread=int(bars.spread.eq(0).sum()))
    for mode in MODES:
        hits = events[mode].ne(0)
        item = result[mode] = dict(signals=int(hits.sum()))
        if mode != "initial":
            item["delays"] = {int(k): int(v) for k, v in events.age[hits].value_counts().sort_index().items()}
        for horizon in (1, 5, 10):
            rows = outcomes(bars, events, mode, horizon)
            report = item[horizon] = summary(rows)
            if mode != "initial" and not rows.empty:
                # Mesma idade desde a virada, direção e faixa horária. Uma
                # confirmação posterior não elimina retroativamente o controle.
                controls = outcomes(bars, events, mode + "_control", horizon)
                keys = ["age", "side", "block"]
                reference = controls.groupby(keys).net.mean().rename("control")
                matched = rows.join(reference, on=keys, how="inner")
                report["matched"] = len(matched)
                if len(matched):
                    report["increment"] = round(float((matched.net - matched.control).mean()), 3)
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("start", type=pd.Timestamp)
    parser.add_argument("end", type=pd.Timestamp, help="Última abertura incluída, no relógio da base.")
    args = parser.parse_args()
    print(json.dumps(study(read_bars(args.database, args.start, args.end)), indent=2, allow_nan=False))
