"""Recalcula séries montadas no recorte em leitura. Não escreve preços nem atualiza uma revisão anterior."""
import hashlib
import re

import numpy as np
import pandas as pd
from sqlalchemy import inspect, text

from mt5_extracao import resample, timeframes

_STATES = {"verified", "missing", "partial", "stale", "invalid", "upstream", "omitted"}
_KEYS = {"version", "symbol", "source", "timeframe", "state", "first_problem",
         "rows", "source_rows", "source_sha256", "bars_sha256"}


def _feed(h, frame):
    # Só o contrato OHLCV. Não congelar colunas de indicadores calculados depois.
    h.update(len(frame).to_bytes(8, "big"))
    for k in resample.COLUMNS:
        values = frame[k]
        if k == "time":
            data = pd.to_datetime(values).to_numpy(dtype="datetime64[ns]").astype("<i8")
        elif k in ("tick_volume","spread","real_volume"):
            if values.isna().any() or (values % 1 != 0).any() or (values < 0).any():
                raise ValueError("Volume ou spread inválido na montagem.")
            data = values.to_numpy(dtype="<i8")
        else:
            data = values.to_numpy(dtype="<f8")
            if not np.isfinite(data).all():
                raise ValueError("Preço inválido na origem da montagem.")
        h.update(data.tobytes())


def _digest(frame):
    h = hashlib.sha256()
    _feed(h, frame)
    return h.hexdigest()


def validate(item, bars, symbol, timeframe):
    if (not isinstance(item,dict) or set(item) != _KEYS or item["version"] != 1 or
            item["symbol"] != symbol or item["timeframe"] != timeframe or item["state"] not in _STATES or
            type(item["rows"]) is not int or item["rows"] != len(bars) or type(item["source_rows"]) is not int or
            item["source_rows"] < 0 or not re.fullmatch("[0-9a-f]{64}", str(item["source_sha256"])) or
            item["bars_sha256"] != _digest(bars)):
        raise ValueError("O comprovante de montagem não corresponde à série.")
    source, tf = timeframes.parse(item["source"]), timeframes.parse(timeframe)
    if source is None or tf is None or source.name != item["source"]:
        raise ValueError("Período da montagem desconhecido.")
    resample.check_pair(source, tf)
    if item["state"] == "verified":
        if item["first_problem"] is not None or item["source_rows"] != len(bars)*(tf.minutes//source.minutes):
            raise ValueError("Contagem da origem insuficiente para conferir a montagem.")
    else:
        value = item["first_problem"]
        if pd.Timestamp(value).isoformat() != value:
            raise ValueError("Primeira divergência sem horário válido.")
    return dict(item)


def _inspect(db, conn, bars, symbol, tf, chain):
    source = timeframes.parse(chain[tf.name])
    if source is None or source.name != chain[tf.name]:
        raise ValueError("Origem da série montada desconhecida. Confira a geração em Dados.")
    # Cada origem é estritamente mais fina, sem ciclos entre períodos.
    resample.check_pair(source, tf)
    h = hashlib.sha256()
    h.update(source.name.encode("ascii"))
    total = 0
    times = pd.DatetimeIndex(bars.time)
    delta = pd.Timedelta(minutes=tf.minutes)
    ratio = tf.minutes // source.minutes

    def proof(state, problem=None):
        return dict(version=1, symbol=symbol, source=source.name, timeframe=tf.name, rows=len(bars),
                    source_rows=total, state=state, first_problem=pd.Timestamp(problem).isoformat() if problem is not None else None,
                    bars_sha256=_digest(bars), source_sha256=h.hexdigest())

    if not times.is_monotonic_increasing or times.has_duplicates or not times.equals(times.floor(delta)):
        return proof("invalid", times[0])
    cursor, first = 0, times[0]
    # Cobrir inclusive as lacunas internas. Cada bloco regular lê até 32.768 contribuintes.
    while cursor < len(times):
        end = min(times[-1]+delta, first + delta*max(1, 32768//ratio))
        stop = int(times.searchsorted(end))
        chosen = bars.iloc[cursor:stop]
        raw = db.load_ohlcv(symbol, source.label, first - pd.Timedelta(seconds=1), end, connection=conn)
        if not raw.empty:
            raw = raw[(raw.time >= first) & (raw.time < end)].reset_index(drop=True)
        if raw.empty:
            if not chosen.empty:
                return proof("missing", times[cursor])
            first = end
            continue
        index = pd.DatetimeIndex(raw.time)
        if index.has_duplicates or not index.equals(index.floor(f"{source.minutes}min")):
            return proof("invalid", first)
        wanted = times[cursor:stop]
        # Um minuto recuperado pode completar um bloco antes vazio. A barra maior precisa aparecer.
        group = index.floor(delta)
        counts = group.value_counts(sort=False)
        omitted = counts[(counts == ratio) & ~counts.index.isin(wanted)]
        if not omitted.empty:
            return proof("omitted", omitted.index.min())
        if chosen.empty:
            first = end
            continue
        count = counts.reindex(wanted, fill_value=0)
        incomplete = count[count != ratio]
        if not incomplete.empty:
            return proof("partial", incomplete.index[0])
        segment = raw
        raw = raw[group.isin(wanted)].reset_index(drop=True)
        total += len(raw)
        _feed(h, raw)
        if (not raw.high.ge(raw.low).all() or not raw.open.between(raw.low, raw.high).all()
                or not raw.close.between(raw.low, raw.high).all()):
            return proof("invalid", first)
        if source.name in chain:
            # As sobras de um bloco maior incompleto podem ser barras válidas no período intermediário.
            upstream = _inspect(db, conn, segment, symbol, source, chain)
            h.update(upstream["source_sha256"].encode("ascii"))
            if upstream["state"] != "verified":
                return proof("upstream", upstream["first_problem"])
        rebuilt = resample.resample_bars(raw, source, tf)
        same = np.ones(len(chosen), dtype=bool)
        for column in resample.COLUMNS:
            same &= chosen[column].to_numpy() == rebuilt[column].to_numpy()
        if not same.all():
            return proof("stale", wanted[int(np.flatnonzero(~same)[0])])
        cursor, first = stop, end
    return proof("verified")


def inspect_window(db, conn, bars, symbol, tf):
    if not tf or bars.empty or not inspect(conn).has_table("_resampled"):
        return None
    chain = dict(conn.execute(text("SELECT timeframe,source_timeframe FROM _resampled WHERE symbol=:s"),
                              dict(s=symbol)).all())
    if tf.name not in chain:
        return None
    item = _inspect(db, conn, bars, symbol, tf, chain)
    return validate(item, bars, symbol, tf.name)


def message(proof):
    stamps = {"missing":"base de origem indisponível", "partial":"bloco de origem incompleto",
              "stale":"preços, volumes ou spread diferentes da montagem", "invalid":"grade ou cotação inválida",
              "omitted":"bloco agora completo ausente no destino",
              "upstream":"uma montagem anterior perdeu a comprovação"}
    if proof["state"] == "verified":
        return f"Montagem conferida de {proof['source']}. Reamostragem offline sem certificação de sessão."
    reason = stamps[proof["state"]]
    return (f"{proof['timeframe']} de {proof['source']} com {reason} em {proof['first_problem']}. "
            "Confira a origem em Dados e refaça a montagem com blocos completos.")
