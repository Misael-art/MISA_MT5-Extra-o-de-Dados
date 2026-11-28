"""Calendário histórico verificado pelas barras do próprio símbolo no MT5."""
from dataclasses import dataclass
from datetime import timedelta, timezone
import hashlib

import numpy as np
import pandas as pd

from mt5_extracao import resample
from mt5_extracao.timeframes import Timeframe, parse


OHLC = ("open", "high", "low", "close")
VERIFIED = (*OHLC, "tick_volume")


@dataclass(frozen=True)
class Reference:
    server: str
    periods: pd.DataFrame
    daily: pd.DataFrame
    start: pd.Timestamp
    end: pd.Timestamp


def from_connector(connector):
    """Consulta as barras observadas sem gravar na base usada pelo backtest."""
    if (connector is None or not connector.is_initialized or
            not callable(getattr(connector, "get_rates_range", None))):
        return None

    def read(symbol, source, first, last, guard):
        timeframe = parse(source)
        if timeframe is None:
            raise ValueError("O período de origem não existe no histórico da corretora.")
        server = connector.server_name()
        if not server:
            raise ValueError("Identifique o servidor MT5 antes de conferir as sessões.")
        first, last = pd.Timestamp(first), pd.Timestamp(last)
        start, end = first.normalize(), last.normalize()
        if end <= start:
            raise ValueError("A origem abrange apenas um dia. Aguarde dados de um dia posterior para confirmar o fechamento.")

        def query(tf, begin, finish):
            guard()
            # O conector preserva o relógio gravado nas barras, sem aplicar o fuso do host.
            a = begin.to_pydatetime().replace(tzinfo=timezone.utc)
            b = finish.to_pydatetime().replace(tzinfo=timezone.utc) - timedelta(seconds=1)
            frame = connector.get_rates_range(symbol, tf.mt5, a, b)
            if frame is None or frame.empty:
                raise ValueError(f"Histórico {tf.name} indisponível em {server} para conferir o D1.")
            return frame

        daily = query(Timeframe.D1, start, end)
        # Consultas menores evitam cortar o início da série no limite de barras do terminal.
        periods = []
        for begin in pd.date_range(first, end, freq="14D", inclusive="left"):
            finish = min(begin + pd.Timedelta(days=14), end)
            periods.append(query(timeframe, begin, finish))
        if connector.server_name() != server:
            raise ValueError("Servidor MT5 mudou durante a conferência das sessões.")
        return Reference(server, pd.concat(periods, ignore_index=True), daily, start, end)

    return read


def _rows(frame, start, end):
    if not set(("time", *VERIFIED)) <= set(frame):
        raise ValueError("A referência da corretora exige OHLC, volume de ticks e horários.")
    result = frame.copy()
    result["time"] = pd.to_datetime(result["time"])
    return result.loc[result["time"].ge(start) & result["time"].lt(end)].sort_values("time")


def _by_day(frame):
    return {day: rows for day, rows in frame.groupby(frame["time"].dt.normalize())}


def _valid(frame, minutes):
    if frame is None or frame.empty or frame["time"].duplicated().any():
        return False
    t = frame["time"]
    if ((t - t.dt.normalize()) % pd.Timedelta(minutes=minutes) != pd.Timedelta(0)).any():
        return False
    values = frame[list(VERIFIED)]
    return (np.isfinite(values).all().all() and values["tick_volume"].gt(0).all()
            and values["high"].ge(values[list(OHLC)].max(axis=1)).all()
            and values["low"].le(values[list(OHLC)].min(axis=1)).all())


def _match(left, right):
    return (np.array_equal(left["time"].to_numpy(dtype="datetime64[ns]"),
                           right["time"].to_numpy(dtype="datetime64[ns]"))
            and np.array_equal(left["tick_volume"].to_numpy(), right["tick_volume"].to_numpy())
            and np.allclose(left[list(OHLC)], right[list(OHLC)], rtol=0, atol=1e-10))


def build(source, timeframe, reference):
    """Exige os mesmos slots locais do servidor e reconcilia o agregado com seu D1."""
    args = reference.start, reference.end
    local = _by_day(_rows(source, *args))
    broker = _by_day(_rows(reference.periods, *args))
    daily = _by_day(_rows(reference.daily, *args))
    complete, rejected, hashes = [], [], []
    for day in sorted(local.keys() | broker.keys() | daily.keys()):
        observed, expected, native = local.get(day), broker.get(day), daily.get(day)
        if (_valid(observed, timeframe.minutes) and _valid(expected, timeframe.minutes)
                and _valid(native, Timeframe.D1.minutes) and _match(observed, expected)):
            built = resample.resample_bars(observed, timeframe, Timeframe.D1)
            if _match(built, native):
                complete.append(built)
                for frame in (expected, native):
                    hashes.append(frame[["time", *VERIFIED]].to_csv(index=False))
                continue
        rejected.append(day.strftime("%Y-%m-%d"))
    if not complete:
        raise ValueError("Nenhum D1 conciliou os minutos da base com o histórico da corretora.")
    result = pd.concat(complete, ignore_index=True)
    return result, {
        "server": reference.server, "start": reference.start.isoformat(), "end": reference.end.isoformat(),
        "confirmed_days": len(result), "rejected_days": rejected,
        "sha256": hashlib.sha256("".join(hashes).encode()).hexdigest(),
    }
