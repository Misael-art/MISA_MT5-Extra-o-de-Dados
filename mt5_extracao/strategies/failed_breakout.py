"""Rompimento falho: volta para dentro do canal ou da faixa, stop no extremo.

A barra do sinal já fechou. O canal usa as barras anteriores. A faixa de
abertura só entra depois da janela, com a mesma definição do ORB. Donchian,
ORB e Squeeze continuam donos do rompimento que segue fora. Este módulo não
envia ordem.
"""
import numpy as np
import pandas as pd

from . import indicators as ind
from .base import Strategy, StrategyInfo, as_int


class FailedBreakout(Strategy):
    key = "failed_breakout"
    info = StrategyInfo(
        name="Rompimento falho", regime="rompimento falho", win_rate="sem medição",
        reward_risk="stop no extremo falho", complexity="média", timeframes=("M5", "M15", "H1"),
        markets="qualquer ativo com canal ou faixa de abertura",
        summary="Entra quando o fechamento volta para dentro do canal ou da faixa de abertura "
                "depois do rompimento. O stop fica no extremo que falhou, na mesma barra.")
    default_params = {"entry_period": 20, "range_minutes": 0}
    param_grid = {"entry_period": [20, 40]}
    min_bars = 40

    def _signals(self, df, out):
        p = self.params
        close = df["close"]
        channel = ind.donchian(df, as_int(p["entry_period"])).shift(1)
        upper, lower = channel["upper"], channel["lower"]
        valid = upper.notna() & lower.notna() & (upper > lower)
        above = valid & (close > upper)
        below = valid & (close < lower)
        inside = valid & ~above & ~below
        short, stop_short = _return(above, inside, df["high"], np.maximum)
        long, stop_long = _return(below, inside, df["low"], np.minimum)
        if float(p["range_minutes"]) > 0:
            r_short, r_stop_short, r_long, r_stop_long = _opening_range(df, close, float(p["range_minutes"]))
            short, stop_short = _merge(short, stop_short, r_short, r_stop_short, np.maximum)
            long, stop_long = _merge(long, stop_long, r_long, r_stop_long, np.minimum)
        conflict = short & long
        out["entry_short"] = short & ~conflict
        out["entry_long"] = long & ~conflict
        out["stop_short"] = stop_short
        out["stop_long"] = stop_long
        out.loc[conflict, ["stop_short", "stop_long"]] = np.nan


def _return(outside, inside, extreme, combine):
    """Primeira barra de volta para dentro. O extremo inclui a barra do sinal."""
    signal = np.zeros(len(outside), dtype=bool)
    stops = np.full(len(outside), np.nan)
    running = None
    out_v = outside.fillna(False).to_numpy()
    in_v = inside.fillna(False).to_numpy()
    ext = extreme.to_numpy(dtype=float)
    for i, (left, back, value) in enumerate(zip(out_v, in_v, ext)):
        if left and np.isfinite(value):
            running = value if running is None else combine(running, value)
        elif back and running is not None and np.isfinite(value):
            signal[i] = True
            stops[i] = combine(running, value)
            running = None
        else:
            running = None
    return pd.Series(signal, index=outside.index), pd.Series(stops, index=outside.index)


def _merge(left, left_stop, right, right_stop, combine):
    both = left_stop.notna() & right_stop.notna()
    stop = left_stop.where(left_stop.notna(), right_stop)
    if both.any():
        stop = stop.copy()
        stop.loc[both] = combine(left_stop[both], right_stop[both])
    return left | right, stop


def _opening_range(df, close, minutes):
    times = pd.to_datetime(df["time"])
    day = times.dt.normalize()
    session_open = times.groupby(day).transform("min")
    in_range = times < session_open + pd.Timedelta(minutes=minutes)
    high = df["high"].where(in_range).groupby(day).transform("max")
    low = df["low"].where(in_range).groupby(day).transform("min")
    size = high - low
    ready = ~in_range & size.notna() & (size > 0)
    above = ready & (close > high)
    below = ready & (close < low)
    inside = ready & ~above & ~below
    short, stop_short = _return(above, inside, df["high"], np.maximum)
    long, stop_long = _return(below, inside, df["low"], np.minimum)
    return short, stop_short, long, stop_long
