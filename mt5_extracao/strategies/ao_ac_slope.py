"""Inclinações do painel Operar. Um aviso e no máximo uma confirmação de cada tipo."""
import numpy as np
import pandas as pd

from . import indicators
from .base import Strategy, StrategyInfo

MODES = ("initial", "lines", "ac_zero")
WAIT = 5


def _crossings(series, valid, tolerance):
    # Elimina só o resíduo de subtrações em float. O empate não muda a referência.
    sign = np.sign(series).where(valid & series.abs().gt(tolerance), 0).astype("int8")
    side = sign.where(sign.ne(0)).groupby((~valid).cumsum()).ffill().fillna(0).astype("int8")
    return sign, sign.where(sign * side.shift(1) < 0, 0)


def slope_events(bars):
    """Eventos datados pela barra do sinal. +1 para cima, -1 para baixo, 0 sem evento."""
    time = pd.to_datetime(bars["time"])
    if time.isna().any() or not time.is_monotonic_increasing or not time.is_unique:
        raise ValueError("AO/AC exige horários válidos, únicos e crescentes.")
    # Só olha para trás. As 39 barras do ΔAC precisam ter a mesma cadência.
    step = time.diff().dt.total_seconds().rolling(38)
    lines = indicators.ao_ac(bars)
    ao, ac = lines.ao_slope_1, lines.ac_slope_1
    valid = step.min().eq(step.max()) & np.isfinite(ao) & np.isfinite(ac)
    if bars.attrs.get("bar_minutes"):
        valid &= step.min().eq(60 * bars.attrs["bar_minutes"])
    tolerance = 32 * np.finfo(float).eps * pd.to_numeric(bars.high, errors="coerce").abs()
    direction, initial = _crossings(ao, valid, tolerance)
    _, cross = _crossings(ao - ac, valid, tolerance)
    _, dashed = _crossings(ac, valid, tolerance)

    # Uma nova virada cancela a espera anterior. A própria barra da virada
    # nunca confirma, mesmo quando as duas curvas se cruzam simultaneamente.
    episode = (initial.ne(0) | ~valid).cumsum()
    age = episode.groupby(episode).cumcount()
    armed = initial.ne(0).groupby(episode).cummax()
    waiting = valid & armed & age.between(1, WAIT) & direction.ne(0)
    result = pd.DataFrame(dict(initial=initial, valid=valid, age=age, waiting=direction.where(waiting, 0)))
    for name, event in (("lines", cross), ("ac_zero", dashed)):
        hit = waiting & event.eq(direction)
        seen = hit.groupby(episode).cumsum()
        result[name] = event.where(hit & seen.eq(1), 0)
        result[name + "_control"] = direction.where(waiting & seen.eq(0), 0)
    return result


class AoAcSlope(Strategy):
    key = "ao_ac_slope"
    info = StrategyInfo(
        name="AO/AC · Inclinações", regime="tendência", win_rate="em estudo", reward_risk="variável",
        complexity="baixa", timeframes=("M1", "M5", "M15"), markets="Séries OHLC regulares",
        summary="0 · AO slope cruza zero. 1 · aguarda o cruzamento da contínua com a tracejada. "
                "2 · aguarda AC slope cruzar zero. Até 5 barras para confirmar, sem aumentar posição.")
    default_params = {"entry_mode": 0, "stop_atr": 2.0}
    param_grid = {"entry_mode": [0, 1, 2]}

    def __init__(self, **params):
        super().__init__(**params)
        from mt5_extracao.composition.registry import STRATEGY_PARAMETERS
        for name, field in STRATEGY_PARAMETERS[self.key].items():
            if not field.accepts(self.params[name]):
                raise ValueError(f"Valor inválido para {name} em AO/AC.")

    def _signals(self, df, out):
        events = slope_events(df)
        entry = events[MODES[self.params["entry_mode"]]]
        out["entry_long"], out["entry_short"] = entry.gt(0), entry.lt(0)
        out["exit_long"], out["exit_short"] = events.initial.lt(0), events.initial.gt(0)
        distance = self.params["stop_atr"] * out["atr"]
        out["stop_long"], out["stop_short"] = df.close - distance, df.close + distance
