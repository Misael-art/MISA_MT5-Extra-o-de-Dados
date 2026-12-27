"""Cruzamento do nível Super ATR (HADOUKEN) em dois timeframes fechados."""
import numpy as np
import pandas as pd

from mt5_extracao.resample import resample_bars
from mt5_extracao.timeframes import Timeframe, parse

from .base import ExitRules, Strategy, StrategyInfo

PAIRS = {Timeframe.H1: Timeframe.M20, Timeframe.M30: Timeframe.M10,
         Timeframe.M15: Timeframe.M5, Timeframe.M10: Timeframe.M3,
         Timeframe.M5: Timeframe.M2, Timeframe.M3: Timeframe.M1}
FRAMEWORK_COMMIT = "d4d389ee0800d209bdba48ab36e392e6907949a4"


def levels(bars):
    """Contrato HDK_SuperATR fixado, especialização para período 2, SMA e 1×."""
    result = np.full(len(bars), np.nan)
    previous_close = previous_tr = level = None
    empty_value = np.finfo(float).max
    side = 1
    for i, (high, low, close) in enumerate(bars[["high", "low", "close"]].itertuples(index=False, name=None)):
        if not 0 < low <= close <= high < empty_value:
            raise ValueError("Dados OHLC inválidos para o Super ATR.")
        tr = high - low if previous_close is None else max(high - low, abs(high - previous_close), abs(low - previous_close))
        if previous_tr is not None:
            distance = (previous_tr + tr) / 2.0
            turned = level is not None and (close < level if side > 0 else close > level)
            if turned:
                side = -side
            base = close - side * distance
            level = base if level is None or turned else (max(level, base) if side > 0 else min(level, base))
            result[i] = level
        previous_close, previous_tr = close, tr
    return result


def closed_levels(m1, tf, cutoffs):
    interval = f"{tf.minutes}min"
    if tf is Timeframe.M1:
        bars = m1
    else:
        sizes = m1.groupby(m1["time"].dt.floor(interval), sort=True).size()
        built = resample_bars(m1, Timeframe.M1, tf)
        bars = built.loc[built["time"].map(sizes).eq(tf.minutes)]
    closes = bars["time"] + pd.Timedelta(minutes=tf.minutes)
    # Usa o fechamento nominal mais recente e exige que ele exista.
    # Não carrega um bloco antigo quando falta a barra mais recente.
    line = pd.Series(levels(bars), index=closes)
    return line.reindex(cutoffs.dt.floor(interval)).to_numpy()


class SuperAtrCross(Strategy):
    key = "super_atr_cross"
    info = StrategyInfo("Super ATR · Cruzamento", "tendência", "em estudo", "sem R fixo", "média",
                        tuple(tf.name for tf in PAIRS), "Séries OHLC M1",
                        "Super ATR (2, SMA, 1×) em dois tempos fechados. Inverte no cruzamento. "
                        "Simulação com lote fixo e saída pelo sinal contrário.")
    default_params = {"volume": .01}
    min_bars = 180
    source_timeframe = Timeframe.M1

    def __init__(self, timeframe_maior=None, confirmation="immediate", **params):
        super().__init__(**params)
        if confirmation not in ("immediate", "persistent", "exit_only"):
            raise ValueError("Escolha cruzamento imediato, persistente ou imediato apenas na saída.")
        if confirmation != "immediate":
            self.params["confirmation"] = confirmation
        major = parse(timeframe_maior) if timeframe_maior is not None else None
        if timeframe_maior is not None and major not in PAIRS:
            raise ValueError("Escolha H1, M30, M15, M10, M5 ou M3 para o timeframe maior do Super ATR.")
        if major is not None:
            self.params["timeframe_maior"] = major.name
        self.exit_rules()  # valida o volume antes de ler dados

    @property
    def major(self):
        return parse(self.params.get("timeframe_maior", ""))

    def for_backtest(self, tf):
        if self.major is not None and tf is not self.major:
            raise ValueError("O timeframe maior do Super ATR deve corresponder ao TF selecionado.")
        return SuperAtrCross(**{**self.params, "timeframe_maior": tf.name}), self.source_timeframe

    def exit_rules(self):
        return ExitRules(signal_only_lots=self.params["volume"])

    def _signals(self, df, out):
        if self.major is None:
            raise ValueError("Defina o timeframe maior no backtest do robô Super ATR.")
        data = df[["time", "open", "high", "low", "close"]].copy()
        times = pd.to_datetime(data["time"])
        minute = pd.Timedelta(minutes=1)
        if times.isna().any() or not times.is_monotonic_increasing or times.duplicated().any() or not times.eq(times.dt.floor("min")).all():
            raise ValueError("Super ATR exige M1 ordenado, único e alinhado ao minuto no relógio da base.")
        if len(times) < self.min_bars or not times.diff().eq(minute).any():
            raise ValueError(f"Super ATR exige pelo menos {self.min_bars} barras nativas M1 nesse recorte.")
        data["time"] = times
        cutoffs = times + minute
        fast = closed_levels(data, PAIRS[self.major], cutoffs)
        slow = closed_levels(data, self.major, cutoffs)
        good = np.isfinite(fast) & np.isfinite(slow)
        if not good.any():
            raise ValueError("Sem sobreposição de barras completas para o par Super ATR. Amplie o histórico M1.")
        mode = self.params.get("confirmation", "immediate")
        closing = cutoffs.eq(cutoffs.dt.floor(f"{self.major.minutes}min")).to_numpy()
        direction = pending = 0
        contiguous = times.diff().eq(minute).to_numpy()
        buy = np.zeros(len(data), dtype=bool)
        sell, exit_long, exit_short = buy.copy(), buy.copy(), buy.copy()
        for i, (valid, difference) in enumerate(zip(good, fast - slow)):
            if not contiguous[i] or not valid:
                direction = pending = 0
            if not valid or difference == 0:
                # Empate quebra a persistência, mas não constitui um cruzamento.
                pending = 0
                continue
            side = 1 if difference > 0 else -1
            if direction and side != direction:
                pending = side
                if mode == "exit_only":
                    exit_long[i], exit_short[i] = side == -1, side == 1
            direction = side
            if pending and (mode == "immediate" or closing[i]):
                buy[i], sell[i] = pending == 1, pending == -1
                pending = 0
        out["entry_long"], out["entry_short"] = buy, sell
        out["exit_short"], out["exit_long"] = (exit_short, exit_long) if mode == "exit_only" else (buy, sell)


def resolve_backtest(strategy, timeframe):
    """Retorna a estratégia configurada e o TF da base usada na execução."""
    if isinstance(strategy, SuperAtrCross):
        return strategy.for_backtest(timeframe)
    return strategy, timeframe
