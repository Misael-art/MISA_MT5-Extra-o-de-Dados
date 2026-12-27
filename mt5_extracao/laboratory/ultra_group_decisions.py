"""Conferência do conjunto das condições por barra sem materializar condições × barras.

Os valores dos dois eixos são ordenados do mais permissivo ao mais restritivo.
O número de acertos consecutivos identifica o conjunto inteiro. O primeiro na
ordem original retém a prioridade. As saídas não dependem desses dois eixos.
"""
import numpy as np
import pandas as pd

from ..strategies import indicators as ind


def _prefix(n, axis, matches, check):
    """Para cada barra, buscar o primeiro limiar que recusa a entrada."""
    start = np.zeros(n, dtype=np.int32)
    size = len(axis)
    if not size:
        return start
    values = np.array([value for _,value in axis])
    stop = np.full(n, size, dtype=np.int32)
    for _ in range(size.bit_length()):
        check()
        i = (start + stop) // 2
        ok = matches(values[np.minimum(i, size-1)])
        start, stop = np.where((start < stop) & ok, i+1, start), np.where(ok, stop, i)
    return start


def _bb(bars, p, axes, constants, check):
    n = int(p["bb_period"])
    mid = ind.sma(bars.close, n).to_numpy()
    dev = bars.close.rolling(n, min_periods=n).std(ddof=0).to_numpy()
    rsi = ind.rsi(bars.close, int(p["rsi_period"])).to_numpy()
    lateral = ind.adx(bars, 14)["adx"].to_numpy() < p["adx_max"]
    low, high = bars.low.to_numpy(), bars.high.to_numpy()
    x, y = constants
    predicates = (
        lambda k: lateral & (low <= mid-k*dev) & (rsi < y),
        lambda k: lateral & (high >= mid+k*dev) & (rsi > 100-y),
        lambda limit: lateral & (low <= mid-x*dev) & (rsi < limit),
        lambda limit: lateral & (high >= mid+x*dev) & (rsi > 100-limit),
    )
    return [_prefix(len(bars), axes[i//2], fn, check) for i,fn in enumerate(predicates)]


def _squeeze(bars, p, axes, constants, check):
    period = int(p["period"])
    close = bars.close.to_numpy()
    bb = ind.bollinger(bars.close, period, p["bb_k"])
    upper, lower = bb.upper.to_numpy(), bb.lower.to_numpy()
    mid = ind.ema(bars.close, period).to_numpy()
    atr = ind.atr(bars, period).to_numpy()

    def compression(mult):
        return (upper < mid + mult*atr) & (lower > mid - mult*atr)

    # Apenas barras anteriores podem satisfazer a compressão. No eixo de larguras
    # vale o maior prefixo das barras anteriores. A duração varia só no segundo eixo.
    x,y = constants
    count = _prefix(len(bars), axes[0], compression, check)
    history = pd.Series(count, index=bars.index)
    recent = history.rolling(int(y), min_periods=1).max().shift(1).fillna(0).to_numpy(dtype=np.int32)
    index = np.arange(len(bars))
    at = np.maximum.accumulate(np.where(compression(x), index, -1))
    last = np.r_[-1, at[:-1]]
    durations = _prefix(len(bars), axes[1], lambda n:(last >= 0) & (index-last <= n), check)
    momentum = close - bb.mid.to_numpy()
    long, short = (close > upper) & (momentum > 0), (close < lower) & (momentum < 0)
    return [recent * long, recent * short, durations * long, durations * short]


def pooled(pool, parameters, bars, signals, *, check):
    """Atualiza somente o gatilho. A direção e a gestão passam pelo mesmo filtro de stop do robô."""
    if pool["strategy"] == "bb_rsi":
        fn = _bb
    elif pool["strategy"] == "squeeze":
        fn = _squeeze
    else:
        raise ValueError("Perfil sem composição de entradas.")
    axes = pool["axes"]
    n = len(pool["members"])
    counts = fn(bars, parameters, axes, pool["constants"], check)
    first = np.full(len(bars), n, dtype=np.int32)
    for k, axis in enumerate(axes):
        ranking = np.minimum.accumulate(np.array([n] + [i for i,_ in axis], dtype=np.int32))
        for side in (0,1):
            first = np.minimum(first, ranking[counts[2*k+side]])
    # A mesma expressão de Strategy.gerar_sinais para as duas estratégias deste contrato.
    buy = signals.stop_long.notna() & (signals.stop_long < bars.close)
    sell = signals.stop_short.notna() & (signals.stop_short > bars.close)
    signals["entry_long"] = buy & ((counts[0] + counts[2]) > 0)
    signals["entry_short"] = sell & ((counts[1] + counts[3]) > 0)
    return np.column_stack([*counts, np.where(first == n, -1, first)]).astype(np.int16)
