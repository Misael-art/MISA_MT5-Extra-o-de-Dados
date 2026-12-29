"""Comparação isolada do candidato em ticks Bid/Ask no relógio do servidor.

Contrato restrito a EURUSD de 5 casas, 100 mil EUR/lote, passo e mínimo 0,01,
conta USD. Um ponto em 0,01 lote vale um centavo. Sem cruzar o rollover.
Não modela margem, rejeição ou latência. Nunca gera ordens nem promove o candidato.
"""
from collections import Counter
from dataclasses import dataclass
from math import floor

import numpy as np
import pandas as pd

from ..composition import BaseAdapter, ultra_gradients
from . import ultra_ao_ac as ao, ultra_session


@dataclass(frozen=True)
class Costs:
    # Centavos de USD por lote cheio por lado. Arredondamento comercial por fill.
    per_side_cents: int
    adverse_points: int
    risk_cents: int = 5000

    def __post_init__(self):
        if any(type(x) is not int or x < 0 for x in
               (self.per_side_cents, self.adverse_points, self.risk_cents)) or not self.risk_cents:
            raise ValueError("Revise os custos e o orçamento do ciclo em centavos.")

    def fee(self, units):
        return (units * self.per_side_cents + 50) // 100


def quotes(ticks):
    stamp = np.asarray(ticks["time_msc"])
    if (stamp.dtype.kind != "i" or stamp.ndim != 1 or len(stamp) < 2 or stamp[0] < 86400000
            or (stamp[1:] < stamp[:-1]).any()):
        raise ValueError("Forneça ticks consecutivos em milissegundos no relógio do servidor.")
    def points(key):
        prices = np.asarray(ticks[key], dtype=float) * 100000
        if (prices.shape != stamp.shape or not np.isfinite(prices).all() or (prices <= 0).any()
                or not np.allclose(prices, np.rint(prices), atol=1e-7, rtol=0)):
            raise ValueError("Preços incompatíveis com o EURUSD de cinco casas.")
        return np.rint(prices).astype("int64")
    bid, ask = points("bid"), points("ask")
    if (ask < bid).any():
        raise ValueError("Spread negativo na fita.")
    return stamp, bid, ask


def opportunities(stream, start, end):
    """O tick que inicia a vela seguinte não participa do cálculo do sinal."""
    stamp, bid, ask = stream
    minute = stamp // 60000
    starts = np.r_[0, np.flatnonzero(minute[1:] != minute[:-1]) + 1]
    stops = np.r_[starts[1:], len(minute)]
    if (not start < end or stamp[-1] < end or len(starts) < 1501 or stamp[starts[1499]] >= start):
        raise ValueError("Faltam aquecimento de 1.500 barras ou cauda da fita.")
    bars = pd.DataFrame(dict(time=pd.to_datetime(minute[starts]*60, unit="s"),
                             open=bid[starts]/1e5, high=np.maximum.reduceat(bid, starts)/1e5,
                             low=np.minimum.reduceat(bid, starts)/1e5, close=bid[stops-1]/1e5,
                             tick_volume=stops-starts, spread=ask[starts]-bid[starts]))
    sig = ao.signals(BaseAdapter(ao.composition()), bars)
    events = []
    for i in np.flatnonzero(sig.entry_long | sig.entry_short):
        if i+1 >= len(starts):
            continue
        k = int(starts[i+1])
        if not start <= stamp[k] < end or minute[k] != minute[starts[i]]+1:
            continue
        if not ultra_session.POLICY.decide(int(stamp[k])//1000, 0)["allowed"]:
            continue
        side = 1 if sig.entry_long.iat[i] else -1
        sl = sig.stop_long.iat[i] if side > 0 else sig.stop_short.iat[i]
        events.append((k,side,floor(sl*1e5+.5),float(sig.atr.iat[i])))
    return events


def cycle(stream, signal, costs, dynamic):
    stamp, bid, ask = stream
    first, side, stop, atr = signal
    buy, mark = (ask,bid) if side > 0 else (bid,ask)
    slip = costs.adverse_points
    origin = int(buy[first])+side*slip
    distance = (origin-stop)*side
    if (int(mark[first])-stop)*side <= 0:
        return "spread_stop"
    plan = ao.dynamic() if dynamic else None
    steps = len(ultra_gradients.legs(plan)) if plan else 1
    gap = floor(atr*plan["distance"]/1000/.00001+.5) if plan else 0
    if plan and (gap < 1 or distance <= (steps-1)*gap):
        return "geometria"
    # A execução de reforços pode custar até mais um desvio além do nível tocado.
    exposure = sum(distance-i*gap+slip+(slip if i else 0) for i in range(steps))
    units = min(10000, costs.risk_cents//exposure)
    while units and units*exposure + 2*steps*costs.fee(units) > costs.risk_cents:
        units -= 1
    if units < 1:
        return "lote"
    deadline = int(stamp[first])+ao.DURATION_MS
    due = int(stamp.searchsorted(deadline))
    if due >= len(stamp) or stamp[due]//86400000 != stamp[first]//86400000:
        raise ValueError("Ciclo sem cobertura intradiária até o prazo.")
    hits = np.flatnonzero((mark[first:due+1]-stop)*side <= 0)
    last = first+int(hits[0]) if hits.size else due
    fills = [(first,origin)]
    for i in range(1,steps):
        start = max(first+1,fills[-1][0])
        touched = np.flatnonzero((buy[start:last]-origin)*side <= -gap*i)
        if not touched.size:
            break
        k = start+int(touched[0])
        fills.append((k,int(buy[k])+side*slip))
    pnl = np.zeros(last-first+1,dtype="int64")
    for k,price in fills:
        pnl[k-first:] += ((mark[k:last+1]-price)*side-slip)*units-2*costs.fee(units)
    peak = np.maximum.accumulate(np.maximum(0,pnl))
    return dict(first=first,last=last,opened=int(stamp[first]),closed=int(stamp[last]),side=side,
                reason="stop" if hits.size else "prazo",stop=stop,spread=int(ask[first]-bid[first]),
                units=units,fills=fills,exit=int(mark[last])-side*slip,fees=len(fills)*2*costs.fee(units),
                budget=units*exposure+2*steps*costs.fee(units),net=int(pnl[-1]),
                high=int(peak[-1]),low=int(pnl.min()),dd=int((peak-pnl).max()))


def replay(stream, events, costs, dynamic, check=lambda:None):
    """Dois livros independentes permitem que stops diferentes liberem entradas diferentes."""
    rows, skipped = [], Counter()
    balance = peak = drawdown = 0
    for signal in events:
        check()
        if rows and stream[0][signal[0]]//60000 <= rows[-1]["closed"]//60000:
            skipped["ocupado"] += 1
            continue
        row = cycle(stream, signal, costs, dynamic)
        if isinstance(row, str):
            skipped[row] += 1
            continue
        drawdown = max(drawdown, row["dd"], peak-balance-row["low"])
        peak = max(peak, balance+row["high"])
        balance += row["net"]
        rows.append(row)
    return dict(cycles=rows,skipped=dict(skipped),net=balance,drawdown=drawdown,
                economic_approval=False,activation_authorized=False)
