"""Estatísticas dos ciclos admitidos no UltraPreset de pesquisa.

O recorte OHLC só revela extremos nas marcas observadas. Conservar a janela
de incerteza da execução intrabar ao calcular médias de duração.
"""
from datetime import datetime, timedelta
from decimal import Decimal

from ..composition.gradient_options import LABELS

ZERO = Decimal(0)


def observations(events):
    """Extremos líquidos por fechamento observado e por liquidação, sem interpolação."""
    result = {}
    for event in events:
        value = event.get("net_pnl")
        if value is None:
            continue
        seq = event["cycle_seq"]
        upper, lower = result.get(seq, (0., 0.))
        result[seq] = max(upper, value), min(lower, value)
    return result


def interval(entered, closed):
    def elapsed(a, b):
        duration = datetime.fromisoformat(b) - datetime.fromisoformat(a)
        return max(0, duration // timedelta(milliseconds=1))

    return (elapsed(entered["available_at"], closed["start_time"]),
            elapsed(entered["start_time"], closed["available_at"]))


def detail(first, last, trade, stats, extremes, entry):
    method = LABELS["entry"][entry["mode"]]
    side = "Compra" if trade.direction == 1 else "Venda"
    return dict(duration=interval(first, last), signed_peak=stats["peak_lots"] * trade.direction,
                entry_method=side + " · " + method, exit_method=trade.exit_reason,
                favorable=extremes[0], adverse=extremes[1])


def _attribute(table, key, net):
    row = table.setdefault(key, dict(cycles=0, wins=0, losses=0, net=ZERO))
    row["cycles"] += 1
    row["wins"] += int(net > 0)
    row["losses"] += int(net < 0)
    row["net"] += net


def summarize(cycles, initial):
    """Uma entrada de origem e um motivo final por ciclo. Não contar adições como ciclos."""
    gains = losses = change = high = drop = percent = ZERO
    wins = lost = 0
    times = {group: [0, 0, 0] for group in ("all", "win", "loss")}
    positive = negative = favorable = adverse = 0.
    entries, exits = {}, {}
    # A estratégia mantém um ciclo aberto por vez. Fechamentos coincidentes
    # são consolidados para que o drawdown não dependa da ordem de chegada.
    at = None
    for cycle in sorted(cycles, key=lambda c: (c["end"], c["seq"])):
        if at != cycle["end"]:
            high = max(high, change)
            drop = max(drop, high - change)
            percent = max(percent, (high - change) * 100 / (initial + high))
            at = cycle["end"]
        net = Decimal(str(cycle["net"]))
        change += net
        gains += max(ZERO, net)
        losses += min(ZERO, net)
        wins += int(net > 0)
        lost += int(net < 0)
        row = cycle["observed"]
        positive = max(positive, row["signed_peak"])
        negative = min(negative, row["signed_peak"])
        favorable = max(favorable, row["favorable"])
        adverse = min(adverse, row["adverse"])
        _attribute(entries, row["entry_method"], net)
        _attribute(exits, row["exit_method"], net)
        for key in ("all", "win" if net > 0 else "loss" if net < 0 else None):
            if key:
                times[key][0] += 1
                times[key][1] += row["duration"][0]
                times[key][2] += row["duration"][1]
    high = max(high, change)
    drop = max(drop, high - change)
    percent = max(percent, (high - change) * 100 / (initial + high))
    for values in (entries, exits):
        if (sum(r["cycles"] for r in values.values()) != len(cycles) or
                sum(r["net"] for r in values.values()) != change):
            raise ValueError("Resultado por método divergente da soma dos ciclos.")
        for item in values.values():
            item["net"] = float(item["net"])
    return dict(gain=float(gains / wins) if wins else None, loss=float(losses / lost) if lost else None,
                flat=len(cycles) - wins - lost, profit_factor=float(gains / -losses) if lost else None,
                gross_gain=float(gains), gross_loss=float(losses), closed_drawdown=float(drop),
                closed_drawdown_pct=float(percent), buy_lots=positive, sell_lots=negative,
                favorable=favorable, adverse=adverse, entries=entries, exits=exits,
                duration_ms={k: [low / n, top / n] if n else None for k, (n, low, top) in times.items()})
