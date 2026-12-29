"""Matriz de QA do motor OHLC. Execute com python -m tests.qa_gradient_matrix.

As barras espelhadas garantem um disparo conhecido de cada lado. A matriz mede
compatibilidade, conservação de volume e reconciliação dos saldos num único
ciclo, sem medir desempenho de mercado ou simular ticks inexistentes.
"""
import argparse
from collections import Counter
from decimal import Decimal
from itertools import product
import json
import math

from mt5_extracao.composition import ultra_gradients as grids
from mt5_extracao.composition.gradient_options import LABELS
from tests.test_gradient_compatibility import play
from tests.test_plus_gradient_batch import CONFIG


def cases(gradient=None):
    keys = ("entry", "profit_exit", "partial_exit_plan", "protection")
    for geometry, side, *methods in product(
            [gradient] if gradient else grids.MODES, (1, -1), *(LABELS[k] for k in keys)):
        yield dict(mode=geometry, side=side, **dict(zip(keys, methods)))


def exercise(case):
    rows = [(1000, 1040, 960, 1000), (1020, 1040, 960, 1010),
            (1010, 1040, 970, 1010), (1010, 1160, 1000, 1140),
            (1140, 1280, 1100, 1260), (1260, 1290, 980, 1010)]
    if case["side"] < 0:
        rows = [(2000-o, 2000-low, 2000-high, 2000-c) for o, high, low, c in rows]
    result = play(rows, **case)
    if len(result.trades) != 1:
        raise AssertionError(("esperado um ciclo", result.metrics["entry_vetoes"]))
    trade, = result.trades
    trajectory = result.trajectory
    stats, = trajectory["gradient_cycles"]
    records = trajectory["records"]
    if any(a["available_at"] > b["available_at"] for a, b in zip(records, records[1:])):
        raise AssertionError("o diário voltou no tempo")
    totals = Counter(r["kind"] for r in records)
    if (records[0]["kind"] != "entry" or records[-1]["kind"] != "exit" or
            totals["entry"] != 1 or totals["exit"] != 1 or totals["add"] != stats["additions"] or
            totals["partial"] != stats["partials"] or stats["peak_positions"] != totals["add"] + 1):
        raise AssertionError(("ordem ou contagem", totals, stats))
    expected = {"market_next_open": 0, "limit": -20, "stop": 20, "stop_limit": 10}[case["entry"]]
    if trade.entry_price != 1000 + case["side"] * expected:
        raise AssertionError(("preço inicial", trade.entry_price))
    if records[0]["bar_index"] != (2 if case["entry"] == "stop_limit" else 1):
        raise AssertionError(("barra inicial", records[0]["bar_index"]))
    if not 0 < stats["reserved_loss"] <= CONFIG.initial_equity * CONFIG.risk_per_trade:
        raise AssertionError(("reserva", stats))
    size, money = Decimal(0), Decimal(0)
    retired = False
    for row in records:
        if row["kind"] == "mark":
            if (row["fill_volume"] is not None or row["fill_price"] is not None or
                    Decimal(str(row["volume_open"])) != size):
                raise AssertionError(("marcação que alterou o volume", row))
            continue
        if row["kind"] not in ("entry", "add", "partial", "exit"):
            raise AssertionError(("evento desconhecido", row))
        opening = row["kind"] in ("entry", "add")
        if opening and retired:
            raise AssertionError("adição após parcial")
        retired |= not opening
        change = Decimal(str(row["fill_volume"])) * (1 if opening else -1)
        size += change
        money -= change * Decimal(str(row["fill_price"])) * case["side"]
        if size != Decimal(str(row["volume_open"])):
            raise AssertionError(("volume divergente por evento", row, size))
        if size < 0:
            raise AssertionError(("volume negativo", size))
    # Aqui o tick vale uma unidade monetária, sem comissão, spread ou derrapagem.
    if size or not math.isclose(float(money), trade.pnl, abs_tol=1.e-8):
        raise AssertionError(("conciliação por preenchimento", size, money, trade.pnl))
    if not all(math.isclose(series.iloc[-1], CONFIG.initial_equity + trade.pnl, abs_tol=1.e-8)
               for series in (result.account_balance, result.floating_equity)):
        raise AssertionError("saldo final diferente da liquidação")
    return totals


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gradient", choices=grids.MODES)
    args = parser.parse_args()
    totals = Counter()
    previous = None
    for case in cases(args.gradient):
        if previous != case["mode"]:
            previous = case["mode"]
            print(previous, flush=True)
        try:
            counts = exercise(case)
        except Exception as exc:
            raise AssertionError(case) from exc
        totals.update(counts)
        totals["cases"] += 1
        totals["buy" if case["side"] > 0 else "sell"] += 1
    print(json.dumps(totals, sort_keys=True))


if __name__ == "__main__":
    main()
