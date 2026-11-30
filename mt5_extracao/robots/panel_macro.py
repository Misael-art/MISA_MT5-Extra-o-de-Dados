"""Projeções de alocação e calendário do painel de resultados."""
from collections import defaultdict
from math import fsum, isfinite

from mt5_extracao.trade_analytics import ledger


def group_by_timeframe(cells):
    groups = {}
    for cell in cells:
        groups.setdefault(cell["timeframe"], []).append(cell)
    count = len(cells)
    rows = []
    for timeframe, group in groups.items():
        total = fsum(cell["return_pct"] for cell in group)
        rows.append(dict(timeframe=timeframe, triggers=len(group), trades=sum(c["trades"] for c in group),
                         sum_return=total, equal_within_timeframe=total / len(group),
                         equal_timeframe_contribution=total / len(group) / len(groups),
                         equal_trigger_contribution=total / count, cells=group))
    return rows


def observed_overlap(intervals):
    """Sobreposição temporal de operações individuais, com intervalos [abertura, saída)."""
    events = defaultdict(lambda: [0, 0])
    for start, end in intervals:
        events[start][1] += 1
        events[end][0] += 1
    opened = peak = overlapping = 0
    for _, (closing, entering) in sorted(events.items()):
        opened -= closing
        if opened or entering > 1:
            overlapping += entering
        opened += entering
        peak = max(peak, opened)
    return dict(trades=len(intervals), peak_open=peak, entries_with_overlap=overlapping)


def attach(data, db):
    """Usa apenas as execuções positivas exibidas e operações com entrada conhecida."""
    from .matrix import APPROVED, PROMISING, FEW_TRADES

    positive = [c for c in data["cells"] if c["status"] in (PROMISING, FEW_TRADES)
                and isfinite(c["return_pct"]) and c["return_pct"] > 0]
    positives_by_symbol = defaultdict(list)
    for cell in positive:
        positives_by_symbol[cell["symbol"]].append(cell)
    identities = {cell["run_id"]: cell for cell in positive}
    buckets = defaultdict(dict)
    coverage = defaultdict(int)
    unknown = defaultdict(int)
    intervals = defaultdict(lambda: defaultdict(list))
    ids = list(identities)
    for start in range(0, len(ids), 250):
        for trade in ledger.load(db, run_ids=ids[start:start + 250]).itertuples(index=False):
            cell = identities[trade.run_id]
            entry = trade.entry_time
            if entry != entry or trade.pnl is None or not isfinite(trade.pnl):
                unknown[cell["symbol"]] += 1
                continue
            symbol = cell["symbol"]
            key = (trade.run_id, entry.date().isoformat(), entry.hour, entry.dayofweek)
            total = buckets[symbol].setdefault(key, [0, 0.])
            total[0] += 1
            total[1] += float(trade.pnl)
            coverage[symbol] += 1
            if cell["status"] == PROMISING and trade.exit_time > entry:
                intervals[symbol][cell["clock"]].append((entry, trade.exit_time))

    macro = {}
    for symbol in data["symbols"]:
        cells = [c for c in data["cells"] if c["symbol"] == symbol]
        promising = [c for c in positives_by_symbol[symbol] if c["status"] == PROMISING]
        exploratory = [c for c in positives_by_symbol[symbol] if c["status"] == FEW_TRADES]
        key = lambda cell: (-cell["return_pct"], cell["robot"], cell["timeframe"])
        promising.sort(key=key)
        exploratory.sort(key=key)
        profiles = group_by_timeframe(promising)
        clocks = dict.fromkeys(c["clock"] for c in promising + exploratory)
        portfolio = dict(
            schema="mt5x-ultra-perfil-candidato/1", symbol=symbol, name=f"Ultra Preset {len(profiles)}",
            profiles=profiles, triggers=len(promising), trades=sum(c["trades"] for c in promising),
            equal_timeframe=fsum(row["equal_timeframe_contribution"] for row in profiles),
            equal_trigger=fsum(row["equal_trigger_contribution"] for row in profiles),
            evidence_periods=sorted({c["period"] for c in promising}),
            observed_overlap=[dict(clock=clock, **observed_overlap(events))
                              for clock, events in sorted(intervals[symbol].items())],
            shared_account=dict(status="pendente", account_mode="hedge",
                                scenarios=["sem filtro horário", "com filtro horário"],
                                selection_end=max((c["data_end"] for c in promising), default=None),
                                activation_windows=None,
                                requirements=["saldo", "margem", "custos", "risco aberto", "spread", "duplicidade"]),
            example_risk_limits=dict(risk_per_entry_fraction=.002, max_open_risk_fraction=.008,
                                     require_confirmed_orders=True, values_are_example=True),
            activation_authorized=False,
        )
        macro[symbol] = dict(
            tested=len(cells), approved=sum(c["status"] == APPROVED for c in cells),
            untested=len(data["robots"]) - len({c["robot"] for c in cells}),
            promising=promising, exploratory=exploratory, ultra=portfolio,
            exploratory_profiles=group_by_timeframe(exploratory),
            calendar=[[*key, total[1], total[0]] for key, total in sorted(buckets[symbol].items())], clocks=list(clocks),
            missing_entry=max(sum(c["trades"] for c in promising + exploratory) - coverage[symbol],
                              unknown[symbol], 0),
        )
    data["macro"] = macro
    return data
