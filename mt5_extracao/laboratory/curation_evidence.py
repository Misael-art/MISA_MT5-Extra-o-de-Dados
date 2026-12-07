"""Evidência descritiva das caudas e contexto de entrada da Curadoria."""
import math
from itertools import combinations
from types import SimpleNamespace

import numpy as np
import pandas as pd

from . import campaign_comparison

STAGES = ("search", "validation")
COHORTS = ("closed", "active", "all")
COLLINEAR_LIMIT = 0.85
COLLINEAR_MIN = 20
OPERATION_METRICS = ("duration_min", "pnl", "pre_mfe", "pre_mae", "mfe_min", "mae_min", "entry_crosses")
MINUTE_NS = 60_000_000_000
# Evita destacar como confluência condições que são a mesma medida espelhada.
COMPLEMENTS = {frozenset(("body", "wick"))}


def tails(net, eligible):
    """Dez por cento dos períodos elegíveis, com sinal obrigatório e empates no limiar."""
    n = math.ceil(int(eligible.sum()) * 0.1)
    gain, loss = net[eligible & net.gt(0)].nlargest(n), net[eligible & net.lt(0)].nsmallest(n)
    return {
        "gain": eligible & net.ge(gain.min()),
        "loss": eligible & net.le(loss.max()),
    }


def _measurement(matrices, i, j):
    n, base, tail, hits = (int(matrix[i, j]) for matrix in matrices)
    return dict(n=n, tail=tail, events=base, hits=hits,
                lift=round(hits * n / (tail * base), 2) if tail and base else None)


def _pair_counts(values, phase, tails, threshold):
    valid = (values.notna().to_numpy() & phase[:, None]).astype(np.int64)
    raw = values.to_numpy()
    event = np.repeat(valid, 2, axis=1) * (
        np.stack((raw <= -threshold, raw >= threshold), axis=2).reshape(len(values), 2 * raw.shape[1]))
    valid = np.repeat(valid, 2, axis=1)
    coverage, frequency = valid.T @ valid, event.T @ event
    counts = {}
    for side, tail in tails.items():
        mask = tail.to_numpy()[:, None]
        counts[side] = (coverage, frequency, valid.T @ (valid * mask), event.T @ (event * mask))
    return counts


def evidence(table, scores, previous, stages, active, threshold, correlate):
    """Frequências condicionadas à cobertura do indicador, com seleção dos pares só na Procura."""
    cohorts = {"closed": table.closed.gt(0), "active": active,
               "all": pd.Series(True, index=table.index)}
    evidence = {}
    for name, cohort in cohorts.items():
        stage_masks = {stage: stages.eq(stage) & cohort for stage in STAGES}
        cohort_tails = {stage: tails(table.net, mask) for stage, mask in stage_masks.items()}
        rows = {key: {stage: {} for stage in STAGES} for key in scores}
        candidates = []
        for timing, values in (("before", previous), ("same", scores)):
            pairs = {}
            for stage, mask in stage_masks.items():
                pairs[stage] = _pair_counts(values, mask.to_numpy(), cohort_tails[stage], threshold)
                for i, (key, series) in enumerate(values.items()):
                    valid = mask & series.notna()
                    row = rows[key][stage]
                    row[timing] = {"corr": correlate(series[valid], table.net[valid]), "n": int(valid.sum())}
                    for j, sign in enumerate(("lower", "upper"), start=2 * i):
                        row[timing][sign] = {side: _measurement(counts, j, j)
                                             for side, counts in pairs[stage].items()}
            clauses = [(key, sign) for key in values for sign in ("lower", "upper")]
            for i, j in combinations(range(len(clauses)), 2):
                a, b = clauses[i], clauses[j]
                if a[0] == b[0] or frozenset((a[0], b[0])) in COMPLEMENTS:
                    continue
                for side, counts in pairs["search"].items():
                    n, base, ntail, hits = (int(matrix[i, j]) for matrix in counts)
                    if hits < 3 or ntail < 5 or n < 10:
                        continue
                    lift = hits * n / (base * ntail)
                    if lift <= 1:
                        continue
                    candidates.append(dict(timing=timing, side=side, clauses=[a, b],
                                           search=dict(lift=round(lift, 2), n=n, events=base, tail=ntail, hits=hits),
                                           validation=_measurement(pairs["validation"][side], i, j)))
        candidates.sort(key=lambda c: (-c["search"]["lift"], -c["search"]["hits"], -c["search"]["events"]))
        evidence[name] = dict(rows=rows, pairs=candidates[:3], stages={
            stage: dict(n=int(mask.sum()), total=int(stages.eq(stage).sum()),
                        active=int((stages.eq(stage) & active).sum()),
                        gain=int(cohort_tails[stage]["gain"].sum()), loss=int(cohort_tails[stage]["loss"].sum()))
            for stage, mask in stage_masks.items()
        })
    return evidence


def collinearity(values, stages):
    """Spearman entre indicadores alinhados, na janela P/V e em cada etapa."""
    sample = values[stages.isin(STAGES)]
    windows = {"window": sample, **{stage: values[stages.eq(stage)] for stage in STAGES}}
    summaries = {}
    for name, frame in windows.items():
        observed = frame.notna().to_numpy(dtype=np.int64)
        summaries[name] = (frame.corr(method="spearman", min_periods=COLLINEAR_MIN).to_numpy(),
                           observed.T @ observed)
    pairs = []
    for i, j in combinations(range(len(values.columns)), 2):
        strongest = max((abs(rho[i, j]) for rho, _ in summaries.values() if np.isfinite(rho[i, j])), default=0)
        if strongest <= COLLINEAR_LIMIT:
            continue
        stats = {key: dict(rho=round(float(rho[i, j]), 3) if np.isfinite(rho[i, j]) else None,
                           n=int(n[i, j])) for key, (rho, n) in summaries.items()}
        pairs.append((strongest, dict(keys=[values.columns[i], values.columns[j]], **stats)))
    pairs.sort(key=lambda item: -item[0])
    return [pair for _, pair in pairs]


def portfolio_exposure(trades, index, period, start):
    """Pico intrabar de posições conhecidas, normalizado pelo pico acumulado na janela."""
    if index.empty:
        return pd.Series(dtype=float, index=index)
    step = pd.Timedelta(period)
    known = trades[trades.entry_time.notna() & trades.exit_time.gt(trades.entry_time)
                   & trades.exit_time.gt(start) & trades.entry_time.lt(index[-1] + step)]
    changes = pd.concat([pd.Series(1, index=known.entry_time, dtype=np.int64),
                         pd.Series(-1, index=known.exit_time, dtype=np.int64)]).groupby(level=0).sum().sort_index()
    # Some aberturas e saídas do mesmo instante antes de medir posições sobrepostas.
    running = np.r_[0, changes.cumsum().to_numpy()]
    opening = changes.index.searchsorted(index, side="right")
    closing = changes.index.searchsorted(index + step, side="left")
    peaks = running[opening].copy()
    for i in np.flatnonzero(closing > opening):
        peaks[i] = max(peaks[i], running[opening[i] + 1:closing[i] + 1].max())
    peak = pd.Series(peaks, index=index).where(index >= start)
    historical = peak.cummax()
    return (100 * peak / historical.where(historical > 0)).mask(historical.eq(0), 0)


def _number(value):
    return float(value) if pd.notna(value) and math.isfinite(value) else None


def _envelope(m1, direction, point):
    price = m1[["low", "high"]].to_numpy(dtype=float)
    if direction == 1:
        return price
    if point is None or "spread" not in m1:
        return None
    spread = m1["spread"].where(m1["spread"] >= 0).to_numpy(dtype=float) * point
    return price + spread[:, None]


def _excursions(trade, prices, left, right, direction, entry, exit_):
    mae, mfe = (_number(getattr(trade, key, None)) for key in ("mae", "mfe"))
    mae = mae if mae is not None and mae >= 0 else None
    mfe = mfe if mfe is not None and mfe >= 0 else None
    if mae is not None and mfe is not None:
        return mae, mfe, "Livro"
    if entry is None or direction is None or prices is None or right <= left:
        return mae, mfe, "Livro parcial" if mae is not None or mfe is not None else None
    window = prices[left:right]
    if not np.isfinite(window).all():
        return mae, mfe, "Livro parcial" if mae is not None or mfe is not None else None
    extreme = np.array([window[:, 0].min(), window[:, 1].max(), exit_ if exit_ is not None else entry])
    moves = direction * (extreme - entry)
    basis = "M1 bid" if direction == 1 else "M1 ask estimado"
    if mae is not None or mfe is not None:
        basis = "Livro + " + basis
    return mae if mae is not None else max(0, -moves.min()), mfe if mfe is not None else max(0, moves.max()), basis


def _operation_path(trade, times, prices, closes, direction, entry, point):
    """Extremos do M1 completo e trocas de lado observadas nos fechamentos."""
    fields = dict.fromkeys(OPERATION_METRICS[2:])
    observed = dict(fields, path_bars=0, path_side=None)
    if prices is None or entry is None or trade.right <= trade.left:
        return observed
    start = trade.entry_time.value
    window = prices[trade.left:trade.right]
    t = times[trade.left:trade.right]
    valid = np.isfinite(window).all(axis=1) & (window[:, 0] <= window[:, 1])
    if not valid.any():
        return observed
    observed.update(path_bars=int(valid.sum()), path_side="bid" if direction == 1 else "ask_estimado")
    favorable, adverse = (1, 0) if direction == 1 else (0, 1)
    for i, key, time_key, sign in ((favorable, "pre_mfe", "mfe_min", 1), (adverse, "pre_mae", "mae_min", -1)):
        movement = direction * (window[:, i] - entry)
        j = int(np.argmax(np.where(valid, movement * sign, -np.inf)))
        observed[key] = float(sign * max(0, movement[j] * sign))
        if observed[key] != 0:
            # O ponto central é usado no gráfico de médias. A faixa original é de um minuto.
            observed[time_key] = float((t[j] - start) / MINUTE_NS + .5)
    close = closes[trade.left:trade.right]
    valid_close = valid & np.isfinite(close) & (t + MINUTE_NS < trade.exit_time.value)
    if not valid_close.any():
        return observed
    tolerance = point * .01 if point else 8 * np.finfo(float).eps * abs(entry)
    signed = np.sign(close - entry)
    non_touch = np.flatnonzero(valid_close & (np.abs(close - entry) > tolerance))
    # Um toque mantém o último lado. Lacunas ou valores inválidos interrompem a sequência.
    segments = np.r_[0, np.cumsum((np.diff(t) != MINUTE_NS) | ~valid_close[:-1] | ~valid_close[1:])]
    observed["entry_crosses"] = int(np.count_nonzero(
        (np.diff(signed[non_touch]) != 0) & (np.diff(segments[non_touch]) == 0)))
    return observed


def operation_references(operations):
    """Referência fixa por operação comparável. Reserva sempre fora das médias."""
    sample = [op for op in operations if op["entry_sample"]]
    stats = {}
    for key in OPERATION_METRICS:
        values = [op[key] for op in sample if op.get(key) is not None]
        stats[key] = dict(mean=math.fsum(values) / len(values) if values else None, n=len(values))
    pnl = [op["pnl"] for op in sample]
    stats["pnl"].update(gains=sum(v > 0 for v in pnl), losses=sum(v < 0 for v in pnl))
    return stats


def _recorded_entries(comparison, run_ids):
    """Tipos de ordem do comparativo já conciliado, identificados pela operação."""
    columns = comparison.get("columns", ())
    keys = ("seq", "exit_time", "pnl", "entry", "order", "gradient")
    if not all(key in columns for key in keys):
        return {}
    seq, exit_time, pnl, label, order, gradient = (columns.index(key) for key in keys)
    required = max(seq, exit_time, pnl, label, order, gradient) + 1
    entries = {}
    books = comparison.get("books", {})
    for run in run_ids:
        for row in books.get(run, ()):
            if len(row) >= required and (
                row[order] in {"A mercado", "Pendente"} or row[gradient] == campaign_comparison.APPLIED
            ):
                entries[run, row[seq], row[exit_time], row[pnl]] = row[label]
    return entries


def _operation_types(trade, direction, entry_type=None):
    side = {1: "Compra", -1: "Venda"}.get(direction)
    pattern = getattr(trade, "entry_pattern", None)
    gradient = getattr(trade, "linear_gradient_applied", None)
    flags = [entry_type or side or "Direção não registrada"]
    if isinstance(pattern, str) and pattern.strip():
        flags.append(pattern.strip())
    gradient_label = campaign_comparison.methods.LABELS["linear_gradient"]
    if pd.notna(gradient) and gradient == 1 and gradient_label not in flags[0]:
        flags.append(gradient_label)
    reason = getattr(trade, "exit_reason", None)
    trailing = getattr(trade, "trailing_stop_applied", None)
    exit_ = campaign_comparison.exit_kind(SimpleNamespace(
        exit=reason if isinstance(reason, str) else None,
        trailing=campaign_comparison.APPLIED if pd.notna(trailing) and trailing == 1 else None))
    return " · ".join(flags), exit_


def operations(trades, index, entry_atr, prior_time, stages, period, visible_end, m1, point, *, trade_metrics=False,
               comparison=None):
    """Operações fechadas e marcadores; anteriores à entrada usam somente o último candle completo."""
    if not len(index):
        return []
    step = pd.Timedelta(period)
    closed = trades[(trades.exit_time < visible_end) & trades.exit_time.ge(index[0])]
    quantized = closed.assign(entry_bar=index.get_indexer(closed.entry_time.dt.floor(period)),
                              exit_bar=index.get_indexer(closed.exit_time.dt.floor(period)),
                              left=m1.index.searchsorted(closed.entry_time.dt.ceil("min")),
                              right=m1.index.searchsorted(closed.exit_time.dt.floor("min"))).sort_values("exit_time")
    envelopes = {side: _envelope(m1, side, point) for side in (1, -1)}
    entry_types = _recorded_entries(comparison, closed.run_id.unique()) if comparison else {}
    if trade_metrics:
        times = m1.index.as_unit("ns").asi8
        close = m1["close"].to_numpy(dtype=float)
        ask = (close + m1["spread"].where(m1["spread"] >= 0).to_numpy(dtype=float) * point
               if envelopes[-1] is not None else None)
        closes = {1: close, -1: ask}
    pre_index = index.get_indexer(prior_time)
    result = []
    for trade in quantized.itertuples():
        i, j = int(trade.entry_bar), int(trade.exit_bar)
        pnl = _number(trade.pnl)
        if j < 0 or pnl is None:
            continue
        prior = prior_time.iloc[i] if i >= 0 else pd.NaT
        panel_ready = pd.notna(prior) and prior + step <= trade.entry_time <= trade.exit_time
        prev = int(pre_index[i]) if panel_ready and pre_index[i] >= 0 else None
        atr = _number(entry_atr.iloc[i]) if panel_ready else None
        same_stage = i >= 0 and trade.entry_time <= trade.exit_time and stages.iloc[i] == stages.iloc[j]
        entry_sample = same_stage and stages.iloc[i] in STAGES
        entry_price, exit_price = (_number(getattr(trade, key, None)) for key in ("entry_price", "exit_price"))
        direction = getattr(trade, "direction", None)
        direction = int(direction) if pd.notna(direction) and direction in (1, -1) else None
        mae, mfe, basis = _excursions(trade, envelopes.get(direction), trade.left, trade.right,
                                     direction, entry_price, exit_price)
        exit_time = trade.exit_time.isoformat()
        kind = entry_types.get((trade.run_id, getattr(trade, "seq", None), exit_time, round(float(trade.pnl), 2)))
        entry_kind, exit_kind = _operation_types(trade, direction, kind)
        operation = dict(run_id=trade.run_id, entry_time=trade.entry_time.isoformat() if i >= 0 else None,
                           exit_time=exit_time, entry=i if i >= 0 else None, exit=j,
                           entry_kind=entry_kind, exit_kind=exit_kind,
                           previous=prev, panel_ready=bool(panel_ready), entry_same_stage=bool(same_stage),
                           entry_sample=bool(entry_sample), eligible=bool(entry_sample and panel_ready),
                           pnl=pnl, direction=direction, excursion_basis=basis,
                           entry_price=entry_price, exit_price=exit_price,
                           mae=mae, mfe=mfe,
                           mae_atr=mae / atr if atr and mae is not None else None,
                           mfe_atr=mfe / atr if atr and mfe is not None else None)
        if trade_metrics:
            operation.update(
                seq=int(trade.seq),
                lots=_number(getattr(trade, "volume", None)),
                duration_min=(trade.exit_time - trade.entry_time).total_seconds() / 60
                if pd.notna(trade.entry_time) and trade.entry_time <= trade.exit_time else None)
            operation.update(_operation_path(trade, times, envelopes.get(direction), closes.get(direction),
                                             direction, entry_price, point))
        result.append(operation)
    return result
