"""Evidências descritivas da campanha comparável, anteriores à reserva."""
from collections import defaultdict
import math

import numpy as np
import pandas as pd

from .. import combo_book, instrument_dossier
from ..robots import operational_methods
from ..strategies import indicators
from ..timeframes import parse_local
from . import campaign_comparison, campaign_presets, champion_portfolio, species_curation

STAGES = campaign_presets.PERIODS[:2]
PATTERNS = ("expansão após compressão", "retorno ao canal", "reteste com continuação")


def family_for(robot):
    strategy = champion_portfolio._strategy(robot) if robot.startswith("mql5:") else robot.removeprefix("python:")
    return next((name for name, keys in combo_book.FAMILIES.items() if strategy in keys), None)


def _distribution(values):
    values = pd.to_numeric(values, errors="coerce").replace([np.inf, -np.inf], np.nan).dropna()
    if values.empty:
        return dict(n=0, median=None, p90=None)
    return dict(n=int(len(values)), median=float(values.quantile(.5)), p90=float(values.quantile(.9)))


def _regimes(frame, period):
    close = frame.close
    bb = indicators.bollinger(close, 20, 2)
    kc = indicators.keltner(frame, 20, 1.5)
    ratio = (bb.upper - bb.lower) / (kc.upper - kc.lower).replace(0, np.nan)
    efficiency = indicators.efficiency_ratio(close, 10)
    valid = ratio.notna() & efficiency.notna()
    tight = ratio.lt(1) & valid
    trend = efficiency.ge(combo_book.DECLARED_REGIME["trend_min"])
    regime = pd.Series(np.select([tight, valid & trend, valid], ["compressão", "tendência", "lateral"],
                                 default="Sem contexto"), index=frame.index)
    channel = indicators.donchian(frame, 20).shift(1)
    above, below = close.gt(channel.upper), close.lt(channel.lower)
    inside = close.le(channel.upper) & close.ge(channel.lower)
    top, bottom = channel.upper.shift(1), channel.lower.shift(1)
    # A referência do reteste é o nível que a última barra de rompimento conhecia.
    retest = ((above.shift(fill_value=False) & frame.low.le(top) & close.gt(top)) |
              (below.shift(fill_value=False) & frame.high.ge(bottom) & close.lt(bottom)))
    consecutive = frame.index.to_series().diff().eq(pd.Timedelta(period))
    return pd.DataFrame({"regime": regime, "pattern_covered": consecutive & channel.upper.notna(),
                         PATTERNS[0]: consecutive & valid & tight.shift(fill_value=False) & ~tight,
                         PATTERNS[1]: consecutive & inside & (above | below).shift(fill_value=False),
                         PATTERNS[2]: consecutive & retest}, index=frame.index)


def _at_entry(frame, entries, period):
    entries = pd.DatetimeIndex(entries)
    anchors = entries.floor(period) - pd.Timedelta(period)
    # Vizinhança exata. Uma lacuna fica ausente, em vez de carregar a última sessão.
    return frame.reindex(anchors).set_axis(range(len(entries)))


def _qualified_bars(m1, period):
    bar_count = m1.close.resample(period).count()
    complete = bar_count[bar_count.eq(int(pd.Timedelta(period) / pd.Timedelta(minutes=1)))].index
    return species_curation._resample_m1(m1, period).loc[lambda bars: bars.index.isin(complete)]


def _contexts(m1, trades, members, point):
    trades = trades.assign(regime="Sem contexto")
    if m1.empty or not {"open", "high", "low", "close"} <= set(m1):
        return trades
    if "spread" in m1:
        spread = m1.spread.where(m1.spread >= 0)
        trades["spread_points"] = _at_entry(spread, trades.entry_time, "1min").to_numpy()
        if point is not None:
            atr = indicators.rma(indicators.true_range(m1), 14)
            stop = (trades.entry_price - trades.stop_price) * trades.direction
            distance = trades.spread_points * point
            trades["spread_stop"] = distance / stop.where(stop.gt(0))
            prior_atr = _at_entry(atr, trades.entry_time, "1min").to_numpy()
            trades["spread_atr"] = distance / np.where(prior_atr > 0, prior_atr, np.nan)
    if not {"tick_volume", "real_volume"}.intersection(m1):
        return trades
    trades["pattern_covered"] = False
    for key in PATTERNS:
        trades[key] = False
    by_run = {member["run_id"]: member["timeframe"] for member in members}
    for timeframe, rows in trades.groupby(trades.run_id.map(by_run), sort=True):
        tf = parse_local(timeframe)
        if tf is None or tf.minutes > 1440:
            continue
        period = f"{tf.minutes}min"
        bars = _qualified_bars(m1, period)
        if bars.empty:
            continue
        facts = _regimes(bars, period)
        values = _at_entry(facts, rows.entry_time, period)
        trades.loc[rows.index, "regime"] = values.regime.fillna("Sem contexto").to_numpy()
        for key in ("pattern_covered", *PATTERNS):
            trades.loc[rows.index, key] = values[key].eq(True).to_numpy()
    return trades


def _groups(rows, key):
    groups = rows.groupby(key, sort=True)
    return [{"label": label, "n": int(len(part)), "net": round(float(part.pnl.sum()), 2)}
            for label, part in groups]


def _same_family(rows):
    groups = defaultdict(list)
    same = 0
    for row in rows.sort_values(["entry_time", "run_id", "seq"], kind="stable").itertuples():
        if row.family is None or row.direction not in (1, -1):
            continue
        candidates = groups[row.family, row.direction]
        candidates[:] = [(end, run) for end, run in candidates if end > row.entry_time]
        same += any(run != row.run_id for _, run in candidates)
        candidates.append((row.exit_time, row.run_id))
    daily = rows.groupby(rows.exit_time.dt.normalize()).pnl.sum()
    tail = daily[daily.lt(0)].nsmallest(math.ceil(len(daily) * .1))
    losses = rows[rows.pnl.lt(0) & rows.exit_time.dt.normalize().isin(tail.index) & rows.family.notna()]
    concentration = losses.groupby([losses.exit_time.dt.normalize(), "family", "direction"]).run_id.nunique()
    return dict(overlapping_entries=int(same), sessions=int(len(daily)), tail_sessions=int(len(tail)),
                tail_sessions_with_redundancy=len({date for date, _, _ in concentration[concentration.gt(1)].index}))


def _methods(group, expert, profile_of):
    leader = group["by_robot"].get(expert, {}).get("leader")
    candidate = next((row for row in group["candidates"] if row["run_id"] == leader), None)
    profile = profile_of(expert) if expert else None
    if candidate is None or profile is None:
        return []
    statuses = campaign_comparison.setup(profile, candidate["parameters"])
    series = campaign_comparison.series_rows(group["comparison"], expert, str)["optimized"]
    output = []
    for item in (*profile.methods, *profile.research):
        field = campaign_comparison.EVIDENCE.get(item.key)
        recorded = sum(row[field] not in (None, campaign_comparison.UNKNOWN) for row in series) if field else 0
        status, on = statuses.get(item.key, (operational_methods.RESEARCH, None))
        output.append(dict(label=item.label, status=status, enabled=on,
                           parameters=[dict(name=p.input, value=candidate["parameters"].get(p.input))
                                       for p in item.params], recorded=recorded, n=len(series),
                           evidence_field=field, reason=item.reason))
    return list({row["label"]: row for row in reversed(output)}.values())[::-1]


def build(db, entry, expert, profile_of):
    group, report = entry["group"], entry["report"]
    symbol = entry["symbol"]
    members, books, capital = campaign_presets.ruler_books(db, group)
    result = dict(symbol=symbol, state="pronto", currency=group["currency"], phase={},
                  study_sha256=report["sha256"], source=entry["source"],
                  methods=_methods(group, expert, profile_of), activation_authorized=False,
                  limitations=["Livros conciliados, com custos registrados e patrimônio fechado.",
                               "Regime e custo usam barras anteriores da base atual. São aproximações de pesquisa.",
                               "As diferenças de patrimônio em aberto e de margem exigem passe nativo."])
    if not books:
        return result
    reserve = pd.Timestamp(group["cut_points"][1])
    trades = pd.concat(books, ignore_index=True).loc[lambda frame: frame.segment.isin(STAGES)].copy()
    families = {item["run_id"]: family_for(item["robot"]) for item in members}
    trades["family"] = trades.run_id.map(families)
    start = pd.Timestamp(group["start"]) - pd.Timedelta(days=30)
    try:
        _, m1 = species_curation.bars(db, symbol, start, reserve, "1h", with_m1=True)
    except ValueError:
        m1 = pd.DataFrame()
    contract = species_curation._chart_contract(db, symbol)
    trades = _contexts(m1, trades, members, contract.get("point"))
    result["volume_source"] = ("tick_volume" if "tick_volume" in m1 else
                               "real_volume" if "real_volume" in m1 else None)
    result["clock"] = getattr(db, "time_basis", None)
    session = instrument_dossier._row(db, symbol) or {}
    if session.get("session_start") and session.get("session_end"):
        result["session"] = [session["session_start"], session["session_end"]]
    if "session" in result:
        begin, end = result["session"]
        time = trades.entry_time.dt.strftime("%H:%M")
        active = (time.ge(begin) & time.lt(end)) if begin <= end else (time.ge(begin) | time.lt(end))
        trades["cost_bucket"] = np.where(active, "Sessão declarada", "Fora da sessão")
    else:
        trades["cost_bucket"] = trades.entry_time.dt.strftime("%H:00")
    for name in STAGES:
        rows = trades[trades.segment.eq(name)]
        result["phase"][name] = dict(n=int(len(rows)), exposure=_same_family(rows), regimes=_groups(rows, "regime"),
            patterns=[dict(label=key, n=int(rows[key].eq(True).sum()), coverage=int(rows.pattern_covered.sum()),
                           net=round(float(rows.loc[rows[key].eq(True), "pnl"].sum()), 2))
                      for key in PATTERNS if key in rows],
            costs={key: _distribution(rows[key]) for key in ("spread_points", "spread_stop", "spread_atr")
                   if key in rows},
            by_session=[dict(label=label, spread=_distribution(part.spread_points))
                        for label, part in rows.groupby("cost_bucket")] if "spread_points" in rows else [],
            excursions=dict(mae=_distribution(rows.mae), mfe=_distribution(rows.mfe)))
    result["marginal"] = campaign_presets._experimental_marginal(group["experimental"], members, books, capital, reserve)
    return result
