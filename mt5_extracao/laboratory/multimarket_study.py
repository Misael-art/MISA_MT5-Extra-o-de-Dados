"""Evidências descritivas da campanha comparável, anteriores à reserva."""
from collections import defaultdict
import math

import numpy as np
import pandas as pd

from .. import combo_book, instrument_dossier
from ..experiments.schema import digest
from ..robots import operational_methods
from ..strategies import indicators
from ..timeframes import parse_local
from . import campaign_comparison, campaign_presets, champion_portfolio, species_curation

STAGES = campaign_presets.PERIODS[:2]
PATTERNS = ("expansão após compressão", "retorno ao canal", "reteste com continuação")
PATTERN_COVERAGE = {name: "coverage_" + str(i) for i, name in enumerate(PATTERNS)}
VOLUME_FIELDS = ("tick_volume", "real_volume")
PRICE_FIELDS = ("open", "high", "low", "close")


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
    top, bottom = channel.upper.shift(1), channel.lower.shift(1)
    previous_up = above.shift(fill_value=False)
    previous_down = below.shift(fill_value=False)
    # Retorno e reteste usam os níveis disponíveis antes do rompimento.
    inside = close.between(bottom, top)
    retest = (previous_up & frame.low.le(top) & close.gt(top)) | (previous_down & frame.high.ge(bottom) & close.lt(bottom))
    consecutive = frame.index.to_series().diff().eq(pd.Timedelta(period))
    expansion_covered = consecutive & valid & valid.shift(fill_value=False)
    channel_covered = consecutive & top.notna() & bottom.notna()
    facts = pd.DataFrame({
        "regime": regime, "available_at": frame.index + pd.Timedelta(period),
        PATTERN_COVERAGE[PATTERNS[0]]: expansion_covered,
        PATTERN_COVERAGE[PATTERNS[1]]: channel_covered,
        PATTERN_COVERAGE[PATTERNS[2]]: channel_covered,
        PATTERNS[0]: expansion_covered & tight.shift(fill_value=False) & ~tight,
        PATTERNS[1]: channel_covered & inside & (previous_up | previous_down),
        PATTERNS[2]: channel_covered & retest,
    }, index=frame.index)
    for field in VOLUME_FIELDS:
        if field in frame:
            typical = species_curation.seasonal(frame[field].where(frame[field].gt(0)))
            facts[field] = (frame[field] / typical.where(typical.gt(0))).replace([np.inf, -np.inf], np.nan)
    return facts


def _at_entry(frame, entries, period):
    entries = pd.DatetimeIndex(entries)
    anchors = entries.floor(period) - pd.Timedelta(period)
    # Vizinhança exata. Uma lacuna fica ausente, em vez de carregar a última sessão.
    return frame.reindex(anchors).set_axis(range(len(entries)))


def _qualified_m1(m1):
    aligned = m1.index == m1.index.floor("min")
    unique = ~m1.index.duplicated(keep=False)
    finite = np.isfinite(m1[list(PRICE_FIELDS)]).all(axis=1)
    return m1.loc[aligned & unique & finite].sort_index()


def _qualified_bars(m1, period):
    expected = int(pd.Timedelta(period) / pd.Timedelta(minutes=1))
    groups = m1.resample(period)
    bars = groups.agg({"open": "first", "high": "max", "low": "min", "close": "last"})
    qualified = bars.loc[groups.size().eq(expected)].copy()
    for field in VOLUME_FIELDS:
        if field in m1:
            volume = m1[field].where(np.isfinite(m1[field]) & m1[field].ge(0))
            qualified[field] = volume.resample(period).sum(min_count=expected).reindex(qualified.index)
    return qualified


def _contexts(m1, trades, members, point):
    by_run = {member["run_id"]: member["timeframe"] for member in members}
    trades = trades.assign(regime="Sem contexto", available_at=pd.NaT, context_timeframe=trades.run_id.map(by_run))
    for name in (*PATTERNS, *PATTERN_COVERAGE.values()):
        trades[name] = False
    if m1.empty or not set(PRICE_FIELDS) <= set(m1):
        return trades
    m1 = _qualified_m1(m1)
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
    for field in VOLUME_FIELDS:
        if field in m1:
            trades[field] = np.nan
    for timeframe, rows in trades.groupby("context_timeframe", sort=True):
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
        trades.loc[rows.index, "available_at"] = values.available_at.to_numpy()
        for key in (*PATTERNS, *PATTERN_COVERAGE.values()):
            trades.loc[rows.index, key] = values[key].eq(True).to_numpy()
        for key in VOLUME_FIELDS:
            if key in values:
                trades.loc[rows.index, key] = values[key].to_numpy()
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


def _observation_records(trades):
    fields = ["run_id", "seq", "segment", "entry_time", "context_timeframe", "available_at", "regime",
              *PATTERNS, *PATTERN_COVERAGE.values(), *(field for field in VOLUME_FIELDS if field in trades)]
    return [
        dict(run_id=row["run_id"], seq=int(row["seq"]), stage=row["segment"],
             entry_at=row["entry_time"].isoformat(),
             timeframe=row["context_timeframe"] if pd.notna(row["context_timeframe"]) else None,
             available_at=row["available_at"].isoformat() if pd.notna(row["available_at"]) else None,
             regime=row["regime"], patterns=[key for key in PATTERNS if row[key]],
             covered=[key for key, field in PATTERN_COVERAGE.items() if row[field]],
             relative_activity={field: float(row[field]) for field in VOLUME_FIELDS
                                if field in row and pd.notna(row[field])})
        for row in trades[fields].to_dict("records")
    ]


def build(db, entry, expert, profile_of, *, include_observations=False):
    group, report = entry["group"], entry["report"]
    symbol = entry["symbol"]
    members, books, capital = campaign_presets.ruler_books(db, group)
    result = dict(schema="mt5x-multimarket-study/1", symbol=symbol, state="pronto", currency=group["currency"], phase={},
                  study_sha256=report["sha256"], source=entry["source"],
                  methods=_methods(group, expert, profile_of), activation_authorized=False,
                  limitations=["Livros conciliados, com custos registrados e patrimônio fechado.",
                               "Regime e custo usam barras anteriores da base atual. São aproximações de pesquisa.",
                               "As diferenças de patrimônio em aberto e de margem exigem passe nativo."])
    if not books:
        if include_observations:
            result["observations"] = []
            result["sha256"] = digest(result)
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
    result["volume_sources"] = [key for key in VOLUME_FIELDS if key in trades and trades[key].notna().any()]
    result["volume_source"] = next(iter(result["volume_sources"]), None)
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
            patterns=[dict(label=key, n=int(rows[key].sum()), coverage=int(rows[coverage].sum()),
                           net=round(float(rows.loc[rows[key], "pnl"].sum()), 2))
                      for key, coverage in PATTERN_COVERAGE.items()],
            costs={key: _distribution(rows[key]) for key in ("spread_points", "spread_stop", "spread_atr")
                   if key in rows},
            activity={key: _distribution(rows[key]) for key in VOLUME_FIELDS if key in rows},
            by_session=[dict(label=label, spread=_distribution(part.spread_points))
                        for label, part in rows.groupby("cost_bucket")] if "spread_points" in rows else [],
            excursions=dict(mae=_distribution(rows.mae), mfe=_distribution(rows.mfe)))
    result["marginal"] = campaign_presets._experimental_marginal(group["experimental"], members, books, capital, reserve)
    if include_observations:
        result["observations"] = _observation_records(trades)
        result["sha256"] = digest(result)
    return result
