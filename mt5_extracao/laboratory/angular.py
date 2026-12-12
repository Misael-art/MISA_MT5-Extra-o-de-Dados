"""Piloto exploratório de EURUSD M15 com fórmulas do registro nativo como insumo."""
from collections import Counter
import hashlib
from pathlib import Path

import numpy as np
import pandas as pd
from sqlalchemy import inspect

from mt5_extracao import timeframes
from mt5_extracao.analytics import datasets, indicator_registry
from mt5_extracao.analytics.indicator_materializer import Cancelled

from . import service

SYMBOL, TF = "EURUSD", "M15"
STEP = pd.Timedelta(minutes=15)
SLOPE_BARS, WINDOW = 3, 100
LOW_QUANTILE, HIGH_QUANTILE = .05, .95
VERSION = "1.0"
SOURCES = {
    "rsi_14": "momentum.rsi_14",
    "macd_histogram": "momentum.macd_histogram_12_26_9",
    "atr_close": "volatility.atr_pct_14",
}
FEATURES = {
    f"angular.{key}.{output}": (source, output)
    for key, source in SOURCES.items()
    for output in ("angle", "deviation")
}
PARAMETERS = dict(slope_bars=SLOPE_BARS, scale_window=WINDOW, reference_window=WINDOW,
                  lower_quantile=LOW_QUANTILE, upper_quantile=HIGH_QUANTILE,
                  quantile_interpolation="linear", scale="median_absolute_prior_slopes",
                  angle_reference="mean_of_prior_angles", gap_policy="require_consecutive_nominal_bars",
                  event_rule="first_entry_from_a_known_different_band")
SYMBOL_TF = {"symbol": SYMBOL, "timeframe": TF}


def definition(feature_id):
    source, output = FEATURES[feature_id]
    parent = indicator_registry.get_definition(source)
    angle = output == "angle"
    return dict(feature_id=feature_id, name=f"{'Ângulo' if angle else 'Desvio angular'} · {parent['name']}",
                family="angular", unit="degrees", algorithm_version=VERSION, source_id=source,
                formula=("degrees(arctan(slope / median(abs(prior slopes))))" if angle else
                         "angle - mean(prior angles)"),
                parameters={**PARAMETERS, "source_indicator": source, "source_version": parent["algorithm_version"]},
                warmup_count=parent["warmup_count"] + SLOPE_BARS + WINDOW * (1 if angle else 2),
                warmup_unit="bars", availability_rule="nominal_close; historical_receipt_unproven",
                value_type="NUMBER")


def definitions():
    return [definition(ident) for ident in FEATURES]


def chart_definitions():
    return [dict(id=item["feature_id"], label=item["name"], unit=item["unit"], group="angular",
                 pilot=SYMBOL_TF, plot="pane", reason="", stage="Pesquisa", blocked=False,
                 angular_output=FEATURES[item["feature_id"]][1], angular_source=item["source_id"])
            for item in definitions()]


def measure(values, closes):
    """As janelas terminam em t-1 e reiniciam em lacunas da grade nominal."""
    source = pd.Series(values, dtype=float).reset_index(drop=True)
    source = source.where(np.isfinite(source))
    times = pd.Series(pd.to_datetime(closes, utc=True)).reset_index(drop=True)
    if len(source) != len(times) or times.isna().any() or not times.is_monotonic_increasing or times.duplicated().any():
        raise ValueError("Angulação exige uma série na grade cronológica M15 sem duplicações.")
    block = times.diff().ne(STEP).cumsum()
    outputs = []
    for _, current in source.groupby(block, sort=False):
        enough_source = current.rolling(SLOPE_BARS + 1).count().eq(SLOPE_BARS + 1)
        slope = current.diff(SLOPE_BARS).div(SLOPE_BARS).where(enough_source)
        scale = slope.abs().shift(1).rolling(WINDOW).median()
        with np.errstate(over="ignore", divide="ignore", invalid="ignore"):
            normalized = slope / scale.where(scale.gt(0))
            angle = np.rad2deg(np.arctan(normalized.where(np.isfinite(normalized))))
        reference = angle.shift(1).rolling(WINDOW)
        mean = reference.mean()
        lower = reference.quantile(LOW_QUANTILE, interpolation="linear")
        upper = reference.quantile(HIGH_QUANTILE, interpolation="linear")
        band = pd.Series(np.select([angle.lt(lower), angle.gt(upper)], [-1, 1], default=0),
                         index=current.index).where(angle.notna() & lower.notna() & upper.notna())
        previous = band.shift(1)
        # Sem banda anterior válida, não se pode afirmar que houve uma entrada no extremo.
        event = band.where(previous.notna() & band.ne(previous), 0).where(band.notna() & previous.notna())
        outputs.append(pd.DataFrame(dict(angle=angle, deviation=angle - mean, source_value=current, slope=slope, scale=scale,
                                          mean=mean, lower=lower, upper=upper, band=band, event=event), index=current.index))
    columns = ["angle", "deviation", "source_value", "slope", "scale", "mean", "lower", "upper", "band", "event"]
    return pd.concat(outputs) if outputs else pd.DataFrame(columns=columns, dtype=float)


def _number(value):
    return float(value) if pd.notna(value) and np.isfinite(value) else None


def records(frame, closes, ident):
    """Valores tipados para a API, relatório e desenho, com a mesma transformação."""
    output = FEATURES[ident][1]
    for point, close in zip(frame.itertuples(index=False), closes):
        value = _number(getattr(point, output))
        if value is None:
            if point.scale == 0:
                state, reason = "INVALID_DENOMINATOR", "ANGULAR_SCALE_ZERO"
            elif pd.isna(point.slope):
                state, reason = "DEPENDENCY_UNAVAILABLE", "ANGULAR_SOURCE_WINDOW_INCOMPLETE"
            else:
                state, reason = "WARMUP", "ANGULAR_REFERENCE_WINDOW_INCOMPLETE"
            yield {"value": None, "state": state, "reason": reason, "angular": None}
            continue
        metadata = dict(source_value=_number(point.source_value), slope=_number(point.slope), scale=_number(point.scale), mean=_number(point.mean),
                        lower=_number(point.lower), upper=_number(point.upper),
                        angle=_number(point.angle), deviation=_number(point.deviation),
                        event=int(point.event) if pd.notna(point.event) else None,
                        closed_at_utc=pd.Timestamp(close).isoformat())
        yield {"value": value, "state": "AVAILABLE", "reason": None, "angular": metadata}


def _nominal_base_closes(db, bars):
    clock = db.time_context()
    if clock["offset_state"] == "declared":
        _, closes = service._bounds(bars, timeframes.Timeframe.M15, clock["broker_utc_offset"])
        return closes
    # Reusa o perfil de relógio do Laboratório sem a inicialização de schema do caminho de captura.
    with db.engine.connect() as conn:
        origin = datasets.identity(db, connection=conn) if inspect(conn).has_table("_dataset_origin") else {}
    if (db.time_basis == "broker" and db.get_metadata("time_basis") == "broker"
            and datasets._metaquotes_server(origin)):
        return pd.DatetimeIndex(datasets._freeze_legacy_clock(bars).time_utc) + STEP
    raise ValueError(service.CLOCK_UNKNOWN)


def chart_series(db, bars, times, wanted, *, symbol, timeframe, source, as_of):
    """Projeção somente de leitura da base; o timestamp de plotagem conserva o eixo existente."""
    output = {item["id"]: {**item, "algorithm_version": VERSION, "points": [], "states": {}} for item in wanted}
    if not output:
        return output

    if (symbol, timeframe) != (SYMBOL, TF) or source != "base":
        reason = "Piloto disponível em EURUSD M15 com origem Base."
    else:
        try:
            closes = _nominal_base_closes(db, bars)
        except ValueError as error:
            reason = str(error)
        else:
            reason = None
    if reason:
        for item in output.values():
            item.update(reason=reason, states={"SOURCE_UNAVAILABLE": len(times)})
        return output

    keep = np.flatnonzero(closes <= service._utc(as_of))
    closed = bars.iloc[keep]
    ends = closes[keep]
    source_ids = list(dict.fromkeys(FEATURES[ident][0] for ident in output))
    all_rows = pd.DataFrame(indicator_registry.iter_core(closed, feature_ids=source_ids))
    available = {} if all_rows.empty else {
        ident: measure(rows.value.where(rows.state.eq("AVAILABLE")), ends)
        for ident, rows in all_rows.groupby("feature_id", sort=False)}
    for ident, item in output.items():
        calculation = available.get(FEATURES[ident][0])
        states = {"FORMING": len(bars) - len(keep)} if len(bars) != len(keep) else {}
        if calculation is not None:
            for index, row in zip(keep, records(calculation, ends, ident)):
                state = row["state"]
                states[state] = states.get(state, 0) + 1
                if state == "AVAILABLE":
                    item["points"].append(dict(time=times[index], value=row["value"], angular=row["angular"]))
        item["states"] = states
    return output


def get_definition(feature_id):
    return definition(feature_id) if feature_id in FEATURES else indicator_registry.get_definition(feature_id)


def formula_source_hash(feature_ids):
    baseline = service.formula_source_hash()
    if not any(ident in FEATURES for ident in feature_ids):
        return baseline
    return service._hash({"laboratory": baseline, "angular": hashlib.sha256(Path(__file__).read_bytes()).hexdigest()})


def _strip_integrity(report):
    return {key: value for key, value in report.items() if key != "angular_integrity_sha256"}


def load_report(text):
    report = service.load_report(text)
    if any(ident in FEATURES for ident in report["selection"].get("feature_ids", ())):
        if report.get("angular_integrity_sha256") != service._hash(_strip_integrity(report)):
            raise ValueError("Valores ou eventos de angulação do relatório foram alterados.")
    return report


def _channel(parent, ident, measurement, closes):
    spec = definition(ident)
    computed = list(records(measurement, closes, ident))
    values = [row["value"] for row in computed]
    evidence = [row["angular"] for row in computed]
    positions = [i for i, point in enumerate(evidence) if point and point["event"] in (-1, 1)]
    availability = [point["closed_at_utc"] if point and point["event"] in (-1, 1) else None for point in evidence]
    return dict(id=f"{TF}:{ident}", feature=ident, name=spec["name"], timeframe=TF, unit=spec["unit"],
                parameters=spec["parameters"], rule="zero", legend="Direção do ângulo ou do desvio; evento é entrada na cauda",
                algorithm_version=VERSION, values=values, directions=[int(np.sign(v)) if v is not None else None for v in values],
                source_ends=parent["source_ends"], angular=evidence, per_bar_states=[row["state"] for row in computed],
                states=dict(Counter(row["state"] for row in computed)), warmup=spec["warmup_count"],
                available=sum(v is not None for v in values), total=len(values),
                coverage=sum(v is not None for v in values) / len(values),
                eligibility=parent["eligibility"], event_confirmation_ends=availability,
                events=dict(basis="angular_tail_entry", usable=True, confirmations=len(positions),
                            upper=sum(evidence[i]["event"] == 1 for i in positions),
                            lower=sum(evidence[i]["event"] == -1 for i in positions)))


def _add_pairs(channels, original, cancel_check):
    pairs = {(row["left"], row["right"], row["lag_bars"]): row for row in original}
    frames = {}
    for ch in channels:
        frame = pd.DataFrame(dict(direction=pd.Series(ch["directions"], dtype=float),
                                  source_end=pd.to_datetime(ch["source_ends"], utc=True)))
        if "event_confirmation_ends" in ch:
            frame["event_at"] = pd.to_datetime(ch["event_confirmation_ends"], utc=True)
        frames[ch["id"]] = frame
    result = []
    for i, left in enumerate(channels):
        for j, right in enumerate(channels):
            a, b = left["id"], right["id"]
            for lag in ((0,) if i == j else (0, *service.PREDICTIVE_LAGS) if j > i else service.PREDICTIVE_LAGS):
                if cancel_check and cancel_check():
                    raise Cancelled("Estudo cancelado antes de avaliar os pares de angulação.")
                prior = pairs.get((a, b, lag))
                if prior is None:
                    right_frame = frames[b]
                    if lag:
                        exact = right_frame.source_end.sub(frames[a].source_end.shift(lag)).eq(STEP * lag)
                        right_frame = right_frame.assign(direction=right_frame.direction.where(exact))
                    unconfirmed = any(ch.get("events") and not ch["events"]["usable"] for ch in (left, right))
                    prior = dict(left=a, right=b, **service._pair(frames[a], right_frame, lag, unconfirmed))
                result.append(prior)
    return result


def analyze(snapshots, *, feature_ids, **kwargs):
    """Enriquece o relatório canônico a partir dos pais congelados, sem reabrir ou gravar a base."""
    angular = [ident for ident in feature_ids if ident in FEATURES]
    if not angular:
        return service.analyze(snapshots, feature_ids=feature_ids, **kwargs)
    if (len(snapshots) != 1 or
            (snapshots[0].manifest["symbol"], snapshots[0].manifest["timeframe"]) != (SYMBOL, TF)):
        raise ValueError("O piloto exige um único snapshot EURUSD M15.")
    if any(kwargs.get(key) for key in ("stored_features", "linked_sources", "strategy_key", "strategies")):
        raise ValueError("Calcule o piloto em um estudo de indicadores sem estratégias ou fontes adicionais.")
    if len(feature_ids) != len(set(feature_ids)) or len(feature_ids) > service.MAX_CHANNELS:
        raise ValueError("Escolha canais distintos dentro do limite do Laboratório.")
    native = list(dict.fromkeys([ident for ident in feature_ids if ident not in FEATURES]
                               + [FEATURES[ident][0] for ident in angular]))
    report = service.analyze(snapshots, feature_ids=native, **kwargs)
    parents = {c["feature"]: c for c in report["channels"]}
    closes = report["times"]
    calculations = {source: measure(parents[source]["values"], closes) for source in {FEATURES[i][0] for i in angular}}
    channels = [
        _channel(parents[FEATURES[ident][0]], ident, calculations[FEATURES[ident][0]], closes)
        if ident in FEATURES else parents[ident]
        for ident in feature_ids
    ]
    report["channels"] = channels
    report["pairs"] = _add_pairs(channels, report["pairs"], kwargs.get("cancel_check"))
    report["selection"]["feature_ids"] = list(feature_ids)
    report["formula_source_sha256"] = formula_source_hash(feature_ids)
    report["analysis_id"] = service._hash(dict(version=report["laboratory_version"],
                                          source_hash=report["formula_source_sha256"], **report["selection"]))
    report["angular_integrity_sha256"] = service._hash(report)
    return report
