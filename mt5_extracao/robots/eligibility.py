"""Uma única decisão por série, alvo e método. A revisão local não cria snapshots nem filas."""
from dataclasses import asdict, dataclass
from decimal import Decimal, ROUND_CEILING
import hashlib
import json

import numpy as np
import pandas as pd
from sqlalchemy import inspect

from mt5_extracao import timeframes
from mt5_extracao.analytics import data_eligibility, datasets, instruments
from mt5_extracao.strategies import get_strategy, research
from mt5_extracao.strategies.backtester import SymbolSpec, _fixed_point_distance
from mt5_extracao.strategies.contract import assessment
from mt5_extracao.strategies.specs import to_symbol_spec
from mt5_extracao.strategies.super_atr_cross import PAIRS, resolve_backtest


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
                                     allow_nan=False).encode()).hexdigest()


def currency(config):
    return (config.get("STRATEGY", "account_currency", fallback="") if config is not None else "").strip().upper()


def content(bars, spec, server, offset_state, offset, quality):
    """Mesmo número de barras e mesmos extremos não garantem os mesmos preços."""
    h = hashlib.sha256()
    h.update(digest([asdict(spec), server, offset_state, offset, list(bars.columns), quality]).encode())
    for name in bars.columns:
        column = bars[name]
        if name == "time":
            values = pd.to_datetime(column).to_numpy(dtype="datetime64[ns]").astype("<i8")
        elif pd.api.types.is_integer_dtype(column.dtype):
            values = column.to_numpy(dtype="<i8")
        else:
            values = pd.to_numeric(column, errors="raise").to_numpy(dtype="<f8")
        h.update(values.dtype.str.encode())
        h.update(values.tobytes())
    return h.hexdigest()


def snapshot_content(snapshot):
    m = snapshot.manifest
    return content(snapshot.bars, snapshot.spec, m["source"].get("server"), m["time"].get("offset_state"),
                   m["time"].get("broker_utc_offset_hours"), snapshot.quality)


def _complete(times, tf):
    """Disponibilidade de duas barras agregadas completas, sem interpolar M1 ausente."""
    minute = pd.Timedelta(minutes=1)
    cutoff = times + minute
    ready = np.ones(len(times), dtype=bool)
    for period in (tf, PAIRS[tf]):
        freq = f"{period.minutes}min"
        blocks = times.floor(freq).value_counts().sort_index()
        closes = blocks.index[blocks == period.minutes] + pd.Timedelta(minutes=period.minutes)
        ready &= cutoff.floor(freq).isin(closes[1:])
    return bool(ready.any())


@dataclass
class Window:
    symbol: str
    source: object
    coverage: dict
    fingerprint: str = ""
    quality: dict = None
    spec: SymbolSpec = None
    server: str = None
    clock: str = "unknown"
    facts: dict = None
    error: str = ""


def _measure(symbol, source, table, bars, spec, quality, server, clock, offset, *, start=None, end=None):
    from mt5_extracao.analytics import quote_sessions
    times = pd.DatetimeIndex(bars.time)
    window = Window(symbol, source, dict(rows=len(times), start=str(times[0]), end=str(times[-1]), table=table),
                    content(bars, spec, server, clock, offset, quality), quality, spec, server, clock)
    positive = np.flatnonzero((bars.real_volume > 0).to_numpy()) if "real_volume" in bars else ()
    facts = dict(first_real=str(times[positive[0]]) if len(positive) else None,
                 tick_positive="tick_volume" in bars and bool((bars.tick_volume > 0).any()),
                 zero_spread=int((bars.spread == 0).sum()) if "spread" in bars else None,
                 ascending=times.is_monotonic_increasing and times.is_unique, complete={},
                 times=times, sessions={}, quote_check=quote_sessions.review(
                     times, source.minutes, spec, start=start, end=end))
    if source is timeframes.Timeframe.M1:
        facts["aligned"] = (times == times.floor("min")).all() and bool((times.to_series().diff() == pd.Timedelta(minutes=1)).any())
        facts["positive"] = bool((bars.low > 0).all())
        # Datas apenas durante esta revisão. O plano armazena somente o resultado.
        facts["minutes"] = times
    window.facts = facts
    return window


def read(db, symbol, source, start=None, end=None):
    """Resumo das mesmas entradas que serão congeladas por datasets.capture, sem DDL."""
    empty = Window(symbol, source, dict(rows=0, start=None, end=None, table=None))
    try:
        db.require_fixed_offset("Revisão do backtest")
        with db.consistent_read() as conn:
            table = db.find_table_for_symbol(symbol, source.label, connection=conn)
            empty.coverage["table"] = table
            if not table:
                return empty
            bars = db.load_ohlcv(symbol, source.label, start, end, connection=conn)
            if bars.empty:
                return empty
            row = db.get_symbol_spec(symbol, connection=conn)
            history = instruments.history(db, symbol, connection=conn)
            server = datasets.identity(db, connection=conn)["server"] if inspect(conn).has_table("_dataset_origin") else None
            begin, finish = datasets._window_utc(bars, source.name, db.broker_utc_offset)
            evidence = datasets._acquisition_evidence(db, symbol, (source.label,), conn, begin, finish, bars)
            derived = datasets._derived_evidence(symbol, source, conn)
        instruments.validate_history(history)
        context = instruments.context(history, bars, db.broker_utc_offset)
        if context["specification_status"] == "known":
            row = instruments.specification(history, begin)["payload"]
        spec = to_symbol_spec(symbol, row) if row else SymbolSpec(symbol=symbol, known=False)
        spec.provenance = context
        quality = data_eligibility.assess(bars, bar_minutes=source.minutes or 1440, symbol=symbol, timeframe=source.name,
                                          evidence=datasets._evidence_items(evidence), derived=derived)
        return _measure(symbol, source, table, bars, spec, quality, server,
                        db.time_context()["offset_state"], db.broker_utc_offset, start=start, end=end)
    except (TypeError, ValueError, ArithmeticError, KeyError) as exc:
        empty.error = "Confira os dados, o contrato e o relógio da série. " + str(exc)
        return empty


def frozen(snapshot):
    m = snapshot.manifest
    return _measure(m["symbol"], timeframes.parse(m["timeframe"]), None, snapshot.bars, snapshot.spec,
                    snapshot.quality, m["source"].get("server"), m["time"].get("offset_state"),
                    m["time"].get("broker_utc_offset_hours"), **m["selection"])


def _gradient_volumes(plan, spec, cap, fixed):
    """Recusar antes da fila quando nem o menor vetor inteiro pode caber no contrato."""
    weights = plan["weights"]
    step = Decimal(str(spec.volume_step))
    minimum = Decimal(str(spec.volume_min))
    maximum = Decimal(str(spec.volume_max))
    low = (minimum / (step * min(weights))).to_integral_value(rounding=ROUND_CEILING)
    high = maximum // (step * max(weights))
    if low > high:
        raise ValueError("A proporção dos pesos é incompatível com o mínimo, máximo e passo por posição.")
    factor = low
    if fixed is not None:
        factor = Decimal(str(fixed)) / (step * weights[0])
        if not low <= factor <= high or factor != int(factor):
            raise ValueError("O lote da raiz não permite distribuir os pesos no passo e nos limites do ativo.")
    required = factor * step * sum(weights)
    if cap and Decimal(str(cap)) < required:
        raise ValueError(f"Teto de lotes insuficiente para todos os níveis. A cesta exige pelo menos {required:f}.")


def _quantity(rules, spec):
    if rules.stepped_trailing:
        for key, points in asdict(rules.stepped_trailing).items():
            _fixed_point_distance(points, spec, label=key)
    if not (rules.signal_only_lots or rules.target_points or rules.stop_points or rules.signal_stop_offset_points
            or rules.signal_target_points or rules.absolute_signal_target or rules.move_guard_from_signal_stop
            or rules.signal_reference_distance_points):
        return
    if not spec.known:
        raise ValueError("O método exige o contrato para converter níveis em pontos ou lote fixo.")
    for label, points in (("Stop", rules.stop_points), ("Alvo", rules.target_points)):
        _fixed_point_distance(points, spec, label=label)
    volume = rules.signal_only_lots
    if volume and (not spec.volume_min <= volume <= spec.volume_max or
                   Decimal(str(volume)) % Decimal(str(spec.volume_step))):
        raise ValueError("Lote fixo incompatível com mínimo, máximo ou passo da especificação.")


def check(config, window, strategy, target, *, strict=False, settings=None, rules=None, composition=None):
    """Primeira restrição exclusiva e lista completa de todos os demais motivos aplicáveis."""
    issues, limits = [], []

    def reject(code, message):
        issues.append({"code": code, "message": message})

    source, rows = window.source, window.coverage["rows"]
    try:
        strategy, effective_source = resolve_backtest(strategy, target)
        if effective_source != source:
            raise ValueError(f"O método exige {effective_source.name} como fonte.")
    except ValueError as error:
        reject("target", str(error))
    params = dict(strategy.params)
    settings = settings or research.backtest_config(config)
    rules = rules or strategy.exit_rules()
    required = sorted(set(data_eligibility.requirements(dict(source_id="bars",
                      required_columns=strategy.required_columns))) | {"ohlcv"})
    from mt5_extracao.composition.registry import STRATEGY_PARAMETERS
    minimum = int(strategy.min_bars)
    indicator = max(int(params[k]) for k in ("fast", "slow", "trend")) if strategy.key == "ema_atr" else 0
    for field, prop in STRATEGY_PARAMETERS.get(strategy.key, {}).items():
        if field in strategy.param_grid and prop.unit == "bar":
            indicator = max(indicator, int(params[field]))
    if composition and composition["conditional_policy"]["mode"] == "temporal_atr_v1":
        from mt5_extracao.strategies.temporal_atr import ATR_SEED_BARS
        indicator = max(indicator, ATR_SEED_BARS)
    floor = max(minimum, indicator + 1)
    finance, volume, warmed = None, None, None
    if window.error:
        reject("unreadable", window.error)
    elif not rows:
        reject("missing", f"Sem {window.symbol} {source.name} neste período. Extraia a fonte em Dados.")
    else:
        facts, spec = window.facts, window.spec
        if rows < floor:
            reject("sample", f"Amostra de {rows} barras, mínimo {floor} para o método e seu aquecimento.")
        if rows > floor:
            warmed = str(facts["times"][floor])
        if composition and composition["filters"]:
            from mt5_extracao.strategies.session_entry import from_filters
            policy = from_filters([f for f in composition["filters"] if f["mode"] != "adx_min"])
            if policy:
                if policy not in facts["sessions"]:
                    from mt5_extracao.strategies.session_entry import source_seconds
                    facts["sessions"][policy] = any(
                        policy.decide(source_seconds(stamp), 0)["allowed"] for stamp in facts["times"][1:])
                if not facts["sessions"][policy]:
                    reject("session", "Nenhuma abertura dentro da janela de entrada e dias selecionados.")
        if strategy.key == "orb" and (source.minutes > params["range_minutes"] or
                                       params["range_minutes"] % source.minutes):
            reject("resolution", f"{source.name} não resolve exatamente a faixa de {params['range_minutes']} minutos.")
        if strategy.key == "super_atr_cross" and target in PAIRS and source.name == "M1" and rows >= minimum:
            if target not in facts["complete"]:
                facts["complete"][target] = (facts["aligned"] and facts["positive"] and
                                             _complete(facts["minutes"], target))
            if not facts["complete"][target]:
                reject("alignment", "O Super ATR exige sobreposição de blocos completos e positivos em M1.")
        if not facts["ascending"]:
            reject("chronology", "A série precisa de horários únicos e crescentes.")
        quality = data_eligibility.evaluate(window.quality, required, quote_check=facts["quote_check"])
        limits.extend(quality["limitations"])
        proof = window.quality.get("offline_derivation")
        for reason in quality["reasons"]:
            if proof and proof["state"] != "verified":
                reject("derivation", reason)
            else:
                reject("volume" if "volume" in reason.lower() else "quality", reason)
        if strategy.key == "vwap_bands":
            mode = params["volume_source"]
            volume = {0: "auto", 1: "ticks", 2: "real"}[mode]
            if mode in (0, 1) and not facts["tick_positive"]:
                reject("volume", "Sem volume de ticks positivo para o VWAP.")
        if facts["zero_spread"]:
            limits.append(f"{facts['zero_spread']} barras com spread zero. Custo zero não comprovado.")
        if target.name not in strategy.info.timeframes and target == source:
            limits.append(f"{target.name} fora dos tempos de referência do método.")
        try:
            instruments.require_supported_spec(spec)
            _quantity(rules, spec)
            if composition and "gradient" in composition["bar_policy"]:
                if not spec.known:
                    raise ValueError("Gradiente exige tick, lotes e valores conhecidos. Atualize o contrato.")
                if composition["entry"]["mode"] != "market_next_open":
                    for distance in composition["entry"]["params"].values():
                        _fixed_point_distance(distance, spec, label="Entrada")
                bar = composition["bar_policy"]
                plan = bar["gradient"]
                if plan["unit"] == "points":
                    from ..composition.ultra_gradients import stride
                    stride(plan["mode"], plan["distance"], atr=None, point=spec.point, tick=spec.tick)
                _gradient_volumes(plan, spec, bar["max_lots"], composition["sizing"]["params"].get("volume"))
        except ValueError as error:
            reject("contract_required", str(error))
        finance = assessment(spec, settings, currency=currency(config), server=window.server,
                             clock_known=window.clock in ("declared", "zone"))
        for reason in finance["blockers"]:
            reject("contract" if not spec.known else "invalid_contract", reason)
        limits.extend(finance["limitations"])
        if strict and limits:
            reject("evidence", "A exigência de evidência completa impede o uso exploratório desta série.")
    from .method_sheet import describe
    return dict(method=describe(strategy, rules, settings, composition), eligible=not issues, reasons=issues, reason=issues[0]["code"] if issues else None,
                limitations=list(dict.fromkeys(limits)), minimum=floor, warmup_end=warmed, volume=volume,
                first_real=(window.facts or {}).get("first_real") if volume == "auto" else None,
                financial=finance, exploratory=bool(limits or issues), fingerprint=window.fingerprint,
                window=window.coverage, quote_check=(window.facts or {}).get("quote_check"),
                params=params, source=source.name, target=target.name, symbol=window.symbol,
                strategy=strategy.key, rules=asdict(rules), costs=asdict(settings),
                **({"offline_derivation":window.quality["offline_derivation"]}
                   if (window.quality or {}).get("offline_derivation") else {}))


def require(verdict):
    if not verdict["eligible"]:
        raise ValueError(" ".join(r["message"] for r in verdict["reasons"]))


def select(robot, target, params=None):
    strategy = get_strategy(robot.key.split(":", 1)[1], **(params or {}))
    return strategy, getattr(strategy, "source_timeframe", target)
