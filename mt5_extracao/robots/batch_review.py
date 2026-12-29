"""Revisão de um lote Python. Não cria trabalho, não persiste snapshots e não escolhe vencedores."""
from collections import Counter
from dataclasses import asdict
from datetime import datetime, timedelta
from decimal import Decimal
import re

from sqlalchemy import inspect, text

from mt5_extracao import resample, timeframes
from mt5_extracao.strategies import get_strategy, research
from . import backtest, budget, eligibility, operational


def _costs(item):
    values = ("commission_per_lot", "slippage_points")
    if (not isinstance(item, dict) or set(item) != {"account_currency", *values}
            or not isinstance(item["account_currency"], str)
            or not re.fullmatch("[A-Z]{3,12}", item["account_currency"])
            or any(type(item[k]) not in (int, float) or not 0 <= item[k] <= 1_000_000 for k in values)):
        raise ValueError("Declare moeda em maiúsculas, comissão por lote e lado e slippage em pontos de 0 a 1 milhão.")
    return dict(account_currency=item["account_currency"], **{k:float(item[k]) for k in values})


def _study_clock(value):
    if (not isinstance(value,dict) or set(value) != {"hours","source","fixed"}
            or value["fixed"] is not True or type(value["hours"]) not in (int,float)
            or not -14 <= value["hours"] <= 14 or value["hours"]*4 % 1
            or not isinstance(value["source"],str)
            or not re.fullmatch(r"[\w][\w .-]{0,95}",value["source"])
            or value["source"].strip()!=value["source"]):
        raise ValueError("Confirme a fonte e o deslocamento fixo em horas UTC para todo o lote e a eventual reserva.")
    return dict(hours=float(value["hours"]),fixed=True,source=value["source"])


def research_database(db, request):
    """Mesma base e mesmo pool. Apenas a leitura deste ensaio usa o offset declarado."""
    if "study_clock" not in request:
        return db
    import copy
    value = _study_clock(request["study_clock"])
    if db.time_basis != "broker" or db.broker_timezone or db.get_metadata("time_basis") != "broker":
        raise ValueError("Só uma base gravada no relógio do servidor aceita a declaração de fuso por período.")
    if db.offset_declared:
        if db.broker_utc_offset != value["hours"]:
            raise ValueError("Declaração diferente do fuso configurado para esta base. Verifique a origem.")
        return db
    view = copy.copy(db)
    view.offset_declared = True
    view.broker_utc_offset = value["hours"]
    return view


def normalize(body):
    mode = body.get("period_mode") or ("custom" if body.get("date_from") or body.get("date_to") else "full")
    volume = body.get("vwap", "auto")
    if (mode not in ("full", "common", "custom") or volume not in ("auto", "ticks", "real", "both") or
            type(body.get("strict", False)) is not bool or type(body.get("resume", False)) is not bool):
        raise ValueError("Escolha período, volume do VWAP e exigência financeira válidos.")
    if mode != "custom" and (body.get("date_from") or body.get("date_to")):
        raise ValueError("Datas editadas exigem o modo Personalizado.")
    result = dict(period_mode=mode, vwap=volume, strict=body.get("strict", False), **operational.normalize(body))
    if "study_clock" in body:
        result["study_clock"] = _study_clock(body["study_clock"])
    if "study_costs" in body:
        result["study_costs"] = _costs(body["study_costs"])
    if "study_risk_pct" in body:
        risk = body["study_risk_pct"]
        if type(risk) not in (int, float) or not 0 < risk <= .5:
            raise ValueError("Escolha risco de pesquisa positivo de até 0,5% por operação.")
        result["study_risk_pct"] = float(risk)
    if "forward" in body:
        from mt5_extracao.experiments.forward_plan import dates
        dates(body["forward"])
        result["forward"] = dict(body["forward"])
    return result


def research_config(config, request):
    """Premissas explícitas do lote. Preserva a configuração usada pela conta e pelas outras filas."""
    import configparser
    changes = _costs(request["study_costs"]) if "study_costs" in request else {}
    if "study_risk_pct" in request:
        value = request["study_risk_pct"]
        if type(value) not in (int, float) or not 0 < value <= .5:
            raise ValueError("Risco de pesquisa inválido.")
        current = research.backtest_config(config).risk_per_trade
        # Transformar a unidade uma vez. O valor 0,07% representa
        # exatamente sete pontos-base no recibo da grade.
        fraction = Decimal(str(value)) / 100
        if fraction > Decimal(str(current)) or not float(fraction):
            raise ValueError("O risco do ensaio só pode reduzir o limite configurado.")
        changes["risk_per_trade"] = fraction
    if not changes:
        return config
    local = configparser.ConfigParser(interpolation=None)
    if config is not None:
        local.read_dict({k:dict(config[k]) for k in config.sections()})
    if not local.has_section("STRATEGY"):
        local.add_section("STRATEGY")
    local["STRATEGY"].update({k:str(v) for k,v in changes.items()})
    return local


def common_bounds(matrix):
    intervals = {(r["symbol"], r["source"]): r["coverage"] for r in matrix
                 if r["coverage"] and r["coverage"]["rows"]}
    if not intervals:
        raise ValueError("Não há séries disponíveis para o período comum.")
    start = max(datetime.fromisoformat(str(c["start"])) for c in intervals.values())
    end = min(datetime.fromisoformat(str(c["end"])) for c in intervals.values())
    if start >= end:
        raise ValueError("As séries disponíveis não possuem período comum. Altere a seleção.")
    return start, end


def _alternatives(rows):
    inventory = {}
    for item in rows:
        source = next((t for t in timeframes.Timeframe if t.label == item["timeframe"]), None)
        if source and item["rows"]:
            inventory.setdefault(item["symbol"], []).append(source)
    return inventory


def mountable(rows):
    """Mesma resolução de origem usada pela revisão. Datas vêm da origem até a montagem."""
    available = _alternatives(rows)
    return [dict(symbol=symbol, target=tf.name, source=base)
            for symbol, periods in sorted(available.items())
            for tf in timeframes.Timeframe
            if tf not in periods and (base := _derive(available, symbol, tf))]


def _derive(inventory, symbol, target):
    for option in sorted(inventory.get(symbol, ()), key=lambda t: t.minutes or 0):
        try:
            resample.check_pair(option, target)
            return option.name
        except (TypeError, ValueError):
            pass
    return None


def _variants(robot, request):
    key = robot.split(":", 1)[1]
    mode = request["vwap"]
    params = request.get("strategy_params", {}).get(robot, {})
    if key == "vwap_bands" and mode != "auto":
        for name in (("ticks", "real") if mode == "both" else (mode,)):
            yield "VWAP " + name, get_strategy(key, **params, volume_source=1 if name == "ticks" else 2)
    else:
        yield None, get_strategy(key, **params)


def plan(config, db, matrix, request, start, end):
    """As recusas pertencem à revisão. Só combinações elegíveis são entregues ao orçamento."""
    config = research_config(config, request)
    db = research_database(db, request)
    common = request["period_mode"] == "common"
    if common:
        start, end = common_bounds(matrix)
    known = set()
    if inspect(db.engine).has_table("_robot_runs"):
        with db.engine.connect() as conn:
            known = {tuple(row) for row in conn.execute(text(
                "SELECT DISTINCT robot_key,symbol,timeframe FROM _robot_runs WHERE source='backtest'"))}
    settings = research.backtest_config(config)
    windows, rows, skipped = {}, [], []
    inventory = _alternatives(db.data_inventory())
    for i, item in enumerate(matrix):
        symbol, key = item["symbol"], item["robot"]
        source, target = timeframes.parse(item["source"]), timeframes.parse(item["target"])
        pair = symbol, source.name
        stop = end - timedelta(minutes=source.minutes or 1440) if common else end
        if pair not in windows:
            windows[pair] = eligibility.read(db, symbol, source, start, stop)
        window = windows[pair]
        local = []
        choices = (v for prefix, strategy in _variants(key, request)
                   for v in operational.variants(strategy, prefix, symbol, target, settings, request, local))
        for variant in choices:
            if len(rows) >= operational.MAX_VARIANTS:
                raise ValueError(f"Limite de {operational.MAX_VARIANTS} variações. Divida o lote por ativo.")
            row = eligibility.check(config, window, variant.robot, target, strict=request["strict"],
                                    settings=settings, rules=variant.rules, composition=variant.composition)
            row.update(method_id=variant.code, composition=variant.composition)
            row.update(index=i, robot=key, name=item["name"], variant=variant.label, missing=not window.coverage["rows"],
                       incompatible=next((r["message"] for r in row["reasons"] if r["code"] == "target"), None),
                       tested_before=(key, symbol, target.name) in known,
                       derive_from=None if source in inventory.get(symbol, ()) else _derive(inventory, symbol, source))
            if common:
                row["end"] = stop.isoformat()
                if row["eligible"] and not row["warmup_end"]:
                    _reject_common(row)
            rows.append(row)
        skipped.extend(dict(index=i, **x) for x in local)
    trade_from = None
    if common:
        trade_from = max((r["warmup_end"] for r in rows if r["eligible"]), default=None)
        for row in rows:
            if row["eligible"] and row["window"]["end"] < trade_from:
                _reject_common(row)
    limits = asdict(budget.Limits.from_config(config))
    code = backtest._execution_code_digest()
    signature = eligibility.digest([request, matrix, rows, skipped, trade_from, code, limits, eligibility.currency(config)])
    counts = Counter(r["reason"] or "eligible" for r in rows)
    result = dict(details=rows, method_exclusions=skipped, base_count=len(matrix), review_id=signature, cost_limits=limits, trade_from=trade_from,
                begin=start.isoformat() if start else None, finish=end.isoformat() if end else None,
                counts=dict(counts), requested=len(rows), eligible=counts["eligible"],
                excluded=len(rows)-counts["eligible"], exploratory=sum(r["eligible"] and r["exploratory"] for r in rows),
                planned_bars=sum(r["window"]["rows"] for r in rows if r["eligible"]),
                sources=len(windows), code=code, runtime=backtest.execution_runtime(), clock=db.time_context())
    for field in ("study_risk_pct", "study_costs", "study_clock"):
        if field in request:
            result[field] = request[field]
    if "forward" in request:
        from mt5_extracao.experiments import forward_plan
        forward_plan.review(config, db, result, request, start, end)
    return result


def _reject_common(row):
    row["reasons"].append(dict(code="common", message="Sem barras fechadas em comum depois do aquecimento."))
    row.update(eligible=False, reason="common")


def directives(review):
    """Dados executáveis derivados da revisão do servidor. Nunca confiar em diretivas do cliente."""
    for row in review["details"]:
        if row["eligible"]:
            yield dict(robot=row["robot"], symbol=row["symbol"], target=row["target"], variant=row["variant"],
                       method_id=row["method_id"], composition=row["composition"],
                       params=row["params"], fingerprint=row["fingerprint"], trade_from=review["trade_from"],
                       end=row.get("end"), exploratory=row["exploratory"])


def context(review):
    return dict(**({"forward": review["forward"]} if review.get("forward") else {}),
                **{k:review[k] for k in ("study_risk_pct", "study_costs", "study_clock") if k in review},
                workflow="plus-batch-v2", review_id=review["review_id"], begin=review["begin"],
                finish=review["finish"], code=review["code"], runtime=review["runtime"], counts=review["counts"],
                method_exclusions=review["method_exclusions"],
                exclusions=[{k: row[k] for k in ("robot", "symbol", "target", "variant", "reason", "reasons")}
                            for row in review["details"] if not row["eligible"]])


def monitor_key(row):
    key = row["robot"], row["symbol"], row.get("target") or row["timeframe"]
    return key + ((row["variant"],) if row.get("variant") else ())
