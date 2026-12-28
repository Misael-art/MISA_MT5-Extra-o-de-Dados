"""Atualização explícita de contrato local por leituras do MT5. Nunca altera o terminal."""
import datetime as dt
import math
import threading
import time
from decimal import Decimal, ROUND_FLOOR

from mt5_extracao.analytics import datasets
from mt5_extracao.strategies import specs
from mt5_extracao.strategies.contract import assessment, verify_reference
from mt5_extracao.strategies.research import backtest_config
from .studies import StudyError

_UPDATING = threading.Lock()


def _references(symbol, row, info, read):
    tick = row["tick_size"]
    step = Decimal(str(row["volume_step"]))
    volume = float((min(Decimal("1"), Decimal(str(row["volume_max"]))) / step
                    ).to_integral_value(rounding=ROUND_FLOOR) * step)
    volume = max(row["volume_min"], volume)
    refs = {}
    for side, action, direction, field in (("buy", 0, 1, "ask"), ("sell", 1, -1, "bid")):
        price = float(getattr(info, field, None) or 0)
        if not math.isfinite(price) or price <= tick:
            return {}
        distance = min(100, max(1, int(price / tick / 10))) * tick
        gain, loss = (read("order_calc_profit", action, symbol, volume, price,
                           round(price + sign * direction * distance, row["digits"])) for sign in (1, -1))
        margin = read("order_calc_margin", action, symbol, volume, price)
        if any(x is None for x in (gain, loss, margin)):
            return {}
        refs[side] = dict(price=price, volume=volume, distance=distance,
                          gain=float(gain), loss=-float(loss), margin=float(margin))
    return refs


def observe(symbol, owner, read):
    info = read("symbol_info", symbol)
    values = specs.checked_spec(symbol, info)
    observed_at = dt.datetime.now(dt.timezone.utc).isoformat()
    values["execution_profile"] = dict(
        source="mt5", observed_at=observed_at, server=owner["server"], currency=owner["currency"],
        leverage=owner["leverage"], stops_level=getattr(info, "trade_stops_level", None),
        freeze_level=getattr(info, "trade_freeze_level", None),
        calc_mode=getattr(info, "trade_calc_mode", None),
        currency_margin=str(getattr(info, "currency_margin", "") or ""),
        swap_known=all(getattr(info, key, None) is not None for key in (
            "swap_long", "swap_short", "swap_mode", "swap_rollover3days")),
        reference=_references(symbol, values, info, read))
    verify_reference(specs.to_symbol_spec(symbol, values))
    return values


def _local_symbols(db, symbols):
    missing = set(symbols) - {r["symbol"] for r in db.data_inventory()}
    if not missing:
        return True
    # O inventário de barras omite bases exclusivamente de ticks.
    from sqlalchemy import inspect
    ticks = db.symbols_with_data(missing,"ticks")
    schema = inspect(db.engine)
    return set(ticks)==missing and all(
        {"time_msc","seq","bid","ask"} <= {col["name"] for col in schema.get_columns(name)}
        for name in ticks.values())


def _synchronized(db,gateway,symbol,account,deadline):
    # A conta pode conectar antes do primeiro bid/ask. O limite de espera é do lote.
    values = gateway.contract_observation(symbol,account)
    while not values["execution_profile"].get("reference") and time.monotonic()<deadline:
        time.sleep(.25)
        values = gateway.contract_observation(symbol,account)
    if not values["execution_profile"].get("reference"):
        prior = specs.load_spec(db,symbol)
        if prior.execution_profile and prior.execution_profile.get("reference"):
            raise ValueError("Cotações de referência indisponíveis. Observação anterior preservada. "
                             "Aguarde a sincronização do MT5 e atualize novamente.")
    return values


def update(config, db, gateway, body):
    symbols = body.get("symbols") if isinstance(body, dict) else None
    if (not isinstance(symbols, list) or not 1 <= len(symbols) <= 64 or
            any(not isinstance(s, str) or not 0 < len(s) <= 128 or s != s.strip() for s in symbols) or
            len(set(symbols)) != len(symbols) or set(body) - {"symbols", "calibrate"} or
            type(body.get("calibrate", False)) is not bool or
            not _local_symbols(db,symbols)):
        raise StudyError("selecao_invalida", "Selecione de 1 a 64 ativos distintos da base local.")
    if not _UPDATING.acquire(blocking=False):
        raise StudyError("atualizacao_em_curso", "Aguarde a atualização do contrato em andamento.", 409)
    try:
        account = gateway.status(fresh=True).get("account") or {}
        if not all(account.get(k) for k in ("server", "login", "currency", "leverage")):
            raise StudyError("terminal_ausente", "Conecte o terminal com a mesma origem dos dados.", 409)
        source = datasets.identity(db)
        currency = config.get("STRATEGY", "account_currency", fallback="").strip().upper() if config else ""
        if source["server"] and source["server"] != account["server"]:
            raise StudyError("origem_divergente", "O servidor conectado difere do servidor da base.", 409)
        if currency and currency != account["currency"]:
            raise StudyError("moeda_divergente", "A moeda da conta difere da simulação configurada.", 409)
        results = []
        deadline = time.monotonic()+3
        for symbol in symbols:
            try:
                values = _synchronized(db,gateway,symbol,account,deadline)
                observed = values["execution_profile"]
                db.save_symbol_spec(symbol, values, source="mt5:" + account["server"],
                                    known_at=observed["observed_at"])
            except (ValueError, TypeError, ArithmeticError) as error:
                results.append(dict(symbol=symbol, ok=False, message=str(error)))
                continue
            calibration = None
            if body.get("calibrate"):
                try:
                    result = specs.calibrate_spread(db, symbol)
                    calibration = f"{result['ticks']} ticks em {result['days']} dias."
                except ValueError as error:
                    calibration = str(error)
            spec = specs.load_spec(db, symbol)
            results.append(dict(symbol=symbol, ok=True, point=spec.point, tick_value=spec.tick_value,
                                volume_step=spec.volume_step, calibration=calibration,
                                reference=observed["reference"],
                                contract=assessment(spec, backtest_config(config), currency=currency,
                                                    server=source["server"])))
        return {"items": results, "observed": sum(1 for item in results if item["ok"]),
                "message": "Observação atual do MT5. A vigência passada requer evidência independente."}
    finally:
        _UPDATING.release()
