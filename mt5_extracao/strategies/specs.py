"""
Especificações de contrato dos símbolos (tamanho do tick, valor do tick, lotes, spread).

    fetch_and_save_specs(connector, db, ["WIN$N", "EURUSD"])   # lê do MT5 e grava em _symbol_specs
    spec = load_spec(db, "WIN$N")                              # usado pelo backtest e pela triagem

Sem especificação gravada, load_spec devolve um padrão genérico com known=False e os relatórios
avisam "especificação ausente: rode mt5x specs".
"""
import json
import logging
from typing import Dict, List

import numpy as np
import pandas as pd

from .backtester import SymbolSpec
from .contract import profile, validate_terms

log = logging.getLogger(__name__)


def spec_from_symbol_info(info) -> dict:
    """Converte o objeto symbol_info do MT5 (ou equivalente) em dict de DatabaseManager.SPEC_FIELDS."""
    point = float(getattr(info, "point", 0) or 0.01)
    return {
        "point": point,
        "digits": int(getattr(info, "digits", 0) or 0),
        "tick_size": float(getattr(info, "trade_tick_size", 0) or point),
        "tick_value": float(getattr(info, "trade_tick_value", 0) or 0) or 1.0,
        "volume_min": float(getattr(info, "volume_min", 0) or 0) or 1.0,
        "volume_step": float(getattr(info, "volume_step", 0) or 0) or 1.0,
        "volume_max": float(getattr(info, "volume_max", 0) or 0) or 1e6,
        "contract_size": float(getattr(info, "trade_contract_size", 0) or 0) or 1.0,
        "currency_profit": str(getattr(info, "currency_profit", "") or ""),
        "spread": float(getattr(info, "spread", 0) or 0),
        "swap_long": float(getattr(info, "swap_long", 0) or 0),
        "swap_short": float(getattr(info, "swap_short", 0) or 0),
        "swap_mode": int(getattr(info, "swap_mode", 0) or 0),
        "swap_rollover3days": int(getattr(info, "swap_rollover3days", 3) or 0),
    }


def checked_spec(symbol, info):
    """A conversão tolerante serve para visualização. Persistir exige os valores da fonte."""
    import math
    if info is None or getattr(info, "name", "") != symbol:
        raise ValueError("Símbolo não confirmado pelo MT5. Confira a Observação de Mercado.")
    for key in ("point", "trade_tick_size", "trade_tick_value", "volume_min", "volume_step",
                "volume_max", "trade_contract_size", "digits", "spread"):
        v = getattr(info, key, None)
        if (type(v) not in (int, float) or not math.isfinite(v) or
                (v < 0 if key in ("digits", "spread") else v <= 0)):
            raise ValueError(f"Contrato incompleto no MT5 ({key}). Atualize o símbolo e confira a cotação.")
    if not getattr(info, "currency_profit", None):
        raise ValueError("MT5 sem moeda do resultado. Confira o contrato.")
    values = spec_from_symbol_info(info)
    validate_terms(to_symbol_spec(symbol, values))
    return values


def to_symbol_spec(symbol: str, row: dict) -> SymbolSpec:
    return SymbolSpec(symbol=symbol, point=row["point"], digits=int(row["digits"] or 0),
                      tick_size=row["tick_size"] or 0.0, tick_value=row["tick_value"],
                      volume_min=row["volume_min"], volume_step=row["volume_step"],
                      volume_max=row["volume_max"], contract_size=row["contract_size"] or 0.0,
                      currency_profit=row["currency_profit"] or "", spread_points=row["spread"] or 0.0,
                      swap_long=row.get("swap_long") or 0.0, swap_short=row.get("swap_short") or 0.0,
                      swap_mode=int(row.get("swap_mode") or 0),
                      swap_triple_day=int(row["swap_rollover3days"]) if row.get("swap_rollover3days") is not None else 3,
                      spread_by_hour=_hours(row.get("spread_profile"), "hours"),
                      spread_at_open=_hours(row.get("spread_profile"), "open"), known=True,
                      execution_profile=profile(row.get("execution_profile")),
                      provenance=dict(row.get("provenance") or {
                          "specification_status": "unknown", "source": "current_cache",
                          "observed_at": row.get("updated_at"), "historical_validity": "not_established"}))


def _hours(raw, key: str):
    """Os 24 valores por hora gravados por calibrate_spread (None se não há calibração)."""
    if not raw:
        return None
    try:
        hours = json.loads(raw).get(key)
    except (ValueError, AttributeError):
        return None
    return tuple(hours) if isinstance(hours, list) and len(hours) == 24 else None


def spread_profile(ticks, point: float) -> dict:
    """
    Spread real por hora do dia (horário do servidor), em pontos, a partir de ticks com bid e ask.

    "hours": média de cada hora, ponderada pelo tempo em que cada cotação valeu (até 60 s), para um intervalo sem
    ticks não pesar. "open": média do spread no PRIMEIRO tick de cada hora, que é o que paga uma ordem executada
    na abertura da barra; na virada do dia ele é várias vezes maior que a média da hora.
    Devolve {"hours", "open" (24 valores ou None), "mean", "ticks", "days", "from", "to"}.
    """
    if ticks is None or len(ticks) == 0 or point <= 0:
        return {"hours": [None] * 24, "open": [None] * 24, "mean": None, "ticks": 0, "days": 0, "from": "", "to": ""}
    return _stream_profile([ticks], point)


def _stream_profile(chunks, point):
    """Uma cotação pendente entre blocos preserva seu peso e a abertura da hora."""
    if not np.isfinite(point) or point <= 0:
        raise ValueError("Unidade de ponto inválida para o spread.")
    weights, totals, sums, counts = np.zeros((4, 24), dtype=float)
    earliest = last = previous = None
    days = n = 0

    def add(msc, spread, ends):
        nonlocal earliest, last, n, days
        if not len(msc):
            return
        if earliest is None:
            earliest = int(msc[0])
        delta = ends - msc
        if (delta < 0).any() or not np.isfinite(spread).all() or (spread < 0).any():
            raise ValueError("Cotação cruzada, inválida ou fora de ordem. Calibração anterior preservada.")
        w = delta.clip(1, 60_000)
        slot = msc // 3_600_000
        hour = slot % 24
        first = np.r_[last is None or slot[0] != last // 3_600_000, slot[1:] != slot[:-1]]
        days += int(last is None or slot[0] // 24 != last // 86_400_000) + int(np.count_nonzero(
            slot[1:] // 24 != slot[:-1] // 24))
        weights[:] += np.bincount(hour, weights=w, minlength=24)
        totals[:] += np.bincount(hour, weights=w * spread, minlength=24)
        sums[:] += np.bincount(hour[first], weights=spread[first], minlength=24)
        counts[:] += np.bincount(hour[first], minlength=24)
        n += len(hour)
        last = int(msc[-1])

    for ticks in chunks:
        if ticks is None or not len(ticks):
            continue
        msc = ticks["time_msc"].to_numpy(dtype="int64")
        spread = ((ticks["ask"] - ticks["bid"]) / point).to_numpy(dtype=float)
        if previous is not None:
            msc, spread = np.r_[previous[0], msc], np.r_[previous[1], spread]
        add(msc[:-1], spread[:-1], msc[1:])
        previous = int(msc[-1]), float(spread[-1])
    if previous is not None:
        add(np.array([previous[0]]), np.array([previous[1]]), np.array([previous[0]]))

    def ratios(values, denominators):
        return [round(float(v / d), 3) if d else None for v, d in zip(values, denominators)]

    def stamp(value):
        return pd.Timestamp(value, unit="ms").strftime("%Y-%m-%d %H:%M") if value is not None else ""

    return {"hours": ratios(totals, weights), "open": ratios(sums, counts),
            "mean": round(float(totals.sum() / weights.sum()), 3) if n else None,
            "ticks": n, "days": days, "from": stamp(earliest), "to": stamp(last)}


def calibrate_spread(db, symbol: str) -> dict:
    """
    Mede o spread real do símbolo nos ticks já extraídos (mt5x ticks) e grava ao lado da especificação. O
    backtester passa a cobrar esse spread em cada execução, em vez do spread da barra (que é o menor do período).
    Levanta ValueError, com o que fazer, se falta a especificação ou os ticks.
    """
    row = db.get_symbol_spec(symbol)
    if row is None:
        raise ValueError(f"{symbol}: falta a especificação de contrato. Rode: mt5x specs --symbols {symbol}")
    profile = _stream_profile(db.iter_tick_spreads(symbol), float(row["point"]))
    if not profile["ticks"]:
        raise ValueError(f"{symbol}: não há ticks na base. Extraia pelo menos uma semana: "
                         f"mt5x ticks --symbols {symbol} --from AAAA-MM-DD --to AAAA-MM-DD")
    if not db.save_spread_profile(symbol, profile, expected=row):
        raise ValueError("Contrato alterado durante a calibração. Confira a origem e meça novamente.")
    return profile


def load_spec(db, symbol: str) -> SymbolSpec:
    row = db.get_symbol_spec(symbol)
    if row is None:
        return SymbolSpec(symbol=symbol, known=False)
    return to_symbol_spec(symbol, row)


def fetch_and_save_specs(connector, db, symbols: List[str]) -> Dict[str, str]:
    """Lê symbol_info de cada símbolo no MT5 e grava. Retorna {símbolo: 'ok' | mensagem de erro}."""
    result = {}
    for symbol in symbols:
        info = connector.get_symbol_info(symbol)
        if info is None:
            result[symbol] = "não encontrado no MT5 (confira o nome e se está na Observação de Mercado)"
            continue
        server_name = getattr(connector, "server_name", None)
        server = server_name() if callable(server_name) else ""
        try:
            values = checked_spec(symbol, info)
        except (TypeError, ValueError, ArithmeticError) as error:
            result[symbol] = str(error)
            continue
        db.save_symbol_spec(symbol, values, source=f"mt5:{server}" if server else "mt5:unknown_server")
        result[symbol] = "ok"
    return result
