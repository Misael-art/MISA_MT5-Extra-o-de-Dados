"""Comparação de contextos usando o mesmo livro e os mesmos cortes da campanha."""
from collections import defaultdict
import csv
from datetime import datetime
import hashlib
import math
from pathlib import Path
import re

import pandas as pd

from .. import timeframes
from ..presets import conditional_policy
from ..robots import backtest, mql
from ..trade_analytics import importers


UNKNOWN = "Sem registro"
ALL = "Todos"
HOURS = conditional_policy.PERIOD_HOURS
PERIODS = ("full", "search", "validation", "holdout")
AXES = {
    "hour": "Hora da entrada", "period": "Faixa de quatro horas", "robot": "Expert / estratégia", "timeframe": "Timeframe",
    "preset": "Configuração testada", "side": "Direção", "pattern": "Padrão de entrada",
    "gradient": "Gradiente linear", "trailing": "Trailing stop", "direct": "Ordem direta",
    "target": "Alvo de gain", "stop_limit": "Ordem stop-limit", "exit": "Motivo da saída",
}
OPERATIONAL = ("gradient", "trailing", "direct", "target", "stop_limit")
# Aplicado exige evidência por operação; configuração sem registro por operação não vira aplicação.
_SETTINGS = ("Aplicado", "Configurado sem aplicação", "Não aplicado", "Desativado no preset", UNKNOWN)
_ROWS = {
    "hour": tuple(f"{hour:02d}h–{hour + 1:02d}h" for hour in range(24)),
    "period": tuple(f"{hour:02d}h–{hour + HOURS:02d}h" for hour in range(0, 24, HOURS)),
    "side": ("Compra", "Venda"), "gradient": _SETTINGS, "trailing": _SETTINGS,
    "direct": ("A mercado", "Pendente", UNKNOWN),
    "target": ("Saída no alvo", "Alvo na entrada", "Desativado no preset", UNKNOWN),
    "stop_limit": ("Stop-limit", "Outro tipo de ordem", UNKNOWN), "pattern": (UNKNOWN,),
}
_ORDERS = {"buy", "sell", "buy limit", "sell limit", "buy stop", "sell stop", "buy stop limit", "sell stop limit"}


def _flag(params, *names):
    for name in names:
        if name not in params:
            continue
        value = str(params[name]).strip().lower()
        if value in {"true", "false"}:
            return value == "true"
        try:
            number = float(value)
        except ValueError:
            continue
        if math.isfinite(number) and number >= 0:
            return number > 0
    return None


def configuration(parameters, *, native):
    """Somente evidência pré-entrada que pode identificar uma rota executável."""
    trailing = _flag(parameters, "InpUseTrailing", "InpTrailingMode", "InpTrailAtrMult", "trailing_atr")
    gradient = _flag(parameters, "InpUseLinearGradient", "InpLinearGradient", "InpGradientLevels", "linear_gradient")
    target = _flag(parameters, "InpTakeProfitR", "InpTargetMult", "target_r", "fixed_target")
    order = _order(parameters.get("entry_order_type"))
    if not native:
        order = "market"  # o motor Python de backtest faz o fill de entrada na abertura
    return dict(gradient=gradient, trailing=trailing, target=target, order=order)


def _order(value):
    value = re.sub(r"[-_]+", " ", str(value or "").strip().lower())
    return value if value in _ORDERS | {"market"} else None


def _orders(report, symbol):
    """Vincula o tipo de ordem do relatório ao negócio de entrada."""
    orders, deals = {}, {}
    for raw in backtest._ROW.findall(report):
        fields = [backtest._TAG.sub("", cell).strip() for cell in backtest._CELL.findall(raw)]
        if len(fields) not in (11, 13) or not backtest._TIME.match(fields[0]) or fields[2] != symbol:
            continue
        ticket = fields[1]
        if not ticket.isdecimal():
            continue
        if len(fields) == 11:
            orders[ticket] = _order(fields[3]) if ticket not in orders else None
        elif fields[4].lower() == "in" and fields[3].lower() in {"buy", "sell"}:
            deals[ticket] = (fields[7], fields[0], fields[3]) if ticket not in deals else None
    return orders, deals


def _ledger_key(entry, exit_time, direction, pnl):
    if direction not in (-1, 1) or not math.isfinite(pnl):
        return None
    try:
        start, end = (datetime.fromisoformat(value.replace(".", "-", 2)) if isinstance(value, str) else value
                      for value in (entry, exit_time))
    except ValueError:
        return None
    if pd.isna(start) or pd.isna(end):
        return None
    return start, end, int(direction), round(pnl, 7)


def _native_observations(run, trades):
    """Liga CSV e ordens ao livro só quando a operação tem identidade inequívoca."""
    metrics = run["metrics"]
    proof = (metrics.get("data_quality") or {}).get("report_sha256")
    if trades.empty or not metrics.get("trades_csv"):
        return {}
    try:
        raw = mql.read_text(Path(metrics["trades_csv"]))
        report = mql.read_text(Path(metrics["report"])) if proof and metrics.get("report") else ""
    except (OSError, UnicodeError):
        return {}
    orders, deals = ({}, {})
    if proof and hashlib.sha256(report.encode("utf-8")).hexdigest() == proof:
        orders, deals = _orders(report, run["symbol"])
    keys = defaultdict(list)
    for trade in trades.itertuples():
        keys[_ledger_key(trade.entry_time, trade.exit_time, trade.direction, trade.pnl)].append(trade.seq)
    matched = defaultdict(list)
    for row in csv.DictReader(raw.splitlines(), delimiter=";"):
        if row.get("symbol") != run["symbol"]:
            continue
        direction = importers._direction(row.get("direction"))
        try:
            pnl = float(row.get("result") or "nan")
        except ValueError:
            continue
        key = _ledger_key(row.get("entry_time"), row.get("time"), direction, pnl)
        if key is not None and len(keys.get(key, ())) == 1:
            matched[key].append(row)
    result = {}
    for key, rows in matched.items():
        if len(rows) != 1:
            continue
        row = rows[0]
        native = deals.get(row.get("entry_deal"))
        order = None
        if native:
            ticket, stamp, side = native
            try:
                moment = datetime.fromisoformat(stamp.replace(".", "-", 2))
            except ValueError:
                continue
            if ticket == row.get("entry_order") and moment == key[0] and importers._direction(side) == key[2]:
                order = orders.get(ticket)
        result[keys[key][0]] = dict(order=order or _order(row.get("entry_order_type")),
                                   gradient=_flag(row, "linear_gradient_applied"),
                                   trailing=_flag(row, "trailing_stop_applied"))
    return result


def _setting(observed, configured):
    if observed is True:
        return "Aplicado"
    if observed is False:
        return "Configurado sem aplicação" if configured else "Não aplicado"
    return "Desativado no preset" if configured is False else UNKNOWN


def describe(run, trades, route, *, native):
    observed = _native_observations(run, trades) if native else {}
    features = {key: [] for key in (*OPERATIONAL, "exit")}
    for trade in trades.itertuples():
        entry = observed.get(trade.seq, {})
        order = entry.get("order") if native else route["order"]
        reason = str(getattr(trade, "exit_reason", None) or "").strip().casefold()
        profit_target = reason in {"tp", "target", "alvo"}
        target = getattr(trade, "target_price", None)
        trail_flag = getattr(trade, "trailing_stop_applied", None)
        gradient_flag = getattr(trade, "linear_gradient_applied", None)
        trail = (bool(trail_flag) if pd.notna(trail_flag) else
                 True if reason in {"trailing", "trailing_stop", "trail"} else entry.get("trailing"))
        gradient = bool(gradient_flag) if pd.notna(gradient_flag) else entry.get("gradient")
        features["gradient"].append(_setting(gradient, route["gradient"]))
        features["trailing"].append(_setting(trail, route["trailing"]))
        features["direct"].append(UNKNOWN if not order else
                                  "A mercado" if order in {"market", "buy", "sell"} else "Pendente")
        features["stop_limit"].append(UNKNOWN if not order else
                                      "Stop-limit" if order.endswith("stop limit") else "Outro tipo de ordem")
        features["target"].append("Saída no alvo" if profit_target else
                                  "Alvo na entrada" if pd.notna(target) and target > 0 else
                                  _setting(None, route["target"]))
        features["exit"].append(reason or UNKNOWN)
    return features


def _labels(frame):
    hours = frame["entry_time"].dt.hour
    first_hour = hours // HOURS * HOURS
    return frame.assign(
        day=frame["entry_time"].dt.dayofweek,
        hour=hours.map(lambda hour: f"{hour:02d}h–{hour + 1:02d}h"),
        period=first_hour.map(lambda hour: f"{hour:02d}h–{hour + HOURS:02d}h"),
        side=frame["direction"].map({1: "Compra", -1: "Venda"}),
        pattern=frame["entry_pattern"].fillna(UNKNOWN).replace("", UNKNOWN),
    )


def _cells(frame, axis, minimum):
    # Cada célula elege um único run antes da reserva; a reserva mede sempre o mesmo run.
    # Nenhuma soma agrega operações de estratégias alternativas como se fossem uma carteira.
    columns = ["day", axis, "run_id", "segment"]
    samples = pd.concat((frame, frame.assign(day=-1)), ignore_index=True)
    samples["win"] = samples["pnl"].gt(0)
    summary = samples.groupby(columns, sort=False, observed=True).agg(
        n=("pnl", "size"), net=("pnl", "sum"), wins=("win", "sum"))
    by_cell = defaultdict(dict)
    for (day, value, run_id, segment), (count, pnl, wins) in summary.iterrows():
        by_cell[int(day), value].setdefault(run_id, {})[segment] = dict(n=int(count), net=float(pnl), wins=int(wins))
    result = []
    zero = dict(n=0, net=0., wins=0)
    for (day, value), runs in sorted(by_cell.items()):
        def supported(run_id):
            return all(row["n"] >= minimum and row["net"] > 0
                       for row in (runs[run_id].get(name, zero) for name in ("search", "validation")))

        def rank(run_id):
            search = runs[run_id].get("search", zero)
            return (not supported(run_id), search["n"] < minimum, search["n"] == 0, -search["net"], -search["n"], run_id)

        leader = min(runs, key=rank)
        measures = runs[leader]
        search = measures.get("search", zero)
        # Uma célula vista apenas fora da procura tem cobertura, mas nenhum vencedor selecionável.
        if not search["n"]:
            result.append(dict(day=day, value=value, run_id=None, measures={}, supported=False))
            continue
        holdout = measures.get("holdout", zero)
        validation = measures.get("validation", zero)
        full = {field: sum(row[field] for row in measures.values()) for field in zero}
        result.append(dict(day=day, value=value, run_id=leader, supported=supported(leader),
            measures=dict(zip(PERIODS, (full, search, validation, holdout), strict=True))))
    return result


def build(candidates, trades, minimum):
    frame = pd.concat(trades, ignore_index=True)
    options = {item["run_id"]: item for item in candidates}
    labels = {item["configuration_id"]: item["configuration"] for item in candidates}
    base_values = dict(_ROWS, robot=tuple(item["robot"] for item in candidates),
                       timeframe=tuple(item["timeframe"] for item in candidates), preset=tuple(labels))
    frame = _labels(frame).assign(
        robot=frame["run_id"].map(lambda run_id: options[run_id]["robot"]),
        timeframe=frame["run_id"].map(lambda run_id: options[run_id]["timeframe"]),
        preset=frame["run_id"].map(lambda run_id: options[run_id]["configuration_id"]),
    )
    output = {}
    for axis in AXES:
        cells = _cells(frame, axis, minimum)
        values = set(base_values.get(axis, ())) | {cell["value"] for cell in cells}
        if axis == "timeframe":
            ordered = sorted(values, key=lambda val: timeframes.parse_local(val).minutes)
        else:
            ordered = sorted(values, key=lambda val: (val == UNKNOWN, labels.get(val, val).casefold(), val))
        output[axis] = dict(cells=cells, values=ordered)
        if axis == "preset":
            output[axis]["labels"] = labels
    return output
