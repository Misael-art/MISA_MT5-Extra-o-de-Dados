"""Descritores de ensaios gravados. Nunca completar uma ficha antiga com o preset de hoje."""
from __future__ import annotations

import csv
import hashlib
import io
import json
import math
from datetime import datetime, timezone
from pathlib import Path

from sqlalchemy import inspect, text

from mt5_extracao.composition.gradient_options import LABELS
from mt5_extracao.composition.ultra_gradients import LABELS as GRADIENTS
from .comparison_stats import MOMENTS, day, event, require

UNKNOWN = "Sem registro"
INVALID = (ValueError, KeyError, TypeError, AttributeError, OverflowError, OSError, csv.Error)


def folder(config_path):
    config = Path(config_path).resolve().parent
    return (config.parent if config.name == "config" else config) / "exports" / "comparacoes"


def _method(slot, module):
    mode = module["mode"]
    title = LABELS[slot].get(mode, mode)
    params = module.get("params", {})
    if mode == "session_v1" and "start_minute" in params and "end_minute" in params:
        def hm(v):
            return f"{v//60:02}:{v%60:02}"
        return f'{title} {hm(params["start_minute"])}–{hm(params["end_minute"])}'
    for key, unit in (("minutes", "min"), ("seconds", "s"), ("max_seconds", "s"), ("target_r", "R"),
                      ("distance_points", "pt"), ("target_points", "pt"), ("threshold", "")):
        if type(params.get(key)) in (int, float):
            return f"{title} · {params[key]:g} {unit}".rstrip()
    return title


def _axes(c, gradient=None):
    control = (c.get("entry") or {}).get("mode")
    entry = [_method("entry", c["entry"])] if control else []
    if gradient:
        label = "Gradiente " + GRADIENTS[gradient] if gradient in GRADIENTS else gradient
        entry.insert(0, "Entrada única" if gradient == "entrada_unica" else label)
    elif control:
        entry.insert(0, "Entrada única")
    exits = [_method(slot, c[slot]) for slot in ("profit_exit", "protection", "partial_exit_plan", "conditional_policy")
             if c.get(slot) and c[slot]["mode"] != "disabled"]
    filters = [_method("filters", f) for f in c.get("filters", []) if f["mode"] != "disabled"]
    if "filters" in c and not filters:
        filters.append("Sem filtro adicional")
    moment = {"market_next_open": "next", "market_on_signal": "signal", "market_on_close": "close",
              "stop": "touch", "limit": "touch", "stop_limit": "touch"}.get(control, "unknown")
    return dict(entry=entry, exit=exits, filters=filters, moment=moment)


def descriptor(key, source, name, robot, symbol, timeframe, start, end, count, currency, *,
               preset=None, net=None, entry=None, exit=None, filters=None, moment="unknown", note=""):
    require(type(count) is int and count >= 0 and moment in MOMENTS and day(start) <= day(end))
    require(net is None or (type(net) in (int, float) and math.isfinite(net)))
    axes = dict(entry=entry or [UNKNOWN], exit=exit or [UNKNOWN], filters=filters or [UNKNOWN])
    for axis in axes.values():
        require(isinstance(axis, list) and len(axis) <= 40 and
                all(type(v) is str and 0 < len(v) <= 300 for v in axis))
    require(all(isinstance(s, str) and 0 < len(s) <= 500 for s in (name, robot, symbol, timeframe)))
    require(all(v is None or (isinstance(v, str) and len(v) <= 500) for v in (currency, preset, note)))
    return dict(id=key, source=source, name=name, robot=robot, symbol=symbol, timeframe=timeframe,
                start=day(start).isoformat(), end=day(end).isoformat(), count=count, currency=currency or UNKNOWN,
                preset=preset or UNKNOWN, moment=moment, note=note, net=net, **axes)


def _robot(r):
    m = json.loads(r["metrics_json"])
    c = m.get("composition") or {}
    grade = (c.get("bar_policy") or {}).get("gradient") or m.get("gradient") or {}
    axes = _axes(c, grade.get("mode"))
    ctx = m.get("comparison_context") or {}
    method = m.get("method") or {}
    next_open = str(method.get("Execução", "")).startswith("Sinal no fechamento, entrada a mercado na abertura seguinte.")
    if axes["moment"] == "unknown" and (m.get("signal_model") == "closed_bars_next_open" or next_open):
        axes["moment"] = "next"
        axes["entry"].append(LABELS["entry"]["market_next_open"])
    if not axes["exit"] and method.get("Saída"):
        axes["exit"].append(str(method["Saída"])[:300])
    if method.get("Condição"):
        axes["filters"].append(str(method["Condição"])[:300])
    spec = (m.get("backtest_scope") or {}).get("preset_identity") or {}
    preset = spec.get("label") or spec.get("id") or m.get("preset_id")
    if not preset and m.get("composition_hash"):
        preset = "Composição · " + str(m["composition_hash"])[:12]
    if preset and spec.get("revision") is not None:
        preset += " · r" + str(spec["revision"])
    if preset and spec.get("content_hash"):
        preset += " · " + spec["content_hash"][:10]
    name = m.get("method_variant") or r["robot_key"].split(":")[-1].replace("_", " ")
    return descriptor("book:"+r["run_id"], "Python" if r["source"] == "backtest" else "Tester MT5",
                      name, r["robot_key"], r["symbol"], r["timeframe"], r["data_start"], r["data_end"],
                      m["trades"], m.get("currency") or ctx.get("currency"), preset=preset, net=m.get("net_profit"),
                      note="Confira contrato e custos no livro." if not m.get("spec_known") else "", **axes)


def _individual(r):
    payload = json.loads(r["result_json"])
    if "robot_run_id" in payload:
        return
    m = payload["metrics"]
    item = descriptor("one:"+r["id"], "Individual", payload["strategy"], "python:"+payload["strategy"],
                      payload["symbol"], payload["timeframe"], payload["data_start"], payload["data_end"],
                      m["trades"], m.get("currency"), net=m.get("net_profit"), moment="next",
                      note="Resultado individual em barras.")
    yield item, payload["view"]


def portfolio_series(db, config, item):
    """Reconstituir os encerramentos na ordem dos negócios do recibo, inclusive parciais."""
    from mt5_extracao.robots import ultra_attempts
    from mt5_extracao.laboratory import portfolio_attribution, ultra_diagnostic
    receipt = ultra_attempts.evidence(db, config, item)
    plan = receipt["preset"]["policy"]
    require(item["state"] == "verified" and receipt["status"] == "portfolio_matches"
            and receipt["mode"] == "portfolio" and not receipt["comparison"]["issues"]
            and item["result"]["currency"] == receipt["account_currency"])
    rows, _ = portfolio_attribution._native(receipt)
    cycles = [[r["exit_msc"], r["side"], r["net"]] for r in rows]
    key = "ultra:" + item["attempt"] + ":portfolio"
    info = descriptor(key, "Ultra Preset", "Carteira · " + item["plan"][:12], "Ultra Preset",
                      plan["symbol"], plan["timeframe"], ultra_diagnostic._day(plan["start_msc"]),
                      ultra_diagnostic._day(plan["end_msc"]-1), len(cycles), receipt["account_currency"],
                      preset="Ultra · " + item["plan"][:16], net=sum(c[2] for c in cycles)/100,
                      note="Carteira DEMO · posições encerradas com custos do Tester.")
    return info, dict(closed_cycles=cycles)


def _ultra(r, db=None, config=None):
    from mt5_extracao.robots import ultra_attempts
    attempt = ultra_attempts._decode(r)
    if attempt.get("state") == "verified" and config is not None:
        yield portfolio_series(db, config, attempt)
        return
    report = (attempt.get("result") or {}).get("cycle_report")
    if not report:
        return
    date = datetime.fromtimestamp(report["start"]/1000, timezone.utc).date()
    for row in report["rows"]:
        axes = _axes(row.get("rules") or {}, row["mode"])
        if report.get("entry_window") == "weekdays_09_17":
            axes["filters"].append("Seg–sex · 09h–17h")
        elif report.get("entry_window") == "all":
            axes["filters"].append("Sem filtro de horário")
        key = f'ultra:{attempt["attempt"]}:{row["owner"]}'
        yield descriptor(key, "Ultra Preset", row["strategy"], row["strategy"], report["symbol"],
                         report["timeframe"], date, date, row["cycles"], report["currency"],
                         preset="Ultra · "+row["preset"][:16], net=row["net"]/100, **axes,
                         note="Diagnóstico DEMO com custos estimados."), row


def _local(path):
    require(not path.is_symlink() and path.is_file() and path.stat().st_size <= 8_000_000)
    raw = path.read_bytes()
    payload = json.loads(raw)
    require(payload["format"] == "mt5x-comparison/1" and len(payload["runs"]) <= 100)
    prefix = "file:"+hashlib.sha256(raw).hexdigest()
    for i, record in enumerate(payload["runs"]):
        data = record["cycles"]
        require(type(data) is list and len(data) <= 50000)
        yield descriptor(f"{prefix}:{i}", "Pesquisa local", count=len(data), **record["info"]), data


def sources(db, config_path, keys=None, config=None):
    """Leitura incremental, sem carregar séries de preços nem devolver caminhos da máquina."""
    directory = folder(config_path)
    if directory.is_dir() and not directory.is_symlink():
        for p in sorted(directory.glob("*.mt5cmp.json")):
            try:
                yield from _local(p)
            except INVALID:
                yield None, None
    with db.engine.connect() as conn:
        inspector = inspect(conn)
        for table, prefix, fields, column, order, parse in (
            ("_plus_ultra_attempts", "ultra", "*", "attempt", "created", lambda r: _ultra(r, db, config)),
            ("_robot_runs", "book", "run_id,robot_key,symbol,timeframe,data_start,data_end,source,metrics_json",
             "run_id", "created_at", lambda r: [(_robot(r), None)]),
            ("_plus_individual_results", "one", "id,result_json", "id", "created", _individual),
        ):
            ids = [k.split(":")[1] for k in keys or [] if k.startswith(prefix+":")]
            if (keys and not ids) or not inspector.has_table(table):
                continue
            clauses, params = [], {}
            if table == "_robot_runs":
                clauses.append("source IN ('backtest','strategy tester')")
            if ids:
                params = {f"v{i}": value for i, value in enumerate(ids)}
                clauses.append(column+" IN ("+",".join(":"+k for k in params)+")")
            where = " WHERE "+" AND ".join(clauses) if clauses else ""
            query = text(f"SELECT {fields} FROM {table}{where} ORDER BY {order} DESC, {column} DESC")
            result = conn.execution_options(yield_per=20).execute(query, params)
            for row in result.mappings():
                try:
                    yield from parse(row)
                except INVALID:
                    yield None, None


def events(db, item, data):
    kind, key, *_ = item["id"].split(":")
    if kind == "book":
        from mt5_extracao.trade_analytics import ledger
        frame = ledger.load(db, run_id=key)
        return [event(t.exit_time, int(t.direction), t.pnl) for t in frame.sort_values("seq").itertuples()]
    if kind == "one":
        rows = data["trades"]
        if len(rows) != item["count"]:
            rows = csv.DictReader(io.StringIO(data["trades_csv"]))
        return [event(t["exit_time"], int(t["direction"]), float(t["pnl"])) for t in rows]
    if kind == "ultra":
        return [event(datetime.fromtimestamp(ms/1000, timezone.utc), side, net/100)
                for ms, side, net in data["closed_cycles"]]
    return [event(**row) for row in data]
