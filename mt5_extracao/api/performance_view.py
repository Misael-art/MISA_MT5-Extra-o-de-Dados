"""Performance da conta no MT5 Plus (§11.5): o recorte dos fatos nativos gravados, em leitura.

Os números são os de ``collector.projection`` (operações por ``position_id``, métricas de ``trade_analytics.stats`` com
``METRIC_VERSION``); esta camada só lê os filtros da tela e acrescenta o resultado do dia do servidor (o mesmo relógio
de Operar, ``[APP] broker_utc_offset``). A tela não recalcula nada (INV-9). Nada aqui envia, altera ou cancela ordens.
"""
import csv
import datetime as dt
import hashlib
import io
import json
import re
import time

from .studies import StudyError

MAX_OPERATIONS = 500


def _label_magics(facts, data, group, field):
    # Apenas apresentação. O digest e o CSV continuam vinculados às operações originais.
    tags = data["magic_tags"] = facts.get("magic_tags", {})
    for row in data.get(group, ()):
        magic = str(row[field])
        label = tags.get(magic, {}).get("label")
        if label:
            row["label"] = f"{label} ({magic})" if magic != "0" else f"{label} (manual, magic 0)"


def _ints(raw: str) -> set:
    if raw == "":
        return set()
    parts = [v.strip() for v in raw.split(",")]
    if any(not re.fullmatch(r"-?[0-9]+", v) for v in parts):
        raise StudyError("parametro_invalido", "Filtro de magic inválido. Use inteiros separados por vírgula.", 400)
    return {int(v) for v in parts}


def _texts(raw: str) -> set:
    return {v.strip() for v in raw.split(",") if v.strip()}


PERIODS = {"today": "Hoje", "24h": "Últimas 24 horas", "7": "Últimos 7 dias", "30": "Últimos 30 dias",
           "year": "Ano até hoje", "365": "Últimos 365 dias", "0": "Todo o histórico"}


def observation_window(config, deals, *, period="", days=0, now=None):
    """Limites inclusivos no mesmo relógio dos deals. A base completa preserva inclusive datas futuras de replay."""
    from .operate_view import server_day_start
    if period and (period not in PERIODS or days):
        raise StudyError("parametro_invalido", "Escolha um período válido ou uma quantidade de dias.", 400)
    instant = time.time() if now is None else now
    midnight, offset = server_day_start(config, instant)
    current = int(instant + (offset or 0) * 3600)
    key = period or ("24h" if days == 1 else str(days))
    if key == "today":
        start = midnight
    elif key == "year":
        day = dt.datetime.fromtimestamp(midnight, dt.timezone.utc)
        start = int(day.replace(month=1, day=1).timestamp())
    elif key == "0":
        start = None
    else:
        start = current - (1 if key == "24h" else int(key)) * 86400
    observed = [row["time"] for row in deals if row.get("time") is not None]
    return {"period": key, "label": PERIODS.get(key, f"Últimos {days} dias"), "offset": offset,
            "today": midnight, "start": start, "end": current if start is not None else None,
            "first": min(observed, default=None), "last": max(observed, default=None)}


def revision(account, window, magics, symbols, origin, operations):
    """Vincula os filtros e todas as linhas antes da redução visual. O relógio móvel sozinho não invalida o CSV."""
    digest = hashlib.sha256(json.dumps([account, window["period"], window["offset"], sorted(magics or ()),
                                       sorted(symbols or ()), origin], sort_keys=True).encode())
    for row in operations:
        digest.update(json.dumps(row, sort_keys=True, separators=(",", ":")).encode())
    return digest.hexdigest()


def performance(config, facts: dict, days: int = 0, magic: str = "", symbol: str = "", origin: str = "",
                now=None, *, export=False, period="") -> dict:
    from mt5_extracao.collector import projection
    ops = projection.operations(facts["deals"])
    window = observation_window(config, facts["deals"], period=period, days=days, now=now)
    magics, symbols = _ints(magic) or None, _texts(symbol) or None
    try:
        data = projection.performance(ops, start=window["start"], end=window["end"], magics=magics,
                                      symbols=symbols, origin=origin or None)
    except ValueError as error:
        raise StudyError("parametro_invalido", str(error), 400)
    data["window"] = window
    if not data["summary"]["n"]:
        data["summary"].update(drawdown_current_money=None, drawdown_trade_money=None)
    today = projection.server_date(window["today"])
    day = next((d for d in data["daily"] if d["date"] == today), None)
    _label_magics(facts, data, "ranking", "magic")
    ranking = data["ranking"]
    data["operations_total"] = len(data["operations"])
    data["operations_digest"] = revision(facts["account"], window, magics, symbols, origin, data["operations"])
    if not export:
        data["operations"] = data["operations"][:MAX_OPERATIONS]
    data.update({
        "account": facts["account"], "deals": len(facts["deals"]),
        "cash_flows": projection.cash_flows(facts["deals"])[-50:],
        "filters": {"days": days, "magic": sorted(magics) if magics else [], "symbol": sorted(symbols) if symbols else [],
                    "origin": origin or None},
        "magics": sorted({m for o in ops for m in o["magics"]}), "symbols": sorted({o["symbol"] for o in ops if o["symbol"]}),
        "cards": {"best": ranking[0] if ranking else None, "worst": ranking[-1] if len(ranking) > 1 else None,
                  "open": len(data["open"]), "today": {"date": today, "net": day["net"] if day else None,
                                                       "n": day["n"] if day else 0},
                  "drawdown_current_money": data["summary"].get("drawdown_current_money", 0.0),
                  "broker_utc_offset": window["offset"]}})
    if facts.get("last_sync") is not None:
        data["last_sync"] = facts["last_sync"]
    if facts.get("revisions") is not None:
        data["fact_revisions"] = facts["revisions"]
    return data


def _chart_curve(points, limit):
    """Conserva a última saída por segundo como no gráfico, depois extremos em ordem temporal."""
    if len(points) <= limit:
        return points
    timeline = list({point["time"]: point for point in points}.values())
    if len(timeline) <= limit:
        return timeline
    groups = (limit - 2) // 2
    result = [timeline[0]]
    for i in range(groups):
        start = 1 + i * (len(timeline) - 2) // groups
        end = 1 + (i + 1) * (len(timeline) - 2) // groups
        bucket = timeline[start:end]
        low = min(bucket, key=lambda p: p["value"])
        high = max(bucket, key=lambda p: p["value"])
        if low is high:
            result.append(low)
        else:
            result.extend((low, high) if low["time"] < high["time"] else (high, low))
    result.append(timeline[-1])
    return result


def chart_view(data, limit):
    """Só reduz a geometria fornecida à tela. Preserva a projeção integral para os demais consumidores."""
    curve = _chart_curve(data["curve"], limit)
    groups = [{**group, "points": _chart_curve(group["points"], limit)} for group in data["curves_by_magic"]]
    reduced = len(curve) < len(data["curve"]) or any(
        len(group["points"]) < len(original["points"])
        for group, original in zip(groups, data["curves_by_magic"], strict=True))
    return {**data, "curve": curve, "curves_by_magic": groups, "chart_points": limit, "chart_reduced": reduced}


def operations_csv(rows):
    """Entrega em blocos sem materializar uma segunda cópia da tabela."""
    def stamp(epoch):
        if not epoch:
            return "—"
        return dt.datetime.fromtimestamp(epoch, dt.timezone.utc).strftime("%d/%m/%Y %H:%M:%S")

    def cell(value):
        if isinstance(value, str) and value.lstrip().startswith(("=", "+", "-", "@")):
            return "'" + value
        return value

    out = io.StringIO()
    out.write(chr(0xfeff))
    writer = csv.writer(out, delimiter=";")
    writer.writerow(("Posição", "Ativo", "Lado", "Magic", "Volume", "Entrada (servidor)", "Saída (servidor)",
                     "Duração", "Bruto", "Custos", "Líquido", "Deals", "Estado", "Obs."))
    for row in rows:
        notes = [reason["message"] for reason in row["reasons"]]
        if row["reversal"]:
            notes.insert(0, f"reversão ({row['legs']} pernas)")
        identifiers = ", ".join(map(str, row["magics"]))
        writer.writerow((row["position_id"], cell(row["symbol"]), row["side"], identifiers, row["volume"],
                         stamp(row["entry_time"]), stamp(row["exit_time"]) if row["exit_time"] else "aberta",
                         row["duration_s"], row["gross"], row["costs"], row["net"], ", ".join(map(str, row["deals"])),
                         row["status"] + (" (saída parcial)" if row["partial"] else ""), cell("; ".join(notes))))
        if out.tell() >= 65536:
            yield out.getvalue()
            out.seek(0)
            out.truncate()
    if out.tell():
        yield out.getvalue()
