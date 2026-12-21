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


def daily_observations(window, facts, daily, incomplete):
    """Distingue o sinal observado da evidência de cobertura, sem preencher o líquido dos dias ausentes."""
    receipt = facts.get("last_sync") or {}
    verified = None
    if receipt and window["offset"] is not None:
        try:
            def server_second(value):
                stamp = dt.datetime.fromisoformat(value)
                if stamp.tzinfo is None:
                    stamp = stamp.replace(tzinfo=dt.timezone.utc)
                return int(stamp.timestamp() + window["offset"] * 3600)
            # A janela de coleta inclui margem futura. A observação real limita o que podemos afirmar.
            verified = (server_second(receipt["window"]["from"]),
                        min(server_second(receipt["window"]["to"]), server_second(receipt["observed_at_utc"])))
        except (KeyError, ValueError, OverflowError, TypeError):
            pass
    partial = receipt.get("state") not in ("ok", "vazio") or incomplete or (facts.get("revisions") or {}).get("pending")
    values = {d["date"]: d for d in daily}
    start = window["start"] if window["start"] is not None else window["first"]
    end = window["end"] if window["end"] is not None else window["last"]
    dates = set(values)
    if start is not None and end is not None:
        # Limita a expansão dos dias vazios em bases de muitas décadas, mantendo todos os fechamentos.
        for midnight in range(max(start // 86400, end // 86400 - 3659) * 86400, end + 1, 86400):
            dates.add(dt.datetime.fromtimestamp(midnight, dt.timezone.utc).date().isoformat())
    out = []
    for date in sorted(dates):
        day = values.get(date)
        midnight = int(dt.datetime.fromisoformat(date).replace(tzinfo=dt.timezone.utc).timestamp())
        covered = verified and verified[0] <= midnight and verified[1] >= midnight + 86399
        overlap = verified and verified[0] < midnight + 86400 and verified[1] >= midnight
        cut = window["start"] is not None and (window["start"] > midnight or window["end"] < midnight + 86399)
        if covered and not partial and not cut:
            coverage = "consultado"
        elif overlap or receipt.get("state") == "parcial" or incomplete or (facts.get("revisions") or {}).get("pending"):
            coverage = "parcial"
        else:
            coverage = "desconhecida"
        if day:
            state = "positivo" if day["net"] > 0 else "negativo" if day["net"] < 0 else "zerado"
        else:
            state = {"consultado": "sem_operacao", "parcial": "incompleto", "desconhecida": "sem_dados"}[coverage]
        out.append({"date": date, "state": state, "coverage": coverage})
    return out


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
    data["account_currency"] = facts.get("account_currency")
    if not export:
        data["observations"] = daily_observations(window, facts, data["daily"], data["incomplete_count"])
    summary = data["summary"]
    data["costs_reversed_gain"] = bool(summary["n"] and summary["gross"] > 0 > summary["net"])
    data["decided"] = summary.get("wins", 0) + summary.get("losses", 0)
    data["distribution"] = [{"key": key, "count": summary.get(key, 0),
                             "share": summary.get(key, 0) / summary["n"] if summary["n"] else None}
                            for key in ("wins", "losses", "zeros")]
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


# ENUM_DEAL_REASON do último negócio da posição. Independente do magic de atribuição.
# https://www.mql5.com/en/docs/constants/tradingconstants/dealproperties
EXIT_REASONS = {
    0: "Terminal de computador", 1: "Aplicativo móvel", 2: "Plataforma web", 3: "Expert ou script",
    4: "Stop Loss", 5: "Take Profit", 6: "Stop Out", 7: "Rollover", 8: "Margem de variação",
    9: "Desdobramento", 10: "Evento corporativo",
}


def position_detail(db, facts, data, position_id):
    """Consulta pontual sobre operações já filtradas. A ausência de trajetória nunca vira excursão zero."""
    from mt5_extracao.collector.projection import CLOSED
    op = next((item for item in data["operations"] if item["position_id"] == position_id), None)
    if op is None:
        raise StudyError("fora_do_recorte", "Posição ausente neste recorte da conta.", 404)
    reason = None
    if op["status"] == CLOSED:
        last = next(item for item in facts["deals"] if item["ticket"] == op["deals"][-1])
        reason = last.get("reason")
    result = {"position_id": position_id, "exit_reason": reason,
              "reason_label": EXIT_REASONS.get(reason, "Código não reconhecido" if reason is not None else "Sem registro"),
              "status": "unavailable", "mfe_observed": None, "mae_observed": None}
    if op["status"] != CLOSED:
        result["message"] = ("Posição aberta. A observação está em andamento." if op["status"] == "aberta"
                             else "Posição incompleta. Confira os negócios e as revisões.")
    elif op["reversal"] or len(op["deals"]) != 2:
        result["message"] = "A posição exige uma trajetória por perna ou por volume executado."
    elif op["side"] != "compra":
        result["message"] = "Vendas exigem Ask observado. As barras Bid disponíveis não permitem reconstruir o Ask."
    elif op["entry_price"] is None or op["exit_price"] is None:
        result["message"] = "Falta o preço de execução da entrada ou da saída."
    else:
        result.update(_account_path(db, data, op))
    return result


def _account_path(db, data, op):
    from sqlalchemy import inspect
    from sqlalchemy.exc import SQLAlchemyError
    from mt5_extracao.analytics import datasets
    from mt5_extracao.trade_analytics.trajectories.clocks import Clock
    from mt5_extracao.trade_analytics.trajectories.paths import reconstruct
    server, offset = data["account"]["server"], data["window"]["offset"]
    clock_info = db.time_context()
    if offset is None or clock_info["broker_utc_offset"] != offset:
        return {"message": "Confira o deslocamento UTC fixo da base e da conta antes de comparar os horários."}
    try:
        entry, exit_at = (dt.datetime.fromtimestamp(op[key], dt.timezone.utc).replace(tzinfo=None)
                          for key in ("entry_time", "exit_time"))
        with db.engine.connect() as conn:
            origin = (datasets.identity(db, connection=conn)
                      if inspect(conn).has_table("_dataset_origin") else {})
            if origin.get("provider") != "mt5" or origin.get("server") != server:
                return {"message": "Faltam barras M1 com origem MT5 declarada para o mesmo servidor."}
            bars = db.load_ohlcv(op["symbol"], "1 minuto", start=entry, end=exit_at, connection=conn, limit=10001)
            if len(bars) > 10000:
                return {"message": "Esta trajetória excede o limite de 10.000 barras por consulta."}
            if bars.empty:
                return {"message": "Sem barras M1 do ativo no intervalo da posição."}
            name = db.find_table_for_symbol(op["symbol"], "1 minuto", connection=conn)
            if not db.matches_bar_receipts(conn, name, bars, provider="mt5", server=server):
                return {"message": "As barras M1 não têm recibos inequívocos do MT5 deste servidor."}
        trade = {"run_id": data["operations_digest"], "source": "mt5", "seq": op["position_id"],
                 "symbol": op["symbol"], "timeframe": "M1", "entry_price": op["entry_price"], "direction": 1,
                 "entry_time": entry, "exit_time": exit_at, "exit_price": op["exit_price"]}
        path = reconstruct(trade, clock=Clock("broker", offset), bars=bars)
    except (KeyError, ValueError, OverflowError, SQLAlchemyError):
        return {"message": "Não foi possível validar a origem, os horários e os preços das barras M1."}
    if (path["status"] != "observed" or path["coverage_state"] != "observed_only"
            or not path["complete_bars"] or "invalid_or_missing_bar" in path["limitations"]):
        return {"message": "Sem barras M1 completas e válidas dentro da operação."}
    return {key: path[key] for key in ("status", "unit", "coverage_state", "complete_bars", "mfe_observed",
                                       "mae_observed", "mfe_time", "mae_time", "limitations", "schema_version")}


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
