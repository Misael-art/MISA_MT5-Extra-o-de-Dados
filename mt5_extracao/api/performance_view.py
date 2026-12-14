"""Performance da conta no MT5 Plus (§11.5): o recorte dos fatos nativos gravados, em leitura.

Os números são os de ``collector.projection`` (operações por ``position_id``, métricas de ``trade_analytics.stats`` com
``METRIC_VERSION``); esta camada só lê os filtros da tela e acrescenta o resultado do dia do servidor (o mesmo relógio
de Operar, ``[APP] broker_utc_offset``). A tela não recalcula nada (INV-9). Nada aqui envia, altera ou cancela ordens.
"""
import time

from .studies import StudyError

MAX_OPERATIONS = 500


def _ints(raw: str) -> set:
    return {int(v) for v in raw.split(",") if v.strip().lstrip("-").isdigit()}


def _texts(raw: str) -> set:
    return {v.strip() for v in raw.split(",") if v.strip()}


def performance(config, facts: dict, days: int = 0, magic: str = "", symbol: str = "", origin: str = "",
                now=None) -> dict:
    from mt5_extracao.collector import projection
    from .operate_view import server_day_start
    ops = projection.operations(facts["deals"])
    start = int(time.time() if now is None else now) - days * 86400 if days else None
    magics, symbols = _ints(magic) or None, _texts(symbol) or None
    try:
        data = projection.performance(ops, start=start, magics=magics, symbols=symbols, origin=origin or None)
    except ValueError as error:
        raise StudyError("parametro_invalido", str(error), 400)
    day_start, offset = server_day_start(config, now)
    today = projection.server_date(day_start)
    day = next((d for d in data["daily"] if d["date"] == today), None)
    ranking = data["ranking"]
    data["operations_total"] = len(data["operations"])
    data["operations"] = data["operations"][:MAX_OPERATIONS]
    data.update({
        "account": facts["account"], "deals": len(facts["deals"]),
        "cash_flows": projection.cash_flows(facts["deals"])[-50:],
        "filters": {"days": days, "magic": sorted(magics) if magics else [], "symbol": sorted(symbols) if symbols else [],
                    "origin": origin or None},
        "magics": sorted({o["magic"] for o in ops}), "symbols": sorted({o["symbol"] for o in ops if o["symbol"]}),
        "cards": {"best": ranking[0] if ranking else None, "worst": ranking[-1] if len(ranking) > 1 else None,
                  "open": len(data["open"]), "today": {"date": today, "net": day["net"] if day else 0.0,
                                                       "n": day["n"] if day else 0},
                  "drawdown_current_money": data["summary"].get("drawdown_current_money", 0.0),
                  "broker_utc_offset": offset}})
    if facts.get("last_sync") is not None:
        data["last_sync"] = facts["last_sync"]
    if facts.get("revisions") is not None:
        data["fact_revisions"] = facts["revisions"]
    return data
