"""Calendário de resultados no MT5 Plus (§11.6, MP-CAL-01/02), em leitura.

Os números vêm de ``collector.projection.calendar`` e ``calendar_day`` sobre os fatos nativos gravados, com o mesmo
recorte de Performance (origem manual × automático, magics e ativos, ``projection.select``). O agrupamento é declarado:
pela saída (padrão) ou pela entrada. O dia é a data do ``time`` do deal no relógio do servidor como o MT5 grava; a
sessão do instrumento não é usada (``projection.CLOCK``). Nada aqui envia, altera ou cancela ordens.
"""
import re

from .performance_view import (_ints, _label_magics, _texts, daily_observations, observation_window,
                               revision as scope_revision)
from .studies import StudyError

DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _selected(facts, magic, symbol, origin):
    from mt5_extracao.collector import projection
    ops = projection.operations(facts["deals"])
    try:
        selected = projection.select(ops, magics=_ints(magic) or None, symbols=_texts(symbol) or None,
                                     origin=origin or None)
    except ValueError as error:
        raise StudyError("parametro_invalido", str(error), 400)
    return ops, selected


def _filters(magic, symbol, origin, grouping):
    return {"magic": sorted(_ints(magic)), "symbol": sorted(_texts(symbol)), "origin": origin or None,
            "grouping": grouping}


def _scope(config, facts, selected, filters, period, now):
    from mt5_extracao.collector import projection
    window = observation_window(config, facts["deals"], period=period, now=now)
    rows = projection.select(selected, start=window["start"], end=window["end"])
    # Uma alteração em uma data de referência também exige reler a grade antes de detalhá-la.
    digest = scope_revision(facts["account"], window, filters["magic"], filters["symbol"],
                            [filters["origin"], filters["grouping"], [r["position_id"] for r in rows]], selected)
    return rows, window, digest


def calendar(facts: dict, magic: str = "", symbol: str = "", origin: str = "", grouping: str = "saída",
             *, config=None, period="", now=None) -> dict:
    from mt5_extracao.collector import projection
    ops, selected = _selected(facts, magic, symbol, origin)
    filters = _filters(magic, symbol, origin, grouping)
    try:
        data = projection.calendar(selected, grouping)
    except ValueError as error:
        raise StudyError("parametro_invalido", str(error), 400)
    if period:
        rows, window, digest = _scope(config, facts, selected, filters, period, now)
        summary = projection.performance(rows)
        days = summary["daily"] if grouping == "saída" else projection.calendar(rows, grouping)["days"]
        key = scope_revision(facts["account"], window, filters["magic"], filters["symbol"], origin, summary["operations"])
        if grouping == "saída":
            data["observations"] = daily_observations(window, facts, days, summary["incomplete_count"])
        data.update(window=window, deals=len(facts["deals"]), revision=digest, operations_digest=key,
                    account_currency=facts.get("account_currency"),
                    selection={"n": summary["summary"]["n"], "net": summary["summary"].get("net"),
                               "costs": summary["summary"]["costs"] if summary["summary"]["n"] else None,
                               "days": days, "open": len(summary["open"]), "incomplete": summary["incomplete_count"]})
        for bucket in data["months"] + data["years"]:
            bucket["zero_days"] = bucket["days"] - bucket["positive_days"] - bucket["negative_days"]
    _label_magics(facts, data, "by_magic", "key")
    data.update({"account": facts["account"], "filters": filters,
                 "magics": sorted({m for o in ops for m in o["magics"]}), "symbols": sorted({o["symbol"] for o in ops if o["symbol"]})})
    if facts.get("last_sync") is not None:
        data["last_sync"] = facts["last_sync"]
    if facts.get("revisions") is not None:
        data["fact_revisions"] = facts["revisions"]
    return data


def day(facts: dict, date: str, magic: str = "", symbol: str = "", origin: str = "", grouping: str = "saída",
        *, config=None, period="", now=None, revision="", reference=False) -> dict:
    from mt5_extracao.collector import projection
    if not DATE.match(date or ""):
        raise StudyError("parametro_invalido", "date deve ser AAAA-MM-DD.", 400)
    _, selected = _selected(facts, magic, symbol, origin)
    if period:
        rows, window, digest = _scope(config, facts, selected, _filters(magic, symbol, origin, grouping), period, now)
        if revision and revision != digest:
            raise StudyError("resultado_desatualizado", "A base mudou. Atualize a grade antes de abrir o dia.", 409)
        if not reference:
            selected = rows
    try:
        data = projection.calendar_day(selected, date, grouping)
    except ValueError as error:
        raise StudyError("parametro_invalido", str(error), 400)
    _label_magics(facts, data, "by_magic", "key")
    data.update({"account": facts["account"], "filters": _filters(magic, symbol, origin, grouping)})
    if period:
        operations = sorted(rows, key=lambda op: op["exit_time"] or op["entry_time"], reverse=True)
        key = scope_revision(facts["account"], window, _ints(magic), _texts(symbol), origin, operations)
        data.update(window=window, revision=digest, reference=reference, operations_digest=key)
    if facts.get("last_sync") is not None:
        data["last_sync"] = facts["last_sync"]
    if facts.get("revisions") is not None:
        data["fact_revisions"] = facts["revisions"]
    return data
