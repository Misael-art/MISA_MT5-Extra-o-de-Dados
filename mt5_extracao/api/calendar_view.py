"""Calendário de resultados no MT5 Plus (§11.6, MP-CAL-01/02), em leitura.

Os números vêm de ``collector.projection.calendar`` e ``calendar_day`` sobre os fatos nativos gravados, com o mesmo
recorte de Performance (origem manual × automático, magics e ativos, ``projection.select``). O agrupamento é declarado:
pela saída (padrão) ou pela entrada. O dia é a data do ``time`` do deal no relógio do servidor como o MT5 grava; a
sessão do instrumento não é usada (``projection.CLOCK``). Nada aqui envia, altera ou cancela ordens.
"""
import re

from .performance_view import _ints, _label_magics, _texts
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


def calendar(facts: dict, magic: str = "", symbol: str = "", origin: str = "", grouping: str = "saída") -> dict:
    from mt5_extracao.collector import projection
    ops, selected = _selected(facts, magic, symbol, origin)
    try:
        data = projection.calendar(selected, grouping)
    except ValueError as error:
        raise StudyError("parametro_invalido", str(error), 400)
    _label_magics(facts, data, "by_magic", "key")
    data.update({"account": facts["account"], "filters": _filters(magic, symbol, origin, grouping),
                 "magics": sorted({m for o in ops for m in o["magics"]}), "symbols": sorted({o["symbol"] for o in ops if o["symbol"]})})
    if facts.get("last_sync") is not None:
        data["last_sync"] = facts["last_sync"]
    if facts.get("revisions") is not None:
        data["fact_revisions"] = facts["revisions"]
    return data


def day(facts: dict, date: str, magic: str = "", symbol: str = "", origin: str = "", grouping: str = "saída") -> dict:
    from mt5_extracao.collector import projection
    if not DATE.match(date or ""):
        raise StudyError("parametro_invalido", "date deve ser AAAA-MM-DD.", 400)
    _, selected = _selected(facts, magic, symbol, origin)
    try:
        data = projection.calendar_day(selected, date, grouping)
    except ValueError as error:
        raise StudyError("parametro_invalido", str(error), 400)
    _label_magics(facts, data, "by_magic", "key")
    data.update({"account": facts["account"], "filters": _filters(magic, symbol, origin, grouping)})
    if facts.get("last_sync") is not None:
        data["last_sync"] = facts["last_sync"]
    if facts.get("revisions") is not None:
        data["fact_revisions"] = facts["revisions"]
    return data
