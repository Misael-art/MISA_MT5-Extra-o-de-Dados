"""Mesas nomeadas de Operar. Somente opções visuais, nunca ordens ou permissões."""
import json
import threading
from datetime import date

from sqlalchemy import Column, Integer, MetaData, String, Table, Text, inspect, select
from sqlalchemy.exc import IntegrityError

from mt5_extracao.timeframes import Timeframe

_metadata = MetaData()
_layouts = Table(
    "_mt5p_layouts", _metadata,
    Column("instance", String(40), primary_key=True),
    Column("slot", Integer, primary_key=True),
    Column("version", Integer, nullable=False),
    Column("settings", Text, nullable=True),
)
_lock = threading.Lock()
_slots = range(1, 9)


class LayoutConflict(ValueError):
    pass


def _require(ok):
    if not ok:
        raise ValueError("Confira a origem, a série e os painéis da mesa.")


def _text(value, limit):
    return isinstance(value, str) and 0 < len(value) <= limit and value.isprintable() and value.strip() == value


def _validate(s):
    if s is None:
        return None
    _require(isinstance(s, dict) and set(s) - {"reading"} == {
        "name", "symbol", "timeframe", "source", "count", "chart_type", "grouped", "indicators",
        "expanded", "sizes", "watch", "tool", "combined", "seconds", "date_from", "date_to"})
    _require(_text(s["name"], 40) and _text(s["symbol"], 64) and _text(s["timeframe"], 4)
             and s["timeframe"] in Timeframe.__members__ and s["source"] in ("terminal", "base")
             and type(s["count"]) is int and 10 <= s["count"] <= 5000
             and s["chart_type"] in ("velas", "barras", "linha"))
    _require(all(type(s[k]) is bool for k in ("grouped", "expanded", "combined")))
    _require(s["tool"] in ("", "depth", "tape", "volume", "watch", "times") and
             (not s["combined"] or s["tool"] == "depth") and
             type(s["seconds"]) is int and s["seconds"] in (5, 15, 30, 60))
    if "reading" in s:
        r = s["reading"]
        _require(s["source"] == "terminal" and isinstance(r, dict) and set(r) == {
            "levels", "cumulative", "profile", "bid_ask", "aggressor", "minimum", "highlight", "watch_sort"})
        _require(type(r["levels"]) is int and r["levels"] in (1, 5, 10, 20)
                 and all(type(r[k]) is bool for k in ("cumulative", "profile", "bid_ask"))
                 and r["aggressor"] in ("all", "buy", "sell", "unknown")
                 and r["watch_sort"] in ("symbol", "spread", "stamp")
                 and all(type(r[k]) in (int, float) and 0 <= r[k] <= 10**12 for k in ("minimum", "highlight")))
    sizes = s["sizes"]
    _require(isinstance(sizes, dict) and sizes.keys() <= {"side", "depth", "tape"} and
             all(type(n) is int and 1 <= n <= 4096 for n in sizes.values()))
    for key, limit, maximum, delimiter in (("watch", 8, 64, ":"), ("indicators", 256, 100, ",")):
        items = s[key]
        _require(isinstance(items, list) and len(items) <= limit and
                 all(_text(i, maximum) and delimiter not in i for i in items) and len(set(items)) == len(items))
    _require(len(",".join(s["indicators"])) <= 2000)
    start, end = s["date_from"], s["date_to"]
    if s["source"] == "terminal":
        _require(start is None and end is None)
    else:
        _require(not s["tool"])
        for bound in (start, end):
            if bound is not None:
                _require(_text(bound, 10) and date.fromisoformat(bound).isoformat() == bound)
        _require(not start or not end or start <= end)
    return s


def load(engine):
    slots = {i: dict(slot=i, version=0, settings=None) for i in _slots}
    if inspect(engine).has_table(_layouts.name):
        stmt = select(_layouts).where(_layouts.c.instance == "principal", _layouts.c.slot.in_(_slots))
        with engine.connect() as connection:
            for row in connection.execute(stmt).mappings():
                settings = _validate(json.loads(row["settings"])) if row["settings"] is not None else None
                slots[row["slot"]].update(version=row["version"], settings=settings)
    return list(slots.values())


def save(engine, body):
    _require(isinstance(body, dict) and set(body) == {"slot", "version", "settings"})
    slot, version = body["slot"], body["version"]
    _require(type(slot) is int and slot in _slots and type(version) is int and 0 <= version < 2**31-1)
    settings = _validate(body["settings"])
    _require(settings is not None or version > 0)
    # Esvaziar mantém a revisão do espaço. Uma tela desatualizada não pode
    # substituir uma mesa nova depois de uma exclusão e reutilização.
    content = None if settings is None else json.dumps(settings, ensure_ascii=False, separators=(",", ":"))
    conflict = "Outra janela alterou esta mesa. Reabra a lista e confira a revisão."
    with _lock:
        _metadata.create_all(engine)
        try:
            with engine.begin() as connection:
                if version == 0:
                    connection.execute(_layouts.insert().values(instance="principal", slot=slot, version=1,
                                                                 settings=content))
                else:
                    updated = connection.execute(_layouts.update().where(
                        _layouts.c.instance == "principal", _layouts.c.slot == slot,
                        _layouts.c.version == version).values(version=version+1, settings=content))
                    if updated.rowcount != 1:
                        raise LayoutConflict(conflict)
        except IntegrityError as exc:
            raise LayoutConflict(conflict) from exc
    return dict(slot=slot, version=version+1, settings=settings)
