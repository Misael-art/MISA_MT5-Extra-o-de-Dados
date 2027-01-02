"""Desenhos manuais de Operar. Não são indicadores, sinais ou intenções."""
import json
import math
import re
import threading

from sqlalchemy import Column, Integer, MetaData, String, Table, Text, and_, inspect, select
from sqlalchemy.exc import IntegrityError

from mt5_extracao.timeframes import Timeframe

metadata = MetaData()
drawings = Table(
    "_mt5p_drawings", metadata,
    Column("instance", String(40), primary_key=True),
    Column("source", String(10), primary_key=True),
    Column("symbol", String(64), primary_key=True),
    Column("timeframe", String(4), primary_key=True),
    Column("version", Integer, nullable=False),
    Column("items", Text, nullable=False),
)
_lock = threading.Lock()
_ANCHORS = {"horizontal": 1, "vertical": 1, "text": 1, "line": 2, "ray": 2,
            "arrow": 2, "box": 2, "fib": 2, "ruler": 2, "pen": None}


class DrawingConflict(ValueError):
    pass


def _require(ok):
    if not ok:
        raise ValueError("Confira a série, os pontos e o estilo dos desenhos.")


def _context(source, symbol, timeframe):
    _require(source in ("terminal", "base") and isinstance(symbol, str) and 0 < len(symbol) <= 64
             and symbol.isprintable() and symbol.strip() == symbol
             and isinstance(timeframe, str) and timeframe in Timeframe.__members__)
    return dict(instance="principal", source=source, symbol=symbol, timeframe=timeframe)


def _validate(items):
    _require(isinstance(items, list) and len(items) <= 100)
    total = 0
    for item in items:
        _require(isinstance(item, dict) and set(item) == {"kind", "points", "color", "width", "font", "text"})
        kind, points = item["kind"], item["points"]
        _require(isinstance(kind, str) and kind in _ANCHORS and isinstance(points, list))
        _require(2 <= len(points) <= 256 if kind == "pen" else len(points) == _ANCHORS[kind])
        total += len(points)
        _require(total <= 2048)
        _require(isinstance(item["color"], str) and re.fullmatch(r"#[a-fA-F0-9]{6}", item["color"]))
        _require(type(item["font"]) is int and 10 <= item["font"] <= 28 and
                 type(item["width"]) is int and 1 <= item["width"] <= 5)
        _require(isinstance(item["text"], str) and item["text"].isprintable() and len(item["text"]) <= 140
                 and (kind != "text" or item["text"].strip()))
        for point in points:
            _require(isinstance(point, list) and len(point) == 2)
            t, y = point
            _require(type(t) is int and 0 <= t < 253402300800 and type(y) in (float, int)
                     and 0 < y <= 10**12 and math.isfinite(y))
    return items


def _match(key):
    return and_(*(drawings.c[k] == v for k, v in key.items()))


def load(engine, source, symbol, timeframe):
    key = _context(source, symbol, timeframe)
    if inspect(engine).has_table(drawings.name):
        with engine.connect() as conn:
            row = conn.execute(select(drawings).where(_match(key))).mappings().first()
        if row is not None:
            return dict(version=row["version"], items=_validate(json.loads(row["items"])))
    return dict(version=0, items=[])


def save(engine, source, symbol, timeframe, body):
    key = _context(source, symbol, timeframe)
    _require(isinstance(body, dict) and set(body) == {"version", "items"})
    version = body["version"]
    _require(type(version) is int and 0 <= version < 2**31-1)
    data = json.dumps(_validate(body["items"]), separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    conflict = "Outra janela salvou desenhos nesta série. Recarregue a série antes de substituir."
    with _lock:
        metadata.create_all(engine, tables=[drawings])
        try:
            with engine.begin() as conn:
                if version == 0:
                    conn.execute(drawings.insert().values(**key, version=1, items=data))
                else:
                    updated = conn.execute(drawings.update().where(_match(key), drawings.c.version == version)
                                           .values(items=data, version=version + 1))
                    if updated.rowcount != 1:
                        raise DrawingConflict(conflict)
        except IntegrityError as exc:
            raise DrawingConflict(conflict) from exc
    return dict(version=version+1)
