"""Fotografias locais do coletor. Sem assinatura do terminal ou projeção de execução."""
import math
from datetime import datetime, timedelta, timezone

from sqlalchemy import inspect, text

from mt5_extracao.analytics.data_eligibility import BOOK_FIELDS
from mt5_extracao.book_collector import BOOK_TIMEFRAME
from .market_flow import MAX_LEVELS

PAGE = 60
MAX_ROWS = 8192


def _instant(ms):
    return datetime.fromtimestamp(ms // 1000, timezone.utc) + timedelta(milliseconds=ms % 1000)


def _window(db, symbol, before):
    with db.consistent_read() as conn:
        table = db.find_table_for_symbol(symbol, BOOK_TIMEFRAME, connection=conn)
        if not table:
            raise LookupError("Sem livro gravado para este ativo. Confira a coleta de ofertas na base.")
        # Em bases antigas, WIN$N e WIN_N podiam cair no mesmo nome normalizado.
        # Sem registro explícito, a origem não é identificável pelo gráfico.
        schema = inspect(conn)
        if not schema.has_table("_symbol_tables") or conn.execute(text(
                "SELECT symbol, timeframe FROM _symbol_tables WHERE table_name=:name"),
                dict(name=table)).fetchall() != [(symbol, BOOK_TIMEFRAME)]:
            raise LookupError("A base não identifica o ativo deste livro. Confira o registro da coleta.")
        if not set(BOOK_FIELDS) <= {c["name"] for c in schema.get_columns(table)}:
            raise ValueError("Livro gravado sem as colunas necessárias. Confira a coleta.")
        quoted = conn.dialect.identifier_preparer.quote(table)
        condition = "WHERE time_msc < :before" if before is not None else ""
        stamps = conn.execute(text(f"SELECT time_msc FROM {quoted} {condition} "
                                   "ORDER BY time_msc DESC LIMIT :size"),
                              dict(before=before, size=MAX_ROWS+1)).scalars().all()
        if not stamps:
            raise LookupError("Nenhuma fotografia disponível neste recorte.")
        if any(type(t) is not int or not 0 < t < 8_640_000_000_000 for t in stamps):
            raise ValueError("Horário inválido no livro gravado.")
        unique = list(dict.fromkeys(stamps))
        if len(stamps) > MAX_ROWS:
            unique.pop()  # o último instante pode ter sido cortado no meio
        if not unique:
            raise ValueError("Uma fotografia excede o limite de leitura. Confira a base.")
        selected = unique[:PAGE]
        frame = db.load_market_frame(symbol, BOOK_TIMEFRAME, _instant(selected[-1]),
                                     _instant(selected[0]+1), connection=conn)
        if len(frame) > MAX_ROWS or set(frame.time_msc) != set(selected):
            raise ValueError("Não foi possível conferir o intervalo do livro gravado.")
        return frame, selected[-1] if stamps[-1] < selected[-1] else None


def _snapshot(stamp, rows):
    sides = {1: {}, 2: {}}
    for row in rows.itertuples(index=False):
        if (row.type not in (1, 2, 3, 4) or not math.isfinite(row.volume) or not 0 <= row.volume <= 10**12
                or not math.isfinite(row.price)):
            raise ValueError("Nível inválido no livro gravado.")
        if row.type in sides and row.volume:
            if row.price <= 0 or row.price in sides[row.type]:
                raise ValueError("Preço inválido ou repetido na fotografia de ofertas.")
            sides[row.type][row.price] = row.volume
    asks, bids = sides[1], sides[2]
    limited = len(asks) > MAX_LEVELS or len(bids) > MAX_LEVELS
    a, b = sorted(asks)[:MAX_LEVELS], sorted(bids, reverse=True)[:MAX_LEVELS]
    levels = [dict(price=p, ask=asks[p] if p in a else None, bid=bids[p] if p in b else None)
              for p in sorted(set(a) | set(b), reverse=True)]
    return dict(stamp=int(stamp), levels=levels, limited=limited,
                ask=a[0] if a else None, bid=b[0] if b else None, crossed=bool(a and b and b[0] >= a[0]))


def history(db, symbol, before=None):
    if not symbol.isprintable() or not symbol or symbol != symbol.strip() or len(symbol) > 64:
        raise ValueError("Confira o código do ativo.")
    frame, older = _window(db, symbol, before)
    try:
        items = [_snapshot(t, rows) for t, rows in frame.groupby("time_msc", sort=True)]
    except (ArithmeticError, TypeError):
        raise ValueError("Confira volumes e preços do livro gravado.") from None
    gaps = [r["stamp"] - l["stamp"] for l, r in zip(items, items[1:])]
    prices = sorted({level["price"] for s in items for level in s["levels"]}, reverse=True)
    peak = max((max(level["ask"] or 0, level["bid"] or 0) for s in items for level in s["levels"]), default=0)
    return dict(symbol=symbol, clock="collector_utc", before=older, items=items, prices=prices, peak=peak,
                gap_min_ms=min(gaps, default=None), gap_max_ms=max(gaps, default=None), level_limit=MAX_LEVELS)
