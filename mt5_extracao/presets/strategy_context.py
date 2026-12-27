"""Janelas OHLC observadas do motor compartilhado; leitura estrita sem presumir completude."""
import math
from pathlib import Path
import re
from ..robots import mql
from .protocol import strict_events

_CONTEXT=re.compile(r"HDK_STRATEGY_CONTEXT ([^\r\n]+)")
_BAR=re.compile(r"HDK_STRATEGY_BAR event_at=(\d+) at=(\d+) open=([^ ]+) high=([^ ]+) low=([^ ]+) close=([^\s]+)")
_FIELDS={"event_at","confirmed_at","available_at","count","reset","point","tick","long","short",
         "stop_long","stop_short","target_long","target_short","guard_long","guard_short"}
_INTS={"event_at","confirmed_at","available_at","count","reset","long","short"}
_EMPTY=float.fromhex("0x1.fffffffffffffp+1023")



def read_journal(directory):
    return "\n".join(mql.read_text(p) for p in sorted((Path(directory)/"Tester").glob("Agent-*/logs/*.log")))


def windows(text, fail, *, check=lambda: None):
    contexts=[]
    for i,match in enumerate(strict_events(text,"HDK_STRATEGY_CONTEXT",_CONTEXT)):
        if not i%1024: check()
        raw=match.group(1)
        pairs=[item.split("=",1) for item in raw.strip().split()]
        if any(len(pair)!=2 for pair in pairs) or len(pairs)!=len(_FIELDS) or {p[0] for p in pairs}!=_FIELDS:fail()
        try:row={key:(int(value) if key in _INTS else float(value)) for key,value in pairs}
        except (ValueError,OverflowError):fail()
        if (not all(math.isfinite(v) and v!=_EMPTY for v in row.values()) or
                row["long"] not in (0,1) or row["short"] not in (0,1) or row["reset"] not in (0,1) or
                not row["event_at"]<row["confirmed_at"]<=row["available_at"] or
                not 300<=row["count"]<=1500 or row["point"]<=0 or row["tick"]<=0):fail()
        contexts.append(row)
    if not contexts or [r["event_at"] for r in contexts]!=sorted({r["event_at"] for r in contexts}):fail()
    bars={}
    try:
        for match in strict_events(text,"HDK_STRATEGY_BAR",_BAR):
            event,at,*values=match.groups()
            bars.setdefault(int(event),[]).append((int(at),*map(float,values)))
    except (ValueError,OverflowError):fail()
    if set(bars)!={r["event_at"] for r in contexts}:fail()
    window=[]
    for i,row in enumerate(contexts):
        if not i%32: check()
        new=bars.pop(row["event_at"])
        if row["reset"]:
            if len(new)!=row["count"] or [r[0] for r in new]!=sorted({r[0] for r in new}):fail()
            window=new
        else:
            if (len(new)!=1 or not window or new[0][0]<=window[-1][0]
                    or row["count"] not in (len(window),len(window)+1)):fail()
            window=window[1:]+new if row["count"]==len(window) else window+new
        # Todo prefixo reaproveitado já foi validado e os elementos são tuplas.
        if (len(window)!=row["count"] or window[-1][0]!=row["event_at"] or
                any(not math.isfinite(v) or v<=0 or v==_EMPTY for r in new for v in r[1:]) or
                any(r[2]<max(r[1],r[3],r[4]) or r[3]>min(r[1],r[2],r[4]) for r in new)):fail()
        yield row, window


def observations(directory, signals, *, check=lambda: None):
    """Observa decisões do motor compartilhado. Inclui a sequência de barras sem tentativa."""
    import hashlib
    from mt5_extracao.experiments.schema import encoded

    def fail():
        raise ValueError("Contexto do Expert incompleto. Verifique o diário e as barras de confirmação.")

    attempts = {(s["event_at"], s["direction"]):s for s in signals}
    events, decisions, clock = [], [], hashlib.sha256()
    unit = None
    for row, window in windows(read_journal(directory), fail, check=check):
        terms = dict(tick=row["tick"], point=row["point"])
        if unit is not None and terms != unit:
            fail()
        unit = terms
        pair = [row["event_at"], row["confirmed_at"]]
        events.append(pair)
        # Uma reinicialização com OHLC diferente no meio da janela altera o recibo.
        clock.update(encoded([row, window if row["reset"] else [window[-1]]]).encode())
        for side, direction in (("long",1), ("short",-1)):
            if not row[side]:
                continue
            decisions.append([*pair, direction, row["stop_"+side], row["target_"+side]])
            attempt = attempts.pop((pair[0],direction), None)
            if attempt and (attempt["confirmed_at"] != pair[1] or attempt["available_at"] < row["available_at"]):
                fail()
    if attempts or not events:
        fail()
    return dict(schema="shared_hdk_signals_v1", terms=unit, events=events, clock=clock.hexdigest(),
                proposals=decisions)
