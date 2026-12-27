"""Cobertura das aberturas de barra no relógio da série, sem supor horário de bolsa.

O boletim histórico pode indicar a semana de cotação e as exceções do período.
O cálculo não cria barras nem presume permissão de negociação.
"""
from datetime import date
import re

import numpy as np
import pandas as pd

WEEK = ("mon","tue","wed","thu","fri","sat","sun")


def _minute(s, closing=False):
    if closing and s == "24:00":
        return 1440
    if not isinstance(s,str) or not re.fullmatch(r"(?:[01][0-9]|2[0-3]):[0-5][0-9]",s):
        raise ValueError("Use HH:MM na grade. Apenas o fim pode ser 24:00.")
    return 60*int(s[:2])+int(s[-2:])


def _intervals(rows):
    if not isinstance(rows,list) or len(rows)>1440:
        raise ValueError("Informe os intervalos de cotação de cada dia ou uma lista vazia.")
    end = 0
    for pair in rows:
        if not isinstance(pair,list) or len(pair)!=2:
            raise ValueError("Cada faixa da grade requer abertura e fim exclusivo.")
        a,b = _minute(pair[0]), _minute(pair[1],True)
        if not end<=a<b:
            raise ValueError("Ordene a grade sem sobreposição e divida faixas noturnas à meia-noite.")
        end = b
        yield a,b


def validate(grid):
    if (not isinstance(grid,dict) or set(grid)!={"clock","document_sha256","week","exceptions"} or
            grid["clock"]!="server" or not isinstance(grid["document_sha256"],str) or
            not re.fullmatch("[a-f0-9]{64}",grid["document_sha256"]) or
            not isinstance(grid["week"],dict) or set(grid["week"])!=set(WEEK) or
            not isinstance(grid["exceptions"],dict)):
        raise ValueError("Informe a semana de cotação, as exceções e o SHA-256 do documento no relógio do servidor.")
    for key in grid["exceptions"]:
        if not isinstance(key,str) or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}",key):
            raise ValueError("A exceção precisa da data AAAA-MM-DD da série.")
        date.fromisoformat(key)
    for intervals in [*grid["week"].values(), *grid["exceptions"].values()]:
        list(_intervals(intervals))
    if not any(grid["week"].values()):
        raise ValueError("A grade deve ter ao menos uma sessão semanal de cotação.")


def _slots(rows,width):
    day = np.zeros(1440//width,dtype=bool)
    for start,end in _intervals(rows):
        day[start//width:(end-1)//width+1] = True
    return day


def _expected(grid,width,begin,end,ordinals):
    """Conta semanas inteiras sem alocar uma matriz de minutos entre os extremos."""
    n = 1440//width
    week = np.vstack([_slots(grid["week"][d],width) for d in WEEK])
    pattern = week.ravel()
    offset = 3*n  # O marco Unix cai em uma quinta-feira.
    cycles, size = divmod(end-begin,7*n)
    start = (begin+offset) % (7*n)
    total = cycles * int(pattern.sum()) + int(np.tile(pattern,2)[start:start+size].sum())
    allowed = pattern[(ordinals+offset)%(7*n)]
    for stamp,rows in grid["exceptions"].items():
        day = (date.fromisoformat(stamp)-date(1970,1,1)).days
        left,right = max(begin,day*n),min(end,(day+1)*n)
        if right<=left:
            continue
        actual = _slots(rows,width)
        section = slice(left-day*n,right-day*n)
        regular = week[(day+3)%7]
        total += int(actual[section].sum())-int(regular[section].sum())
        a,b = np.searchsorted(ordinals,[left,right])
        allowed[a:b] = actual[ordinals[a:b]-day*n]
    return total, allowed


def review(times, width, spec, *, start=None, end=None):
    """As datas limitam a seleção por abertura. Sem datas, valem a primeira e a última observadas."""
    terms = getattr(spec, 'execution_profile', None) or {}
    grid = terms.get("quote_schedule") if isinstance(terms,dict) else None
    result = dict(basis="document" if grid else "continuous", observed=len(times),
                  state="unknown", expected=None, unaccounted=None, outside=None)
    if (not len(times) or not width or width>1440 or 1440%width or times.tz is not None or
            times.hasnans or not times.is_monotonic_increasing or not times.is_unique):
        return result
    if grid is not None:
        validate(grid)
        result["document_sha256"] = grid["document_sha256"]
        if terms.get("source")!="documented" or (spec.provenance or {}).get("specification_status")!="known":
            return result
    delta = pd.Timedelta(minutes=width)
    a = pd.Timestamp(start) if start is not None else times[0]
    b = pd.Timestamp(end) if end is not None else times[-1]
    if a.tz is not None or b.tz is not None or a>times[0] or b<times[-1]:
        return result
    begin = int(a.ceil(delta).to_datetime64().astype("datetime64[m]").astype("int64"))//width
    stop = int(b.floor(delta).to_datetime64().astype("datetime64[m]").astype("int64"))//width+1
    ordinals = times.to_numpy(dtype="datetime64[m]").astype("int64")//width
    aligned = np.asarray(times.floor(delta)==times)
    expected = stop-begin
    if grid:
        expected, inside = _expected(grid,width,begin,stop,ordinals)
        aligned = aligned & inside
    matched = int(aligned.sum())
    state = "verified" if grid else "continuous"
    if matched!=expected or matched!=len(times):
        state = "mismatch" if grid else "unresolved"
    return dict(result, state=state, expected=expected, unaccounted=expected-matched, outside=len(times)-matched)


def limitation(proof):
    if proof["state"] in ("continuous","verified"):
        return None
    if proof["state"]=="unknown":
        return "Não foi possível conferir a grade de aberturas no recorte e no contrato selecionados."
    if proof["state"]=="unresolved":
        return (f"{proof['unaccounted']} intervalos sem barra e {proof['outside']} aberturas desalinhadas. "
                "Sem grade documentada, não se distinguem pausas de falhas de coleta.")
    return (f"A grade de cotação indica {proof['unaccounted']} aberturas sem barra e "
            f"{proof['outside']} barras fora das faixas declaradas.")
