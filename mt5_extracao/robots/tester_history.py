"""Vínculo da revisão observada no Tester com a janela Python, no relógio do servidor."""
from array import array
from bisect import bisect_right
from datetime import datetime
import calendar
import csv
import hashlib
import math
from pathlib import Path
import re

import pandas as pd

from mt5_extracao import timeframes


def epoch(value):
    return calendar.timegm(pd.Timestamp(value).timetuple())


def source(ident, start, end):
    if (not re.fullmatch(r"[a-f0-9]{32}", ident) or not all(
            isinstance(v, datetime) and v.time() == datetime.min.time() and v.tzinfo is None for v in (start, end))
            or start >= end):
        raise ValueError("A prova de barras exige sessão do Tester e limites diários sem fuso.")
    return (Path(__file__).parent / "templates" / "tester_bars.mqh.tmpl").read_text(encoding="utf-8").replace(
        "@SESSION@", ident).replace("@FIRST@", str(epoch(start))).replace("@STOP@", str(epoch(end)))


def _update(h, t, o, hi, lo, close, tick_volume, spread, real_volume, digits):
    prices = (o, hi, lo, close)
    if (not all(math.isfinite(v) and v > 0 and abs(v-round(v, digits)) <= 10**(-digits-5)
                for v in prices) or not lo <= min(o, close) <= max(o, close) <= hi
            or any(int(v) != v or v < 0 for v in (tick_volume, spread, real_volume))):
        raise ValueError("Barras em desacordo com o contrato de precisão, preços ou quantidades.")
    fields = [str(t), *(f"{v:.{digits}f}" for v in prices), str(int(tick_volume)), str(int(spread)), str(int(real_volume))]
    h.update(("|".join(fields)+"\n").encode("ascii"))


def digest_python(snap):
    h, bars = hashlib.sha256(), snap.bars
    digits = snap.spec.digits
    for v in bars.itertuples():
        _update(h, epoch(v.time), v.open, v.high, v.low, v.close, v.tick_volume, v.spread, v.real_volume, digits)
    return dict(version=1, symbol=snap.manifest["symbol"], timeframe=snap.manifest["timeframe"],
                digits=digits, rows=len(bars), first=epoch(bars.time.iloc[0]), last=epoch(bars.time.iloc[-1]),
                content=h.hexdigest())


def _tail(rows, a, b, check, bars):
    row = next(rows, [])
    if len(row) != 14 or row[0] != "terms" or not row[1] or not row[3]:
        raise ValueError("Sem referência do contrato efetivo do Tester.")
    terms = dict(currency=row[1], leverage=int(row[2]), server=row[3])
    for k, v in zip(("point","tick_size","tick_value","volume_min","volume_step","volume_max","contract_size"),
                    row[4:11]):
        terms[k] = float(v)
        if not math.isfinite(terms[k]) or terms[k] <= 0:
            raise ValueError("Referência incompleta de preço, lote ou valor financeiro do Tester.")
    terms.update(stops_level=int(row[11]), freeze_level=int(row[12]), calc_mode=int(row[13]))
    fills, known = [], set()
    for row in rows:
        if row and row[0] == "verified":
            if row != ["verified", str(len(fills))] or next(rows, None) is not None:
                raise ValueError("Quantidade de negócios do Tester não confere.")
            return terms, fills
        if len(row) != (15 if bars is not None else 13) or row[0] != "fill":
            raise ValueError("Falta o registro de um negócio do Tester.")
        position, deal, order, ms, entry, side = map(int, row[1:7])
        if (min(position, deal, order) <= 0 or deal in known or entry not in (0,1) or side not in (0,1)
                or not a*1000 <= ms < b*1000):
            raise ValueError("Ordem, preenchimento ou horário do Tester inválido ou duplicado.")
        if len(fills) % 1024 == 0:
            check()
        known.add(deal)
        values = list(map(float, row[7:13]))
        if not all(math.isfinite(v) for v in values) or min(values[:2]) <= 0:
            raise ValueError("Preço, lote ou custo do preenchimento inválido.")
        item = dict(zip(("volume", "price", "profit", "commission", "swap", "fee"), values))
        if bars is not None:
            at, opening = map(int, row[13:])
            where = bisect_right(bars, ms // 1000) - 1
            if (where < 0 or bars[where] != at or opening and not at*1000 <= opening <= ms):
                raise ValueError("O preenchimento não pertence à barra ou ao intervalo de ticks informado.")
            item.update(bar_at=at, first_msc=opening)
        fills.append(dict(item, position=position, deal=deal, order=order, at_msc=ms, entry=entry, type=side))
    raise ValueError("Arquivo interrompido antes de concluir a observação de negócios.")


def terms(spec):
    return {**{k: getattr(spec,k) for k in ("point", "tick_size", "tick_value", "volume_min", "volume_step",
                                           "volume_max", "contract_size")},
            **{k: spec.execution_profile.get(k) for k in ("currency", "server", "leverage", "stops_level",
                                                          "freeze_level", "calc_mode")}}


def read(path, *, ident, start, end, symbol, timeframe, check=lambda: None):
    if not path.is_file() or path.is_symlink():
        raise ValueError("Falta o extrato de barras do Tester.")
    with path.open("r", encoding="utf-16", newline="") as stream:
        rows = csv.reader(stream, delimiter=";", strict=True)
        head = next(rows, [])
        tf = timeframes.parse(timeframe)
        a, b = epoch(start), epoch(end)
        if (not tf or len(head) != 7 or head[0] not in ("rates-v1", "rates-v2")
                or head[1:6] != [ident, symbol, tf.name, str(a), str(b)]
                or not head[-1].isdigit() or not 0 <= int(head[-1]) <= 12):
            raise ValueError("Cabeçalho das barras não corresponde ao período e sessão do Tester.")
        digits = int(head[-1])
        bars = array("q") if head[0] == "rates-v2" else None
        h, first, last, count = hashlib.sha256(), None, a-1, 0
        for row in rows:
            if row and row[0] == "end":
                if count < 1 or row != ["end", str(count)]:
                    raise ValueError("Fim do extrato nativo inválido.")
                contract, fills = _tail(rows, a, b, check, bars)
                return dict(revision=dict(version=1, symbol=symbol, timeframe=tf.name, digits=digits, rows=count,
                                 first=first, last=last, content=h.hexdigest()), terms=contract, fills=fills)
            if len(row) != 8 or any(not re.fullmatch(r"[0-9]{1,20}(?:\.[0-9]{1,16})?", v) for v in row):
                raise ValueError("Linha de barra nativa inválida.")
            t = int(row[0])
            if not last < t < b:
                raise ValueError("Ordem ou janela das barras do Tester divergente.")
            if count % 2048 == 0:
                check()
            first, last = t if first is None else first, t
            _update(h, t, *map(float, row[1:5]), *map(int, row[5:]), digits)
            if bars is not None:
                bars.append(t)
            count += 1
    raise ValueError("Extrato do Tester interrompido antes do fim.")


def first_difference(bars, path, digits, *, check=lambda: None):
    """Apenas no arquivo privado validado por read. Compara inclusive horário, spread e os dois volumes."""
    from itertools import zip_longest, takewhile
    names = ("time","open","high","low","close","tick_volume","spread","real_volume")

    def values(row):
        return (epoch(row.time), *(round(getattr(row,k),digits) for k in names[1:5]),
                *(int(getattr(row,k)) for k in names[5:]))

    with path.open("r", encoding="utf-16", newline="") as stream:
        reader = csv.reader(stream,delimiter=";",strict=True)
        next(reader)
        native = takewhile(lambda r:r and r[0]!="end",reader)
        for i,(left,right) in enumerate(zip_longest(bars.itertuples(),native)):
            if i%2048==0:
                check()
            reference = values(left) if left else None
            observed = ((int(right[0]),*map(float,right[1:5]),*map(int,right[5:])) if right else None)
            if reference is None or observed is None or reference != observed:
                return dict(index=i,field="history",python=dict(zip(names,reference)) if reference else None,
                            tester=dict(zip(names,observed)) if observed else None,
                            changed=[k for k,a,b in zip(names,reference,observed) if a!=b]
                            if reference and observed else ["rows"])
    return None


def templates():
    """A identidade dos módulos Python não inclui os dois modelos que escrevem o recibo."""
    root = Path(__file__).parent / "templates"
    return {name: hashlib.sha256((root/name).read_bytes().replace(b"\r\n", b"\n")).hexdigest()
            for name in ("tester_bars.mqh.tmpl", "session_export.mqh.tmpl")}


def compilation(job, wrapper, *, compiled=True):
    from . import native_inputs
    if not wrapper:
        raise ValueError("O observador desta sessão não foi instalado.")
    binary = wrapper.with_suffix(".ex5")
    private = (job.directory/"MQL5"/"Experts").resolve()
    if (not wrapper.resolve().is_relative_to(private)
            or any(p.is_symlink() or not p.is_file() or not p.stat().st_size
                   for p in ((wrapper, binary) if compiled else (wrapper,)))):
        raise ValueError("O Expert do Tester não possui os artefatos privados desta sessão.")
    if not compiled and (binary.exists() or binary.is_symlink()):
        raise ValueError("Já existe um binário nesta pasta de teste. Abra uma sessão limpa.")
    files = job._runtime_source_hashes()
    if files != native_inputs.project_sources(job.robot):
        raise ValueError("O conjunto de fontes desta sessão difere da biblioteca.")
    result = dict(session=job.id, templates=templates(), source_sha256=native_inputs.project_sources_hash(files),
                  wrapper_sha256=hashlib.sha256(wrapper.read_bytes()).hexdigest())
    if compiled:
        result.update(binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest())
    return result
