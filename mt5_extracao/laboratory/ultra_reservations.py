"""Rastreia o contador indivisível de entradas e ações do Tester privado."""
from decimal import Decimal, InvalidOperation
from pathlib import Path
import re

from ..experiments.schema import digest


def _require(ok):
    if not ok:
        raise ValueError("O histórico de reservas não confere com o contador final do Tester.")


def _number(value):
    try:
        result = Decimal(value)
    except InvalidOperation as exc:
        raise ValueError("Registro numérico inválido no diário.") from exc
    _require(result.is_finite())
    return result


def census(archive, persisted, window):
    """Cada ID deve estar exatamente uma vez no diário final ou na trilha de encerramento."""
    ids, groups, intents = set(), {}, set()
    previous = 0
    for key, parent, state, at, until, intent in archive:
        key,parent,at,until = map(int,(key,parent,at,until))
        _require(state in ("5","6") and 0<=parent<key and key not in ids and
                 window["start_msc"] <= at*1000 < until*1000 <= window["last_msc"] and
                 until>=previous and re.fullmatch("[a-f0-9]{64}",intent) and intent not in intents)
        previous = until
        ids.add(key)
        intents.add(intent)
        groups[key] = (parent,until,at)
    for parent,bar,created in groups.values():
        if parent:
            _require(parent in groups and groups[parent][:2]==(0,bar) and groups[parent][2]<=created)

    sequence = None
    for line in persisted.splitlines():
        name,_,value = line.partition("|")
        if name.endswith("_SEQ"):
            n = _number(value)
            _require(sequence is None and n.is_finite() and 0<=n<=2**53 and n==n.to_integral_value())
            sequence = int(n)
        elif match := re.search(r"_[AR]_([0-9]+)\.S$",name):
            key = int(match[1])
            _require(key>0 and key not in ids and _number(value) in (5,6))
            ids.add(key)
    # Não materializar um range a partir de um valor externo.
    _require(sequence==len(ids) and max(ids,default=0)==sequence)
    return dict(sequence=sequence,archived=len(archive),retained=sequence-len(archive),
                events=digest([r[:5] for r in archive]))


def profile(bundle,rows,folder,state,check):
    if "journal_schema" not in bundle and not rows["JOURNAL"] and not rows["ARCHIVE"]:
        return None
    try:
        _require(bundle.get("journal_schema")=="bar_v1" and state and state["matches"])
        _require(len(rows["JOURNAL"])==1)
        loads,load_us,saves,save_us,count = map(int,rows["JOURNAL"][0])
        _require(0<min(loads,saves) and max(loads,saves)<2**63 and 0<=min(load_us,save_us)
                 and max(load_us,save_us)<2**64 and count==len(rows["ARCHIVE"]))
        path = Path(folder)/state["file"]
        _require(path.stat().st_size<=8388608)
        result = census(rows["ARCHIVE"],path.read_text(encoding="ascii"),bundle["window"])
        return dict(result,loads=loads,saves=saves,load_us=load_us,save_us=save_us)
    except (ValueError,InvalidOperation,OSError):
        check(False,"reservation_history")
        return None
