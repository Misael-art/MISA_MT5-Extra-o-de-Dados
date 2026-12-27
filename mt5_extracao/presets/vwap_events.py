"""Concilia janela OHLC, volumes efetivos e decisões VWAP; níveis são propostas."""
import hashlib
import math
import re
import pandas as pd
from ..composition.schema import canonical_json
from ..strategies import get_strategy
from .protocol import strict_events
from .strategy_context import read_journal, windows

_CONTEXT=re.compile(r"HDK_VWAP_CONTEXT event_at=(\d+) available_at=(\d+) requested=(\d+) source=(\d+) count=(\d+) reset=(\d+) available=(\d+)")
_VOLUME=re.compile(r"HDK_VWAP_VOLUME event_at=(\d+) at=(\d+) real=(-?\d+) ticks=(-?\d+)")


def _fail():
    raise ValueError("VWAP: contexto, volumes/fonte ou decisão ausente/divergente; preserve o diário e confira a primeira diferença.")


class _WindowTrace:
    """Retém só a última janela serializada. A sequência de bytes do recibo v1 é invariável."""
    def __init__(self):
        self.bars = []
        self.volumes = []
        self.digest = hashlib.sha256()

    @staticmethod
    def _next(previous, rows, reset):
        if not rows:
            return []
        if reset:
            return [canonical_json(r).encode("utf-8") for r in rows]
        # Os dois protocolos validam o tamanho e permitem só um item novo sem reset.
        if len(previous) == len(rows):
            previous.pop(0)
        previous.append(canonical_json(rows[-1]).encode("utf-8"))
        if len(previous) != len(rows):
            _fail()
        return previous

    def update(self, row, window, context, volumes):
        self.bars = self._next(self.bars, window, row["reset"])
        self.volumes = self._next(self.volumes, volumes, context[5])
        self.digest.update(b'{"context":')
        self.digest.update(canonical_json(row).encode("utf-8"))
        self.digest.update(b',"volume_context":')
        self.digest.update(canonical_json(context).encode("utf-8"))
        self.digest.update(b',"volumes":[')
        self.digest.update(b",".join(self.volumes))
        self.digest.update(b'],"window":[')
        self.digest.update(b",".join(self.bars))
        self.digest.update(b"]}")


class _Decisions:
    """Avalia sequências contíguas pela mesma estratégia diária, sem trocar a fonte observada."""
    BLOCK = 512

    def __init__(self, params, check):
        self.params = params
        self.check = check
        self.decisions = []
        self.bars, self.volumes, self.events = [], [], []

    def unavailable(self, row, close):
        self.flush()
        self._compare(row, close, 0, None)

    def append(self, row, window, reset, volumes, source):
        if reset or row["reset"] or len(self.events) >= self.BLOCK:
            self.flush()
        # Conferir o contrato de cada janela antes de solicitar a seguinte. Só
        # compartilhar o cálculo diário quando a fonte e a regra forem idênticas.
        strategy = get_strategy("vwap_bands", **{**self.params, "volume_source":source})
        if strategy.min_bars > row["count"]:
            _fail()
        if not self.events:
            self.source = source
            self.strategy = strategy
            self.bars[:] = window
            self.volumes[:] = volumes
        else:
            if (self.source != source or type(strategy) is not type(self.strategy)
                    or strategy.params != self.strategy.params):
                _fail()
            self.bars.append(window[-1])
            self.volumes.append(volumes[-1])
        # O primeiro dia parcial de uma janela nativa não tem âncora. Uma barra
        # anterior à janela não pode fornecê-la, mesmo que esteja neste bloco.
        start = window[0][0]
        end = window[-1][0]
        anchored = start // 86400 != end // 86400 or start % 86400 == 0
        self.events.append((row, window[-1][-1], anchored))

    def flush(self):
        if not self.events:
            return
        self.check()
        frame = pd.DataFrame(self.bars, columns=["at","open","high","low","close"])
        frame["time"] = pd.to_datetime(frame["at"], unit="s")
        frame["real_volume"] = [r[1] for r in self.volumes]
        frame["tick_volume"] = [r[2] for r in self.volumes]
        # O acumulado reinicia a cada dia. Quando há âncora, só os valores
        # do próprio dia até a barra avaliada contribuem para a decisão.
        proposals = self.strategy.gerar_sinais(frame)
        if len(proposals) != len(frame):
            _fail()
        calculated = proposals.tail(len(self.events)).itertuples(index=False)
        for (row, close, anchored), signal in zip(self.events, calculated):
            self._compare(row, close, self.source, signal if anchored else None)
        self.bars.clear()
        self.volumes.clear()
        self.events.clear()

    def _compare(self, row, close, source, expected):
        levels = dict.fromkeys(("stop_long","stop_short","target_long","target_short","guard_long","guard_short"),0.)
        long = short = False
        if expected is not None and (expected.entry_long or expected.entry_short):
            offset = self.params["stop_offset_points"]*row["point"]
            levels.update(stop_long=float(expected.stop_long)-offset, stop_short=float(expected.stop_short)+offset,
                          target_long=float(expected.target_long), target_short=float(expected.target_short))
            long = bool(expected.entry_long) and 0 < levels["stop_long"] < close
            short = bool(expected.entry_short) and levels["stop_short"] > close
        tolerance = max(1e-10,abs(close)*1e-12)
        if (row["long"] != long or row["short"] != short or
                any(not math.isfinite(value) or abs(row[key]-value)>tolerance for key,value in levels.items())):
            _fail()
        if long or short:
            self.decisions.append(dict(event_at=row["event_at"], direction=1 if long else -1,
                                       volume_source=source, **levels))


def validate(directory, params, signals, *, check=lambda: None):
    text=read_journal(directory)
    volume_contexts=[]
    for match in strict_events(text,"HDK_VWAP_CONTEXT",_CONTEXT):
        values=tuple(map(int,match.groups()))
        event,available_at,requested,source,count,reset,available=values
        if (not event<available_at or requested!=params["volume_source"] or source not in (0,1,2)
                or not 300<=count<=1500 or reset not in (0,1) or available not in (0,1)
                or (available and source==0) or (not available and (source!=0 or reset!=1))):_fail()
        volume_contexts.append(values)
    if not volume_contexts or [r[0] for r in volume_contexts]!=sorted({r[0] for r in volume_contexts}):_fail()
    volumes={}
    for match in strict_events(text,"HDK_VWAP_VOLUME",_VOLUME):
        event,at,real,ticks=map(int,match.groups())
        if not 0<=real<=2**63-1 or not 0<=ticks<=2**63-1:_fail()
        volumes.setdefault(event,[]).append((at,real,ticks))
    if set(volumes)!={r[0] for r in volume_contexts if r[-1]}:_fail()
    # Ler uma janela por vez. Não materializar 1.500 × número de decisões.
    from itertools import zip_longest
    observed=windows(text,_fail,check=check)
    tracker = _WindowTrace()
    decisions = _Decisions(params, check)
    volume_window=[];previous_source=0;by_event={};unavailable=0
    for item,volume_context in zip_longest(observed,volume_contexts):
        if item is None or volume_context is None:_fail()
        row,window=item
        event,available_at,requested,source,count,reset,available=volume_context
        if row["event_at"]!=event:_fail()
        if count!=row["count"] or available_at>row["available_at"]:_fail()
        if not available:
            decisions.unavailable(row, window[-1][-1])
            volume_window=[];previous_source=0;unavailable+=1
        else:
            new=volumes.pop(event)
            if reset:
                if len(new)!=count:_fail()
                volume_window=new
            else:
                if (len(new)!=1 or not volume_window or source!=previous_source
                        or count not in (len(volume_window),len(volume_window)+1)):_fail()
                volume_window=(volume_window+new)[-count:]
            if len(volume_window)!=count or [r[0] for r in volume_window]!=[r[0] for r in window]:_fail()
            has_real=any(r[1]>0 for r in volume_window)
            chosen=2 if requested==2 or (requested==0 and has_real) else 1
            if chosen!=source or (source==2 and not has_real):_fail()
            decisions.append(row, window, reset, volume_window, source)
            previous_source=source
        by_event[event]=row
        tracker.update(row, window, volume_context, volume_window)
    decisions.flush()
    for signal in signals:
        row=by_event.get(signal["event_at"])
        if (row is None or not row["long" if signal["direction"]==1 else "short"]
                or signal["confirmed_at"]!=row["confirmed_at"] or signal["available_at"]<row["available_at"]):_fail()
    return {"strategy":"vwap_bands","reference":"Python variant on each observed native closed OHLC and volume window",
            "contexts":len(volume_contexts),"unavailable_contexts":unavailable,"trace_sha256":tracker.digest.hexdigest(),"decisions":decisions.decisions,
            "native_window_bars":1500,"external_parity":False,"source_qualified":False,"execution_levels_qualified":False}
