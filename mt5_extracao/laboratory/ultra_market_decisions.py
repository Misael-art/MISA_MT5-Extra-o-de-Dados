"""Verificação em fluxo das decisões do Expert frente às barras e regras congeladas."""
from collections import Counter
import math

import numpy as np

from ..analytics import datasets
from ..composition import BaseAdapter
from ..presets import candidates
from ..robots import tester_history


def point_levels(signals, bars, rules, spec):
    """O evento BAR já contém a distância em pontos. O vetor Python ainda tem a referência bruta."""
    from ..strategies.backtester import _signal_point_distance
    offset = rules.signal_stop_offset_points
    points = rules.signal_target_points
    if not offset and points is None:
        return signals
    result = signals.copy()
    gap = _signal_point_distance(offset,spec)
    distance = None if points is None else _signal_point_distance(points,spec)
    # Aqui comparamos o sinal antes do envio. O arredondamento ao tick do fill cabe ao motor.
    for side,direction in (("long",1),("short",-1)):
        stop = signals["stop_"+side]-direction*gap
        result["stop_"+side] = stop
        result["entry_"+side] &= np.isfinite(stop) & (stop>0) & ((bars.close-stop)*direction>0)
        if distance is not None:
            result["target_"+side] = bars.close+direction*distance
    return result


def reference(db,plan,*,check):
    """Vetores compactos de direção e níveis só para as entradas. Calcular uma vez por regra de sinal."""
    source = datasets.load(db,plan["basis"]["manifest"])
    if tester_history.digest_python(source)!=plan["basis"]["history"]:
        raise ValueError("As barras diferem da revisão individual do Tester.")
    bars = source.bars
    keys,rules = {},{}
    groups = {}
    for group in plan["index"]["groups"]:
        flags = None
        for action in group["actions"]:
            check()
            doc = candidates.get(db,run_id=action["origin"])
            if not doc or doc["fingerprint"]!=action["candidate"]:
                raise ValueError("Revisão ausente ou diferente para conferir o diário do Expert.")
            adapter = BaseAdapter(doc["candidate"]["composition"])
            magic = str(action["magic"])
            r = adapter.rules()
            rules[magic] = (r.target_r or 0, r.partial_r or 0, r.partial_fraction if r.partial_r else None,
                            int(r.breakeven_after_partial) if r.partial_r else None,
                            r.trailing_atr or 0, r.max_bars or 0, int(r.eod_exit))
            if flags is None:
                signals = point_levels(adapter.signals(bars),bars,r,source.spec)
                route = plan["routes"][action["priority"]]
                if "pool" in route:
                    from .ultra_group_decisions import pooled
                    pool = route["pool"]
                    values = pooled(pool, route["parameters"], bars, signals, check=check)
                    groups[magic] = (values, [row[1] for row in pool["members"]])
                bits = np.zeros(len(bars),dtype=np.uint8)
                values = {}
                for pos,label in enumerate(("entry_long","entry_short","exit_long","exit_short")):
                    bits |= signals[label].to_numpy(dtype=np.uint8)<<pos
                for pos,side in enumerate(("long","short")):
                    stop,target = (signals[key+"_"+side].to_numpy() for key in ("stop","target"))
                    for i in np.flatnonzero(bits & (1<<pos)):
                        values[i,pos] = float(stop[i]), float(target[i]) if math.isfinite(target[i]) else 0.
                flags = (bits,values)
                del signals
            keys[magic] = flags
    columns = ("open","high","low","close","tick_volume","real_volume","spread")
    return Decisions([tester_history.epoch(t) for t in bars.time],bars[list(columns)].to_numpy(),keys,
                     rules,source.spec.tick, [str(route["magic"]) for route in plan["routes"]], groups=groups)


class Decisions:
    """Mantém uma barra em trânsito. Falhas só contam com a primeira divergência para diagnóstico."""
    def __init__(self,times,rates,keys,rules,tick,order, *, groups=None):
        self.groups = groups or {}
        self.selection = None
        self.group_checks = Counter()
        self.conflicts = Counter()
        self.ranked = Counter()
        self.candidate = {}
        self.attempted = Counter()
        self.filled = {}
        self.times,self.rates,self.keys,self.rules,self.tick = times,rates,keys,rules,tick
        self.order = order
        self.index = {value:i for i,value in enumerate(times)}
        self.previous_rate = -1
        self.bar,self.current,self.last = None,[],{}
        self.decisions,self.signals,self.raw_signals = Counter(),Counter(),Counter()
        self.ignored,self.pending,self.reasons = Counter(),set(),Counter()
        self.first,self.raw = None,None
        self.rate_count,self.coverage,self.proposals = 0,0,0
        self.last_event = 0

    def _fault(self, code, **which):
        self.reasons[code]+=1
        if not self.first:
            self.first = dict(field=code,**which)

    def _flush(self):
        if self.bar is not None and self.current!=self.order:
            self._fault("priority",bar=self.bar,seen=self.current[:])
        if self.pending:
            self._fault("missing_disposition",bar=self.bar,signal=sorted(self.pending)[0])
        self.current.clear()
        self.pending.clear()

    def _rate(self, row):
        stamp = int(row[0])
        if stamp<=self.previous_rate:
            self._fault("rate_order",at=stamp)
        self.previous_rate=stamp
        self.rate_count+=1
        if stamp<self.times[0]:
            return
        i=self.index.get(stamp)
        if i is None or i!=self.coverage:
            self._fault("rate_clock",at=stamp)
            return
        self.coverage+=1
        actual=tuple(map(float,row[1:]))
        expected=self.rates[i]
        if any(not math.isfinite(a) or abs(a-b)> (self.tick*1e-6 if k<4 else 0)
               for k,(a,b) in enumerate(zip(actual,expected))):
            self._fault("rate_data",at=stamp,expected=[float(x) for x in expected],observed=list(row[1:]))

    def _group(self, magic, stamp, index):
        observed, self.selection = self.selection, None
        self.candidate.pop(magic, None)
        if magic not in self.groups:
            if observed:
                self._fault("unexpected_pool", owner=magic, closed=stamp)
            return
        table, names = self.groups[magic]
        if not observed or observed[:2] != (magic, stamp):
            self._fault("missing_pool", owner=magic, closed=stamp)
            return
        expected = (0,0,0,0,-1) if index is None else tuple(map(int, table[index]))
        if observed[2:] != expected:
            self._fault("pool", owner=magic, closed=stamp, expected=list(expected), actual=list(observed[2:]))
            return
        self.group_checks[magic] += 1
        a,b,c,d,winner = expected
        if winner >= 0:
            self.conflicts[magic] += a+b+c+d-1
            self.ranked[names[winner]] += 1
            self.candidate[magic] = names[winner]

    def _decision(self, row):
        magic,msc,bar,closed,*values=row
        stamp,start,at = int(msc),int(bar),int(closed)
        if self.bar!=start:
            self._flush()
            self.bar=start
        self.current.append(magic)
        if self.raw is None or self.raw[:3]+self.raw[4:5] != row[:4]:
            self._fault("missing_raw",owner=magic,bar=start)
        else:
            if (int(self.raw[3])>at or not 300<=int(self.raw[5])<=1500
                    or any(v not in ("0","1") for v in self.raw[6:10])):
                self._fault("source_window",owner=magic,bar=start)
            self.raw_signals[magic]+=int("1" in self.raw[6:8])
        self.raw=None
        if (magic not in self.keys or not at<start<=stamp//1000 or start<=self.last.get(magic,-1)
                or self.previous_rate!=at or stamp<self.last_event or any(v not in ("0","1") for v in values[:4])):
            self._fault("causality",owner=magic,bar=start,closed=at,msc=stamp)
            return
        self.last_event=stamp
        index = self.index.get(at)
        self._group(magic, at, index)
        bits,levels=self.keys[magic]
        previous=self.last.get(magic)
        self.last[magic]=start
        self.decisions[magic]+=1
        self.signals[magic]+=int("1" in values[:2])
        flags=sum((1<<pos) for pos,n in enumerate(values[:4]) if n=="1")
        if index is None:
            if start!=self.times[0] or previous is not None or flags&3:
                self._fault("unregistered_bar",owner=magic,bar=start)
        elif (index+1>=len(bits) or self.times[index+1]!=start
              or (previous is not None and previous!=at)
              or (previous is None and (index>299 or np.any(bits[:index]&3)))):
            self._fault("gap",owner=magic,bar=start)
        elif flags!=int(bits[index]):
            self._fault("directions",owner=magic,bar=start,python=int(bits[index]),tester=flags)
        for pos in (0,1):
            if not flags&(1<<pos):
                continue
            self.pending.add((magic,msc,pos))
            self.proposals+=1
            comparison=levels.get((index,pos))
            actual=float(values[4+pos]),float(values[6+pos])
            if not comparison or any(not math.isfinite(x) or abs(x-y)>self.tick/2+1e-12
                                     for x,y in zip(actual,comparison)):
                self._fault("signal_level",owner=magic,bar=start,direction=pos,python=comparison,tester=values[4:])

    def consume(self,kind,row):
        if kind=="RATE":
            self._rate(row)
        elif kind=="POOL":
            if self.raw is not None or self.selection is not None:
                self._fault("duplicate_pool")
            self.selection = (row[0], *map(int,row[1:]))
        elif kind=="RAW":
            if self.raw is not None:
                self._fault("duplicate_raw")
            self.raw=row
        elif kind=="BAR":
            self._decision(row)
        elif kind=="IGNORED":
            key=row[0],row[1],int(row[2]=="-1")
            if key in self.pending:
                self.pending.remove(key)
                self.ignored[row[3]]+=1
        else:
            if kind=="ENTRY":
                key=row[0],row[1],int(row[2])
                if key not in self.pending:
                    self._fault("unplanned_entry",key=key)
                if row[0] in self.groups:
                    current = self.candidate.get(row[0])
                    if current is None:
                        self._fault("group_ownership", owner=row[0], msc=row[1])
                    else:
                        self.attempted[current] += 1
                        if row[3] == "4":
                            ticket = int(row[7])
                            if ticket <= 0 or ticket in self.filled:
                                self._fault("group_fill", deal=ticket)
                            self.filled[ticket] = current
                self.pending.discard(key)
            elif kind=="RULES":
                expected=self.rules.get(row[0])
                if (not expected or len(row) != 1 + len(expected) or
                        any(not math.isfinite(float(v)) or
                            (n is not None and not math.isclose(float(v), n, abs_tol=1e-8))
                            for v,n in zip(row[1:],expected))):
                    self._fault("rules",owner=row[0])
            return False
        return True

    def finish(self):
        self._flush()
        if self.selection is not None or any(self.group_checks[k] != self.decisions[k] for k in self.groups):
            self._fault("group_coverage")
        if self.raw or self.coverage!=len(self.times)-1 or set(self.last)!=set(self.keys) or any(
                t!=self.times[-1] for t in self.last.values()):
            self._fault("coverage")
        return dict(first=self.first,failures=dict(self.reasons),bars=sum(self.decisions.values()),
                    rates=self.rate_count,matched_times=self.coverage,proposals=self.proposals,
                    explicitly_ignored=dict(self.ignored), complete=not self.reasons,
                    **(dict(pool_bars=dict(self.group_checks), lower_priority=dict(self.conflicts),
                             selected=dict(self.ranked), entry_decisions=dict(self.attempted)) if self.groups else {}))
