"""Tempos exclusivos do executor sequencial, por tentativa, em relógio monotônico."""
from collections import defaultdict
from contextlib import contextmanager
from contextvars import ContextVar
from math import ceil
from statistics import median
from time import perf_counter_ns

_active = ContextVar("batch_timings", default=None)


class Timings:
    def __init__(self):
        self.phases = defaultdict(list)
        self.stack = []
        self.started = perf_counter_ns()
        self.bars = 0
        self._token = _active.set(self)

    def finish(self):
        _active.reset(self._token)
        elapsed = perf_counter_ns()-self.started
        times = sum(sum(points) for points in self.phases.values())
        self.phases["coordination"].append(max(0, elapsed-times))
        report = {}
        for name, points in self.phases.items():
            sample = sorted(points)
            report[name] = dict(seconds=sum(points)/1e9, calls=len(points), median_ms=median(sample)/1e6,
                                p95_ms=sample[ceil(len(sample)*.95)-1]/1e6)
        return dict(scope="sequential_attempt", seconds=elapsed/1e9, phases=report, calculated_bars=self.bars,
                    bars_per_second=self.bars*1e9/max(1, elapsed))


@contextmanager
def phase(name):
    timer = _active.get()
    if timer is None:
        yield
        return
    timer.stack.append(0)
    start = perf_counter_ns()
    try:
        yield
    finally:
        elapsed = perf_counter_ns()-start
        timer.phases[name].append(max(0, elapsed-timer.stack.pop()))
        if timer.stack:
            timer.stack[-1] += elapsed
