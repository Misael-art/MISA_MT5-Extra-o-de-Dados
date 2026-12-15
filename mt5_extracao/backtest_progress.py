"""Telemetria efêmera de backtests locais. Sem segunda leitura da base ou da curva."""
from contextlib import contextmanager
from contextvars import ContextVar
import math
from threading import RLock
import time

_observer = ContextVar("backtest_observer", default=None)


def current():
    return _observer.get()


def _finite(value):
    return isinstance(value, (int, float)) and not isinstance(value, bool) and (not isinstance(value, int) or value.bit_length() < 1024) and math.isfinite(value)


def _label(value):
    return " ".join(str(value or "—").split())[:80]


def job_key(job):
    return job.robot.key, job.symbol, job.timeframe


class _Row:
    def __init__(self, lock, key, group):
        self.lock = lock
        self.key, self.group = key, group
        self.state = "fila"
        self.start = self.duration = None
        self.bars = self.done = 0
        self.initial = self.peak = self.volume = self.dd = None
        self.best = self.best_time = self.worst = self.worst_time = None
        self.wins = self.count = 0
        self.gain = self.loss = 0.
        self.metrics = {}

    def begin(self, capital, bars):
        with self.lock:
            self.initial = self.peak = float(capital)
            self.dd = self.volume = 0.
            self.bars = int(bars)

    def advance(self, done):
        with self.lock:
            self.done = int(done)

    def opened(self, volume):
        with self.lock:
            self.volume = max(self.volume or 0., float(volume))

    def closed(self, trade):
        with self.lock:
            self._trade(float(trade.pnl), trade.exit_time)

    def _trade(self, pnl, stamp):
        self.count += 1
        self.wins += int(pnl > 0)
        self.gain += max(pnl, 0.)
        self.loss += max(-pnl, 0.)
        if pnl > (self.best or 0):
            self.best, self.best_time = pnl, str(stamp)
        if pnl < (self.worst or 0):
            self.worst, self.worst_time = pnl, str(stamp)
        if self.initial is not None:
            balance = self.initial + self.gain - self.loss
            self.peak = max(self.peak, balance)
            if self.peak > 0:
                self.dd = max(self.dd, (self.peak - balance) / self.peak)

    def complete(self, run):
        # Conservar somente escalares. O livro salvo pode estar ausente em resumos antigos.
        m = run.get("metrics") or {}
        self.metrics = {k: m[k] for k in ("trades", "win_rate", "profit_factor", "net_profit",
                                         "max_drawdown_pct", "max_floating_drawdown_pct") if _finite(m.get(k))}
        for k in ("currency", "profit_factor_status"):
            if m.get(k):
                self.metrics[k] = _label(m[k])
        if _finite(m.get("initial_equity")):
            self.initial = float(m["initial_equity"])
        trades = run.get("trades") or []
        if not self.count and trades and len(trades) == m.get("trades") and all(
                isinstance(t, (list, tuple)) and len(t) >= 3 and _finite(t[1]) and _finite(t[2]) for t in trades):
            self.peak = self.initial
            self.dd = 0. if self.initial is not None else None
            for stamp, pnl, size, *_ in trades:
                self.opened(size)
                self._trade(pnl, stamp)

    def public(self, now):
        m = self.metrics
        count = m.get("trades", self.count if self.bars else None)
        net = m.get("net_profit", self.gain - self.loss if self.bars else None)
        hit = m.get("win_rate", self.wins / self.count if self.count else None) if count else None
        wins = self.wins if count == self.count else round(count * hit) if hit is not None else None
        status = m.get("profit_factor_status") or ("defined" if self.loss else
                                                  "no_losses" if self.count else "unknown" if count else "no_trades")
        pf = m.get("profit_factor", self.gain / self.loss if self.loss else None)
        fraction = self.done / self.bars if self.bars else 0.
        eta = None
        if self.state in ("concluído", "reutilizado", "falhou"):
            percent = 100
        elif self.state == "executando" and not self.bars:
            percent = None
        else:
            percent = min(99.9, round(fraction * 100, 1))
            if self.state == "executando" and 0 < fraction < 1 and now > self.start:
                eta = math.ceil((now - self.start) * (1 - fraction) / fraction)
        values = dict(group=self.group, name=" · ".join(map(_label, self.key)), state=self.state,
                      percent=percent, eta=eta, bars=self.bars, processed=self.done,
                      pf=pf if status == "defined" else None, pf_state=status, count=count, wins=wins, hit=hit,
                      initial=self.initial, net=net, currency=m.get("currency"),
                      balance=self.initial + net if net is not None and self.initial is not None else None,
                      volume=self.volume, dd=m.get("max_drawdown_pct", self.dd),
                      floating_dd=m.get("max_floating_drawdown_pct"),
                      worst=self.worst, worst_time=self.worst_time, best=self.best, best_time=self.best_time)
        return {k: None if isinstance(v, float) and not math.isfinite(v) else v for k, v in values.items()}


class _Watch:
    def __init__(self, registry, group, keys):
        self.lock, self.now = registry.lock, registry.now
        self.rows = {key: _Row(self.lock, key, group) for key in keys}
        self.active = True

    @contextmanager
    def track(self, key):
        with self.lock:
            row = self.rows[key]
            row.state, row.start = "executando", self.now()
        binding = _observer.set(row)
        try:
            yield
        finally:
            _observer.reset(binding)

    def finish(self, key, run, reused=False, interrupted=False):
        with self.lock:
            row = self.rows[key]
            if row.state not in ("fila", "executando"):
                return
            if interrupted:
                row.state = "interrompido"
            elif run is None:
                row.state = "falhou"
            else:
                row.state = "reutilizado" if reused else "concluído"
                if row.start is not None:
                    row.duration = self.now() - row.start
                row.complete(run)

    def end(self):
        with self.lock:
            self.active = False
            for row in self.rows.values():
                if row.state in ("fila", "executando"):
                    row.state = "interrompido"


class Registry:
    """Cada API observa somente seus próprios trabalhos. Mantém o último conjunto até o próximo início."""
    def __init__(self, now=time.monotonic):
        self.now, self.lock = now, RLock()
        self.jobs = []
        self.version = 0

    def add(self, group, keys):
        watch = _Watch(self, group, keys)
        with self.lock:
            if not any(job.active for job in self.jobs):
                self.jobs.clear()
            elif len(self.jobs) >= 32:
                self.jobs = [job for job in self.jobs[:-16] if job.active] + self.jobs[-16:]
            self.version += 1
            self.jobs.append(watch)
        return watch

    def single(self, group, name, body, function, *args):
        fields = body if isinstance(body, dict) else {}
        key = tuple(map(_label, (name or fields.get("strategy"), fields.get("symbol"), fields.get("timeframe"))))
        watch = self.add(group, [key])
        result = None
        try:
            with watch.track(key):
                result = function(*args)
                return result
        finally:
            watch.finish(key, result.get("run", result) if isinstance(result, dict) else None)
            watch.end()

    def snapshot(self, details=True):
        with self.lock:
            now = self.now()
            active = any(w.active for w in self.jobs)
            version = self.version
            records = [r for w in self.jobs for r in w.rows.values()]
            rows = [r.public(now) for r in records]
            durations = [r.duration for r in records if r.duration]
        total = len(rows)
        states = [r["state"] for r in rows]
        reused = states.count("reutilizado")
        completed = states.count("concluído") + reused
        failed, pending = states.count("falhou"), states.count("fila")
        running = [r for r in rows if r["state"] == "executando"]
        eta = None
        if running and all(r["eta"] is not None for r in running):
            # Estimativa por teste de mesmo peso, sem somar capital de execuções independentes.
            mean = (sum(durations) / len(durations) if durations else
                    sum(r["eta"] / (1 - r["percent"] / 100) for r in running) / len(running))
            eta = math.ceil(max(r["eta"] for r in running) + pending * mean / len(running))
            for row in rows:
                if row["state"] == "fila":
                    row["eta"] = math.ceil(mean)
        percent = round(sum(r["percent"] or 0 for r in rows) / total, 1) if total else 0
        return dict(version=version, total=total, running=len(running), active=active, completed=completed,
                    failed=failed, reused=reused, pending=pending, interrupted=states.count("interrompido"),
                    percent=percent if completed + failed == total else min(99.9, percent),
                    eta=eta, rows=rows if details else [])
