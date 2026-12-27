"""Telemetria efêmera de backtests locais. Sem segunda leitura da base ou da curva."""
from contextlib import contextmanager
from contextvars import ContextVar
import math
from threading import Condition, RLock
from uuid import uuid4
import time

_observer = ContextVar("backtest_observer", default=None)


def current():
    return _observer.get()


def _finite(value):
    return isinstance(value, (int, float)) and not isinstance(value, bool) and (not isinstance(value, int) or value.bit_length() < 1024) and math.isfinite(value)


def _label(value):
    return " ".join(str(value or "—").split())[:80]


def job_key(job):
    key = job.robot.key, job.symbol, job.timeframe
    return key + ((job.variant,) if getattr(job, "variant", None) else ())


class Stopped(ValueError):
    """Interrupção cooperativa de uma linha, sem cancelar as demais."""


class _Row:
    def __init__(self, lock, key, group):
        self.lock = lock
        self.wake = Condition(lock)
        self.id = uuid4().hex
        self.paused = self.stopping = self.parked = False
        self.sealed = False
        self.guard = None
        self.now = time.monotonic
        self.key, self.group = key, group
        self.state = "fila"
        self.start = self.duration = None
        self.bars = self.done = 0
        self.initial = self.peak = self.volume = self.dd = None
        self.best = self.best_time = self.worst = self.worst_time = None
        self.wins = self.count = 0
        self.gain = self.loss = 0.
        self.metrics = {}

    def check(self):
        with self.lock:
            if self.stopping:
                raise Stopped("Teste interrompido pelo monitor.")
            if not self.paused:
                return
            since = self.now()
            self.parked = True
            try:
                while self.paused and not self.stopping:
                    self.wake.wait(1)
                    if self.guard and self.guard.reason:
                        raise Stopped("Lote interrompido.")
                if self.stopping:
                    raise Stopped("Teste interrompido pelo monitor.")
                if self.start is not None:
                    self.start += self.now() - since
            finally:
                self.parked = False

    def seal(self):
        # O último ponto cooperativo antecede a gravação. Depois disso o resultado deve prevalecer.
        with self.lock:
            self.check()
            self.sealed = True

    def begin(self, capital, bars):
        self.check()
        with self.lock:
            self.initial = self.peak = float(capital)
            self.dd = self.volume = 0.
            self.bars = int(bars)

    def advance(self, done):
        self.check()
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
        evidence = m.get("financial_evidence") or run.get("view", {}).get("evidence") or {}
        self.metrics["exploratory"] = evidence.get("state") != "documented" or bool(
            m.get("exploratory") or run.get("view", {}).get("exploratory"))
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

    def progress(self, now):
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
        can_control = self.state in ("fila", "executando") and not self.stopping and not self.sealed
        if self.paused or self.stopping:
            eta = None
        state = self.state
        if self.stopping and self.state in ("fila", "executando"):
            state = "parando"
        elif self.paused:
            state = "pausado" if self.parked or self.state == "fila" else "pausando"
        return state, percent, eta, can_control

    def public(self, now):
        m = self.metrics
        count = m.get("trades", self.count if self.bars else None)
        net = m.get("net_profit", self.gain - self.loss if self.bars else None)
        hit = m.get("win_rate", self.wins / self.count if self.count else None) if count else None
        wins = self.wins if count == self.count else round(count * hit) if hit is not None else None
        status = m.get("profit_factor_status") or ("defined" if self.loss else
                                                  "no_losses" if self.count else "unknown" if count else "no_trades")
        pf = m.get("profit_factor", self.gain / self.loss if self.loss else None)
        state, percent, eta, can_control = self.progress(now)
        values = dict(id=self.id, paused=self.paused, stoppable=can_control, group=self.group, name=" · ".join(map(_label, self.key)), state=state,
                      percent=percent, eta=eta, bars=self.bars, processed=self.done,
                      exploratory=m.get("exploratory"), batch_id=getattr(self.watch, "batch_id", None),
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
        self.selection_changed = Condition(self.lock)
        self.active = True
        self.registry = registry
        self.recovery = None
        self.ident = self.restart = None
        for row in self.rows.values():
            row.now = self.now
            row.watch = self

    def prepared(self, budget):
        with self.lock:
            for row in self.rows.values():
                row.guard = budget
            self.batch_id = getattr(budget, "batch_id", None)
            if self.recovery:
                self.recovery.register(budget, self.rows)

    def before_decision(self, key, *, reuse):
        row = self.rows[key]
        if reuse:
            row.seal()
        else:
            row.check()

    def next_ready(self, keys):
        """Não estacionar na primeira linha quando todas as pendentes estão em pausa."""
        with self.lock:
            for index, key in enumerate(keys):
                if not self.rows[key].paused or self.rows[key].stopping:
                    return index
            self.selection_changed.wait(.5)  # Também conferir a interrupção externa do orçamento.
            return None

    def deferred(self, key):
        with self.lock:
            return self.rows[key].paused

    @contextmanager
    def track(self, key):
        with self.lock:
            row = self.rows[key]
            row.state, row.start = "executando", self.now()
        binding = _observer.set(row)
        try:
            if not self.ident:  # No teste individual, persistir o plano antes de aguardar a pausa.
                row.check()
            yield
        finally:
            _observer.reset(binding)

    def finish(self, key, run, reused=False, interrupted=False):
        with self.lock:
            row = self.rows[key]
            if row.state not in ("fila", "executando"):
                return
            row.paused = False
            if interrupted or (row.stopping and run is None):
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
            if self.recovery:
                self.recovery.close()
            for row in self.rows.values():
                if row.state in ("fila", "executando"):
                    row.state = "interrompido"
                    row.paused = False
                    row.wake.notify_all()


class Registry:
    """Cada API observa somente seus próprios trabalhos. Mantém o último conjunto até o próximo início."""
    def __init__(self, now=time.monotonic):
        self.now, self.lock = now, RLock()
        self.jobs = []
        self.version = 0
        self.revision = uuid4().hex

    def control(self, revision, action, target, *, offset=0, limit=None):
        with self.lock:
            if (revision != self.revision or action not in ("pause", "resume", "stop")
                    or (target is not None and not isinstance(target, str))):
                raise ValueError("Comando desatualizado. Confira a fila novamente.")
            changes = []
            for watch in self.jobs:
                if not watch.active:
                    continue
                for row in watch.rows.values():
                    if target is not None and row.id != target:
                        continue
                    if row.state not in ("fila", "executando") or row.stopping or row.sealed:
                        continue
                    if action == "stop" or row.paused != (action == "pause"):
                        changes.append((watch, row))
            if not changes:
                raise ValueError("O teste mudou de estado. Confira a fila.")
            self.revision = uuid4().hex
            for watch in {w for w, _ in changes}:
                before = [(r, r.paused, r.stopping) for w, r in changes if w is watch]
                for row, _, _ in before:
                    row.paused = action == "pause"
                    row.stopping = action == "stop"
                try:
                    if watch.recovery:
                        watch.recovery.update(watch.rows)
                except Exception as error:
                    for row, paused, stopping in before:
                        row.paused, row.stopping = paused, stopping
                    raise ValueError("Falha ao salvar o controle. Confira cada lote antes de continuar.") from error
                watch.selection_changed.notify_all()
                for row, _, _ in before:
                    row.wake.notify_all()
            return self.snapshot(offset=offset, limit=limit)

    def add(self, group, keys):
        watch = _Watch(self, group, keys)
        with self.lock:
            if not any(job.active for job in self.jobs):
                self.jobs.clear()
            elif len(self.jobs) >= 32:
                self.jobs = [job for job in self.jobs[:-16] if job.active] + self.jobs[-16:]
            self.version += 1
            self.revision = uuid4().hex
            self.jobs.append(watch)
        return watch

    def single(self, group, name, body, function, *args, ident=None, restart=None):
        fields = body if isinstance(body, dict) else {}
        key = tuple(map(_label, (name or fields.get("strategy"), fields.get("symbol"), fields.get("timeframe"))))
        watch = self.add(group, [key])
        watch.ident, watch.restart = ident, restart
        result = None
        try:
            with watch.track(key):
                result = function(*args)
                return result
        finally:
            watch.finish(key, result.get("run", result) if isinstance(result, dict) else None)
            watch.end()

    def snapshot(self, details=True, *, offset=0, limit=None):
        with self.lock:
            now = self.now()
            active = any(w.active for w in self.jobs)
            version, revision = self.version, self.revision
            records = [r for w in self.jobs for r in w.rows.values()]
            excluded = sum(getattr(w, "excluded", 0) for w in self.jobs)
            total = len(records)
            start = offset if 0 <= offset < total else 0
            stop = start+limit if limit else total
            # Só materializar métricas e rótulos da página visível. Totais e ações abrangem a fila inteira.
            rows = [r.public(now) for r in records[start:stop]] if details else []
            durations = [r.duration for r in records if r.duration]
            states, running = [], []
            progress = controllable = exploratory = paused = 0
            for r in records:
                state, portion, estimate, control = r.progress(now)
                states.append(state)
                if state == "executando":
                    running.append((portion, estimate))
                progress += portion or 0
                controllable += int(control)
                exploratory += int(r.metrics.get("exploratory") is True)
                paused += int(r.paused)
        reused = states.count("reutilizado")
        completed = states.count("concluído") + reused
        failed, pending = states.count("falhou"), states.count("fila")
        eta = None
        if running and all(delay is not None for _, delay in running):
            mean = (sum(durations) / len(durations) if durations else
                    sum(delay / (1 - fraction / 100) for fraction, delay in running) / len(running))
            eta = math.ceil(max(delay for _, delay in running) + pending * mean / len(running))
            for row in rows:
                if row["state"] == "fila":
                    row["eta"] = math.ceil(mean)
        if paused:
            eta = None
        percent = round(progress / total, 1) if total else 0
        page = dict(offset=start, running_index=states.index("executando") if running else None) if limit else {}
        return dict(**page, version=version, revision=revision, paused=paused, controllable=controllable,
                    total=total, running=len(running), active=active, completed=completed,
                    excluded=excluded, exploratory=exploratory, failed=failed, reused=reused, pending=pending,
                    interrupted=states.count("interrompido"),
                    percent=percent if completed + failed == total else min(99.9, percent), eta=eta, rows=rows)
