"""Supervisão local da leitura de patrimônio. Só inicia por solicitação explícita."""
import multiprocessing
import secrets
import statistics
import threading
import time
from collections import deque

import psutil
from sqlalchemy.exc import SQLAlchemyError

from mt5_extracao.collector import equity
from .terminal import TerminalGateway


def _worker(channel, config, factory, expected):
    """Um processo por instância. Só os campos usados pela amostra cruzam o canal."""
    backend = factory() if factory is not None else None
    gateway = TerminalGateway(config, provider=(lambda: backend) if factory is not None else None)
    try:
        while channel.recv() == "read":
            raw = gateway.status(fresh=True).get("account")
            received = time.time_ns() // 1_000_000
            if not raw:
                channel.send(("offline", None, None))
                continue
            try:
                different = equity.identity(raw) != expected
                second = gateway.status(fresh=True).get("account")
                different |= equity.identity(second) != expected
            except ValueError:
                different = True
            if different:
                channel.send(("changed", None, None))
                return
            channel.send(("read", received, {k: raw.get(k) for k in ("login", "server", "currency", *equity.VALUES)}))
    except (EOFError, OSError):
        pass
    finally:
        channel.close()


class Supervisor:
    def __init__(self, ctx, factory=None):
        self.ctx = ctx
        self.factory = factory
        self._cv = threading.Condition()
        self._thread = None
        self._meter = None
        self._state = dict(active=False, generation=None, phase="off", count=0, error=None)

    def status(self):
        with self._cv:
            result = dict(self._state, rss_mib=None, cpu_pct=None, age_ms=None)
            if self._meter is not None:
                try:
                    result["rss_mib"] = round(self._meter.memory_info().rss / 2**20, 1)
                    wall = time.monotonic() - self._meter_started
                    if wall >= 1:
                        cpu = self._meter.cpu_times()
                        result["cpu_pct"] = round((cpu.user + cpu.system - self._cpu_start) * 100 / wall, 2)
                except (psutil.Error, OSError):
                    pass
            if result.get("last_ms"):
                result["age_ms"] = time.time_ns() // 1_000_000 - result["last_ms"]
            return result

    def _update(self, **changes):
        with self._cv:
            self._state.update(changes)
            self._cv.notify_all()

    def wait_samples(self, minimum, timeout):
        with self._cv:
            self._cv.wait_for(lambda: self._state["count"] >= minimum or not self._state["active"], timeout)
            return self._state["count"] >= minimum

    def start(self, scope, interval):
        gateway = self.ctx.gateway
        if self.factory is None and (type(gateway) is not TerminalGateway or gateway._provider is not None):
            raise ValueError("Fonte sem adaptador de coleta independente.")
        if not scope or scope != equity.identity(gateway.status(fresh=True).get("account")):
            raise ValueError("Identidade alterada. Confira a conta antes de iniciar.")
        if self.ctx.db is None:
            raise ValueError("Base de dados indisponível.")
        engine = self.ctx.db.engine
        with self._cv:
            if self._state["active"]:
                raise ValueError("Já existe um escritor ativo nesta instância.")
            owner = secrets.token_hex(16)
            equity.claim(engine, scope, owner, interval)
            self._state = dict(active=True, scope=dict(scope), generation=owner, interval=interval,
                               phase="starting", error=None, count=0, last_ms=None,
                               effective_ms=None, restarts=0, collisions=0)
            self._stop = threading.Event()
            self._thread = threading.Thread(target=self._run, args=(engine, dict(scope), owner, interval),
                                            daemon=True, name="plus-patrimonio")
            try:
                self._thread.start()
            except Exception:
                self._state.update(active=False, phase="failed")
                equity.release(engine, scope, owner)
                raise
            self.ctx.events.add("coletor", f"Coleta de patrimônio iniciada com intervalo de {interval} s.")
            return self.status()

    def stop(self, generation):
        with self._cv:
            if not generation or generation != self._state["generation"]:
                raise ValueError("O coletor mudou. Confira a sessão ativa.")
            if not self._state["active"]:
                return self.status()
            self._stop.set()
            self._update(phase="stopping")
            thread = self._thread
        thread.join(timeout=5)
        if thread.is_alive():
            raise ValueError("Parada pendente. Confira o coletor antes de prosseguir.")
        return self.status()

    def close(self):
        state = self.status()
        if state["active"]:
            self.stop(state["generation"])

    def _observe(self, engine, scope, owner, interval, times):
        context = multiprocessing.get_context("spawn")
        parent, child = context.Pipe()
        process = context.Process(target=_worker, args=(child, self.ctx.config_path, self.factory, scope),
                                  daemon=True, name="mt5plus-equity")
        try:
            process.start()
            child.close()
            with self._cv:
                try:
                    meter = psutil.Process(process.pid)
                    cpu = meter.cpu_times()
                    self._cpu_start = cpu.user + cpu.system
                    self._meter_started = time.monotonic()
                    self._meter = meter
                except (psutil.Error, OSError):
                    pass
            while not self._stop.is_set():
                started = time.monotonic()
                parent.send("read")
                while not parent.poll(0.1):
                    if self._stop.is_set():
                        return
                    if not process.is_alive() or time.monotonic() - started > 10:
                        raise EOFError
                phase, received, raw = parent.recv()
                if self._stop.is_set():
                    return
                if phase == "changed":
                    raise ValueError("Conta, servidor ou moeda mudou. Confira a identidade antes de reiniciar.")
                if phase == "offline":
                    equity.heartbeat(engine, scope, owner)
                    self._update(phase="offline", error="Terminal sem conta disponível. Aguardando reconexão.")
                else:
                    try:
                        inserted = equity.record(engine, scope, raw, received, owner=owner)
                    except equity.SlotConflict:
                        self._update(phase="waiting", collisions=self._state["collisions"] + 1,
                                     error="Segundo ocupado. Primeira amostra preservada.")
                    else:
                        if inserted:
                            times.append(received)
                            median = statistics.median(b-a for a, b in zip(times, list(times)[1:])) if len(times) > 1 else None
                            self._update(count=self._state["count"] + 1, last_ms=received,
                                         phase="running", error=None, effective_ms=median)
                self._stop.wait(max(0, interval - (time.monotonic() - started)))
        finally:
            with self._cv:
                self._meter = None
            parent.close()
            child.close()
            if process.pid:
                process.join(1)
                if process.is_alive():
                    process.terminate()
                    process.join(1)
                if process.is_alive():
                    process.kill()
                    process.join()
                process.close()

    def _run(self, engine, scope, owner, interval):
        failure = None
        times = deque(maxlen=61)
        delay = 1
        try:
            while not self._stop.is_set():
                previous = self._state["count"]
                try:
                    self._observe(engine, scope, owner, interval, times)
                except (EOFError, OSError):
                    if self._state["count"] > previous:
                        delay = 1
                    self.ctx.events.add("coletor", f"Leitura interrompida. Recuperação em {delay} s.", "WARNING")
                    self._update(phase="retry", restarts=self._state["restarts"] + 1,
                                 error=f"Leitura interrompida. Nova tentativa em {delay} s.")
                    remaining = delay
                    while remaining > 0 and not self._stop.is_set():
                        equity.heartbeat(engine, scope, owner)
                        self._stop.wait(min(5, remaining))
                        remaining -= 5
                    delay = min(30, delay * 2)
        except ValueError as exc:
            failure = str(exc)
        except Exception:
            failure = "Falha de coleta. Confira a base e a conexão antes de reiniciar."
        finally:
            try:
                equity.release(engine, scope, owner)
            except SQLAlchemyError:
                failure = "Não foi possível confirmar a liberação do escritor."
            self._update(active=False, phase="failed" if failure else "off", error=failure)
            self.ctx.events.add("coletor", "Coleta interrompida." if failure else "Coleta encerrada.",
                                "WARNING" if failure else "INFO")
