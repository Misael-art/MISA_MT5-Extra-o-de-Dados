"""Piloto EURUSD M1: atualiza a série gravada pelo extrator canônico."""
import datetime as dt
import logging
import threading
import time
import uuid

import pandas as pd

from mt5_extracao import services
from mt5_extracao.analytics import datasets
from mt5_extracao.indicator_calculator import IndicatorCalculator
from mt5_extracao.timeframes import Timeframe

from .studies import StudyError

SYMBOL = "EURUSD"
TF = Timeframe.M1
log = logging.getLogger(__name__)


class _History:
    """Adaptador do extrator para a sessão já aberta pelo Plus."""

    def __init__(self, gateway, account, anchor, cutoff):
        self.gateway = gateway
        self.account = account
        self.anchor = anchor
        self.cutoff = cutoff
        self.problem = None

    def data_source(self):
        return {"provider": "mt5", "server": self.account[1]}

    def data_origin(self, symbol):
        return "observed"

    def last_error(self):
        return self.problem

    def get_historical_data(self, symbol, timeframe, *, start_dt, end_dt, bars):
        if self.gateway.account_identity() != self.account:
            self.problem = "O terminal desconectou ou mudou de conta ou servidor durante a extração."
            return None
        data = self.gateway.rates_between(symbol, timeframe, start_dt, end_dt)
        if self.gateway.account_identity() != self.account:
            self.problem = "O terminal desconectou ou mudou de conta ou servidor durante a leitura."
            return None
        if data is None:
            self.problem = "O MT5 não devolveu o intervalo solicitado."
            return None
        frame = pd.DataFrame(data)
        if not frame.empty:
            frame["time"] = pd.to_datetime(frame["time"], unit="s")
            frame = frame.loc[frame["time"].between(start_dt, end_dt)]
        for expected in (self.anchor, self.cutoff):
            if start_dt <= expected <= end_dt and (frame.empty or not frame["time"].eq(expected).any()):
                self.problem = "O histórico do terminal não cobriu uma das barras de referência. Confira o histórico M1 e o limite de barras do MT5."
                return None
        self.problem = None
        return frame


class IncrementalJobs:
    def __init__(self):
        self._lock = threading.Lock()
        self._jobs = {}
        self._extractor = None

    def items(self):
        with self._lock:
            return [job.copy() for job in self._jobs.values()]

    def latest(self):
        with self._lock:
            return self._jobs[next(reversed(self._jobs))].copy() if self._jobs else None

    def cancel(self, job_id):
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                return None
            if job["state"] == "executando":
                self._extractor.cancel_extraction()
                job["stage"] = "Cancelamento solicitado. Blocos já gravados são preservados."
            return job.copy()

    def submit(self, ctx):
        with self._lock:
            if self._extractor is not None:
                raise StudyError("extracao_em_andamento", "Já existe uma atualização de EURUSD M1 em andamento.", 409)
            db = ctx.db
            if db is None:
                raise StudyError("base_indisponivel", ctx.db_error or "Base indisponível.", 503)
            table = db.get_table_name_for_symbol(SYMBOL, TF.label)
            anchor = db.get_last_timestamp(table)
            if anchor is None:
                raise StudyError("serie_ausente", "A atualização exige uma série EURUSD M1 já gravada.", 409)
            gateway = ctx.gateway
            account = gateway.account_identity()
            if account is None:
                raise StudyError("terminal_indisponivel", "Conecte o MT5 antes de atualizar EURUSD M1.", 409)
            identity = datasets.identity(db)
            if (identity["provider"], identity["server"]) != ("mt5", account[1]):
                raise StudyError("origem_divergente", "O servidor do terminal precisa corresponder à origem MT5 declarada na base.", 409)
            if not gateway.symbol_is_observed(SYMBOL):
                raise StudyError("simbolo_indisponivel", "O terminal precisa oferecer EURUSD como símbolo nativo.", 409)
            bars = gateway.rates(SYMBOL, TF.mt5, 1, start_pos=1)
            if gateway.account_identity() != account or bars is None or len(bars) == 0:
                raise StudyError("corte_indisponivel", "Não foi possível confirmar a última barra M1 fechada no terminal.", 409)
            cutoff = dt.datetime.fromtimestamp(int(bars[0]["time"]), dt.timezone.utc).replace(tzinfo=None)
            if cutoff < anchor:
                raise StudyError("terminal_atrasado", "A última barra fechada do terminal é anterior à última barra gravada.", 409)
            before = db.get_table_summary(table)
            if before is None:
                raise StudyError("base_indisponivel", "Não foi possível conferir o estado da série EURUSD M1.", 503)
            history = _History(gateway, account, anchor, cutoff)
            extractor = services.create_extractor(ctx.config, history, db, IndicatorCalculator())
            extractor.external_source = None
            job_id = uuid.uuid4().hex
            job = {"job_id": job_id, "request": {"symbol": SYMBOL, "timeframe": TF.name}, "state": "executando",
                   "created": time.monotonic(), "stage": "Lendo as barras fechadas do MT5", "current": 0, "total": 1,
                   "source": history.data_source(), "error": None, "result": None}
            self._jobs[job_id] = job
            self._extractor = extractor
            try:
                extractor.update_symbols(
                    [SYMBOL], TF.mt5, TF.label, include_indicators=False, max_workers=1, now=cutoff,
                    finished_callback=lambda ok, failed, canceled: self._finish(
                        ctx, db, table, job, history, before, ok, canceled),
                )
            except Exception:
                self._extractor = None
                del self._jobs[job_id]
                raise
            if len(self._jobs) > 20:
                del self._jobs[next(iter(self._jobs))]
            return job.copy()

    def _finish(self, ctx, db, table, job, history, before, ok, canceled):
        result = None
        error = None
        try:
            after = db.get_table_summary(table)
            last = db.get_last_timestamp(table)
            if after is None or last is None:
                raise RuntimeError("Série indisponível após a extração")
            result = {"rows_added": int(after["total_registros"]) - int(before["total_registros"]),
                      "rows": int(after["total_registros"]), "previous_last": history.anchor.isoformat(),
                      "last": last.isoformat(), "closed_through": history.cutoff.isoformat(), "clock": "servidor"}
            if not canceled and (not ok or last < history.cutoff):
                error = history.problem or "A base não confirmou todos os blocos. Repita a atualização e confira a qualidade da série."
        except Exception:
            log.exception("Não foi possível conferir a atualização incremental")
            error = "Não foi possível conferir a série depois da extração."
        finally:
            with ctx._cache_lock:
                for key in ("inventory", "base_extras"):
                    ctx._cache.pop(key, None)
            with self._lock:
                job.update(state="cancelado" if canceled else ("erro" if error else "concluido"),
                           stage="Atualização encerrada", result=result, error={"message": error} if error else None,
                           current=1, elapsed_s=round(time.monotonic() - job["created"], 1))
                self._extractor = None
