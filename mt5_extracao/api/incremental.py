"""Atualiza séries nativas do MT5 pelo extrator canônico."""
import datetime as dt
import logging
import threading
import time
import uuid

import pandas as pd

from mt5_extracao import resample, services
from mt5_extracao.analytics import datasets
from mt5_extracao.indicator_calculator import IndicatorCalculator
from mt5_extracao.timeframes import Timeframe

from .studies import StudyError

log = logging.getLogger(__name__)


def validate_series(body):
    if body == {}:  # chamada do piloto, antes de haver seleção de série
        return "EURUSD", Timeframe.M1, None
    if not isinstance(body, dict):
        raise StudyError("parametro_invalido", "Informe o símbolo e o timeframe da série.", 422)
    symbol, timeframe = body.get("symbol"), body.get("timeframe")
    if not isinstance(symbol, str) or not symbol.strip() or len(symbol) > 64:
        raise StudyError("simbolo_invalido", "Informe o símbolo como aparece no MT5.", 422)
    if not isinstance(timeframe, str) or timeframe not in Timeframe.__members__:
        raise StudyError("timeframe_invalido", "Selecione um timeframe nativo do MT5.", 422)
    period = None
    if "period" in body:
        dates = body["period"]
        try:
            start_raw, end_raw = dates["start"], dates["end"]
            start, end = dt.date.fromisoformat(start_raw), dt.date.fromisoformat(end_raw)
            if (start.isoformat(), end.isoformat()) != (start_raw, end_raw) or not dt.date(1970, 1, 1) <= start <= end:
                raise ValueError
        except (KeyError, TypeError, ValueError):
            raise StudyError("periodo_invalido", "Informe o início e o fim em AAAA-MM-DD, em ordem, a partir de 1970.", 422) from None
        period = (start, end)
    return symbol.strip(), Timeframe[timeframe], period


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
        end_dt = min(end_dt, self.cutoff)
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
            if expected is not None and start_dt <= expected <= end_dt and (frame.empty or not frame["time"].eq(expected).any()):
                self.problem = "O terminal não cobriu uma das barras de referência. Confira o histórico da série e o limite de barras do MT5."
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
            if job["state"] == "executando" and not job["cancel_requested"]:
                self._extractor.cancel_extraction()
                job["cancel_requested"] = True
                job["stage"] = "Cancelamento solicitado. O bloco em leitura pode terminar e ser gravado."
            return job.copy()

    def submit(self, ctx, symbol, tf, period=None):
        with self._lock:
            if self._extractor is not None:
                raise StudyError("extracao_em_andamento", "Já existe uma extração do MT5 em andamento.", 409)
            db = ctx.db
            if db is None:
                raise StudyError("base_indisponivel", ctx.db_error or "Base indisponível.", 503)
            gateway = ctx.gateway
            account = gateway.account_identity()
            if account is None:
                raise StudyError("terminal_indisponivel", "Conecte o MT5 antes de atualizar a série.", 409)
            identity = datasets.identity(db)
            source = (identity["provider"], identity["server"])
            if source != ("mt5", account[1]) and (source != (None, None) or db.data_inventory()):
                raise StudyError("origem_divergente", "O servidor do terminal precisa corresponder à origem MT5 declarada na base.", 409)
            if not gateway.symbol_is_observed(symbol):
                raise StudyError("simbolo_indisponivel", f"O terminal precisa oferecer {symbol} como símbolo nativo.", 409)
            if (symbol, tf.name) in resample.origins(db):
                raise StudyError("serie_montada", "Esta série foi montada a partir de outro timeframe. Atualize a série de origem e refaça o resample.", 409)
            bars = gateway.rates(symbol, tf.mt5, 1, start_pos=1)
            if gateway.account_identity() != account or bars is None or len(bars) == 0:
                raise StudyError("corte_indisponivel", "Não foi possível confirmar a última barra fechada no terminal.", 409)
            cutoff = dt.datetime.fromtimestamp(int(bars[0]["time"]), dt.timezone.utc).replace(tzinfo=None)
            period_start = period_end = None
            if period:
                period_start = dt.datetime.combine(period[0], dt.time.min)
                period_end = min(dt.datetime.combine(period[1], dt.time(23, 59, 59)), cutoff)
                if period_start > period_end:
                    raise StudyError("periodo_sem_barras_fechadas",
                                     "O período começa depois da última barra fechada do terminal.", 409)
            table = db.get_table_name_for_symbol(symbol, tf.label)
            anchor = db.get_last_timestamp(table)
            if anchor is not None and cutoff < anchor:
                raise StudyError("terminal_atrasado", "A última barra fechada do terminal é anterior à última barra gravada.", 409)
            before = db.get_table_summary(table) if anchor is not None else {"total_registros": 0}
            if before is None:
                raise StudyError("base_indisponivel", "Não foi possível conferir o estado da série gravada.", 503)
            history = _History(gateway, account, anchor, cutoff)
            extractor = services.create_extractor(ctx.config, history, db, IndicatorCalculator())
            extractor.external_source = None
            job_id = uuid.uuid4().hex
            request = {"symbol": symbol, "timeframe": tf.name}
            mode = "initial" if anchor is None else "incremental"
            if period:
                request["period"] = {"start": period[0].isoformat(), "end": period[1].isoformat()}
                mode = "history"
            job = {"job_id": job_id, "request": request, "state": "executando", "mode": mode,
                   "created": time.monotonic(), "stage": "Lendo as barras fechadas do MT5", "current": 0, "total": 1,
                   "source": history.data_source(), "cancel_requested": False, "error": None, "result": None}
            self._jobs[job_id] = job
            self._extractor = extractor
            try:
                def finished(ok, _failed, canceled):
                    self._finish(ctx, db, table, job, history, before, ok, canceled, period_end)

                if period_start is None:
                    extractor.update_symbols([symbol], tf.mt5, tf.label, include_indicators=False, max_workers=1,
                                             now=cutoff, default_days=max(14, (90 * tf.minutes + 1439) // 1440),
                                             finished_callback=finished)
                else:
                    # O extrator percorre enquanto início < fim. Uma barra no próprio início também é válida.
                    extraction_end = period_end if period_end > period_start else period_end + dt.timedelta(seconds=1)
                    extractor.extract_data([symbol], tf.mt5, tf.label, period_start, extraction_end,
                                           include_indicators=False, overwrite=False, max_workers=1,
                                           finished_callback=finished)
            except Exception:
                self._extractor = None
                del self._jobs[job_id]
                raise
            if len(self._jobs) > 20:
                del self._jobs[next(iter(self._jobs))]
            return job.copy()

    def _finish(self, ctx, db, table, job, history, before, ok, canceled, period_end=None):
        result = None
        error = None
        try:
            last = db.get_last_timestamp(table)
            after = db.get_table_summary(table) if last is not None else {"total_registros": 0}
            if after is None:
                raise RuntimeError("Série indisponível após a extração")
            result = {"rows_added": int(after["total_registros"]) - int(before["total_registros"]),
                      "rows": int(after["total_registros"]), "previous_last": history.anchor.isoformat() if history.anchor else None,
                      "last": last.isoformat() if last else None, "closed_through": history.cutoff.isoformat(), "clock": "servidor"}
            if period_end is not None:
                start = dt.date.fromisoformat(job["request"]["period"]["start"])
                tf = Timeframe[job["request"]["timeframe"]]
                found = db.load_ohlcv(job["request"]["symbol"], tf.label,
                                      start=dt.datetime.combine(start, dt.time.min), end=period_end, limit=1)
                result.update(period_through=period_end.isoformat(), period_has_bars=not found.empty)
            needs_cutoff = period_end is None or period_end == history.cutoff
            if not canceled and (not ok or (needs_cutoff and (last is None or last < history.cutoff))):
                error = history.problem or "A base não confirmou todos os blocos. Repita a extração e confira a qualidade da série."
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
