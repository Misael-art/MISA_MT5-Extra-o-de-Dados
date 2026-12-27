"""Atualiza séries nativas do MT5 pelo extrator canônico."""
import datetime as dt
import logging
import threading
import time
import uuid
from dataclasses import dataclass

from mt5_extracao import services
from mt5_extracao.timeframes import Timeframe

from .studies import StudyError
from . import tick_history

log = logging.getLogger(__name__)


def validate_series(body):
    if body == {}:  # chamada do piloto, antes de haver seleção de série
        return ["EURUSD"], Timeframe.M1, None
    if not isinstance(body, dict):
        raise StudyError("parametro_invalido", "Informe o símbolo e o timeframe da série.", 422)
    timeframe = body.get("timeframe")
    symbols = body.get("symbols") if "symbols" in body else [body.get("symbol")]
    if ("symbols" in body and "symbol" in body) or not isinstance(symbols, list) or not symbols or any(
        not isinstance(symbol, str) or not symbol.strip() or len(symbol) > 64 for symbol in symbols
    ):
        raise StudyError("simbolo_invalido", "Informe os símbolos como aparecem no MT5.", 422)
    symbols = list(dict.fromkeys(symbol.strip() for symbol in symbols))
    if not isinstance(timeframe, str) or (timeframe != 'TICKS' and timeframe not in Timeframe.__members__):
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
    if timeframe == "TICKS":
        if (not period or period[1] == dt.date.max or set(body) != {"period", "symbol", "timeframe", "acknowledge"}
                or body["acknowledge"] is not True):
            raise StudyError("parametro_invalido", "Confirme a coleta de um ativo por período.", 422)
        return symbols, tick_history.Series.TICKS, period
    return symbols, Timeframe[timeframe], period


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
        import pandas as pd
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


@dataclass(frozen=True)
class _SeriesRead:
    symbol: str
    table: str
    history: _History
    rows_before: int
    period_end: dt.datetime | None


def _prepare_series(db, gateway, account, symbol, tf, origins, bounds):
    if not gateway.symbol_is_observed(symbol):
        raise StudyError("simbolo_indisponivel", f"O terminal precisa oferecer {symbol} como símbolo nativo.", 409)
    if (symbol, tf.name) in origins:
        raise StudyError("serie_montada", f"{symbol} {tf.name} foi montada a partir de outro timeframe. "
                         "Atualize a série de origem e refaça o resample.", 409)
    bars = gateway.rates(symbol, tf.mt5, 1, start_pos=1)
    if gateway.account_identity() != account or bars is None or len(bars) == 0:
        raise StudyError("corte_indisponivel", f"Não foi possível confirmar a última barra fechada de {symbol}.", 409)
    cutoff = dt.datetime.fromtimestamp(int(bars[0]["time"]), dt.timezone.utc).replace(tzinfo=None)
    period_end = None
    if bounds:
        period_start, selected_end = bounds
        period_end = min(selected_end, cutoff)
        if period_start > period_end:
            raise StudyError("periodo_sem_barras_fechadas",
                             f"O período começa depois da última barra fechada de {symbol}.", 409)
    table = db.get_table_name_for_symbol(symbol, tf.label)
    anchor = db.get_last_timestamp(table)
    if anchor is not None and cutoff < anchor:
        raise StudyError("terminal_atrasado", f"A última barra fechada de {symbol} é anterior à última gravada.", 409)
    before = db.get_table_summary(table) if anchor is not None else {"total_registros": 0}
    if before is None:
        raise StudyError("base_indisponivel", f"Não foi possível conferir o estado da série {symbol}.", 503)
    return _SeriesRead(symbol, table, _History(gateway, account, anchor, cutoff),
                       int(before["total_registros"]), period_end)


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

    def submit(self, ctx, symbols, tf, period=None):
        from mt5_extracao import resample
        from mt5_extracao.analytics import datasets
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

            bounds = None
            request = {"timeframe": tf.name}
            if len(symbols) == 1:
                request["symbol"] = symbols[0]
            else:
                request["symbols"] = symbols
            if period:
                bounds = (dt.datetime.combine(period[0], dt.time.min), dt.datetime.combine(period[1], dt.time(23, 59, 59)))
                request["period"] = {"start": period[0].isoformat(), "end": period[1].isoformat()}
            if tf is tick_history.Series.TICKS:
                if source != ("mt5", account[1]):
                    raise StudyError("origem_indefinida", "Colete barras do MT5 primeiro para identificar a base.", 409)
                return self._start_ticks(ctx, db, request, tick_history.History(gateway, account, symbols[0], bounds))
            origins = resample.origins(db)
            series = [_prepare_series(db, gateway, account, symbol, tf, origins, bounds) for symbol in symbols]
            if len({item.table for item in series}) != len(series):
                raise StudyError("series_conflitantes", "Os símbolos selecionados apontam para a mesma tabela na base.", 409)
            job_id = uuid.uuid4().hex
            mode = "initial" if all(item.history.anchor is None for item in series) else "incremental"
            job = {"job_id": job_id, "request": request, "state": "executando", "mode": "history" if period else mode,
                   "created": time.monotonic(), "stage": "", "current": 0, "total": len(series),
                   "source": series[0].history.data_source(), "cancel_requested": False, "error": None, "result": None}
            self._register(job)
            self._advance(ctx, db, job, series, tf, bounds[0] if bounds else None, [])
            return job.copy()

    def _register(self, job):
        self._jobs[job["job_id"]] = job
        if len(self._jobs) > 20:
            del self._jobs[next(iter(self._jobs))]

    def _start_ticks(self, ctx, db, request, history):
        job = dict(job_id=uuid.uuid4().hex, request=request, mode="history", state="executando",
                   created=time.monotonic(), stage="Conferindo os ticks", current=0, total=100,
                   source={"provider": "mt5", "server": history.account[1]},
                   cancel_requested=False, error=None, result=None)

        def progress(pct, message):
            with self._lock:
                job.update(stage=message, current=pct)

        def finished(result, error):
            with ctx._cache_lock:
                for key in ("inventory", "base_extras"):
                    ctx._cache.pop(key, None)
            with self._lock:
                state = "cancelado" if job["cancel_requested"] else "erro" if error else "concluido"
                job.update(state=state, result=result, error=error, stage="Coleta encerrada",
                           elapsed_s=round(time.monotonic() - job["created"], 1))
                self._extractor = None

        worker = threading.Thread(target=history.run, args=(db, progress, finished), name="plus-ticks", daemon=True)
        worker.start()
        self._register(job)
        self._extractor = history
        return job.copy()

    def _advance(self, ctx, db, job, series, tf, period_start, results):
        """Sob o lock, inicia só a próxima série ou encerra o trabalho inteiro."""
        while len(results) < len(series) and not job["cancel_requested"]:
            index = len(results)
            item = series[index]
            job.update(current=index, stage=f"Lendo as barras fechadas de {item.symbol}")
            try:
                if item.history.gateway.account_identity() != item.history.account:
                    raise StudyError("terminal_alterado", "O terminal desconectou ou mudou de conta antes desta série.", 409)
                self._start_series(ctx, db, job, series, tf, period_start, results, item)
                return
            except StudyError as exc:
                message = str(exc)
            except Exception:
                log.exception("Não foi possível iniciar a extração de %s", item.symbol)
                message = "Não foi possível iniciar a extração desta série."
            results.append({"symbol": item.symbol, "state": "erro", "result": None, "error": {"message": message}})

        failed = [row for row in results if row["state"] == "erro"]
        canceled = job["cancel_requested"]
        state = "cancelado" if canceled else "erro" if failed else "concluido"
        result = {"series": results + [
            {"symbol": item.symbol, "state": "nao_iniciada", "result": None, "error": None}
            for item in series[len(results):]
        ]}
        error = {"message": f"{len(failed)} série(s) com falha. Confira o resultado por ativo."} if failed else None
        if len(series) == 1:
            result, error = results[0]["result"], results[0]["error"]
        job.update(state=state, stage="Extração encerrada", result=result, error=error,
                   current=len(results), elapsed_s=round(time.monotonic() - job["created"], 1))
        self._extractor = None

    def _start_series(self, ctx, db, job, series, tf, period_start, results, item):
        from mt5_extracao.indicator_calculator import IndicatorCalculator
        extractor = services.create_extractor(ctx.config, item.history, db, IndicatorCalculator())
        extractor.external_source = None
        self._extractor = extractor

        def finished(ok, _failed, canceled):
            row = _series_result(db, item, tf, period_start, ok, canceled)
            with ctx._cache_lock:
                for key in ("inventory", "base_extras"):
                    ctx._cache.pop(key, None)
            with self._lock:
                if canceled:
                    job["cancel_requested"] = True
                self._advance(ctx, db, job, series, tf, period_start, [*results, row])

        if period_start is None:
            extractor.update_symbols([item.symbol], tf.mt5, tf.label, include_indicators=False, max_workers=1,
                                     now=item.history.cutoff, default_days=max(14, (90 * tf.minutes + 1439) // 1440),
                                     finished_callback=finished)
        else:
            # O laço do extrator exige início < fim. A barra única continua limitada pelo adaptador.
            end = max(item.period_end, period_start + dt.timedelta(seconds=1))
            extractor.extract_data([item.symbol], tf.mt5, tf.label, period_start, end,
                                   include_indicators=False, overwrite=False, max_workers=1, finished_callback=finished)


def _series_result(db, item, tf, period_start, ok, canceled):
    result = error = None
    history = item.history
    try:
        last = db.get_last_timestamp(item.table)
        after = db.get_table_summary(item.table) if last is not None else {"total_registros": 0}
        if after is None:
            raise RuntimeError("Série indisponível após a extração")
        rows = int(after["total_registros"])
        result = {"rows_added": rows - item.rows_before, "rows": rows,
                  "previous_last": history.anchor.isoformat() if history.anchor else None,
                  "last": last.isoformat() if last else None, "closed_through": history.cutoff.isoformat(),
                  "clock": "servidor"}
        if item.period_end is not None:
            found = db.load_ohlcv(item.symbol, tf.label, start=period_start, end=item.period_end, limit=1)
            result.update(period_through=item.period_end.isoformat(), period_has_bars=not found.empty)
        needs_cutoff = item.period_end is None or item.period_end == history.cutoff
        if not canceled and (not ok or (needs_cutoff and (last is None or last < history.cutoff))):
            error = history.problem or "A base não confirmou todos os blocos. Repita a extração e confira a qualidade da série."
    except Exception:
        log.exception("Não foi possível conferir a atualização incremental")
        error = "Não foi possível conferir a série depois da extração."
    return {"symbol": item.symbol, "state": "cancelado" if canceled else "erro" if error else "concluido",
            "result": result, "error": {"message": error} if error else None}
