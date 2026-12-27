"""Histórico de ticks com a sessão já aberta no Plus, na mesma fila da extração de barras."""
import datetime as dt
import logging
import threading
from enum import Enum

from mt5_extracao.tick_extractor import TickExtractor, _epoch_ms
from mt5_extracao.timeframes import Timeframe
from .studies import StudyError

log = logging.getLogger(__name__)


class Series(Enum):
    TICKS = "ticks"


class _Cancelled(Exception):
    pass


class History:
    def __init__(self, gateway, account, symbol, bounds):
        self.gateway, self.account, self.symbol = gateway, account, symbol
        self.cancelled = threading.Event()
        self.start, last = bounds
        if not gateway.symbol_is_observed(symbol):
            raise StudyError("simbolo_indisponivel", "Escolha um símbolo nativo do servidor.", 409)
        bars = gateway.rates(symbol, Timeframe.M1.mt5, 1, start_pos=1)
        if bars is None or not len(bars) or gateway.account_identity() != account:
            raise StudyError("corte_indisponivel", "Não foi possível comprovar o último minuto fechado.", 409)
        minute = dt.datetime.fromtimestamp(int(bars[0]["time"]), dt.timezone.utc).replace(tzinfo=None)
        self.end = min(last + dt.timedelta(seconds=1), minute + dt.timedelta(minutes=1))
        if self.end <= self.start or minute.second:
            raise StudyError("periodo_invalido", "Confira a data e o horário do último minuto fechado.", 409)

    def cancel_extraction(self):
        self.cancelled.set()

    def verify(self):
        if self.cancelled.is_set():
            raise _Cancelled()
        if self.gateway.account_identity() != self.account or not self.gateway.symbol_is_observed(self.symbol):
            raise ValueError("A conexão, a conta ou a origem do símbolo mudou. Confira o terminal.")

    def get_ticks_range(self, symbol, a, b):
        import numpy as np
        import pandas as pd
        from mt5_extracao.analytics.data_eligibility import TICK_FIELDS

        self.verify()
        data = self.gateway.ticks_between(symbol, a, b)
        self.verify()
        if data is None:
            return None
        frame = pd.DataFrame(data)
        fields = [k for k in TICK_FIELDS if k != "seq"]
        if frame.empty:
            return pd.DataFrame(columns=fields)
        if not set(fields) <= set(frame):
            raise ValueError("Resposta sem todos os campos dos ticks.")
        if any(pd.api.types.is_bool_dtype(frame[k]) for k in fields):
            raise ValueError("Um indicador lógico não é um valor de tick.")
        seconds = pd.to_numeric(frame["time"], errors="coerce") if "time" in frame else None
        frame = frame[fields].apply(pd.to_numeric, errors="coerce")
        if seconds is not None and not (seconds == frame.time_msc // 1000).all():
            raise ValueError("Relógios de segundos e milissegundos divergentes na resposta de ticks.")
        integer = frame[["time_msc", "flags", "volume"]]
        if (not np.isfinite(frame.to_numpy(dtype=float)).all() or
                (integer < 0).any().any() or (integer > 2**63-1).any().any() or
                (frame["flags"] > 2**31-1).any() or (integer % 1 != 0).any().any() or
                (frame.volume_real < 0).any() or not frame.time_msc.is_monotonic_increasing or
                frame.time_msc.min() < _epoch_ms(a) or frame.time_msc.max() >= _epoch_ms(b)+1000):
            raise ValueError("Resposta de ticks inválida, desordenada ou fora da janela.")
        return frame[frame.time_msc < _epoch_ms(b)].copy()

    def run(self, db, progress, finished):
        error = result = None
        try:
            read = TickExtractor(self, db, chunk_hours=1).extract(
                self.symbol, self.start, self.end, progress=progress, protected=True)
            self.verify()
            result = dict(rows_added=read["rows"], verified=read["verified"], blocks=read["blocks"],
                          empty=read["empty"], reused=read["skipped"], through_exclusive=self.end.isoformat(),
                          clock="servidor", complete_market_coverage=None)
            if not read["verified"]:
                error = {"message": "Nenhum tick disponível no intervalo. Confira o histórico do terminal."}
        except _Cancelled:
            pass
        except ValueError as exc:
            error = {"message": str(exc)}
        except Exception:
            log.exception("Não foi possível extrair os ticks")
            error = {"message": "Falha na coleta. Verifique a conexão e a base antes de retomar."}
        finally:
            finished(result, error)
