"""Sinais de barras fechadas do terminal, compartilhados pelas interfaces."""
from collections import OrderedDict
from dataclasses import dataclass
import threading
import time

import pandas as pd

from mt5_extracao.strategies.super_atr_cross import PAIRS, SuperAtrCross
from mt5_extracao.timeframes import Timeframe, parse

ROBOT_KEY = "python:super_atr_cross"
SEED_BARS = 4320
MAX_BARS = 20000
MINUTE = pd.Timedelta(minutes=1)
COLUMNS = ["open", "high", "low", "close"]


def _bars(raw):
    frame = pd.DataFrame(raw)
    if frame.empty:
        return frame
    dates = frame.pop("time")
    if pd.api.types.is_numeric_dtype(dates):
        dates = pd.to_datetime(dates, unit="s")
    else:
        dates = pd.to_datetime(dates)
    if (dates.isna().any() or not dates.is_monotonic_increasing
            or dates.duplicated().any() or not dates.eq(dates.dt.floor("min")).all()):
        raise ValueError("O terminal retornou horários M1 inconsistentes. Aguardando nova leitura.")
    return frame[COLUMNS].set_axis(pd.DatetimeIndex(dates, name="time"))


def _stamp(timestamp):
    return timestamp.isoformat(timespec="minutes") if timestamp is not None else None


def _events(bars, timeframe, current, previous=None):
    frame = bars.reset_index()
    strategy = SuperAtrCross(timeframe_maior=timeframe.name)
    output = strategy.gerar_sinais(frame)
    events, position = [], None
    for i in output.index[output.entry_long | output.entry_short]:
        entry = "compra" if output.entry_long.iat[i] else "venda"
        if entry == position:
            continue
        confirmed = bars.index[i] + MINUTE
        events.append({"at": _stamp(confirmed), "entry": entry, "exit": position,
                       "live": previous is not None and confirmed == current,
                       "close": float(bars.close.iat[i])})
        position = entry
    return events[-40:], position


@dataclass
class _Reading:
    bars: pd.DataFrame
    current: pd.Timestamp
    events: list
    position: str | None
    message: str | None = None


class SuperAtrSignals:
    """Mantém a semente do Super ATR enquanto observa o mesmo símbolo e conta."""

    def __init__(self):
        self._lock = threading.Lock()
        self._readings = OrderedDict()

    def poll(self, symbol, timeframe, account_identity, rates):
        """Observa o índice 0 como prova de que as barras anteriores fecharam."""
        symbol = symbol.strip()
        major = parse(timeframe)
        if not symbol or len(symbol) > 64 or not symbol.isprintable() or major not in PAIRS:
            raise ValueError("Escolha um ativo e um timeframe maior entre H1, M30, M15, M10, M5 e M3.")
        base = {"symbol": symbol, "major": major.name, "minor": PAIRS[major].name}
        with self._lock:
            account = account_identity()
            if not account:
                return {**base, "state": "terminal_indisponivel",
                        "message": "Conecte o MetaTrader 5 para receber as barras do terminal."}
            key = (account, symbol, major)
            prior = self._readings.get(key)
            try:
                recent = _bars(rates(symbol, 3))
                if len(recent) < 2:
                    if account_identity() != account:
                        return self._changed(base)
                    return {**base, "state": "sem_dados",
                            "message": "Sem barras M1 no terminal. Confira o símbolo na Observação do Mercado."}
                current = recent.index[-1]
                matching = prior is not None and self._matches(prior, recent.iloc[:-1])
                if matching and current == prior.current:
                    if account_identity() != account:
                        return self._changed(base)
                    self._readings.move_to_end(key)
                    return self._payload(base, prior)
                reading = self._refresh(symbol, major, current, prior if matching else None, rates)
                if prior is not None and not matching:
                    reading.message = "A série M1 mudou. Os sinais foram recompostos a partir do histórico recebido."
            except (KeyError, ValueError, TypeError) as error:
                if account_identity() != account:
                    return self._changed(base)
                return {**base, "state": "aguardando_dados", "message": str(error)}
            if account_identity() != account:
                return self._changed(base)
            self._readings[key] = reading
            self._readings.move_to_end(key)
            if len(self._readings) > 12:
                self._readings.popitem(last=False)
            return self._payload(base, reading)

    @staticmethod
    def _matches(prior, latest):
        overlap = prior.bars.index.intersection(latest.index)
        return prior.bars.loc[overlap].equals(latest.loc[overlap])

    @staticmethod
    def _refresh(symbol, major, current, prior, rates):
        contiguous = prior is not None and current > prior.current
        count = SEED_BARS + 1
        if contiguous:
            count = min(MAX_BARS, int((current - prior.current) / MINUTE) + 4)
        bars = _bars(rates(symbol, count))
        if bars.empty:
            raise ValueError("Aguardando o histórico M1 do terminal.")
        current = bars.index[-1]
        bars = bars.iloc[:-1]
        previous = None
        # Se a carga inteira exceder o limite, reinicia a semente e indica a reconstrução.
        resume = (contiguous and current > prior.current and prior.bars.index[-1] in bars.index
                  and len(prior.bars) + len(bars) <= MAX_BARS
                  and SuperAtrSignals._matches(prior, bars))
        if resume:
            previous = prior.current
            bars = pd.concat([prior.bars, bars.loc[bars.index > prior.bars.index[-1]]])
        elif prior is not None:
            if count < SEED_BARS + 1:
                bars = _bars(rates(symbol, SEED_BARS + 1))
                if bars.empty:
                    raise ValueError("Aguardando o histórico M1 do terminal.")
                current = bars.index[-1]
                bars = bars.iloc[:-1]
        events, position = _events(bars, major, current, previous)
        if resume:
            old_live = {row["at"] for row in prior.events if row["live"]}
            for event in events:
                if event["at"] in old_live:
                    event["live"] = True
        message = "Histórico M1 reconstruído. Aguardando o próximo fechamento." if prior is not None and not resume else None
        return _Reading(bars, current, events, position, message)

    @staticmethod
    def _changed(base):
        return {**base, "state": "conta_alterada",
                "message": "O terminal mudou de conta ou perdeu a conexão durante a leitura."}

    @staticmethod
    def _payload(base, reading):
        return {**base, "state": "ok", "source": "terminal", "clock": "servidor",
                "last_complete_at": _stamp(reading.bars.index[-1] + MINUTE),
                "observed_open_at": _stamp(reading.current), "seed_at": _stamp(reading.bars.index[0]),
                "position": reading.position, "events": list(reversed(reading.events)), "message": reading.message}


def poll_connector(monitor, connector, symbol, timeframe):
    """Leitura na sessão MT5 já conectada pelo MT5 Extração."""
    def identity():
        account = connector.account_summary() if connector is not None and connector.is_initialized else None
        if account and account["login"] and account["server"]:
            return account["login"], account["server"]
        return None

    def rates(symbol, count):
        return connector.get_rates(symbol, Timeframe.M1.mt5, 0, count)

    return monitor.poll(symbol, timeframe, identity, rates)
