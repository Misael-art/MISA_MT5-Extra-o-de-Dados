"""Combo do Ultra: uma família por barra, corte de custo, pregão e saída.

O porteiro classifica a barra já fechada e só arma a família declarada. O
corte lê o spread calibrado na hora do relógio declarado. O pregão usa a
sessão gravada do símbolo. A saída pede zeragem por tempo, fim de sessão ou
teto de perda diária, sem escolher direção. Nenhum destes caminhos envia
ordem. O replay Ultra permanece em stop, alvo e breakeven até uma PR
posterior, com evidência da tríade, ligar estas saídas.
"""
import math
from dataclasses import dataclass

import pandas as pd

from . import instrument_dossier

TREND = ("donchian", "ema_atr", "madrid", "ha_hilo", "s09_reference", "pullback")
RANGE = ("bb_rsi", "vwap_bands", "stoch_ema9")
COMPRESSION = ("squeeze",)
FAMILIES = {"tendência": TREND, "lateral": RANGE, "compressão": COMPRESSION}
DECLARED_REGIME = {"window": 20, "trend_min": 0.55, "compression_max": 0.01}
DECLARED_PHASE = {"open_minutes": 30, "close_minutes": 30}

NO_SPREAD = "Símbolo sem spread calibrado: a entrada fica recusada."
CONSUMES_STOP = "Spread da hora consome o stop declarado: a entrada fica recusada."
INCOMPLETE = "Janela incompleta: a barra fechada não recebe classe."
CAP_REQUIRED = "O teto de perda diária do contrato é obrigatório."


def armed_keys(regime):
    """Família da classe. Fora das três classes, o porteiro não arma chave."""
    return frozenset(FAMILIES.get(regime, ()))


def classify_regime(bars, *, window, trend_min, compression_max):
    """Eficiência e amplitude da janela fechada. Limiares vêm do perfil."""
    window = _positive_int(window, "Janela")
    trend_min = _unit_ratio(trend_min, "Limiar de tendência")
    compression_max = _positive(compression_max, "Limiar de compressão")
    if len(bars) < window:
        raise ValueError(INCOMPLETE)
    tail = bars.iloc[-window:]
    high = float(tail["high"].max())
    low = float(tail["low"].min())
    last = float(tail["close"].iloc[-1])
    span = high - low
    if not math.isfinite(span) or not math.isfinite(last) or last <= 0 or span < 0:
        raise ValueError(INCOMPLETE)
    if span == 0 or span / last <= compression_max:
        return "compressão"
    net = abs(last - float(tail["close"].iloc[0]))
    if net / span >= trend_min:
        return "tendência"
    return "lateral"


def eligible(bars, *, window, trend_min, compression_max):
    return armed_keys(classify_regime(bars, window=window, trend_min=trend_min,
                                      compression_max=compression_max))


def disarm(signals, *, allowed):
    """Copia as colunas de entrada. A série original da estratégia permanece."""
    out = signals.copy()
    if not allowed:
        out["entry_long"] = False
        out["entry_short"] = False
    return out


@dataclass(frozen=True)
class AdmissionCount:
    """Contagem da barra fechada. Não escolhe chave e não recusa entrada."""

    regime: str
    armed: tuple[str, ...]
    long_keys: tuple[str, ...]
    short_keys: tuple[str, ...]
    long_count: int
    short_count: int
    opened_together: int | None = None
    max_open_positions: int | None = None
    blocked_by_cap: int | None = None


def family_admission(bars, signals, *, window, trend_min, compression_max, book=None):
    """Conta, na última linha de cada série, quem da família armada pede entrada.

    A ordem é a da família declarada. A soma de livros, quando o chamador já
    a tem, só acompanha a contagem: `opened_together`, `max_open_positions` e
    `blocked_by_cap`. Esta função não altera os sinais e não envia ordem.
    """
    if not isinstance(signals, dict):
        raise ValueError("Os sinais da barra fechada vêm por chave.")
    regime = classify_regime(bars, window=window, trend_min=trend_min,
                             compression_max=compression_max)
    family = FAMILIES.get(regime, ())
    long_keys, short_keys = [], []
    for key in family:
        frame = signals.get(key)
        if frame is None:
            continue
        long_flag, short_flag = _entry_flags(frame, key)
        if long_flag:
            long_keys.append(key)
        if short_flag:
            short_keys.append(key)
    together = peak = blocked = None
    if book is not None:
        if not isinstance(book, dict):
            raise ValueError("A soma de livros informa juntas, pico e bloqueio.")
        together = _non_negative_int(book.get("opened_together"), "Entradas juntas")
        peak = _non_negative_int(book.get("max_open_positions"), "Pico de posições")
        blocked = _non_negative_int(book.get("blocked_by_cap"), "Bloqueio por teto")
    return AdmissionCount(regime, tuple(family), tuple(long_keys), tuple(short_keys),
                          len(long_keys), len(short_keys), together, peak, blocked)


def _entry_flags(frame, key):
    if not isinstance(frame, pd.DataFrame) or frame.empty:
        raise ValueError(f"A barra fechada de {key} não tem sinal.")
    if "entry_long" not in frame.columns or "entry_short" not in frame.columns:
        raise ValueError(f"A chave {key} não declara entrada na barra fechada.")
    return _flag(frame["entry_long"].iloc[-1], key), _flag(frame["entry_short"].iloc[-1], key)


def _flag(value, key):
    if value is True or value is False or type(value).__name__ == "bool_":
        return bool(value)
    raise ValueError(f"A entrada de {key} na barra fechada é verdadeiro ou falso.")


@dataclass(frozen=True)
class CostDecision:
    allow: bool
    hour: int
    basis: str
    spread: float | None
    reason: str


def declared_hour(hour_utc, clock):
    """Hora do spread. Sem offset declarado, permanece a hora UTC."""
    hour = int(hour_utc) % 24
    if not clock or clock.get("time_basis") != "broker" or clock.get("offset_state") != "declared":
        return hour, "UTC"
    offset = clock.get("broker_utc_offset")
    if offset is None:
        return hour, "UTC"
    return (hour + math.trunc(float(offset))) % 24, "broker"


def judge_cost(hours, *, hour_utc, clock, stop):
    """Recusa entrada nova quando o spread da hora consome o stop do perfil."""
    stop = _positive(stop, "Stop declarado")
    hour, basis = declared_hour(hour_utc, clock)
    spread = _hour_spread(hours, hour)
    if spread is None:
        return CostDecision(False, hour, basis, None, NO_SPREAD)
    if spread >= stop:
        return CostDecision(False, hour, basis, spread, CONSUMES_STOP)
    return CostDecision(True, hour, basis, spread, "")


@dataclass(frozen=True)
class PhaseDecision:
    phase: str
    allow_entry: bool
    flatten: bool
    direction: None = None


def phase_at(bar_time, session, *, open_minutes, close_minutes):
    """Impulso, miolo ou zeragem dentro da sessão. Fora dela não abre."""
    start, end = _session_bounds(session)
    open_minutes = _non_negative_int(open_minutes, "Impulso")
    close_minutes = _non_negative_int(close_minutes, "Zeragem")
    minute = _clock_minutes(bar_time)
    if minute < start or minute > end:
        return PhaseDecision("fora", False, False)
    if minute >= end - close_minutes:
        return PhaseDecision("zeragem", False, True)
    if minute < start + open_minutes:
        return PhaseDecision("impulso", True, False)
    return PhaseDecision("miolo", False, False)


def session_phase(db, symbol, bar_time, *, open_minutes, close_minutes, fallback=None):
    """Sessão do dossiê. Sem sessão própria, o fallback é 09:00–18:30."""
    window = instrument_dossier.session_window(db, symbol, fallback or instrument_dossier.FALLBACK_SESSION)
    return phase_at(bar_time, window, open_minutes=open_minutes, close_minutes=close_minutes), window


@dataclass(frozen=True)
class ExitDecision:
    reasons: tuple
    flatten: bool
    direction: None = None


def exit_declaration():
    """Perfil de saída do contrato 2. Não declara entrada nem direção."""
    return {"exits": ["time_exit", "session_exit"], "entries": []}


def judge_exit(*, bars_in_trade, max_bars, bar_time, session_end, daily_loss_pct, daily_loss_cap):
    """Pede saída. A direção da posição não muda e nenhuma ordem é enviada."""
    cap = _cap(daily_loss_cap)
    reasons = []
    if bars_in_trade > _positive_int(max_bars, "Barras na operação"):
        reasons.append("time_exit")
    if _clock_minutes(bar_time) > _hhmm(session_end):
        reasons.append("session_exit")
    if daily_loss_pct is not None and _loss(daily_loss_pct) >= cap:
        reasons.append("daily_loss")
    return ExitDecision(tuple(reasons), bool(reasons))


def session_end_for(db, symbol):
    _start, end = instrument_dossier.session_window(db, symbol)
    return end


def _positive(value, label):
    number = _finite(value, f"{label} precisa ser um número positivo.")
    if number <= 0:
        raise ValueError(f"{label} precisa ser um número positivo.")
    return number


def _cap(value):
    number = _finite(value, CAP_REQUIRED)
    if number <= 0:
        raise ValueError(CAP_REQUIRED)
    return number


def _loss(value):
    return _finite(value, "A perda do dia precisa ser um número.")


def _finite(value, message):
    if isinstance(value, bool) or value is None:
        raise ValueError(message)
    try:
        number = float(value)
    except (TypeError, ValueError):
        raise ValueError(message) from None
    if not math.isfinite(number):
        raise ValueError(message)
    return number


def _positive_int(value, label):
    if type(value) is not int or value < 1:
        raise ValueError(f"{label} precisa ser um inteiro positivo.")
    return value


def _non_negative_int(value, label):
    if type(value) is not int or value < 0:
        raise ValueError(f"{label} precisa ser um inteiro zero ou positivo.")
    return value


def _unit_ratio(value, label):
    number = _finite(value, f"{label} fica entre 0 e 1.")
    if not 0 <= number <= 1:
        raise ValueError(f"{label} fica entre 0 e 1.")
    return number


def _hour_spread(hours, hour):
    if not isinstance(hours, (list, tuple)) or len(hours) != 24:
        return None
    value = hours[hour]
    if value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(number) or number < 0:
        return None
    return number


def _session_bounds(session):
    if not session or len(session) != 2:
        raise ValueError("A sessão precisa de início e fim.")
    start, end = _hhmm(session[0]), _hhmm(session[1])
    if start > end:
        raise ValueError("A sessão gravada não atravessa a meia-noite.")
    return start, end


def _hhmm(value):
    text = str(value).strip()
    hour, minute = text.split(":")
    hour, minute = int(hour), int(minute)
    if not 0 <= hour <= 23 or not 0 <= minute <= 59 or f"{hour:02d}:{minute:02d}" != text:
        raise ValueError("Horário de sessão em HH:MM.")
    return hour * 60 + minute


def _clock_minutes(value):
    if isinstance(value, str) and len(value.strip()) <= 5 and ":" in value and "-" not in value:
        return _hhmm(value)
    stamp = pd.Timestamp(value)
    return int(stamp.hour) * 60 + int(stamp.minute)
