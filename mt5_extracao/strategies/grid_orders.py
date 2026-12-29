"""Ordens de pesquisa por barras. Preços em unidades do símbolo, sem canal de envio."""
from dataclasses import dataclass
from decimal import Decimal
import math

from .backtester import _fixed_point_distance, _signal_price


@dataclass(frozen=True)
class Fill:
    price: float
    mark: float
    phase: str
    planned: float


@dataclass(frozen=True)
class Pending:
    side: int
    signal: int
    mode: str
    trigger: float
    limit: float | None

    @classmethod
    def arm(cls, module, spec, side, signal, quote):
        mode, params = module["mode"], module["params"]
        distance = _fixed_point_distance(params["distance_points"], spec, label="Entrada")
        level = _signal_price(quote + side * (-distance if mode == "limit" else distance), spec.tick)
        limit = None
        if mode == "stop_limit":
            offset = _fixed_point_distance(params["return_points"], spec, label="Retorno")
            limit = _signal_price(level - side * offset, spec.tick)
        minimum = (spec.execution_profile.get("stops_level") or 0) * spec.point
        if (not math.isfinite(level) or abs(quote - level) + spec.tick * 1.e-9 < minimum or
                limit is not None and (not math.isfinite(limit) or (level - limit) * side <= 0)):
            raise ValueError("Confira as distâncias de disparo e retorno da entrada.")
        return cls(side, signal, mode, level, limit)

    def observe(self, quotes, spread, slip, tick):
        """Cada fase vale uma barra. Retorno só é observável na barra seguinte ao disparo."""
        bid, high, low, _, ask, ask_high, ask_low, _ = quotes
        d = self.side
        op, mark, up, down = (ask, bid, ask_high, ask_low) if d > 0 else (bid, ask, low, high)
        sign = -d if self.mode == "limit" else d
        gap = (op - self.trigger) * sign >= 0
        if not gap and ((down if self.mode == "limit" else up) - self.trigger) * sign < 0:
            return None
        if self.mode == "stop_limit":
            return Pending(d, self.signal, "limit", self.limit, None)
        price = op if gap else self.trigger
        mark = mark if gap else price - d * spread
        # Uma ordem limitada não pode pagar mais (ou vender abaixo) do limite.
        fill = _signal_price(price + d * slip, tick)
        if self.mode == "limit" and (fill - self.trigger) * d > 0:
            fill = self.trigger
        return Fill(fill, mark, "open" if gap else "intrabar", self.trigger)


def dynamic_levels(value, d, fill, stop, target, atr, tick):
    """O ATR é anterior à execução. R planejado usa o preço da intenção antes do fill."""
    protection = value["protection"]
    if protection["mode"] == "managed_v1" and protection["params"]["stop_mode"] == 1:
        stop = _signal_price(fill.price - d * atr * protection["params"]["stop_atr"], tick)
    profit = value["profit_exit"]
    mode, p = profit["mode"], profit["params"]
    if mode in ("planned_r_v1", "postfill_r_v1", "fixed_r"):
        origin = fill.planned if mode == "planned_r_v1" else fill.price
        # Evitar que a subtração de cotações desloque o alvo de meio tick para baixo.
        base = Decimal(str(origin))
        target = float(base + (base - Decimal(str(stop))) * Decimal(str(p["target_r"])))
    elif mode == "dynamic_atr_v1":
        risk = d * (fill.price - stop)
        distance = max(risk * p["minimum_r"], min(risk * p["maximum_r"], atr * p["atr_multiplier"]))
        target = fill.price + d * distance if math.isfinite(atr) and atr > 0 else float("nan")
    elif mode in ("signal_exit", "session_exit", "time_exit"):
        target = float("nan")
    return stop, target


def protection_at_close(pos, i, policy, spec, quotes, lows, highs, atr, spread):
    """Só melhora o stop para a próxima barra. O preço médio é o da cesta executada."""
    mode, p = policy["mode"], policy["params"]
    if mode in ("strategy_default", "fixed_points", "stepped_points_v1"):
        return
    grid, d = pos["grid"], pos["dir"]
    mark = quotes[3] if d > 0 else quotes[7]
    if not math.isfinite(mark):
        return
    if mode in ("break_even", "managed_v1"):
        # Subtrair os preços decimais antes de comparar. Uma diferença em float
        # pode perder o toque exato, e arredondar o preço anteciparia o spread fracionário.
        mean_price = grid.tick * grid.mean(pos)
        mean = float(mean_price)
        advance = (Decimal(str(mark)) - mean_price) * d
    if mode == "managed_v1":
        risk = (grid.tick * grid.origin - Decimal(str(grid.initial_stop))) * d
        trigger = Decimal(str(p["breakeven_trigger_r"]))
        if trigger and advance >= trigger * risk:
            grid.improve(pos, mean, mark, "breakeven")
        if not p["trailing_mode"] or advance < Decimal(str(p["trailing_trigger_r"])) * risk:
            return
        distance = (p["trailing_points"] * spec.point if p["trailing_mode"] == 1 else
                    p["trailing_atr"] * atr[i])
        new = mark - d * distance
    elif mode == "break_even":
        if advance >= Decimal(str(p["trigger_points"])) * Decimal(str(spec.point)):
            grid.improve(pos, mean, mark, "breakeven")
        return
    elif mode == "signal_guard":
        new = (lows[i] if d > 0 else highs[i]) - d * p["offset_points"] * spec.point
    elif mode == "trailing_barras":
        start = i + 1 - p["period"]
        if start < pos["i"]:
            return
        new = min(lows[start:i+1]) if d > 0 else max(highs[start:i+1]) + spread
    elif mode == "trailing_points":
        new = mark - d * p["distance_points"] * spec.point
    elif mode == "trailing_atr":
        new = mark - d * p["atr_multiplier"] * atr[i]
    else:
        raise ValueError("Método de proteção da grade sem implementação.")
    if math.isfinite(new):
        grid.improve(pos, new, mark)
