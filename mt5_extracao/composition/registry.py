"""Tipos e unidades da composição; não é outro registry de indicadores.

Suporte é decidido pelo adaptador instalado, nunca por uma declaração importada.
"""
from __future__ import annotations

from dataclasses import dataclass
import math


@dataclass(frozen=True)
class Parameter:
    kind: str
    unit: str
    minimum: float = 0
    maximum: float | None = None
    exclusive_minimum: bool = False

    def accepts(self, value):
        if self.kind == "bool":
            return type(value) is bool
        if type(value) not in (int, float):
            return False
        try:
            finite = math.isfinite(value)
        except OverflowError:
            finite = False
        if not finite:
            return False
        if self.kind == "int" and type(value) is not int:
            return False
        return (value > self.minimum if self.exclusive_minimum else value >= self.minimum) and (
            self.maximum is None or value <= self.maximum)


PERIOD = Parameter("int", "bar", 1)
POSITIVE = Parameter("number", "multiplier", exclusive_minimum=True)
ATR = Parameter("number", "ATR", exclusive_minimum=True)
OSCILLATOR = Parameter("number", "index_0_100", 0, 100)
# Nomes explícitos: não converter nome Python em nome de input MQL5.
STRATEGY_PARAMETERS = {
    "ao_ac_slope": {"entry_mode": Parameter("int", "0_AO_zero_1_AO_AC_2_AC_zero", 0, 2), "stop_atr": ATR},
    "ha_hilo": {"hilo_period": Parameter("int", "bar", 2, 500),
                "hilo_offset": Parameter("int", "bar", 0, 0),
                "stop_buffer_points": Parameter("int", "point", 0, 2147483647)},
    "madrid": {"first_period": Parameter("int", "bar", 1, 1000),
               "period_step": Parameter("int", "bar", 1, 111),
               "distance_atr": ATR, "distance_points": Parameter("int", "point", 0, 2147483647),
               "trail_line": Parameter("int", "EMA_line", 1, 10),
               "offset_atr": Parameter("number", "ATR", 0)},
    "vwap_bands": {"entry_band_pct": Parameter("number", "percent", 0, 10, True),
                   "target_band_pct": Parameter("number", "percent", 0, 10),
                   "stop_offset_points": Parameter("int", "point", 1, 2147483647),
                   "volume_source": Parameter("int", "volume_source_0_auto_1_ticks_2_real", 0, 2)},
    "stoch_ema9": {"k_period": Parameter("int", "bar", 2, 1000),
                   "slowing": Parameter("int", "bar", 1, 100),
                   "d_period": Parameter("int", "bar", 1, 100),
                   "ema_period": Parameter("int", "bar", 1, 1000),
                   "upper_level": OSCILLATOR, "lower_level": OSCILLATOR,
                   "stop_offset_points": Parameter("int", "point", 0, 2147483647),
                   "target_points": Parameter("int", "point", 0, 2147483647)},
    "s09_reference": {"fast": PERIOD, "slow": PERIOD, "warmup_bars": PERIOD,
                      "stop_points": Parameter("int", "point", 1),
                      "target_points": Parameter("int", "point", 1)},
    "ema_atr": {"fast": PERIOD, "slow": PERIOD, "trend": PERIOD, "stop_atr": ATR, "trail_atr": ATR},
    "donchian": {"entry_period": PERIOD, "exit_period": PERIOD, "adx_min": OSCILLATOR,
                 "atr_avg": PERIOD, "stop_atr": ATR},
    "bb_rsi": {"bb_period": PERIOD, "bb_k": POSITIVE, "rsi_period": PERIOD,
               "rsi_low": Parameter("number", "index_0_100", 0, 50), "adx_max": OSCILLATOR,
               "stop_atr": ATR, "max_bars": PERIOD},
    "orb": {"range_minutes": Parameter("number", "minute", exclusive_minimum=True),
            "target_mult": POSITIVE, "min_range_atr": Parameter("number", "ATR")},
    "pullback": {"trend": PERIOD, "adx_min": OSCILLATOR, "rsi_period": PERIOD,
                 "rsi_pullback": Parameter("number", "index_0_100", 0, 50), "swing_bars": PERIOD,
                 "target_r": Parameter("number", "R", exclusive_minimum=True)},
    "squeeze": {"period": PERIOD, "bb_k": POSITIVE, "kc_mult": POSITIVE, "lookback": PERIOD,
                "stop_atr": ATR, "trail_atr": ATR},
}

# O schema distingue a representação da capacidade de cada adaptador.
MODULE_PARAMETERS = {
    "orientation": {"normal": {}, "inverted": {}},
    "entry": {"market_next_open": {}, "limit": {"distance_points": Parameter("number", "point", exclusive_minimum=True)},
              "stop": {"distance_points": Parameter("number", "point", exclusive_minimum=True)}},
    "profit_exit": {"strategy_default": {}, "fixed_r": {"target_r": Parameter("number", "R", exclusive_minimum=True)},
                    "planned_r_v1": {"target_r": Parameter("number", "planned_R", exclusive_minimum=True)},
                    "postfill_r_v1": {"target_r": Parameter("number", "initial_actual_R", exclusive_minimum=True)},
                    "fixed_points": {"target_points": Parameter("number", "point", exclusive_minimum=True)},
                    "dynamic_atr_v1": {"atr_multiplier": Parameter("number", "ATR", exclusive_minimum=True),
                                       "minimum_r": Parameter("number", "R", exclusive_minimum=True),
                                       "maximum_r": Parameter("number", "R", exclusive_minimum=True)}},
    "protection": {"strategy_default": {}, "fixed_points": {"stop_points": Parameter("number", "point", exclusive_minimum=True)},
                   "stepped_points_v1": {"stop_points": Parameter("number", "point", 0),
                                         "trigger_points": Parameter("number", "point", exclusive_minimum=True),
                                         "distance_points": Parameter("number", "point", exclusive_minimum=True),
                                         "step_points": Parameter("number", "point", exclusive_minimum=True)},
                   "managed_v1": {
                       "stop_mode": Parameter("int", "initial_stop_0_points_1_ATR", 0, 1),
                       "stop_points": Parameter("number", "point"), "stop_atr": Parameter("number", "ATR"),
                       "trailing_mode": Parameter("int", "trailing_0_off_1_points_2_ATR", 0, 2),
                       "trailing_points": Parameter("number", "point"), "trailing_atr": Parameter("number", "ATR"),
                       "trailing_trigger_r": Parameter("number", "R"),
                       "breakeven_trigger_r": Parameter("number", "R"),
                       "exit_on_opposite": Parameter("bool", "boolean"),
                       "exit_on_session_end": Parameter("bool", "boolean")}},
    "sizing": {"risk_fraction": {"risk_fraction": Parameter("number", "fraction", 0, 1, True),
                                "compound": Parameter("bool", "boolean")},
               "fixed_volume": {"volume": Parameter("number", "lot", exclusive_minimum=True),
                                "risk_fraction": Parameter("number", "fraction", 0, 1, True),
                                "compound": Parameter("bool", "boolean")}},
    "partial_exit_plan": {"strategy_default": {}, "fixed_r": {
        "trigger_r": Parameter("number", "R", exclusive_minimum=True),
        "fraction": Parameter("number", "fraction", 0, 1, True),
        "breakeven_after_confirmation": Parameter("bool", "boolean")}},
    "conditional_policy": {"disabled": {}, "temporal_v1": {
        **{name:Parameter("int","second",0,2147483647) for name in ("max_seconds","progress_seconds","gain_seconds","loss_seconds","tie_seconds")},
        "minimum_profit":Parameter("number","account_money"),"flat_band":Parameter("number","account_money"),
        "money_digits":Parameter("int","currency_decimal",0,8)}},
}
# Pesquisa OHLC. Os perfis nativos mantêm suas listas explícitas de capacidades.
_POINTS = Parameter("number", "point", exclusive_minimum=True)
MODULE_PARAMETERS["entry"]["stop_limit"] = dict(distance_points=_POINTS, return_points=_POINTS)
MODULE_PARAMETERS["profit_exit"].update(signal_exit={}, session_exit={},
                                        time_exit={"minutes": Parameter("int", "minute", 1, 35791394)})
MODULE_PARAMETERS["protection"].update({
    "break_even": {"trigger_points": _POINTS},
    "signal_guard": {"offset_points": Parameter("number", "point")},
    "trailing_points": {"distance_points": _POINTS},
    "trailing_atr": {"atr_multiplier": ATR},
    "trailing_barras": {"period": Parameter("int", "bar", 1, 10000)},
})
MODULE_PARAMETERS["partial_exit_plan"]["disabled"] = {}

# T19.57 inicial: até duas etapas, mesma unidade na agenda; base por etapa.
for _mode,_unit in (("staged_lots","lot"),("staged_fraction","fraction")):
    MODULE_PARAMETERS["partial_exit_plan"][_mode]={
        "count":Parameter("int","stage",1,2),
        "trigger1_r":Parameter("number","R",exclusive_minimum=True),
        "quantity1":Parameter("number",_unit,exclusive_minimum=True),"base1":Parameter("int","volume_base",0,1),
        "trigger2_r":Parameter("number","R",exclusive_minimum=True),
        "quantity2":Parameter("number",_unit,exclusive_minimum=True),"base2":Parameter("int","volume_base",0,1),
        "breakeven_after_confirmation":Parameter("bool","boolean")}

MODULE_PARAMETERS["conditional_policy"]["temporal_er_v1"]={
    **MODULE_PARAMETERS["conditional_policy"]["temporal_v1"],
    "er_min_seconds":Parameter("int","second",1,2147483647),
    "maximum_er":Parameter("number","fraction",0,1)}

MODULE_PARAMETERS["conditional_policy"]["temporal_donchian_v1"]={
    **MODULE_PARAMETERS["conditional_policy"]["temporal_v1"],
    "er_min_seconds":Parameter("int","second",0,2147483647),
    "maximum_er":Parameter("number","fraction",0,1),
    "channel_idle_seconds":Parameter("int","second",1,2147483647)}

MODULE_PARAMETERS["conditional_policy"]["temporal_atr_v1"]={
    **MODULE_PARAMETERS["conditional_policy"]["temporal_donchian_v1"],
    "channel_idle_seconds":Parameter("int","second",0,2147483647),
    "atr_base_seconds":Parameter("int","second",1,2147483647),
    "atr_min_seconds":Parameter("int","second",1,2147483647)}

FILTER_PARAMETERS = {"adx_min": {"period": PERIOD, "threshold": OSCILLATOR}}
FILTER_PARAMETERS["session_v1"] = {
    **{key: Parameter("int", "broker_minute", 0, 1439) for key in (
        "start_minute", "end_minute", "exclude_start_minute", "exclude_end_minute", "anchor_minute")},
    "weekdays": Parameter("int", "session_weekday_mask", 1, 127),
    "max_cycles": Parameter("int", "first_fill_cycle", 0, 1000000),
}
FILTER_PARAMETERS["cooldown_v1"] = {"seconds": Parameter("int", "second_after_confirmed_final_close", 1, 2147483647)}
BASE_MODES = {slot: next(iter(modes)) for slot, modes in MODULE_PARAMETERS.items()}
TIMEFRAMES = frozenset(("M1", "M2", "M3", "M4", "M5", "M6", "M10", "M12", "M15", "M20", "M30",
                        "H1", "H2", "H3", "H4", "H6", "H8", "H12", "D1", "W1", "MN1"))
EXECUTION_ORDER = ("signal_close", "filters", "sizing", "next_open")


def parameter_paths(composition):
    """Tipos/unidades dos caminhos realmente presentes para bindings explícitos."""
    result = {f"strategy.params.{key}": spec for key, spec in
              STRATEGY_PARAMETERS[composition["strategy"]["key"]].items()}
    for slot, modes in MODULE_PARAMETERS.items():
        for key, spec in modes[composition[slot]["mode"]].items():
            result[f"{slot}.params.{key}"] = spec
    for index, module in enumerate(composition["filters"]):
        for key, spec in FILTER_PARAMETERS[module["mode"]].items():
            result[f"filters.{index}.params.{key}"] = spec
    return result
