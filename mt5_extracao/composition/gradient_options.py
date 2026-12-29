"""Opções do editor de ciclos. As unidades e a validação vêm da composição."""
from copy import deepcopy

from .registry import MODULE_PARAMETERS, FILTER_PARAMETERS

# Um rótulo por módulo executável. Novos modos do registro não são liberados por inferência.
LABELS = {
    "orientation": {"normal": "Normal", "inverted": "Inverter compra e venda"},
    "entry": {"market_next_open": "Mercado na próxima abertura", "limit": "Limite",
              "stop": "Stop", "stop_limit": "Stop-limit com retorno"},
    "profit_exit": {"strategy_default": "Alvo da estratégia ou da grade", "fixed_points": "Alvo em pontos",
                    "fixed_r": "Alvo em R", "planned_r_v1": "R planejado antes do fill",
                    "postfill_r_v1": "R efetivo após o fill", "dynamic_atr_v1": "Alvo dinâmico por ATR",
                    "signal_exit": "Sinal oposto", "time_exit": "Tempo em minutos",
                    "session_exit": "Fim do dia da série"},
    "protection": {"strategy_default": "Proteção da estratégia", "fixed_points": "Stop inicial fixo",
                   "stepped_points_v1": "Stop em degraus", "managed_v1": "Stop, trailing e break-even combinados",
                   "break_even": "Break-even em pontos", "signal_guard": "Proteção pela barra fechada",
                   "trailing_points": "Trailing em pontos", "trailing_atr": "Trailing por ATR",
                   "trailing_barras": "Trailing por extremos de N barras"},
    "partial_exit_plan": {"strategy_default": "Parcial da estratégia", "disabled": "Sem parcial",
                          "fixed_r": "Fração em R", "staged_fraction": "Etapas em frações", "staged_lots": "Etapas em lotes"},
    "sizing": {"risk_fraction": "Risco de todo o ciclo", "fixed_volume": "Lote da raiz sob o mesmo orçamento"},
    "conditional_policy": {"disabled": "Sem prazo adicional", "temporal_v1": "Prazo por resultado",
                           "temporal_er_v1": "Razão de eficiência", "temporal_donchian_v1": "Retorno ao canal",
                           "temporal_atr_v1": "Prazo por ATR"},
    "filters": {"adx_min": "ADX mínimo", "session_v1": "Janela de entrada", "cooldown_v1": "Espera entre ciclos"},
}

DEFAULTS = dict(distance_points=20, return_points=10, target_r=2, target_points=200,
                atr_multiplier=2., minimum_r=1., maximum_r=4., stop_points=100, trigger_points=80,
                step_points=10, stop_mode=0, stop_atr=0., trailing_mode=0, trailing_atr=0.,
                trailing_points=0, trailing_trigger_r=0, breakeven_trigger_r=1., exit_on_opposite=False,
                exit_on_session_end=False, offset_points=1, period=5, volume=.01, trigger_r=1., fraction=.5,
                breakeven_after_confirmation=True, count=2, trigger1_r=.5, trigger2_r=1., quantity1=.25,
                quantity2=.25, base1=0, base2=1, minutes=60, max_seconds=3600, progress_seconds=0,
                gain_seconds=0, loss_seconds=0, tie_seconds=0, minimum_profit=0, flat_band=0,
                money_digits=2, er_min_seconds=0, maximum_er=0, channel_idle_seconds=0,
                atr_base_seconds=1800, atr_min_seconds=300, threshold=20, start_minute=540,
                end_minute=1020, exclude_start_minute=0, exclude_end_minute=0, anchor_minute=0,
                weekdays=31, max_cycles=0, seconds=300)

OVERRIDES = {
    "temporal_er_v1": dict(er_min_seconds=300, maximum_er=.25),
    "temporal_donchian_v1": dict(channel_idle_seconds=300),
    "staged_lots": dict(quantity1=.01, quantity2=.01),
    "adx_min": dict(period=14),
}


def fields(slot, mode):
    definition = FILTER_PARAMETERS if slot == "filters" else MODULE_PARAMETERS[slot]
    return {k: spec for k, spec in definition[mode].items() if k not in ("risk_fraction", "compound")}


def defaults(slot, mode):
    return {k: OVERRIDES.get(mode, {}).get(k, DEFAULTS[k]) for k in fields(slot, mode)}


def catalog():
    return {slot: [dict(mode=k, label=v, params=defaults(slot, k)) for k, v in modes.items()]
            for slot, modes in LABELS.items()}


def _validate(slot, module):
    if (type(module) is not dict or set(module) != {"mode", "params"} or type(module["mode"]) is not str or
            module["mode"] not in LABELS[slot] or type(module["params"]) is not dict):
        raise ValueError(f"Escolha um método reconhecido em {slot}.")
    expected = fields(slot, module["mode"])
    params = module["params"]
    if set(expected) != set(params) or any(not field.accepts(params[k]) for k, field in expected.items()):
        raise ValueError(f"Confira as unidades e os parâmetros de {module['mode']}.")
    return deepcopy(module)


def normalize(raw):
    """O editor não altera o limite global de risco, a estratégia ou o ativo."""
    if not raw or type(raw) is not dict or set(raw) - set(LABELS):
        raise ValueError("Informe os módulos operacionais da grade.")
    result = {}
    for slot, value in raw.items():
        if slot == "filters":
            if type(value) is not list or len(value) > len(FILTER_PARAMETERS):
                raise ValueError("Confira a lista de filtros.")
            result[slot] = [_validate(slot, f) for f in value]
            if len({f["mode"] for f in value}) != len(value):
                raise ValueError("Use cada filtro uma vez.")
        else:
            result[slot] = _validate(slot, value)
    return result


def apply(data, profile):
    for slot, item in deepcopy(profile).items():
        if slot == "sizing":
            for field in ("risk_fraction", "compound"):
                item["params"][field] = data[slot]["params"][field]
        if (slot == "protection" and item["mode"] == "strategy_default"
                and data["strategy"]["key"] == "super_atr_cross"):
            continue
        data[slot] = item
    return data
