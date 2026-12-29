"""
Modos de execução do Laboratório (T16.7 e T16.8): registro aberto, com nome, explicação, parâmetros e como cada um
vira uma política do motor (`engine.ExitPolicy`) e, nos de dimensionamento, uma transformação da sequência.

    for key, mode in MODES.items(): ...
    policy = MODES["trailing_atr"].policy(base, {"multiplo": 3})
    available(robot)        # os modos que fazem sentido para o robô (martingale só se ele suporta; seção 4.4)

Cada modo é comparado com o modo base ("ponto_fixo") sobre as MESMAS entradas.
"""
from dataclasses import dataclass, field
from fractions import Fraction
import math

from mt5_extracao.composition import ultra_gradients as grids
from typing import Callable, Dict, Optional

from mt5_extracao.trade_analytics.execution.engine import ExitPolicy

EXIT, SIZING = "saida", "dimensionamento"


@dataclass
class Mode:
    key: str
    name: str
    kind: str                                  # EXIT ou SIZING
    help: str
    params: Dict[str, float] = field(default_factory=dict)        # padrão de cada parâmetro
    build: Callable[[ExitPolicy, dict], ExitPolicy] = lambda base, p: base
    study_only: bool = False                    # nunca exportável como preset (bateria)

    def policy(self, base: ExitPolicy, params: Optional[dict] = None) -> ExitPolicy:
        values = dict(self.params, **(params or {}))
        return self.build(base, values)


MODES: Dict[str, Mode] = {}


def register(mode: Mode) -> Mode:
    MODES[mode.key] = mode
    return mode


register(Mode("ponto_fixo", "Ponto fixo (base)", EXIT,
              "As regras do próprio robô: stop e alvo iniciais e as saídas dele. É a referência de comparação."))
register(Mode("alvo_r", "Alvo fixo em R", EXIT,
              "Troca o alvo por N vezes o risco inicial (R). Mesmo stop.", {"r": 2.0},
              lambda base, p: base.with_(target_r=p["r"])))
register(Mode("break_even", "Break-even", EXIT,
              "Leva o stop para o preço de entrada quando a operação anda N × R a favor.", {"r": 1.0},
              lambda base, p: base.with_(breakeven_r=p["r"])))
register(Mode("trailing_atr", "Trailing por ATR (Chandelier)", EXIT,
              "Stop móvel a N × ATR do fechamento; só anda a favor. Sem alvo fixo.", {"multiplo": 3.0},
              lambda base, p: base.with_(trailing_atr=p["multiplo"], target_r=None, use_original_target=False)))
register(Mode("trailing_barras", "Trailing pela mínima/máxima de N barras", EXIT,
              "Stop móvel na mínima (compra) ou máxima (venda) das últimas N barras. Sem alvo fixo.", {"barras": 10},
              lambda base, p: base.with_(trailing_bars=int(p["barras"]), target_r=None, use_original_target=False)))


def exit_modes() -> Dict[str, Mode]:
    return {k: m for k, m in MODES.items() if m.kind == EXIT}


# --- dimensionamento (T16.8) ----------------------------------------------------------------
# Cada comparação substitui a grade inteira da origem. Não empilha duas grades.
def _scaled(value, scale, field):
    if type(value) not in (int, float) or not math.isfinite(value) or value <= 0 or value > 100000:
        raise ValueError(f"Confira {field} do gradiente.")
    result = value * scale
    if not math.isclose(result, round(result), rel_tol=0., abs_tol=1.e-8):
        raise ValueError(f"Precisão de {field} incompatível com o gradiente.")
    return round(result)


def gradient(mode, p):
    n = p["niveis"]
    if type(n) is not int or not 1 <= n <= grids.MAX_LEVELS:
        raise ValueError("Selecione de uma a quatro adições por gradiente.")
    unit = "k_atr" if mode in grids.ATR else "espacamento_pontos"
    distance = _scaled(p[unit], 1000 if mode in grids.ATR else 1, unit)
    cap = p["teto_lotes"]
    if type(cap) not in (int, float) or not math.isfinite(cap) or not 0 <= cap <= 1.e9:
        raise ValueError("Teto de lotes do gradiente inválido.")
    if mode == grids.MODES[3]:
        weights = [p[f"peso_{i}"] for i in range(n + 1)]
        target = _scaled(p["alvo_r"], 1000, "alvo_r")
    else:
        value = p["fator_lote"]
        if type(value) not in (int, float) or not math.isfinite(value) or not 0 < value <= 100:
            raise ValueError("Fator de lote do gradiente inválido.")
        ratio = Fraction(str(value))
        weights = [ratio.denominator] + [ratio.numerator] * n
        target = _scaled(p["alvo_r"], 1000, "alvo_r") if p.get("alvo_r") else 0
    trigger, cut = p.get("parcial_r", 0), p.get("parcial_pct", 0)
    partial = None
    if trigger or cut:
        partial = dict(trigger_milli_r=_scaled(trigger, 1000, "parcial_r"),
                       fraction_bp=_scaled(cut, 100, "parcial_pct"))
    return grids.plan(mode, n, distance, weights=weights, target_milli_r=target, partial=partial)


def _grid(base, p, key):
    plan = gradient(key, p)
    return base.with_(gradient=plan, source_grid=False, grid_target=True, grid_levels=p["niveis"], grid_direction="favor" if key in grids.FORWARD else "contra",
                      grid_trail_stop=key == grids.MODES[2], grid_spacing_points=p.get("espacamento_pontos"),
                      grid_spacing_atr=p.get("k_atr"), grid_lot_factor=p.get("fator_lote", 1.),
                      grid_max_volume=p["teto_lotes"] or None)


def _register_gradients():
    explanations = (
        "Adiciona contra a posição em intervalos fixos, até o stop ou o limite da grade.",
        "Usa um múltiplo do ATR fechado antes da entrada para espaçar as adições contra a posição.",
        "Adiciona a favor e protege o conjunto na entrada anterior, sem afrouxar o stop.",
        "Pondera os lotes de cada nível e desloca o alvo em R pelo preço médio da cesta.",
        "Move a âncora e o stop em passos de ATR a favor, até a primeira adição.",
        "Cada adição a favor habilita um único retorno ao nível anterior, a partir da barra seguinte.",
    )
    for key, help_text in zip(grids.MODES, explanations):
        params = {"niveis": 3, "teto_lotes": 0}
        params.update({"k_atr": 1.0} if key in grids.ATR else {"espacamento_pontos": 100})
        if key == grids.MODES[3]:
            params.update(alvo_r=2., peso_0=1, peso_1=1, peso_2=2, peso_3=2, peso_4=3)
        else:
            params.update(fator_lote=1., alvo_r=0.)
        params.update(parcial_r=0., parcial_pct=0.)
        register(Mode(key, "Gradiente " + grids.LABELS[key][0].lower() + grids.LABELS[key][1:], SIZING, help_text, params,
                      lambda base, p, key=key: _grid(base, p, key)))


_register_gradients()
# Martingale: transformação da sequência (sizing.apply) sobre o modo base. Só para robô que o suporta (seção 4.4).
SEQUENCE = {"martingale": False, "anti_martingale": True}       # modo -> anti?
register(Mode("martingale", "Martingale (só robôs que o suportam)", SIZING,
              "Multiplica o lote depois de cada perda e volta ao inicial depois de um ganho, com as travas do próprio "
              "robô (perda diária, drawdown, risco por operação, lote máximo). A bateria reprova martingale para "
              "operação real: aqui é estudo do comportamento.", {"niveis": 4}, study_only=True))
register(Mode("anti_martingale", "Anti-martingale (só robôs que o suportam)", SIZING,
              "Multiplica o lote depois de cada ganho e volta ao inicial depois de uma perda, com as travas do robô.",
              {"niveis": 4}, study_only=True))


def available(robot=None, preset: Optional[str] = None) -> Dict[str, Mode]:
    """Os modos que fazem sentido para o robô: martingale e anti-martingale só se ele os suporta."""
    from mt5_extracao.trade_analytics.execution import sizing
    supported = robot is not None and sizing.martingale_support(robot, preset) is not None
    return {k: m for k, m in MODES.items() if k not in SEQUENCE or supported}


def gradient_parameters(selected, options):
    """O mesmo vocabulário e limites para o livro e a revisão do lote."""
    if type(options) is not dict or any(k not in selected or k not in grids.MODES for k in options):
        raise ValueError("Parâmetros sem o Gradiente correspondente.")
    result = {}
    for mode in selected:
        if mode not in grids.MODES:
            continue
        p = options.get(mode, {})
        defaults = MODES[mode].params
        if type(p) is not dict or set(p) - set(defaults):
            raise ValueError("Parâmetro desconhecido para o Gradiente.")
        values = {**defaults, **p}
        if any(type(v) not in (int, float) or not math.isfinite(v) or
               key.startswith("peso_") and (type(v) is not int or not 1 <= v <= 100)
               for key, v in values.items()):
            raise ValueError("Use valores numéricos válidos e pesos inteiros de 1 a 100.")
        gradient(mode, values)
        result[mode] = values
    return result
