"""Ciclos operacionais do Ultra em conta hedging. Um único sinal inicia a grade."""
from ..experiments.schema import digest

MODES = ("gradiente_fixo", "gradiente_dinamico", "gradiente_direcional",
         "gradiente_vetor", "gradiente_reancorado", "gradiente_reposicao")
ATR = (MODES[1], MODES[4])
FORWARD = (MODES[2], MODES[5])
SCHEMA = "mt5x-ultra-gradient/1"
MAX_LEVELS = 4


def require(ok, reason="Plano de Gradiente incompatível com o ciclo do Ultra."):
    if not ok:
        raise ValueError(reason)


def plan(mode, levels, distance, *, weights=None, target_milli_r=0, partial=None):
    """Distância em pontos ou milésimos do ATR fechado. Pesos inteiros da entrada e das adições."""
    require(mode in MODES and type(levels) is int and 1<=levels<=MAX_LEVELS)
    require(type(distance) is int and 1<=distance<=100000)
    require(type(target_milli_r) is int and 0<=target_milli_r<=10000)
    if weights is None:
        weights = [1]*(levels+1)
    require(type(weights) is list and len(weights)==levels+1 and
            all(type(w) is int and 1<=w<=100 for w in weights))
    if mode==MODES[3]:
        require(target_milli_r>0, "Vetor exige um alvo coletivo a partir do preço médio.")
    if mode==MODES[5]:
        weights = weights+weights[1:]
    extra={}
    if partial is not None:
        require(type(partial) is dict and set(partial)=={"trigger_milli_r","fraction_bp"} and
                all(type(v) is int for v in partial.values()) and
                0<partial["trigger_milli_r"]<target_milli_r and 0<partial["fraction_bp"]<10000,
                "A parcial precisa deixar saldo e ocorrer antes do alvo explícito.")
        extra["partial"]=dict(partial)
    return dict(**extra,schema=SCHEMA,mode=mode,levels=levels,position_limit=len(weights),
                distance=distance,unit="milli_atr" if mode in ATR else "points",
                weights=weights.copy(),target_milli_r=target_milli_r,
                trigger="market_on_touch",exit="cycle",reentry="next_bar")


def validate(value):
    require(type(value) is dict and type(value.get("weights")) is list and
            type(value.get("levels")) is int and type(value.get("position_limit")) is int)
    expected = plan(value.get("mode"),value["levels"],value.get("distance"),
                    weights=value["weights"][:value["levels"]+1],target_milli_r=value.get("target_milli_r"),partial=value.get("partial"))
    require(expected==value and digest(expected)==digest(value))
    return value


CONTROL = "entrada_unica"


def control():
    """Controle do comparador. Um ciclo de uma perna sem degraus, alvo ou parcial."""
    return dict(schema="mt5x-ultra-single/1",mode=CONTROL,levels=0,position_limit=1,
                distance=0,unit="none",weights=[1],target_milli_r=0,
                trigger="initial_only",exit="cycle",reentry="next_bar")


def validate_cycle(spec):
    if type(spec) is dict and spec.get("mode")==CONTROL:
        require(digest(spec)==digest(control()))
        return spec
    return validate(spec)


def condition(route):
    """Compatibilidade byte a byte para participantes simples."""
    if "gradient" not in route:
        return route["operations"]
    return dict(signal_policy=route["operations"], gradient=validate_cycle(route["gradient"]),
                risk_bp=route.get("gradient_preset",{}).get("risk_bp"))


def legs(spec):
    """(índice, deslocamento assinado na direção da operação, pré-requisito, peso)."""
    spec = validate(spec)
    return layout(spec["mode"], spec["levels"], spec["weights"])


def layout(mode, n, weights):
    """Geometria comum do simulador (unidades SIM), das barras e do Ultra (lotes)."""
    require(mode in MODES and type(n) is int and 1 <= n <= MAX_LEVELS)
    require(len(weights) == 1 + n * (2 if mode == MODES[5] else 1))
    direction = 1 if mode in FORWARD else -1
    return [(i, direction*i if i<=n else i-n-1, i-1 if i<=n else i-n, weight)
            for i,weight in enumerate(weights)]


LABELS = dict(zip(MODES, ("Fixo", "Dinâmico ATR", "Direcional", "Vetor", "Reancorado", "Reposição")))


def stride(mode, distance, *, atr, point, tick):
    """Passos inteiros de preço. ATR sempre da barra fechada anterior à entrada."""
    from decimal import Decimal, ROUND_HALF_UP
    require(mode in MODES)
    unit = Decimal(str(atr)) / 1000 if mode in ATR else Decimal(str(point))
    require(unit.is_finite() and unit > 0, "Distância ou ATR fechado indisponível para o Gradiente.")
    steps = (Decimal(str(distance)) * unit / Decimal(str(tick))).to_integral_value(rounding=ROUND_HALF_UP)
    require(steps.is_finite() and steps > 0, "Distância do Gradiente menor que um tick.")
    return int(steps)


def average(side, weighted_ticks, units):
    """Mesmo arredondamento conservador de UGAverage em MQL5."""
    return (weighted_ticks + (units - 1 if side > 0 else 0)) // units


def shift(side, mark, anchor, step):
    """Deslocamento a favor, exclusivamente em degraus inteiros."""
    return side * max(0, (mark - anchor) * side // step) * step
