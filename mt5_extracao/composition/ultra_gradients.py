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


def condition(route):
    """Compatibilidade byte a byte para participantes simples."""
    if "gradient" not in route:
        return route["operations"]
    return dict(signal_policy=route["operations"], gradient=validate(route["gradient"]),
                risk_bp=route.get("gradient_preset",{}).get("risk_bp"))


def legs(spec):
    """(índice, deslocamento assinado na direção da operação, pré-requisito, peso)."""
    spec = validate(spec)
    n = spec["levels"]
    direction = 1 if spec["mode"] in FORWARD else -1
    return [(i, direction*i if i<=n else i-n-1, i-1 if i<=n else i-n, weight)
            for i,weight in enumerate(spec["weights"])]
