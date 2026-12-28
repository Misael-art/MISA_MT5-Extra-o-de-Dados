"""Orçamentos compartilhados exclusivamente por condições que mudam o gatilho de entrada.

O Expert vê uma intenção por responsável. A posição não troca de motor, níveis ou gestão.
As condições e o desempate são reconstituídos do catálogo assinado antes de cada passe.
"""
from collections import defaultdict
from decimal import Decimal
import re

from ..experiments.schema import digest
from .registry import STRATEGY_PARAMETERS
from .ultra import MAX_OWNERS
from .ultra_gradients import condition

_FIELDS = {
    "bb_rsi": (("bb_k", "InpBbDeviation"), ("rsi_low", "InpRsiLow")),
    "squeeze": (("kc_mult", "InpKeltnerMult"), ("lookback", "InpLookback")),
}
RULE = "one_intent_per_owner_v1"


def _require(valid, message="As condições do grupo não correspondem ao catálogo congelado."):
    if not valid:
        raise ValueError(message)


def _contract(row):
    """Risco, relógio, sinal fora dos eixos de entrada e gestão devem coincidir integralmente."""
    strategy = row["strategy"]
    fields = _FIELDS[strategy]
    params = row["parameters"]
    inputs = row["inputs"]
    for field, name in fields:
        value = params[field]
        spec = STRATEGY_PARAMETERS[strategy][field]
        _require(spec.accepts(value) and isinstance(inputs[name], str) and
                 re.fullmatch(r"[0-9]+(?:[.][0-9]+)?", inputs[name]) and
                 Decimal(inputs[name]) == Decimal(str(value)))
        if field == "lookback":
            _require(type(value) is int and 1 <= value < 1500,
                     "A consulta do Squeeze precisa caber na janela fechada de 1.500 barras do Expert.")
    row = dict(row, operations=condition(row))
    return digest(dict(
        parameters={k:v for k,v in params.items() if k not in dict(fields)},
        inputs={k:v for k,v in inputs.items() if k not in dict(fields).values()},
        policy={key: row[key] for key in ("symbol", "strategy", "timeframe", "source", "units", "risk_pct",
                                        "robot", "source_fingerprint", "orientation", "operations")}))


def _parts(values):
    # Uma alternativa por eixo em torno do controle. Ele pode ter sido eliminado na confirmação.
    x, y = values[0]
    options = [(x, next((b for a,b in values if a != x), y)),
               (next((a for a,b in values if b != y), x), y)]
    for u,v in options:
        if all(a == u or b == v for a,b in values):
            first, second = [], []
            for ordinal, (a,b) in enumerate(values):
                if b == v:
                    first.append([ordinal, a])
                else:
                    second.append([ordinal, b])
            return [u,v], [first,second]
    raise ValueError("O grupo exige uma única mudança de entrada em relação ao controle.")


def _pool(rows, catalogue):
    key = rows[0]["strategy"]
    names = [p for p, _ in _FIELDS[key]]
    values = [tuple(r["parameters"][n] for n in names) for r in rows]
    _require(len(set(values)) == len(rows), "Duas condições têm o mesmo gatilho.")
    constants, axes = _parts(values)
    for pos, axis in enumerate(axes):
        # Aumentar o desvio afasta as bandas de entrada. Os outros limiares ampliam o conjunto.
        axis.sort(key=lambda item:item[1], reverse=names[pos] != "bb_k")
    return dict(rule=RULE, catalogue=catalogue, contract=_contract(rows[0]), strategy=key,
                members=[[row["priority"], row["origin"], digest(row)] for row in rows],
                constants=constants, axes=axes, fields=names)


def shared(routes):
    contracts = [_contract(row) for row in routes if row["strategy"] in _FIELDS]
    return len(contracts) != len(set(contracts))


def group(routes, catalogue, magic_base):
    """Preserva ordem da primeira ocorrência entre os responsáveis e da grade dentro de cada um."""
    _require(isinstance(catalogue, str) and re.fullmatch("[a-f0-9]{64}", catalogue))
    owners = defaultdict(list)
    for i, route in enumerate(routes):
        _require(route["priority"] == i and route["magic"] == magic_base + i and "pool" not in route)
        same = _contract(route) if route["strategy"] in _FIELDS else i
        owners[same].append(route)
    _require(2 <= len(owners) <= MAX_OWNERS,
             "A composição conjunta requer entre 2 e 32 responsáveis após agrupar as entradas compatíveis.")
    _require(len(owners) < len(routes), "Nenhuma entrada compartilha o mesmo contrato. Use a seleção individual.")
    assigned, grouped = {}, []
    for index, members in enumerate(owners.values()):
        row = dict(members[0], priority=index, magic=magic_base+index)
        if len(members) > 1:
            row["pool"] = _pool(members, catalogue)
            validate(row)
        grouped.append(row)
        for member in members:
            assigned[member["priority"]] = index
    return grouped, assigned


def count(route):
    return len(route["pool"]["members"]) if "pool" in route else 1


def validate(route):
    """Os endereços identificam o catálogo. A conferência econômica exige reproduzir todas as rotas."""
    from ..robots.operational import MAX_VARIANTS
    pool, key = route["pool"], route["strategy"]
    members = pool["members"]
    _require(key in _FIELDS and pool["rule"] == RULE and pool["strategy"] == key and
             pool["contract"] == _contract(route) and pool["fields"] == [field for field, _ in _FIELDS[key]] and
             isinstance(pool["catalogue"], str) and re.fullmatch("[0-9a-f]{64}", pool["catalogue"]) and
             2 <= len(members) <= MAX_VARIANTS and len(pool["constants"]) == len(pool["axes"]) == 2)
    positions = [item[0] for item in members]
    _require(positions == sorted(set(positions)) and all(type(i) is int and 0 <= i < MAX_VARIANTS for i in positions))
    _require(all(isinstance(i, str) and re.fullmatch("[0-9a-f]{64}", i) and
                 isinstance(r, str) and r for _, r, i in members) and
             len({r for _, r, _ in members}) == len(members))
    first = dict(route, priority=positions[0], magic=route["magic"]-route["priority"]+positions[0])
    first.pop("pool")
    _require(members[0][1] == route["origin"] and members[0][2] == digest(first))
    table = [None] * len(members)
    for k,axis in enumerate(pool["axes"]):
        field = pool["fields"][k]
        for v in [pool["constants"][k]] + [item[1] for item in axis]:
            _require(STRATEGY_PARAMETERS[key][field].accepts(v) and (field != "lookback" or v < 1500))
        order = [value for _, value in axis]
        _require(order == sorted(set(order), reverse=field != "bb_k"))
        for ordinal, value in axis:
            _require(type(ordinal) is int and 0 <= ordinal < len(members) and table[ordinal] is None)
            point = list(pool["constants"])
            point[k] = value
            table[ordinal] = tuple(point)
    _require(None not in table and len(set(table)) == len(table))
    _require(table[0] == tuple(route["parameters"][name] for name in pool["fields"]))
    constants, axes = _parts(table)
    for k,axis in enumerate(axes):
        axis.sort(key=lambda item:item[1], reverse=pool["fields"][k] != "bb_k")
    _require(constants == pool["constants"] and axes == pool["axes"])
