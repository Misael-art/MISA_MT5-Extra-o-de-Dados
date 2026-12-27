"""Índice da composição. Sem ler preços futuros, reordenar por resultado ou arbitrar entre fontes."""
from collections import defaultdict

from ..experiments.schema import digest


EVENTS = ("closed_bar", "long", "short", "exit_long", "exit_short", "protect", "settlement")
MAX_OWNERS = 32


def index(routes, symbol, timeframe):
    """Um cálculo de sinal por definição comum. A gestão permanece individual por participante."""
    groups = {}
    conditions, owners = set(), set()
    for i, route in enumerate(routes):
        if (route["timeframe"] != timeframe or route["symbol"] != symbol or route["priority"] != i
                or route["magic"] in owners):
            raise ValueError("Ativo, tempo, prioridade ou responsável duplicado ou incompatível.")
        owners.add(route["magic"])
        entry = digest(dict(strategy=route["strategy"], parameters=route["parameters"],
                            orientation=route["orientation"], source=route["source"], units=route["units"]))
        condition = digest([entry, route["operations"]])
        if condition in conditions:
            raise ValueError("Duas revisões repetem a mesma condição e a mesma gestão operacional.")
        conditions.add(condition)
        group = groups.setdefault(entry, dict(id=entry, strategy=route["strategy"], actions=[]))
        group["actions"].append(dict(condition=condition, magic=route["magic"], priority=i,
                                     candidate=route["candidate"], revision=route["revision"],
                                     package=route["package"], origin=route["origin"]))
    return dict(schema="mt5x-ultra-decision-index/1", symbol=symbol, timeframe=timeframe,
                input_clock="closed_bar_next_open", priority="reviewed_order", conditions=len(conditions),
                events=list(EVENTS), groups=list(groups.values()))


class DecisionIndex:
    """Acesso direto por ativo, tempo e evento. Uma ativação por condição e identificação de barra."""
    def __init__(self, bundles):
        self._sources = {}
        self._buckets = defaultdict(dict)
        for bundle in bundles:
            scope = bundle["symbol"], bundle["timeframe"]
            if scope in self._sources or tuple(bundle["events"]) != EVENTS:
                raise ValueError("Escopo do índice repetido ou sem estágios completos.")
            self._sources[scope] = tuple(g["id"] for g in bundle["groups"])
            for group in bundle["groups"]:
                for event in EVENTS:
                    self._buckets[scope, event][group["id"]] = tuple(a["priority"] for a in group["actions"])

    def signals(self, symbol, timeframe):
        return self._sources.get((symbol, timeframe), ())

    def dispatch(self, symbol, timeframe, event, fired):
        """Ordena só participantes acionados. O chamador deve consumir o evento uma única vez."""
        scope = symbol, timeframe
        if scope not in self._sources or event not in EVENTS:
            raise ValueError("Ativo, período ou evento não vinculado ao pacote.")
        lookup = self._buckets[scope, event]
        owners = []
        seen = set()
        for signal in fired:
            if signal in seen or signal not in lookup:
                raise ValueError("Sinal ausente do índice ou repetido no evento.")
            seen.add(signal)
            owners.extend(lookup[signal])
        return sorted(owners)


def slot_name(route):
    """Uma estratégia pode ter várias revisões válidas no mesmo tempo."""
    name = route["strategy"] + ":" + route["timeframe"]
    return name + ":" + route["origin"] if "origin" in route else name
