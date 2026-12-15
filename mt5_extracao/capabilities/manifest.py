"""Manifesto federado de capacidades do MT5 Plus (MP-EXT-01/02, especificação §7).

O manifesto é uma **projeção** dos registros que já existem; não é um quarto registro:

    data = manifest.build()          # dict pronto para a API
    problems = manifest.check()      # inconsistências que o CI recusa (§7.7)

Fontes lidas:

- ``robots/operational_methods.py``: perfil do Expert (chave canônica, D12);
- ``composition/registry.py``: módulos e filtros da composição nativa, com tipo, unidade e faixa;
- ``trade_analytics/execution/modes.py``: modos da re-simulação do Laboratório;
- ``analytics/indicator_registry.py``: indicadores (família "indicador", §18.1.8);
- ``strategies.REGISTRY`` e ``composition.registry.STRATEGY_PARAMETERS``: estratégias.

A correspondência entre chaves vive em ``aliases.json`` (versionada). Uma fonte ausente nesta composição do
código aparece em ``sources`` como ``ausente``; nada é inventado para preenchê-la. Estágios acima de Pesquisa
exigem recibos do Tester/DEMO, que esta entrega ainda não lê: o estágio declarado nunca é otimista.
"""
from __future__ import annotations

import importlib
import json
import logging
from pathlib import Path

log = logging.getLogger(__name__)

ALIASES_FILE = Path(__file__).with_name("aliases.json")
MANIFEST_VERSION = 1
STAGES = ("Proposto", "Pesquisa", "Tester", "DEMO", "Real")
FAMILIES = {
    "entrada": "Entrada", "saida_protecao": "Saída e proteção", "dimensionamento_grade": "Dimensionamento e grade",
    "recuperacao": "Recuperação", "filtro": "Filtro", "politica_condicional": "Política condicional",
    "indicador": "Indicador", "estrategia": "Estratégia", "agente": "Agente",
}
VISUAL_PRIMITIVES = ("nivel_horizontal", "faixa_zona", "grade_de_niveis", "marcador_de_evento", "segmento_raio",
                     "curva_derivada", "area_de_exposicao", "anotacao_texto")
CLASSES = ("estatico", "reativo")
# Registros que precisam de linha explícita na tabela de correspondência (chaves divergem entre si).
MAPPED_REGISTRIES = ("operational_methods", "composition_modules", "composition_filters", "execution_modes")
PRESENT, ABSENT = "presente", "ausente"


def load_aliases(path: Path = ALIASES_FILE) -> dict:
    with open(path, encoding="utf-8") as handle:
        return json.load(handle)


def _optional(module: str):
    """Importa uma fonte do manifesto; ausência é estado declarado (``sources``), não erro silencioso."""
    try:
        return importlib.import_module(module)
    except ModuleNotFoundError as error:
        if error.name and module.startswith(error.name):
            return None
        raise


def _param_from_composition(name, spec) -> dict:
    return {"name": name, "kind": spec.kind, "unit": spec.unit, "minimum": spec.minimum, "maximum": spec.maximum,
            "exclusive_minimum": bool(spec.exclusive_minimum), "default": None}


def _param_from_default(name, value) -> dict:
    kind = "bool" if isinstance(value, bool) else "int" if isinstance(value, int) else "number"
    return {"name": name, "kind": kind, "unit": None, "minimum": None, "maximum": None,
            "exclusive_minimum": False, "default": value}


def read_registries() -> dict:
    """Lê cada registro existente: {registro: {"status", "module", "keys": {chave: dados}}}."""
    result = {}

    om = _optional("mt5_extracao.robots.operational_methods")
    if om is None:
        result["operational_methods"] = {"status": ABSENT, "module": "mt5_extracao.robots.operational_methods",
                                         "keys": {}}
    else:
        keys = {}
        for slot, pairs in (("entry", om.ENTRIES), ("exit", om.EXITS), ("filter", om.FILTERS)):
            for key, label in pairs:
                keys[key] = {"label": label, "slot": slot, "params": [], "implementation": "expert_profile",
                             "status": "conforme o Expert selecionado"}
        for method in om.RESEARCH_METHODS:
            entry = keys.setdefault(method.key, {"label": om.LABELS.get(method.key, method.key), "slot": method.slot,
                                                 "params": [], "implementation": "expert_profile"})
            entry["research_reason"] = method.reason
            entry["status"] = method.status
            # O perfil declara o método como "somente pesquisa": não é implementação nativa.
            entry["implementation"] = "expert_profile_research_only"
        result["operational_methods"] = {"status": PRESENT, "module": om.__name__, "keys": keys}

    registry = _optional("mt5_extracao.composition.registry")
    if registry is None:
        for name in ("composition_modules", "composition_filters"):
            result[name] = {"status": ABSENT, "module": "mt5_extracao.composition.registry", "keys": {}}
    else:
        modules = {}
        for slot, modes in registry.MODULE_PARAMETERS.items():
            for mode, params in modes.items():
                modules[f"{slot}.{mode}"] = {"label": f"{slot}.{mode}", "slot": slot, "implementation": "native_composition",
                                             "params": [_param_from_composition(n, s) for n, s in params.items()]}
        filters = {key: {"label": key, "slot": "filter", "implementation": "native_composition",
                         "params": [_param_from_composition(n, s) for n, s in params.items()]}
                   for key, params in registry.FILTER_PARAMETERS.items()}
        result["composition_modules"] = {"status": PRESENT, "module": registry.__name__, "keys": modules}
        result["composition_filters"] = {"status": PRESENT, "module": registry.__name__, "keys": filters}

    modes_mod = _optional("mt5_extracao.trade_analytics.execution.modes")
    if modes_mod is None:
        result["execution_modes"] = {"status": ABSENT, "module": "mt5_extracao.trade_analytics.execution.modes",
                                     "keys": {}}
    else:
        result["execution_modes"] = {"status": PRESENT, "module": modes_mod.__name__, "keys": {
            key: {"label": mode.name, "slot": mode.kind, "help": mode.help, "implementation": "research_resimulation",
                  "study_only": bool(mode.study_only),
                  "params": [_param_from_default(n, v) for n, v in mode.params.items()]}
            for key, mode in modes_mod.MODES.items()}}

    indicators = _optional("mt5_extracao.analytics.indicator_registry")
    if indicators is None:
        result["indicators"] = {"status": ABSENT, "module": "mt5_extracao.analytics.indicator_registry", "keys": {}}
    else:
        result["indicators"] = {"status": PRESENT, "module": indicators.__name__, "keys": {
            item["feature_id"]: {"label": item["name"], "slot": item["family"], "unit": item["unit"],
                                 "warmup": item["warmup_count"], "algorithm_version": item["algorithm_version"],
                                 "availability_rule": item["availability_rule"], "implementation": "python_registry",
                                 "params": [_param_from_default(n, v) for n, v in item["parameters"].items()
                                            if isinstance(v, (int, float)) and not isinstance(v, bool)]}
            for item in indicators.definitions()}}

    strategies = _optional("mt5_extracao.strategies")
    strategy_keys = {}
    if strategies is not None:
        for key, cls in strategies.REGISTRY.items():
            strategy_keys[key] = {"label": getattr(cls, "name", key), "slot": "strategy",
                                  "implementation": "python_strategy", "params": []}
    if registry is not None:
        for key, params in registry.STRATEGY_PARAMETERS.items():
            entry = strategy_keys.setdefault(key, {"label": key, "slot": "strategy", "params": []})
            entry["native_params"] = [_param_from_composition(n, s) for n, s in params.items()]
    result["strategies"] = {"status": PRESENT if strategies is not None else ABSENT, "module": "mt5_extracao.strategies",
                            "keys": strategy_keys}
    return result


def _stage(implementations, study_only, block=None) -> tuple:
    """Estágio pela evidência disponível nesta entrega (nunca acima de Pesquisa sem recibo lido)."""
    if block:
        return "Pesquisa", block
    research = any(item["kind"] in ("research_resimulation", "python_registry", "python_strategy",
                                    "expert_profile_research_only") for item in implementations)
    native = any(item["kind"] in ("native_composition", "expert_profile") for item in implementations)
    if study_only:
        return "Pesquisa", "Marcado como estudo: fica preso em Pesquisa e nunca vai para a boleta (§7.4)."
    if research:
        note = "Implementação Python existente."
        if native:
            note += " Há implementação nativa declarada; Tester/DEMO exigem recibos, ainda não lidos pelo MT5 Plus."
        return "Pesquisa", note
    if native:
        return "Proposto", ("Executado nativamente pelos Experts (perfil ou composição). No MT5 Plus o estágio só sobe "
                            "com recibos do Tester/DEMO, que esta entrega ainda não lê (§7.4).")
    return "Proposto", "Sem implementação registrada nesta composição."


def build(registries: dict | None = None, aliases: dict | None = None) -> dict:
    registries = read_registries() if registries is None else registries
    aliases = load_aliases() if aliases is None else aliases
    entries, mapped = [], set()
    for row in aliases["methods"]:
        implementations, params, notes = [], {}, []
        for registry_name, registry_key in row["aliases"].items():
            source = registries.get(registry_name, {"keys": {}})
            data = source["keys"].get(registry_key)
            mapped.add((registry_name, registry_key))
            if data is None:
                continue
            implementations.append({"registry": registry_name, "key": registry_key, "kind": data["implementation"]})
            if data.get("help"):
                notes.append(data["help"])
            for param in data.get("params", []):
                params.setdefault(param["name"], {**param, "sources": []})["sources"].append(registry_name)
        study_only = bool(row.get("study_only")) or any(
            registries.get("execution_modes", {"keys": {}})["keys"].get(key, {}).get("study_only")
            for reg, key in row["aliases"].items() if reg == "execution_modes")
        stage, reason = _stage(implementations, study_only)
        entries.append({
            "key": row["key"], "label": row["label"], "family": row["family"], "class": row["class"],
            "method_version": aliases["version"], "aliases": row["aliases"], "implementations": implementations,
            "params": list(params.values()), "stage": stage, "stage_reason": reason, "study_only": study_only,
            "related": row.get("related", []), "visual": row.get("visual", []), "evidence": row.get("evidence", ""),
            "specialized_component": row.get("specialized_component"), "help": " ".join(notes),
            "requires": row.get("requires", []), "conflicts": row.get("conflicts", []),
            "installed": bool(implementations)})

    blocks = aliases.get("indicator_blocks", {})
    for key, data in registries.get("indicators", {"keys": {}})["keys"].items():
        implementations = [{"registry": "indicators", "key": key, "kind": "python_registry"}]
        stage, reason = _stage(implementations, False, blocks.get(key))
        entries.append({
            "key": f"indicator.{key}", "label": data["label"], "family": "indicador", "class": "estatico",
            "method_version": data["algorithm_version"], "aliases": {"indicators": key},
            "implementations": implementations, "params": data["params"], "stage": stage, "stage_reason": reason,
            "study_only": False, "related": [], "visual": ["curva_derivada"], "evidence": data["availability_rule"],
            "specialized_component": None, "requires": [], "conflicts": [], "installed": True,
            "warmup": data.get("warmup"), "blocked": blocks.get(key), "unit": data["unit"], "group": data["slot"]})

    for key, data in registries.get("strategies", {"keys": {}})["keys"].items():
        implementations = []
        if data.get("implementation"):
            implementations.append({"registry": "strategies", "key": key, "kind": data["implementation"]})
        if "native_params" in data:
            implementations.append({"registry": "composition_strategies", "key": key, "kind": "native_composition"})
        stage, reason = _stage(implementations, False)
        entries.append({
            "key": f"strategy.{key}", "label": data["label"], "family": "estrategia", "class": "reativo",
            "method_version": aliases["version"], "aliases": {"strategies": key},
            "implementations": implementations, "params": data.get("native_params", []), "stage": stage,
            "stage_reason": reason, "study_only": False, "related": [], "visual": ["marcador_de_evento"],
            "evidence": "", "specialized_component": None, "requires": [], "conflicts": [],
            "installed": bool(implementations)})

    sources = [{"registry": name, "status": data["status"], "module": data["module"], "count": len(data["keys"])}
               for name, data in registries.items()]
    return {"version": MANIFEST_VERSION, "aliases_version": aliases["version"], "stages": list(STAGES),
            "families": FAMILIES, "visual_primitives": list(VISUAL_PRIMITIVES), "sources": sources,
            "entries": entries,
            "unmapped": sorted(f"{reg}:{key}" for reg in MAPPED_REGISTRIES
                               for key in registries.get(reg, {"keys": {}})["keys"]
                               if (reg, key) not in mapped)}


def check(registries: dict | None = None, aliases: dict | None = None) -> list:
    """Problemas que o CI recusa (MP-EXT-05, §7.7). Lista vazia = consistente."""
    registries = read_registries() if registries is None else registries
    aliases = load_aliases() if aliases is None else aliases
    problems = []
    seen_keys, owner = set(), {}
    for row in aliases["methods"]:
        if row["key"] in seen_keys:
            problems.append(f"chave canônica repetida: {row['key']}")
        seen_keys.add(row["key"])
        if row["family"] not in FAMILIES:
            problems.append(f"{row['key']}: família desconhecida {row['family']!r}")
        if row["class"] not in CLASSES:
            problems.append(f"{row['key']}: classe desconhecida {row['class']!r}")
        for primitive in row.get("visual", []):
            if primitive not in VISUAL_PRIMITIVES:
                problems.append(f"{row['key']}: primitiva visual desconhecida {primitive!r}")
        for registry_name, registry_key in row["aliases"].items():
            if registry_name not in MAPPED_REGISTRIES:
                problems.append(f"{row['key']}: registro desconhecido {registry_name!r}")
            previous = owner.setdefault((registry_name, registry_key), row["key"])
            if previous != row["key"]:
                problems.append(f"alias {registry_name}:{registry_key} aponta para {previous} e {row['key']}")
    for row in aliases["methods"]:
        for related in row.get("related", []):
            if related not in seen_keys:
                problems.append(f"{row['key']}: relacionado inexistente {related!r}")
    data = build(registries, aliases)
    valid_keys = {entry["key"] for entry in data["entries"]}
    for entry in data["entries"]:
        for relation in ("requires", "conflicts"):
            for other in entry[relation]:
                if other not in valid_keys or other == entry["key"]:
                    problems.append(f"{entry['key']}: {relation} inválido {other!r}")
        for other in set(entry["requires"]).intersection(entry["conflicts"]):
            problems.append(f"{entry['key']}: exige e conflita com {other!r}")
    for orphan in data["unmapped"]:
        problems.append(f"chave sem linha na tabela de correspondência: {orphan}")
    for entry in data["entries"]:
        by_name = {}
        for registry_name, registry_key in entry["aliases"].items():
            source = registries.get(registry_name, {"keys": {}})["keys"].get(registry_key)
            for param in (source or {}).get("params", []):
                by_name.setdefault(param["name"], []).append((registry_name, param))
        for name, declared in by_name.items():
            typed = [(reg, p) for reg, p in declared if p["unit"] is not None]
            kinds = {(p["kind"], p["unit"], p["minimum"], p["maximum"], p["exclusive_minimum"]) for _, p in typed}
            if len(kinds) > 1:
                problems.append(f"{entry['key']}: parâmetro {name} diverge entre registros: "
                                + "; ".join(f"{reg}={p['kind']}/{p['unit']}" for reg, p in typed))
        stage_index = STAGES.index(entry["stage"])
        native = [i for i in entry["implementations"] if i["kind"] in ("native_composition", "expert_profile")]
        if stage_index >= STAGES.index("Tester") and not native:
            problems.append(f"{entry['key']}: estágio {entry['stage']} sem implementação nativa")
        if entry["study_only"] and stage_index > STAGES.index("Pesquisa"):
            problems.append(f"{entry['key']}: método de estudo acima de Pesquisa")
    return problems
