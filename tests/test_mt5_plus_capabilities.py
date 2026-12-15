"""Manifesto federado de capacidades (MP-EXT-01/02/05): consistência verificada no CI (§7.7)."""
import copy

from mt5_extracao.capabilities import manifest


def test_manifest_of_this_checkout_is_consistent():
    assert manifest.check() == []
    data = manifest.build()
    keys = [entry["key"] for entry in data["entries"]]
    assert len(keys) == len(set(keys))
    assert data["unmapped"] == []
    linear = next(e for e in data["entries"] if e["key"] == "linear_gradient")
    if any(s["registry"] == "execution_modes" and s["status"] == "presente" for s in data["sources"]):
        assert {"registry": "execution_modes", "key": "gradiente_fixo", "kind": "research_resimulation"} in linear["implementations"]


def test_study_only_methods_never_leave_research():
    data = manifest.build()
    for entry in data["entries"]:
        if entry["study_only"]:
            assert entry["stage"] == "Pesquisa"
    cci = next(e for e in data["entries"] if e["key"] == "indicator.momentum.cci_20")
    assert not cci["blocked"] and cci["stage"] == "Pesquisa"
    assert cci["unit"] == "cci_points"


def _registries():
    return {
        "operational_methods": {"status": "presente", "module": "x", "keys": {
            "limit": {"label": "Limite", "slot": "entry", "implementation": "expert_profile", "params": []}}},
        "composition_modules": {"status": "presente", "module": "x", "keys": {
            "entry.limit": {"label": "entry.limit", "slot": "entry", "implementation": "native_composition",
                            "params": [{"name": "distance_points", "kind": "number", "unit": "point", "minimum": 0,
                                        "maximum": None, "exclusive_minimum": True, "default": None}]}}},
        "composition_filters": {"status": "presente", "module": "x", "keys": {}},
        "execution_modes": {"status": "ausente", "module": "x", "keys": {}},
    }


def _aliases():
    return {"version": 1, "methods": [
        {"key": "limit", "family": "entrada", "class": "estatico", "label": "Limite",
         "aliases": {"operational_methods": "limit", "composition_modules": "entry.limit"}, "visual": ["nivel_horizontal"]}]}


def test_orphan_key_fails_the_build():
    registries = _registries()
    registries["execution_modes"] = {"status": "presente", "module": "x", "keys": {
        "novo_modo": {"label": "Novo", "slot": "saida", "implementation": "research_resimulation", "params": []}}}
    assert manifest.check(registries, _aliases()) == ["chave sem linha na tabela de correspondência: execution_modes:novo_modo"]


def test_alias_pointing_to_two_keys_fails():
    aliases = _aliases()
    duplicate = copy.deepcopy(aliases["methods"][0])
    duplicate["key"] = "limit_v2"
    aliases["methods"].append(duplicate)
    problems = manifest.check(_registries(), aliases)
    assert any("aponta para limit e limit_v2" in p for p in problems)


def test_divergent_parameters_between_registries_fail():
    registries = _registries()
    registries["operational_methods"]["keys"]["limit"]["params"] = [
        {"name": "distance_points", "kind": "int", "unit": "tick", "minimum": 0, "maximum": None,
         "exclusive_minimum": False, "default": None}]
    problems = manifest.check(registries, _aliases())
    assert any("distance_points diverge" in p for p in problems)


def test_absent_registry_is_declared_not_invented():
    data = manifest.build(_registries(), _aliases())
    assert {"registry": "execution_modes", "status": "ausente", "module": "x", "count": 0} in data["sources"]
    entry = data["entries"][0]
    assert entry["stage"] == "Proposto"            # nativo declarado, sem recibo lido: não sobe de estágio
    assert [i["kind"] for i in entry["implementations"]] == ["expert_profile", "native_composition"]


def test_unknown_visual_primitive_fails():
    aliases = _aliases()
    aliases["methods"][0]["visual"] = ["desenho_livre"]
    assert any("primitiva visual desconhecida" in p for p in manifest.check(_registries(), aliases))


def test_bounds_disagree_when_zero_only_allowed_by_one_registry():
    registries = _registries()
    original = registries["composition_modules"]["keys"]["entry.limit"]["params"][0]
    registries["operational_methods"]["keys"]["limit"]["params"] = [dict(original, exclusive_minimum=False)]
    assert any("distance_points diverge" in p for p in manifest.check(registries, _aliases()))


def test_method_help_dependencies_and_conflicts_come_from_registries():
    registries, aliases = _registries(), _aliases()
    aliases["methods"][0].update(requires=["source"], conflicts=["target"])
    for name in ("source", "target"):
        aliases["methods"].append(dict(key=name, label=name, family="entrada", aliases={}, **{"class": "estatico"}))
    registries["composition_modules"]["keys"]["entry.limit"]["help"] = "Exemplo"
    assert manifest.check(registries, aliases) == []
    row = manifest.build(registries, aliases)["entries"][0]
    assert row["requires"] == ["source"] and row["conflicts"] == ["target"] and row["help"] == "Exemplo"
    aliases["methods"][0]["conflicts"] = ["source", "ghost"]
    problems = manifest.check(registries, aliases)
    assert any("exige e conflita" in p for p in problems)
    assert any("ghost" in p for p in problems)
