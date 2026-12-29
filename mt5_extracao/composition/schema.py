"""Artefatos laterais v1 fechados, portáveis e sem autorização operacional."""
from dataclasses import dataclass
import hashlib
import json

from .registry import (EXECUTION_ORDER, FILTER_PARAMETERS, MODULE_PARAMETERS,
                       STRATEGY_PARAMETERS, TIMEFRAMES, parameter_paths)

COMPOSITION_SCHEMA_VERSION = 1
CAPABILITIES_SCHEMA_VERSION = 1


@dataclass(frozen=True)
class Problem:
    field: str
    message: str


class CompositionError(ValueError):
    def __init__(self, field, message):
        self.problems = [Problem(field, message)]
        super().__init__(f"{field}: {message}")


def _fail(field, message):
    raise CompositionError(field, message)


def _object(value, fields, field):
    if type(value) is not dict:
        _fail(field, "informe um objeto JSON.")
    if any(type(key) is not str for key in value):
        _fail(field, "nomes de campos devem ser strings JSON.")
    missing, unknown = set(fields) - value.keys(), value.keys() - set(fields)
    if missing or unknown:
        _fail(field, f"campos ausentes: {', '.join(sorted(missing)) or 'nenhum'}; "
                     f"desconhecidos: {', '.join(sorted(unknown)) or 'nenhum'}. Confira o schema v1.")


def _text(value, field):
    if not isinstance(value, str) or not value.strip() or value != value.strip() or any(ord(c) < 32 for c in value):
        _fail(field, "informe texto não vazio, sem controles nem espaços nas bordas.")


def _version(value, field):
    if type(value) is not int or value != 1:
        _fail(field, "versão desconhecida; use um leitor compatível (v1), sem conversão automática.")


def _params(value, specs, field):
    _object(value, specs, field)
    for key, spec in specs.items():
        if not spec.accepts(value[key]):
            _fail(f"{field}.{key}", f"valor inválido: esperado {spec.kind} finito, unidade {spec.unit}; "
                                   f"mínimo {'>' if spec.exclusive_minimum else '>='}{spec.minimum}, "
                                   f"máximo {spec.maximum if spec.maximum is not None else 'não limitado'}.")


def _module(value, modes, field):
    _object(value, ("mode", "params"), field)
    if type(value["mode"]) is not str or value["mode"] not in modes:
        _fail(f"{field}.mode", f"modo desconhecido; use: {', '.join(modes)}.")
    _params(value["params"], modes[value["mode"]], f"{field}.params")


def _pairs(pairs):
    out = {}
    for key, value in pairs:
        if key in out:
            _fail(key, "campo JSON duplicado; mantenha um único valor explícito.")
        out[key] = value
    return out


def _decode(value):
    if isinstance(value, str):
        try:
            value = json.loads(value, object_pairs_hook=_pairs,
                               parse_constant=lambda x: _fail(x, "número não finito; informe valor finito."))
        except json.JSONDecodeError as exc:
            _fail("json", f"JSON inválido na linha {exc.lineno}; corrija o arquivo.")
    return value


def canonical_json(value):
    try:
        return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)
    except (ValueError, TypeError, OverflowError):
        _fail("json", "use somente valores JSON finitos, sem objetos Python ou ciclos.")


@dataclass(frozen=True, init=False)
class Composition:
    # Guardar JSON evita mutação de dict/list depois da validação ou do hash.
    _json: str

    def __init__(self, value):
        value = _decode(value)
        _object(value, ("composition_schema_version", "strategy", "context", *MODULE_PARAMETERS,
                        "filters", "execution_order", "bar_policy"), "composition")
        _version(value["composition_schema_version"], "composition_schema_version")
        _object(value["strategy"], ("key", "params"), "strategy")
        key = value["strategy"]["key"]
        bar = value["bar_policy"]
        multi = type(bar) is dict and "gradient" in bar
        if multi and key == "super_atr_cross":
            from ..strategies.super_atr_cross import SuperAtrCross
            params = value["strategy"]["params"]
            if (type(params) is not dict or not {"volume", "timeframe_maior"} <= set(params) or
                    set(params) - {"volume", "confirmation", "timeframe_maior"} or
                    type(params["volume"]) not in (int, float) or
                    type(params["timeframe_maior"]) is not str or
                    params.get("confirmation", "immediate") not in ("immediate", "persistent", "exit_only")):
                _fail("strategy.params", "confira o volume, a confirmação e o período maior do Super ATR.")
            try:
                if SuperAtrCross(**params).params != params:
                    _fail("strategy.params", "use os parâmetros efetivos do Super ATR.")
            except (ValueError, OverflowError):
                _fail("strategy.params", "parâmetros incompatíveis com a fonte M1 do Super ATR.")
        elif type(key) is not str or key not in STRATEGY_PARAMETERS:
            _fail("strategy.key", "estratégia desconhecida; selecione uma estratégia registrada.")
        else:
            _params(value["strategy"]["params"], STRATEGY_PARAMETERS[key], "strategy.params")
        _object(value["context"], ("symbol", "timeframe"), "context")
        _text(value["context"]["symbol"], "context.symbol")
        if type(value["context"]["timeframe"]) is not str or value["context"]["timeframe"] not in TIMEFRAMES:
            _fail("context.timeframe", "série desconhecida; informe timeframe MT5 explícito. Renko requer contrato próprio.")
        for slot, modes in MODULE_PARAMETERS.items():
            _module(value[slot], modes, slot)
        if key == "super_atr_cross" and (
                value["strategy"]["params"]["timeframe_maior"] != value["context"]["timeframe"] or
                value["protection"]["mode"] == "strategy_default"):
            _fail("protection", "Super ATR com Gradiente exige período compatível e stop explícito.")
        if value["profit_exit"]["mode"]=="dynamic_atr_v1":
            p=value["profit_exit"]["params"]
            if p["maximum_r"]<p["minimum_r"]:
                _fail("profit_exit.params", "alvo dinâmico exige 0 < minimum_r <= maximum_r.")
        protection = value["protection"]
        if protection["mode"] == "managed_v1":
            p = protection["params"]
            active, inactive = (("stop_points", "stop_atr") if p["stop_mode"] == 0 else ("stop_atr", "stop_points"))
            if p[active] <= 0 or p[inactive] != 0:
                _fail("protection.params", f"{active} deve ser positivo e {inactive} deve ser zero (inativo).")
            if p["trailing_mode"] == 0:
                if any(p[key] != 0 for key in ("trailing_points", "trailing_atr", "trailing_trigger_r")):
                    _fail("protection.params", "trailing desligado exige distâncias e gatilho zero.")
            else:
                active, inactive = (("trailing_points", "trailing_atr") if p["trailing_mode"] == 1 else ("trailing_atr", "trailing_points"))
                if p[active] <= 0 or p[inactive] != 0:
                    _fail("protection.params", f"{active} deve ser positivo e {inactive} deve ser zero (inativo).")
        if type(value["filters"]) is not list:
            _fail("filters", "informe uma lista ordenada de filtros.")
        seen = set()
        for i, module in enumerate(value["filters"]):
            _module(module, FILTER_PARAMETERS, f"filters.{i}")
            if module["mode"] in seen:
                _fail(f"filters.{i}", "filtro duplicado; mantenha uma regra por tipo.")
            seen.add(module["mode"])
        if protection["mode"]=="managed_v1" and protection["params"]["exit_on_session_end"] and "session_v1" not in seen:
            _fail("protection.params.exit_on_session_end", "saída de sessão exige um filtro session_v1 com janela/dias explícitos.")
        if type(value["execution_order"]) is not list or value["execution_order"] != list(EXECUTION_ORDER):
            _fail("execution_order", "precedência incompatível; use sinal fechado → filtros → dimensionamento → próxima abertura.")
        fields = ("intrabar_priority", "position_limit")
        _object(bar, (*fields, "gradient", "max_lots") if multi else fields, "bar_policy")
        if multi:
            from .ultra_gradients import validate
            from .registry import Parameter
            try:
                plan = validate(bar["gradient"])
            except ValueError as error:
                _fail("bar_policy.gradient", str(error))
            if not Parameter("number", "lot", 0, 1.e9).accepts(bar["max_lots"]):
                _fail("bar_policy.max_lots", "teto de lotes inválido.")
            if plan.get("partial") and value["partial_exit_plan"]["mode"] != "strategy_default":
                _fail("partial_exit_plan", "escolha uma única agenda de parciais para a cesta.")
        if value["bar_policy"]["intrabar_priority"] != "stop_first":
            _fail("bar_policy.intrabar_priority", "o motor OHLC exige stop_first; não presumir ordem real dos ticks.")
        if type(value["bar_policy"]["position_limit"]) is not int or bar["position_limit"] != (plan["position_limit"] if multi else 1):
            _fail("bar_policy.position_limit", "multiordem exige Gradiente. Conte a raiz, as adições e os retornos. O modo base exige uma posição.")
        if value["conditional_policy"]["mode"] in ("temporal_v1","temporal_er_v1","temporal_donchian_v1","temporal_atr_v1"):
            from ..strategies.temporal_er import from_selection
            policy=from_selection(value["conditional_policy"])
            if not policy.enabled:_fail("conditional_policy","Ative ao menos um prazo; para nenhum prazo use disabled.")
        partial = value["partial_exit_plan"]
        from .partials import stages
        cuts = stages(partial)
        if multi:
            profit = value["profit_exit"]
            if profit["mode"] == "time_exit" and value["conditional_policy"]["mode"] != "disabled":
                _fail("conditional_policy", "escolha o prazo de saída em minutos ou a política temporal.")
            if profit["mode"] == "strategy_default":
                limit = plan["target_milli_r"] / 1000
            else:
                limit = profit["params"].get("target_r", 0)
            if limit and cuts and cuts[-1]["trigger_r"] >= limit:
                _fail("partial_exit_plan", "a última parcial deve ocorrer antes do alvo total em R.")
            if plan.get("partial") and profit["mode"] != "strategy_default":
                _fail("profit_exit", "a parcial do Ultra exige o alvo congelado na grade.")
        if partial["mode"] == "fixed_r" and partial["params"]["fraction"] >= 1:
            _fail("partial_exit_plan.params.fraction", "parcial deve ser menor que 1; fechamento total não é parcial.")
        if partial["mode"] == "fixed_r" and value["profit_exit"]["mode"] == "fixed_r" and (
                partial["params"]["trigger_r"] >= value["profit_exit"]["params"]["target_r"]):
            _fail("partial_exit_plan", "gatilho parcial deve anteceder o alvo total em R.")
        object.__setattr__(self, "_json", canonical_json(value))

    def to_dict(self):
        return json.loads(self._json)

    def to_json(self):
        return self._json

    @property
    def config_hash(self):
        return hashlib.sha256(self._json.encode("utf-8")).hexdigest()


@dataclass(frozen=True, init=False)
class Capabilities:
    _json: str

    def __init__(self, value, composition):
        value = _decode(value)
        _object(value, ("capabilities_schema_version", "robot", "backend", "strategy_key", "modules", "bindings"), "capabilities")
        _version(value["capabilities_schema_version"], "capabilities_schema_version")
        _object(value["robot"], ("key", "version", "fingerprint"), "capabilities.robot")
        for key, item in value["robot"].items():
            _text(item, f"capabilities.robot.{key}")
        if value["backend"] != "mql5":
            _fail("capabilities.backend", "o sidecar descreve inputs mql5; suporte Python vem do adaptador instalado.")
        data = composition.to_dict()
        if value["strategy_key"] != data["strategy"]["key"]:
            _fail("capabilities.strategy_key", "estratégia difere da composição; selecione o sidecar correspondente.")
        _object(value["modules"], (*MODULE_PARAMETERS, "filters"), "capabilities.modules")
        for slot, modes in {**MODULE_PARAMETERS, "filters": FILTER_PARAMETERS}.items():
            declared = value["modules"][slot]
            if type(declared) is not list or any(type(mode) is not str or mode not in modes for mode in declared):
                _fail(f"capabilities.modules.{slot}", "declare uma lista de modos conhecidos; lista vazia significa indisponível.")
            if len(set(declared)) != len(declared):
                _fail(f"capabilities.modules.{slot}", "modo duplicado; mantenha uma declaração por modo.")
        paths = parameter_paths(data)
        if type(value["bindings"]) is not dict:
            _fail("capabilities.bindings", "informe mapeamento explícito caminho → input/tipo/unidade.")
        used = set()
        for path, binding in value["bindings"].items():
            if path not in paths:
                _fail(f"bindings.{path}", "caminho desconhecido; declare um parâmetro presente na composição.")
            _object(binding, ("input", "type", "unit"), f"bindings.{path}")
            _text(binding["input"], f"bindings.{path}.input")
            if binding["input"] in used:
                _fail(f"bindings.{path}.input", "input duplicado; evite duas origens concorrentes para um input.")
            used.add(binding["input"])
            spec = paths[path]
            if binding["type"] != spec.kind or binding["unit"] != spec.unit:
                _fail(f"bindings.{path}", f"declare tipo {spec.kind} e unidade {spec.unit}; conversões exigem adaptador explícito.")
        object.__setattr__(self, "_json", canonical_json(value))

    def to_dict(self):
        return json.loads(self._json)

    def to_json(self):
        return self._json
