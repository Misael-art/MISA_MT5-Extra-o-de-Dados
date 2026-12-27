"""Perfis do motor HDK_StrategyRobot no Tester. Versão, símbolos de input e fonte fechados."""
from dataclasses import dataclass
from decimal import Decimal

from .adapter import base_composition, BaseAdapter
from .registry import STRATEGY_PARAMETERS, BASE_MODES, EXECUTION_ORDER
from .schema import Capabilities, Composition
from ..robots import catalog, native_inputs

# O conjunto de includes e os fontes foram conferidos pela revisão de conciliação de volume.
# A observação de entradas seleciona OpenObserved. Não implica equivalência com o Expert sem observador.
PROFILES = {
    "mql5:hdk_emaatr": ("ema_atr", "af862f67099c384d", 20251212,
        dict(fast="FastPeriod", slow="SlowPeriod", trend="TrendPeriod", stop_atr="StopAtrMult",
             trail_atr="TrailAtrMult")),
    "mql5:hdk_donchian": ("donchian", "2b893a563ac11fa9", 20251211,
        dict(entry_period="EntryPeriod", exit_period="ExitPeriod", adx_min="AdxMin", atr_avg="AtrAvgPeriod",
             stop_atr="StopAtrMult")),
    "mql5:hdk_bbrsi": ("bb_rsi", "1193853feca9aa3e", 20251213,
        dict(bb_period="BbPeriod", bb_k="BbDeviation", rsi_period="RsiPeriod", rsi_low="RsiLow",
             adx_max="AdxMax", stop_atr="StopAtrMult", max_bars="MaxBars")),
    "mql5:hdk_orb": ("orb", "fc7ffbdb1e17204d", 20251214,
        dict(range_minutes="RangeMinutes", target_mult="TargetMult", min_range_atr="MinRangeAtr")),
    "mql5:hdk_squeeze": ("squeeze", "5c7ba49d4f2e3f88", 20251216,
        dict(period="Period", bb_k="BbDeviation", kc_mult="KeltnerMult", lookback="Lookback",
             stop_atr="StopAtrMult", trail_atr="TrailAtrMult")),
}


def types_for(key):
    strategy, _, _, mapping = PROFILES[key]
    schema = STRATEGY_PARAMETERS[strategy]
    if set(mapping) != set(schema):
        raise ValueError("Mapeamento incompleto dos parâmetros da estratégia.")
    types = dict(InpMagicNumber="long", InpRiskPct="double", InpDailyLossPct="double",
                 InpWeeklyLossPct="double", InpMaxDrawdownPct="double", InpDeviationPoints="int",
                 InpExportTrades="bool")
    for key, name in mapping.items():
        types["Inp"+name] = "int" if key == "range_minutes" or schema[key].kind == "int" else "double"
    return types


def require_robot(robot):
    from .native import PANEL_STANDARD_INCLUDES, RESIDUAL_HADOUKEN_REVISION
    if robot.key not in PROFILES:
        raise ValueError("Expert sem perfil de pesquisa registrado.")
    types = types_for(robot.key)
    fingerprint = catalog.fingerprint(robot)
    if (robot.kind != catalog.MQL5 or not robot.has_source or robot.version != "1.00" or
            fingerprint != PROFILES[robot.key][1] or len(types) != len(robot.inputs) or
            {v.name:v.type for v in robot.inputs} != types or set(robot.missing_includes)-PANEL_STANDARD_INCLUDES):
        raise ValueError("Expert de pesquisa incompatível. Confira fonte, versão, biblioteca completa e tipos de inputs.")
    return fingerprint, types, 1, RESIDUAL_HADOUKEN_REVISION


def default_composition(robot, *, symbol, timeframe):
    require_robot(robot)
    return base_composition(PROFILES[robot.key][0], symbol=symbol, timeframe=timeframe, risk_fraction=.005)


@dataclass(frozen=True)
class SharedNativeAdapter:
    composition: Composition
    robot: object

    def __post_init__(self):
        if not isinstance(self.composition, Composition):
            object.__setattr__(self, "composition", Composition(self.composition))
        self._validate()

    def _validate(self):
        profile = require_robot(self.robot)
        data = self.composition.to_dict()
        strategy = PROFILES[self.robot.key][0]
        if strategy != data["strategy"]["key"]:
            raise ValueError("O Expert representa outra estratégia.")
        if (any(data[k]["mode"] != mode for k,mode in BASE_MODES.items()) or data["filters"] or
                data["execution_order"] != list(EXECUTION_ORDER) or
                data["bar_policy"] != {"intrabar_priority": "stop_first", "position_limit": 1}):
            raise ValueError("Este perfil do Expert corresponde somente ao método original sem filtros adicionais.")
        sizing = data["sizing"]["params"]
        if not sizing["compound"] or not 0 < sizing["risk_fraction"] <= .005:
            raise ValueError("Perfil com limite de 0,5% do saldo. Reduza o risco no lote antes de calcular.")
        BaseAdapter(self.composition).strategy()
        return data, profile

    def describe(self, preset_id):
        data, (fingerprint, types, version, revision) = self._validate()
        if not native_inputs.scalar(preset_id,"token") or len(preset_id)>80:
            raise ValueError("Identidade pública inválida para o Tester.")
        strategy, _, magic, mapping = PROFILES[self.robot.key]
        risk = Decimal(str(data["sizing"]["params"]["risk_fraction"]))*100
        values = dict(InpMagicNumber=str(magic), InpRiskPct=format(risk, "f"), InpDailyLossPct="2",
                      InpWeeklyLossPct="4", InpMaxDrawdownPct="10", InpDeviationPoints="20", InpExportTrades="false")
        bindings = {"sizing.params.risk_fraction":dict(input="InpRiskPct", type="number", unit="fraction")}
        for key, suffix in mapping.items():
            name = "Inp"+suffix
            value = Decimal(str(data["strategy"]["params"][key]))
            if types[name] == "int":
                if value != int(value) or not 1 <= value <= 2147483647:
                    raise ValueError(f"{name} requer inteiro exato entre 1 e 2147483647.")
                value = int(value)
            values[name] = str(value) if types[name]=="int" else format(value,"f")
            spec = STRATEGY_PARAMETERS[strategy][key]
            bindings["strategy.params."+key] = dict(input=name, type=spec.kind, unit=spec.unit)
        fields = {k:("int" if t in ("int","long") else "number" if t == "double" else "bool")
                  for k,t in types.items()}
        source = dict(key=self.robot.key, version=self.robot.version, fingerprint=fingerprint)
        modules = {**{k:[mode] for k,mode in BASE_MODES.items()}, "filters":[]}
        caps = Capabilities(dict(capabilities_schema_version=1, robot=source, backend="mql5",
                                 strategy_key=strategy, modules=modules, bindings=bindings), self.composition)
        return dict(native_profile_schema_version=1, profile_id="hadouken."+strategy, profile_version=version,
                    hadouken_revision=revision, robot=source, capabilities=caps.to_dict(), parameters=values,
                    receipt_fields=fields, expected_native_inputs=native_inputs.expected_values(values, fields),
                    inactive_paths=[], conversions={"sizing.params.risk_fraction":"fraction × 100 → InpRiskPct percent"},
                    fixed_constraints=dict(compound=True, positions=1, daily_loss_pct=2, weekly_loss_pct=4,
                        max_dd_pct=10, max_open_risk_pct=float(risk), margin_buffer_pct=20, block_averaging=True,
                        partial=False, breakeven=False, trailing=strategy in ("ema_atr","squeeze"),
                        warmup_bars=300, native_window_bars=1500),
                    observation="HDK_STRATEGY_OBSERVE_ENTRIES", modality="native_tester_demo_only",
                    operational_acceptance=False)
