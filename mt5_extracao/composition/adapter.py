"""Adaptador base: delega sinal, regras de saída e backtest ao motor existente."""
from dataclasses import dataclass, replace

from .registry import BASE_MODES, EXECUTION_ORDER
from .schema import Composition, Problem


def base_composition(strategy_key, *, symbol, timeframe, params=None, risk_fraction=0.01, compound=True,
                     gradient=None, max_lots=0):
    """Retrato dos parâmetros efetivos; não cria nem persiste o preset Default (T19.55)."""
    from ..strategies import get_strategy

    strategy = get_strategy(strategy_key, **({} if params is None else params))
    data = {
        "composition_schema_version": 1,
        "strategy": {"key": strategy.key, "params": dict(strategy.params)},
        "context": {"symbol": symbol, "timeframe": timeframe},
        **{slot: {"mode": mode, "params": {}} for slot, mode in BASE_MODES.items()},
        "filters": [], "execution_order": list(EXECUTION_ORDER),
        "bar_policy": {"intrabar_priority": "stop_first", "position_limit": 1},
    }
    data["sizing"]["params"] = {"risk_fraction": risk_fraction, "compound": compound}
    if gradient is not None:
        from .ultra_gradients import validate
        data["bar_policy"].update(gradient=validate(gradient), max_lots=max_lots,
                                  position_limit=gradient["position_limit"])
        if strategy.key == "super_atr_cross":
            # A referência continua usando apenas o sinal. Qualquer adição
            # exige orçamento e SL definidos antes da primeira entrada.
            data["strategy"]["params"]["timeframe_maior"] = timeframe
            data["sizing"] = dict(mode="fixed_volume", params=dict(data["sizing"]["params"],
                                                                   volume=strategy.params["volume"]))
            data["protection"] = dict(mode="fixed_points", params=dict(stop_points=100))
    return Composition(data)


def compatibility(composition, *, backend="python"):
    """Suporte do adaptador instalado; um sidecar externo não concede suporte."""
    if not isinstance(composition, Composition):
        composition = Composition(composition)
    if backend != "python":
        return [Problem("backend", "adaptador modular nativo genérico indisponível (T19.23); o perfil S09 requer S09NativeAdapter com fonte aprovada; "
                                   "use os fluxos legados ou o backtest Python. Declaração não autoriza execução.")]
    data = composition.to_dict()
    supported = {slot: {mode} for slot, mode in BASE_MODES.items()}
    supported["profit_exit"].update(("fixed_points", "fixed_r"))
    supported["protection"].add("fixed_points")
    supported["conditional_policy"].update(("temporal_v1", "temporal_er_v1", "temporal_donchian_v1", "temporal_atr_v1"))
    multi = "gradient" in data["bar_policy"]
    if multi:
        from .gradient_options import LABELS
        supported = {k:set(LABELS[k]) for k in BASE_MODES}
    elif data["strategy"]["key"] == "orb":
        supported["partial_exit_plan"].add("fixed_r")
        supported["protection"].add("stepped_points_v1")
    problems = [Problem(slot, f"modo {data[slot]['mode']} sem adaptador Python; use {mode} ou aguarde a capacidade.")
                for slot, mode in BASE_MODES.items() if data[slot]["mode"] not in supported[slot]]
    if not multi and data["strategy"]["key"] == "pullback":
        problems.append(Problem("partial_exit_plan", "Pullback legado usa parcial ainda não qualificada (T19.57); "
                                                    "o novo adaptador não libera esse modo até corrigir confirmação/BE."))
    if not multi and any(module["mode"] not in ("session_v1","cooldown_v1") for module in data["filters"]):
        problems.append(Problem("filters", "filtros adicionais sem adaptador; remova-os do modo base. "
                                           "Filtros internos da estratégia continuam ativos."))
    return problems


@dataclass(frozen=True)
class BaseAdapter:
    composition: Composition

    def __post_init__(self):
        if not isinstance(self.composition, Composition):
            object.__setattr__(self, "composition", Composition(self.composition))
        problems = compatibility(self.composition)
        if problems:
            raise ValueError("; ".join(f"{p.field}: {p.message}" for p in problems))

    def strategy(self):
        from ..strategies import get_strategy

        value = self.composition.to_dict()["strategy"]
        return get_strategy(value["key"], **value["params"])

    def backtest_config(self, config=None):
        from ..strategies.backtester import BacktestConfig

        sizing = self.composition.to_dict()["sizing"]["params"]
        # Fração 0.01 é 1%, sem conversão implícita para input percentual MQL5.
        return replace(config if config is not None else BacktestConfig(),
                       risk_per_trade=sizing["risk_fraction"], compound=sizing["compound"])

    def rules(self):
        """Única resolução usada na ficha, na revisão prévia e no motor."""
        value = self.composition.to_dict()
        profit, protection = value["profit_exit"], value["protection"]
        temporal, partial = value["conditional_policy"], value["partial_exit_plan"]
        selection = {}
        gradient = value["bar_policy"].get("gradient")
        if gradient:
            selection["signal_only_lots"] = None
            if gradient["target_milli_r"] and profit["mode"] == "strategy_default":
                selection.update(target_r=gradient["target_milli_r"] / 1000, target_points=None,
                                 signal_target_points=None, absolute_signal_target=False)
            if protection["mode"] != "strategy_default":
                selection.update(stepped_trailing=None, trailing_atr=None, move_guard_from_signal_stop=False)
                if protection["mode"] == "managed_v1":
                    managed = protection["params"]
                    selection.update(stop_points=managed["stop_points"] or None,
                                     eod_exit=managed["exit_on_session_end"])
            if partial["mode"] == "disabled" or partial["mode"].startswith("staged_") or gradient.get("partial"):
                selection.update(partial_r=None, breakeven_after_partial=False)
        if temporal["mode"] != "disabled":
            from ..strategies.temporal_er import from_selection
            selection["temporal"] = from_selection(temporal)
        if profit["mode"] != "strategy_default":
            selection.update(target_r=None, target_points=None)
            if profit["mode"] in ("fixed_points", "fixed_r", "planned_r_v1", "postfill_r_v1"):
                key = "target_points" if profit["mode"] == "fixed_points" else "target_r"
                selection[key] = profit["params"][key]
            elif profit["mode"] == "session_exit":
                selection["eod_exit"] = True
            elif profit["mode"] == "time_exit":
                from ..strategies.temporal import TemporalPolicy
                selection["temporal"] = TemporalPolicy(max_seconds=profit["params"]["minutes"] * 60)
            if gradient:
                selection.update(signal_target_points=None, absolute_signal_target=False)
        if gradient and value["strategy"]["key"] == "super_atr_cross":
            if protection["mode"] != "managed_v1":
                selection["stop_points"] = protection["params"].get("stop_points") or 100
        if protection["mode"] == "fixed_points":
            selection["stop_points"] = protection["params"]["stop_points"]
        elif protection["mode"] == "stepped_points_v1":
            from ..strategies.base import SteppedTrailing
            p = protection["params"]
            selection["stop_points"] = p["stop_points"] or selection.get("stop_points")
            selection["stepped_trailing"] = SteppedTrailing(p["trigger_points"], p["distance_points"], p["step_points"])
        if partial["mode"] == "fixed_r":
            p = partial["params"]
            selection.update(partial_r=p["trigger_r"], partial_fraction=p["fraction"],
                             breakeven_after_partial=p["breakeven_after_confirmation"])
        return replace(self.strategy().exit_rules(), **selection)

    def signals(self, bars):
        strategy = self.strategy()
        rules = self.rules()
        from ..timeframes import parse
        bars = bars.copy(deep=False)
        data = self.composition.to_dict()
        frame = "M1" if strategy.key == "super_atr_cross" else data["context"]["timeframe"]
        bars.attrs["bar_minutes"] = parse(frame).minutes
        atr_stop = data["protection"]["mode"] == "managed_v1" and data["protection"]["params"]["stop_mode"] == 1
        # O stop ATR é calculado no fill. Não remover sinais por causa do
        # stop da estratégia quando há proteção explícita.
        if atr_stop:
            signals = strategy._raw_signals(bars)
        else:
            signals = (strategy.gerar_sinais(bars, exit_rules_override=rules) if rules.stop_points is not None
                       else strategy.gerar_sinais(bars)).copy()
        if data["orientation"]["mode"] == "inverted":
            for name in ("entry", "exit", "stop", "target"):
                a, b = name + "_long", name + "_short"
                left, right = signals[b].copy(), signals[a].copy()
                if name in ("stop", "target"):
                    left, right = 2 * bars["close"] - left, 2 * bars["close"] - right
                signals[a], signals[b] = left, right
        for f in data["filters"]:
            if f["mode"] == "adx_min":
                from ..strategies.indicators import adx
                allowed = adx(bars, f["params"]["period"])["adx"] >= f["params"]["threshold"]
                for side in ("long", "short"):
                    signals["entry_"+side] &= allowed
        if (data["profit_exit"]["mode"] == "signal_exit" or
                data["protection"]["params"].get("exit_on_opposite")):
            signals["exit_long"] |= signals["entry_short"]
            signals["exit_short"] |= signals["entry_long"]
        if (data["profit_exit"]["mode"] != "strategy_default" or
                data["bar_policy"].get("gradient", {}).get("target_milli_r")) and rules.signal_reference_distance_points is None:
            signals[["target_long", "target_short"]] = float("nan")
        return signals

    def run(self, bars, spec, config=None, *, timeframe, time_basis=None,
            start_index=0, cashflows=None, check=None, observation_timeframe=None):
        from ..strategies.backtester import run_backtest

        if check is not None:
            check()
        context = self.composition.to_dict()["context"]
        if spec.symbol != context["symbol"]:
            raise ValueError("context.symbol: especificação de outro ativo; carregue o contrato do símbolo selecionado.")
        if timeframe != context["timeframe"]:
            raise ValueError("context.timeframe: série difere da composição; carregue a série selecionada.")
        frame = "M1" if self.composition.to_dict()["strategy"]["key"] == "super_atr_cross" else timeframe
        if observation_timeframe is not None and observation_timeframe != frame:
            raise ValueError("observation_timeframe: observação difere do timeframe da composição.")
        strategy = self.strategy()
        value = self.composition.to_dict()
        profit, protection = value["profit_exit"], value["protection"]
        temporal=value["conditional_policy"]
        from ..strategies.session_entry import from_filters
        timed = [f for f in value["filters"] if f["mode"] != "adx_min"]
        entry_policy = from_filters(timed)
        from ..strategies.cooldown import from_filters as cooldown_from_filters
        cooldown = cooldown_from_filters(timed)
        entry_options = dict(entry_policy=entry_policy,cooldown=cooldown,entry_time_basis=time_basis) if entry_policy is not None or cooldown is not None else {}
        if strategy.key == "orb":
            entry_options["decision_timeframe"] = timeframe
        if start_index:
            entry_options["start_index"] = start_index
        if cashflows is not None:
            entry_options["cashflows"] = cashflows
        if check is not None:
            entry_options["check"] = check
        if observation_timeframe is not None:
            entry_options["observation_timeframe"] = observation_timeframe
        if cooldown is not None:
            entry_options["observation_timeframe"] = frame
        if "gradient" in value["bar_policy"]:
            entry_options.update(operation=value, decision_timeframe=frame)
        if ("operation" not in entry_options and profit["mode"] == protection["mode"] == value["partial_exit_plan"]["mode"] == "strategy_default"
                and temporal["mode"] == "disabled"):
            return run_backtest(bars, strategy, spec, self.backtest_config(config), **entry_options)
        rules = self.rules()
        signals = self.signals(bars)
        if rules.temporal and rules.temporal.enabled:
            entry_options["observation_timeframe"] = frame
        return run_backtest(bars, strategy, spec, self.backtest_config(config),
                            signals=signals, exit_rules_override=rules,
                            **entry_options)
