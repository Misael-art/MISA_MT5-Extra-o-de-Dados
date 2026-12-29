"""Comparações controladas. Toda hipótese muda um componente do controle original."""
from __future__ import annotations

from dataclasses import dataclass

from mt5_extracao.composition import BaseAdapter, base_composition, gradient_options, ultra_gradients as grids
from mt5_extracao.composition.registry import STRATEGY_PARAMETERS, Parameter
from mt5_extracao.strategies import BACKTEST_REGISTRY, get_strategy

MAX_VARIANTS = 4096
# Valores declarados antes do ensaio. Nenhum é estimado olhando o resultado.
_FIELDS = {
    "target_r": ("Alvo em R", 2., .01, 100., .01),
    "target_points": ("Alvo em pontos", 200, 1, 10000000, 1),
    "stop_points": ("Stop em pontos", 100, 1, 10000000, 1),
    "start": ("Abertura em minutos desde 00h", 540, 0, 1439, 1),
    "end": ("Fim exclusivo em minutos", 1020, 0, 1439, 1),
    "weekdays": ("Dias da semana, segunda = 1 até domingo = 64", 31, 1, 127, 1),
    "cooldown": ("Espera em períodos do gráfico", 1, 1, 1000, 1),
    "horizon": ("Prazo máximo em períodos", 12, 2, 1000, 1),
    "idle": ("Idade mínima ou inatividade em períodos", 3, 1, 1000, 1),
    "maximum_er": ("Eficiência abaixo de", .25, .01, 1., .01),
    "trigger_r": ("Parcial em R", 1., .01, 100., .01),
    "fraction": ("Fração da parcial", .5, .01, .99, .01),
    "trigger_points": ("Ativar após pontos", 120, 1, 10000000, 1),
    "distance_points": ("Distância móvel em pontos", 100, 1, 10000000, 1),
    "step_points": ("Degrau em pontos", 20, 1, 10000000, 1),
}
_METHODS = {
    "fixed_r": ("Alvo em risco inicial", ["target_r"]),
    "target_points": ("Alvo fixo em pontos", ["target_points"]),
    "stop_points": ("Stop inicial em pontos", ["stop_points"]),
    "session_v1": ("Janela de entrada no relógio da base", ["start", "end", "weekdays"]),
    "cooldown_v1": ("Espera após encerramento", ["cooldown"]),
    "temporal_v1": ("Prazo de saída", ["horizon"]),
    "temporal_er_v1": ("Prazo e razão de eficiência de 20 barras", ["horizon", "idle", "maximum_er"]),
    "temporal_donchian_v1": ("Prazo e retorno ao Donchian de 20 barras", ["horizon", "idle"]),
    "temporal_atr_v1": ("Prazo dinâmico por ATR de 14 barras", ["horizon", "idle"]),
    "partial_r": ("ORB · parcial em R com proteção na entrada", ["trigger_r", "fraction"]),
    "stepped_points_v1": ("ORB · stop móvel em degraus", ["trigger_points", "distance_points", "step_points"]),
    "persistent": ("Super ATR · cruzamento persistente", []),
    "exit_only": ("Super ATR · imediato só na saída", []),
}


def declared_axes():
    """Grade nativa da estratégia já registrada. A comparação não cria produto cartesiano."""
    return {f"python:{key}": dict(name=strategy.info.name, fields={
             field:dict(values=list(values), unit=STRATEGY_PARAMETERS[key][field].unit,
                        kind=STRATEGY_PARAMETERS[key][field].kind, current=strategy.default_params[field])
             for field,values in strategy.param_grid.items()})
            for key,strategy in BACKTEST_REGISTRY.items() if strategy.param_grid}


def _grid(body):
    raw = body["parameter_grid"]
    if not isinstance(raw,dict) or set(raw) != {"registered","extra"} or type(raw["registered"]) is not bool:
        raise ValueError("Escolha os eixos de pesquisa do catálogo.")
    extra = raw["extra"]
    catalog = declared_axes()
    selected = {r for r in body.get("robots") or () if isinstance(r,str)}
    if (not isinstance(extra,list) or not extra and not raw["registered"] or
            not selected.intersection(catalog)):
        raise ValueError("Escolha pelo menos um robô com grade declarada.")
    limit = 0
    entries, seen = [], set()
    for item in extra:
        if (not isinstance(item,dict) or set(item) != {"robot","field","values"} or
                not isinstance(item["robot"],str) or item["robot"] not in selected or
                not isinstance(item["field"],str) or item["field"] not in catalog.get(item["robot"],{}).get("fields",{})
                or not isinstance(item["values"],list) or not item["values"]):
            raise ValueError("Os novos valores precisam de um parâmetro do robô selecionado na grade.")
        robot, name = item["robot"], item["field"]
        field = STRATEGY_PARAMETERS[robot.split(":",1)[1]][name]
        control = body.get("strategy_params",{}).get(robot,{}).get(name,catalog[robot]["fields"][name]["current"])
        limit += len(item["values"])
        if limit >= MAX_VARIANTS:
            raise ValueError(f"A referência e os valores adicionais excedem {MAX_VARIANTS} variações.")
        for v in item["values"]:
            if (not field.accepts(v) or
                    (robot == "python:orb" and name == "range_minutes" and (int(v)!=v or v>1440))):
                raise ValueError(f"Valor incompatível com {name} ou minuto fora do dia.")
            if (v == control or (robot,name,v) in seen or raw["registered"] and
                    v in catalog[robot]["fields"][name]["values"]):
                raise ValueError(f"Valor de {name} repetido na referência ou na grade.")
            seen.add((robot,name,v))
        entries.append(dict(robot=robot,field=name,values=list(item["values"])))
    return dict(registered=raw["registered"],extra=entries)


def _axis_variants(strategy, grid, prefix):
    if not grid:
        return
    definition = strategy.param_grid
    name = "python:"+strategy.key
    for field,registered in definition.items():
        values = list(registered) if grid["registered"] else []
        for item in grid["extra"]:
            if item["robot"]==name and item["field"]==field:
                values.extend(item["values"])
        for v in values:
            if v == strategy.params[field]:
                continue
            item = get_strategy(strategy.key,**{**strategy.params,field:v})
            label = f"{field} = {v}"
            yield Variant("parameter", f"{prefix} · {label}" if prefix else label, item)


def catalog():
    from mt5_extracao.trade_analytics.execution import modes as registry
    routes = [
        dict(place="Estratégia", component="Compra e venda", action="Barra fechada e execução a mercado na abertura seguinte.",
             note="A revisão de cada método mostra a fórmula, os níveis e o horário do sinal."),
        dict(place="Lote", component="Saídas, proteção e filtros", action=f"{len(_METHODS)} alternativas diante da referência.",
             note="Uma mudança por vez. A revisão exclui alterações incompatíveis com a estratégia ou o período."),
        dict(place="Lote", component="Risco e volume", action="Reduzir o risco do lote ou manter o padrão da estratégia.",
             note="O Super ATR conserva volume fixo e saída por sinal. Confira no livro os vetos e o lote realizado."),
        dict(place="Livro", component="Saídas nas mesmas entradas",
             action=", ".join(m.name for m in registry.exit_modes().values()),
             note="Reproduz o controle antes de simular as alternativas sobre as posições originais."),
        dict(place="Lote e Livro", component="Adições à posição",
             action=", ".join(m.name for k,m in registry.MODES.items() if m.kind == registry.SIZING and k not in registry.SEQUENCE),
             note="Combina Gradiente, parcial e prazo nas entradas originais. A margem conjunta exige o ensaio completo."),
        dict(place="Performance", component="Dimensionamento sequencial",
             action=", ".join(registry.MODES[k].name for k in registry.SEQUENCE),
             note="Só estudo quando o robô e o preset declaram suporte. O lote Python não usa essa progressão."),
        dict(place="Lote com Gradiente", component="Entrada pendente", action="Limite, stop e stop-limit.",
             note="Uma barra de validade por fase. No stop-limit, o retorno só vale na barra seguinte ao disparo."),
        dict(place="Tester DEMO", component="Expert e preset",
             action="Consultar os perfis reconhecidos e conferir os negócios no Tester e no replay.",
             note="Depende de confirmação em sessão isolada. Um estudo no livro não aprova a execução nativa.")]
    gradients = [dict(key=k, name=registry.MODES[k].name, help=registry.MODES[k].help,
                      parameters=_gradient_defaults(k)) for k in grids.MODES]
    return dict(routes=routes, gradients=gradients, gradient_options=gradient_options.catalog(),
                methods=[dict(id=k, name=label, fields=fields) for k, (label, fields) in _METHODS.items()],
                fields={k: dict(label=label, value=default, min=lo, max=hi, step=step)
                        for k, (label, default, lo, hi, step) in _FIELDS.items()},
                cap=MAX_VARIANTS, axes=declared_axes(),
                scope="Entrada a mercado na abertura seguinte ao sinal, em compra ou venda. Veja as condições na "
                      "ficha. No livro, compare saídas e gradientes nas mesmas entradas, só para pesquisa. "
                      "Na grade personalizada, defina também as pendentes, saídas, parciais, filtros e proteção.")


def _gradient_defaults(key):
    from ..trade_analytics.execution.modes import MODES
    # Reserva integral no lote. Distâncias iniciais de pesquisa mais curtas
    # que as da re-simulação de entradas sem redimensionamento de volume.
    params = dict(MODES[key].params, niveis=2)
    if key in grids.ATR:
        params["k_atr"] = .25
    else:
        params["espacamento_pontos"] = 10
    return params


def _gradients(body):
    from ..trade_analytics.execution.modes import gradient_parameters
    raw = body.get("gradients", [])
    if raw == "all":
        raw = list(grids.MODES)
    if (type(raw) is not list or any(type(k) is not str or k not in grids.MODES for k in raw) or
            len(raw) != len(set(raw))):
        raise ValueError("Escolha uma vez cada Gradiente disponível para a pesquisa.")
    selected = [k for k in grids.MODES if k in raw]
    values = body.get("gradient_values", {})
    combine = body.get("combine_gradients", False)
    if type(combine) is not bool or combine and (not selected or not body.get("methods")):
        raise ValueError("Para cruzar Gradientes e métodos, marque opções nos dois grupos.")
    if type(values) is not dict or set(values) - set(selected) or any(type(v) is not dict for v in values.values()):
        raise ValueError("Parâmetros sem o Gradiente correspondente.")
    params = gradient_parameters(selected, {k: {**_gradient_defaults(k), **values.get(k, {})} for k in selected})
    extra = {}
    if "gradient_profile" in body:
        if not selected or combine:
            raise ValueError("Selecione Gradientes e escolha personalizar ou cruzar métodos por vez.")
        extra["gradient_profile"] = gradient_options.normalize(body["gradient_profile"])
    return dict(gradients=selected, gradient_values=params, combine_gradients=combine, **extra) if selected else {}


def normalize(body):
    selection = body.get("methods", [])
    if selection == "all":
        selection = list(_METHODS)
    if not isinstance(selection, list) or any(not isinstance(k, str) or k not in _METHODS for k in selection):
        raise ValueError("Método sem adaptador no backtest local. Selecione opções do catálogo.")
    methods = [k for k in _METHODS if k in selection]
    required = {field for k in methods for field in _METHODS[k][1]}
    values = body.get("method_values", {})
    if type(values) is not dict or set(values) - required:
        raise ValueError("Parâmetro operacional sem método correspondente.")
    clean = {}
    for k in sorted(required):
        label, default, lo, hi, step = _FIELDS[k]
        value = values.get(k, default)
        kind = "int" if step == 1 else "number"
        if not Parameter(kind, "", lo, hi).accepts(value):
            raise ValueError(f"{label} deve estar entre {lo} e {hi}.")
        clean[k] = value
    if "idle" in clean and clean["idle"] >= clean["horizon"]:
        raise ValueError("A idade mínima deve anteceder o prazo máximo.")
    if "session_v1" in methods and clean["start"] == clean["end"]:
        raise ValueError("Escolha uma janela de entrada com início e fim distintos.")
    params = body.get("strategy_params", {})
    if type(params) is not dict:
        raise ValueError("Informe os parâmetros por robô.")
    result = {}
    for robot, values in params.items():
        if robot not in (body.get("robots") or []) or not robot.startswith("python:") or not isinstance(values, dict):
            raise ValueError("Parâmetros de robô alheio à seleção.")
        key = robot.split(":", 1)[1]
        definitions = STRATEGY_PARAMETERS.get(key, {"volume": Parameter("number", "lot", 0, 100000, True)})
        if (key not in BACKTEST_REGISTRY or any(k not in definitions or not definitions[k].accepts(v)
                                                for k, v in values.items())):
            raise ValueError(f"Parâmetros incompatíveis com {key}.")
        if key == "vwap_bands" and "volume_source" in values and body.get("vwap", "auto") != "auto":
            raise ValueError("Escolha o volume do VWAP em apenas um campo.")
        result[robot] = dict(values)
    return {"methods": methods, "method_values": clean, "strategy_params": result, **_gradients(body),
            **({"parameter_grid":_grid(body)} if "parameter_grid" in body else {})}


@dataclass(frozen=True)
class Variant:
    code: str
    label: str | None
    robot: object
    composition: dict | None = None
    rules: object = None


def _policy(mode, p, seconds):
    horizon = p["horizon"] * seconds
    params = dict(max_seconds=horizon, progress_seconds=0, gain_seconds=0, loss_seconds=0,
                  tie_seconds=0, minimum_profit=0, flat_band=0, money_digits=2)
    if mode == "temporal_er_v1":
        params.update(er_min_seconds=p["idle"] * seconds, maximum_er=p["maximum_er"])
    if mode in ("temporal_donchian_v1", "temporal_atr_v1"):
        params.update(er_min_seconds=0, maximum_er=0, channel_idle_seconds=p["idle"] * seconds)
    if mode == "temporal_atr_v1":
        params.update(channel_idle_seconds=0, atr_min_seconds=p["idle"] * seconds,
                      atr_base_seconds=max(p["idle"] * seconds, horizon // 2))
    return dict(mode=mode, params=params)


def _adjust(data, mode, p, seconds):
    if mode == "fixed_r":
        data["profit_exit"] = dict(mode=mode, params=dict(target_r=p["target_r"]))
    elif mode in ("target_points", "stop_points"):
        slot = "profit_exit" if mode == "target_points" else "protection"
        data[slot] = dict(mode="fixed_points", params={mode: p[mode]})
    elif mode == "stepped_points_v1":
        data["protection"] = dict(mode=mode, params=dict(stop_points=0, trigger_points=p["trigger_points"],
                                  distance_points=p["distance_points"], step_points=p["step_points"]))
    elif mode == "partial_r":
        data["partial_exit_plan"] = dict(mode="fixed_r", params=dict(trigger_r=p["trigger_r"],
                                         fraction=p["fraction"], breakeven_after_confirmation=True))
    elif mode == "session_v1":
        data["filters"] = [dict(mode=mode, params=dict(start_minute=p["start"], end_minute=p["end"],
                                exclude_start_minute=0, exclude_end_minute=0, anchor_minute=0,
                                weekdays=p["weekdays"], max_cycles=0))]
    elif mode == "cooldown_v1":
        data["filters"] = [dict(mode=mode, params=dict(seconds=seconds * p["cooldown"]))]
    elif mode.startswith("temporal_"):
        data["conditional_policy"] = _policy(mode, p, seconds)
    else:
        raise ValueError("Método sem suporte nesta estratégia.")


def _incompatible(mode, robot, tf):
    special = mode in ("persistent", "exit_only")
    if special != (robot.key == "super_atr_cross"):
        return ("Exclusivo do cruzamento Super ATR." if special else
                "Super ATR exige lote fixo e saída por sinal sem níveis de preço.")
    if robot.key == "pullback":
        return "Parcial original do Pullback sem adaptador para comparação de regras."
    if mode in ("partial_r", "stepped_points_v1") and robot.key != "orb":
        return "Parcial e degraus deste ensaio são exclusivos do ORB."
    if mode == "stop_points" and robot.key in ("madrid", "stoch_ema9", "ha_hilo", "vwap_bands"):
        return "Preservar o nível de proteção e o filtro de preço próprios do sinal."
    if (mode.startswith("temporal_") or mode == "cooldown_v1") and not tf.minutes:
        return "Prazos em segundos requerem um período de duração fixa."
    if mode == "session_v1" and (not tf.minutes or tf.minutes >= 1440):
        return "A janela intradiária exige resolução inferior a um dia."
    return ""


def variants(robot, prefix, symbol, tf, settings, request, exclusions):
    """Cada variante é montada novamente a partir do controle. Nunca encadear alterações."""
    methods, p = request.get("methods", []), request.get("method_values", {})
    grid=request.get("parameter_grid")
    yield Variant("reference", prefix or ("Referência" if methods or grid or request.get("gradients") else None), robot)
    yield from _axis_variants(robot,grid,prefix)
    for mode in methods:
        name = _METHODS[mode][0]
        label = f"{prefix} · {name}" if prefix else name
        message = _incompatible(mode, robot, tf)
        try:
            if message:
                raise ValueError(message)
            if robot.key == "super_atr_cross":
                yield Variant(mode, label, get_strategy(robot.key, **robot.params, confirmation=mode))
                continue
            data = base_composition(robot.key, symbol=symbol, timeframe=tf.name, params=robot.params,
                                    risk_fraction=settings.risk_per_trade, compound=settings.compound).to_dict()
            _adjust(data, mode, p, (tf.minutes or 0) * 60)
            rules = BaseAdapter(data).rules()
            if rules == robot.exit_rules() and not data["filters"]:
                raise ValueError("Regra idêntica à referência. Execução repetida dispensada.")
        except (ValueError, OverflowError) as exc:
            exclusions.append(dict(method=mode, label=label, reason=str(exc)))
        else:
            yield Variant(mode, label, robot, data, rules)

    yield from _gradient_variants(robot, prefix, symbol, tf, settings, request, exclusions)


def _gradient_variants(robot, prefix, symbol, tf, settings, request, exclusions):
    from ..trade_analytics.execution.modes import gradient
    for key in request.get("gradients", ()):
        params = request["gradient_values"][key]
        plan = gradient(key, params)
        for method in [None, *(request["methods"] if request.get("combine_gradients") else ())]:
            code = key + ("+" + method if method else "")
            label = " · ".join(filter(None, (prefix, "Gradiente " + grids.LABELS[key],
                                             _METHODS[method][0] if method else None)))
            strategy = robot
            try:
                if method in ("persistent", "exit_only"):
                    if robot.key != "super_atr_cross":
                        raise ValueError("Exclusivo do cruzamento Super ATR.")
                    strategy = get_strategy(robot.key, **{**robot.params, "confirmation": method})
                if method and method.startswith(("temporal_", "cooldown")) and not tf.minutes:
                    raise ValueError("Prazos em segundos requerem um período de duração fixa.")
                if method == "session_v1" and (not tf.minutes or tf.minutes >= 1440):
                    raise ValueError("Janela intradiária exige resolução inferior a um dia.")
                data = base_composition(strategy.key, symbol=symbol, timeframe=tf.name, params=strategy.params,
                                        risk_fraction=settings.risk_per_trade, compound=settings.compound,
                                        gradient=plan, max_lots=params["teto_lotes"]).to_dict()
                if method and method not in ("persistent", "exit_only"):
                    _adjust(data, method, request["method_values"], (tf.minutes or 0) * 60)
                    if method == "stepped_points_v1" and strategy.key == "super_atr_cross":
                        data["protection"]["params"]["stop_points"] = 100
                if "gradient_profile" in request:
                    gradient_options.apply(data, request["gradient_profile"])
                    label += " · personalizado"
                adapter = BaseAdapter(data)
                rules = adapter.rules()
            except (ValueError, OverflowError) as exc:
                exclusions.append(dict(method=code, label=label, reason=str(exc)))
            else:
                yield Variant(code, label, adapter.strategy(), data, rules)
