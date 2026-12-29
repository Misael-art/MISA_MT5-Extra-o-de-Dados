"""Rascunho explícito de pesquisa. A prévia SIM é desfeita antes da conversão."""
from decimal import Decimal, ROUND_FLOOR

from ..composition import gradient_options as editor, ultra_gradients as grids
from ..composition.partials import stages
from ..trade_analytics.execution.modes import MODES, gradient
from .simulation import SimulationError


def _need(ok, message):
    if not ok:
        raise SimulationError(message, 422)


def _module(slot, mode, **params):
    return dict(mode=mode, params={**editor.defaults(slot, mode), **params})


def draft(data, preview, spec):
    """Preservar a intenção operacional, sem copiar uma posição manual, saldo ou preços absolutos."""
    q, cmd, plan = preview["quote"], data["command"], data["grid"]
    mode = plan["mode"]
    _need(spec and spec.get("point") and spec.get("tick_size"),
          "Confira o contrato do ativo em Dados. A conversão precisa do ponto e do tick da base.")
    step, point, tick = (Decimal(str(v)) for v in (q["step"], spec["point"], spec["tick_size"]))
    _need(all(n.is_finite() and n > 0 for n in (step, point, tick)) and
          (q["source"] != "terminal" or step == tick),
          "O tick observado diverge do contrato local. Atualize a especificação do ativo.")
    _need(not cmd.get("calendar"), "Remova a janela UTC de SIM e configure o horário da série no lote.")
    item = next((r for r in preview["intents"] if r.get("grid_id") == r["intent_id"] == cmd["intent_id"]), None)
    _need(item and item["plan"] == plan, "Revise a grade completa antes de abrir o lote.")
    side = 1 if cmd["side"] == "compra" else -1
    observed = q["ask" if side > 0 else "bid"]
    basis = cmd["limit_price"] if cmd["kind"] == "stop_limit" else cmd["level"]
    notice = ["O Expert define o sinal de compra ou venda. A direção manual, os saldos e os lotes SIM ficam de fora.",
              "Confira o período completo da base, os custos e o risco conjunto de cada grade antes de testar."]

    def points(n):
        _need(n > 0 and n * step % point == 0 and n * step % tick == 0,
              "Distância incompatível com o ponto ou tick do contrato local. Ajuste os níveis na mesa.")
        return int(n * step / point)

    params = dict(MODES[mode].params, niveis=plan["levels"])
    if mode in grids.ATR:
        _need(plan["distance"] <= 100, "O laboratório aceita distâncias de até 100 ATR.")
        params["k_atr"] = plan["distance"]
        notice.append("O ATR é recalculado na série do teste a cada nova raiz.")
    else:
        params["espacamento_pontos"] = points(plan["distance"])
    if mode == grids.MODES[3]:
        params.update({f"peso_{j}":v for j,v in enumerate(plan["volumes"])})
        for j in range(plan["levels"]+1, grids.MAX_LEVELS+1):
            params.pop(f"peso_{j}", None)
    profile = {key:_module(key, next(iter(options))) for key,options in editor.LABELS.items() if key!="filters"}
    profile["filters"] = []
    kind = cmd["kind"]
    if kind == "market":
        notice.append("Mercado imediato passa para a abertura seguinte ao sinal fechado.")
    if kind not in ("market", "market_next_open"):
        args = dict(distance_points=points(abs(cmd["level"]-observed)))
        if kind == "stop_limit":
            args["return_points"] = points(abs(cmd["level"]-basis))
        profile["entry"] = _module("entry", kind, **args)
        notice.append("Pendente por uma barra em cada fase. A validade da mesa é substituída.")
    targets = cmd.get("targets", [])
    _need(len(targets) <= 3, "Use até duas parciais e um alvo final no lote.")
    stops = {t["stop"] for t in targets if "stop" in t}
    _need(len(stops) <= 1, "O lote controla um stop comum. Unifique os stops das parciais.")
    # A guarda do sinal pode ter apertado o stop comum antes da prévia.
    stop = (item["protection"]["stop"] if cmd["method"] == "signal_guard" else
            next(iter(stops), None) or cmd["stop"] or item["protection"]["stop"])
    risk = side * (basis - stop)
    stop_points = points(risk)
    method, n = cmd["method"], cmd["parameter"]
    protect = _module("protection","fixed_points", stop_points=stop_points)
    if method in ("break_even","trailing_points","trailing_atr"):
        values = dict(stop_points=stop_points, breakeven_trigger_r=0)
        if method == "break_even":
            # A comparação do Expert é inclusiva. Arredondar 1/6 para cima
            # exigiria um segundo tick para liberar o break-even.
            threshold = points(n) * point
            trigger = (threshold / (risk * step)).quantize(Decimal(".00000001"), rounding=ROUND_FLOOR)
            _need(trigger > 0 and threshold - tick < trigger * risk * step <= threshold,
                  "O gatilho de break-even não cabe na precisão do lote. Ajuste a distância ou o stop.")
            values.update(breakeven_trigger_r=float(trigger))
            notice.append("Gatilho de break-even convertido para R sobre o stop inicial.")
        elif method == "trailing_points":
            values.update(trailing_mode=1, trailing_points=points(n))
        else:
            values.update(trailing_mode=2, trailing_atr=n)
        protect = _module("protection","managed_v1",**values)
    if method in ("signal_guard","trailing_barras"):
        values = dict(period=n) if method == "trailing_barras" else dict(offset_points=points(n))
        protect = _module("protection",method,**values)
        notice.append("O stop inicial vem do Expert. A proteção usa as barras fechadas do lote.")
    profile["protection"] = protect
    target = targets[-1]["price"] if targets else cmd["target"]
    if method in ("signal_exit", "time_exit", "session_exit"):
        profile["profit_exit"] = _module("profit_exit",method,**({"minutes":n} if method=="time_exit" else {}))
        if target:
            notice.append("A saída por sinal ou horário substitui o alvo final em preço da mesa. "
                          "O saldo aguarda a regra de saída ou a proteção.")
    elif method == "alvo_r":
        profile["profit_exit"] = _module("profit_exit","fixed_r",target_r=n)
    elif target:
        profile["profit_exit"] = _module("profit_exit","fixed_points",target_points=points(side*(target-basis)))
    else:
        notice.append("Sem alvo de preço na mesa. O lote começa com a saída do Expert.")
    if mode == grids.MODES[3]:
        # O editor exige um alvo de reserva para o Vetor. O módulo explícito de saída tem precedência.
        ratio = n if method == "alvo_r" else side*(target-basis)/risk
        _need(.001 <= ratio <= 10, "No Vetor, escolha um alvo de reserva entre 0,001 e 10 R.")
        params["alvo_r"] = round(ratio,3)
        notice.append("No Vetor vale a saída escolhida no perfil. O alvo em R da grade é a referência de reserva.")
    partial = _module("partial_exit_plan","disabled")
    if len(targets)>1:
        if method in ("signal_guard","trailing_barras"):
            notice.append("As parciais mantêm a proporção do risco observado na mesa. "
                          "O novo stop do Expert altera as distâncias em pontos.")
        portions = dict(count=len(targets)-1, breakeven_after_confirmation=False)
        reductions = []
        for i,t in enumerate(targets[:-1],1):
            distance = points(side*(t["price"]-basis)) * point
            trigger = (distance / (risk * step)).quantize(Decimal(".000001"))
            _need(trigger > 0 and abs(trigger * risk * step - distance) * 2 < tick,
                  "O gatilho parcial mudaria de tick no lote. Ajuste o preço da redução ou o stop.")
            trigger = float(trigger)
            portions.update({f"trigger{i}_r":trigger, f"quantity{i}":t["percent"]/100, f"base{i}":0})
            reductions.append(f'{t["percent"]}% em {trigger} R'.replace(".", ","))
        partial = _module("partial_exit_plan","staged_fraction",**portions)
        notice.append(f"Reduções de {' e '.join(reductions)}, sobre o lote inicial de cada entrada. "
                      "A última parcela aguarda a saída final.")
    profile["partial_exit_plan"] = partial
    try:
        gradient(mode,params)
        stages(partial)
        profile = editor.normalize(profile)
    except (ValueError, ArithmeticError) as exc:
        raise SimulationError("Revise os parâmetros para pesquisa. "+str(exc),422) from exc
    summary = _summary(profile, grids.LABELS[mode], method, n, stop_points, points)
    return dict(origin="sim",symbol=q["symbol"],timeframe=q["timeframe"],values={mode:params},
                composition=profile,summary=summary,notices=notice)


def _summary(profile, name, method, amount, stop_points, points):
    """O seletor lista recursos possíveis. Mostrar somente as regras que ficarão ativas no lote."""
    def pts(value):
        return f"{value} ponto" if value==1 else f"{value} pontos"

    entry, profit = profile["entry"], profile["profit_exit"]
    label = editor.LABELS["entry"][entry["mode"]]
    args = entry["params"]
    if "distance_points" in args:
        label += " a " + pts(args["distance_points"])
    if "return_points" in args:
        label += " com retorno de " + pts(args["return_points"])
    summary = [name, label]
    p = profit["params"]
    if profit["mode"]=="fixed_points":
        summary.append("Alvo de " + pts(p["target_points"]))
    elif profit["mode"]=="fixed_r":
        summary.append(f"Alvo de {p['target_r']} R")
    elif profit["mode"]=="time_exit":
        summary.append(f"Saída após {p['minutes']} min")
    else:
        summary.append(editor.LABELS["profit_exit"][profit["mode"]])
    if method=="trailing_barras":
        summary.append(f"Trailing de {amount} " + ("barra" if amount==1 else "barras"))
    elif method=="signal_guard":
        summary.append("Guarda do sinal com folga de " + pts(points(amount)))
    else:
        summary.append("Stop de " + pts(stop_points))
        if method=="break_even":
            summary.append("Break-even após " + pts(points(amount)))
        elif method=="trailing_points":
            summary.append("Trailing de " + pts(points(amount)))
        elif method=="trailing_atr":
            summary.append(f"Trailing de {amount} × ATR")
    summary.append(editor.LABELS["partial_exit_plan"][profile["partial_exit_plan"]["mode"]])
    return " · ".join(summary)
