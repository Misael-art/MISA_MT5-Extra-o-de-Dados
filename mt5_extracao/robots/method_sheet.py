"""Descrição dos sinais registrados. Valores lidos da instância e das regras efetivas."""
from mt5_extracao.strategies.super_atr_cross import PAIRS


def signal_text(strategy):
    k, p = strategy.key, strategy.params
    gate, exit_signal, target = "", "Sem saída adicional por sinal", ""
    stop = f"{p.get('stop_atr')} × ATR(14) do fechamento do sinal"
    if k in ("ema_atr", "s09_reference"):
        buy = f"EMA({p['fast']}) cruza acima da EMA({p['slow']})"
        sell = f"EMA({p['fast']}) cruza abaixo da EMA({p['slow']})"
        if k == "ema_atr":
            buy += f" e o fechamento supera a EMA({p['trend']})"
            sell += f" e o fechamento fica abaixo da EMA({p['trend']})"
            exit_signal = "Cruzamento inverso das médias rápida e lenta, mesmo sem o filtro de tendência"
        else:
            gate = f"Após {p['warmup_bars']} fechamentos válidos e positivos"
            stop = "Stop de pontos"
    elif k == "ao_ac_slope":
        from mt5_extracao.strategies.ao_ac_slope import WAIT
        mode = p["entry_mode"]
        gate = "Inclinações de uma barra do AO(5,34) contínuo e do AC(5,34,5) tracejado. 39 barras regulares."
        buy, sell = "AO slope cruza zero para cima", "AO slope cruza zero para baixo"
        if mode:
            gate += (f" Após a virada do AO slope, só o primeiro cruzamento nas {WAIT} barras seguintes"
                     " se o AO slope mantiver a direção.")
            line = "AO slope cruza AC slope" if mode == 1 else "AC slope cruza zero"
            buy, sell = line + " para cima com AO slope positivo", line + " para baixo com AO slope negativo"
        exit_signal = "AO slope cruza zero no sentido oposto, sem esperar confirmação"
    elif k == "donchian":
        buy = f"Fecha acima da máxima das {p['entry_period']} barras anteriores"
        sell = f"Fecha abaixo da mínima das {p['entry_period']} barras anteriores"
        gate = f"ADX(14) > {p['adx_min']} ou ATR(14) acima da sua média de {p['atr_avg']}"
        exit_signal = f"Fechamento fora do lado oposto do canal de {p['exit_period']} barras anteriores"
    elif k == "bb_rsi":
        gate = f"Bollinger({p['bb_period']}, {p['bb_k']}) e ADX(14) < {p['adx_max']}"
        buy = f"Mínima toca ou rompe a banda inferior e RSI({p['rsi_period']}) < {p['rsi_low']}"
        sell = f"Máxima toca ou rompe a banda superior e RSI({p['rsi_period']}) > {100-p['rsi_low']}"
        exit_signal = "Fechamento alcança ou ultrapassa o centro das bandas na direção da operação"
    elif k == "pullback":
        gate = f"ADX(14) > {p['adx_min']} e inflexão do RSI({p['rsi_period']})"
        buy = f"Fecha acima da EMA({p['trend']}) e RSI sobe após valor < {p['rsi_pullback']}"
        sell = f"Fecha abaixo da EMA({p['trend']}) e RSI cai após valor > {100-p['rsi_pullback']}"
        stop = f"Mínima da compra ou máxima da venda em {p['swing_bars']} barras"
    elif k == "squeeze":
        gate = (f"Bollinger({p['period']}, {p['bb_k']}) dentro de Keltner({p['period']}, {p['kc_mult']}) "
                f"em alguma das {p['lookback']} barras anteriores")
        buy = f"Fecha acima da banda superior e da média simples de {p['period']}"
        sell = f"Fecha abaixo da banda inferior e da média simples de {p['period']}"
        exit_signal = "Fechamento cruza a média simples na direção contrária"
    elif k == "orb":
        gate = (f"Primeiro rompimento da faixa de {p['range_minutes']} min do dia da série, "
                f"com largura positiva e superior a {p['min_range_atr']} × ATR(14)")
        buy, sell = "Fecha acima da faixa", "Fecha abaixo da faixa"
        stop = "Extremo oposto da faixa de abertura"
        target = f"{p['target_mult']} × a largura da faixa, a partir do fechamento do sinal"
    elif k == "ha_hilo":
        gate = f"Heikin Ashi e HiLo({p['hilo_period']}, deslocamento {p['hilo_offset']}) após 300 barras"
        buy, sell = "Fechamento HA acima do HiLo e da abertura HA", "Fechamento HA abaixo do HiLo e da abertura HA"
        stop, exit_signal = "Linha do HiLo", "Sinal de entrada oposto"
    elif k == "madrid":
        gap = (f"{p['distance_points']} pontos" if p["distance_points"] else f"{p['distance_atr']} × ATR")
        gate = (f"10 EMAs desde {p['first_period']} com passo {p['period_step']}. "
                f"Distância máxima até a primeira EMA de {gap}")
        buy = "EMAs em ordem decrescente de preço e fechamento cruza a primeira para cima"
        sell = "EMAs em ordem crescente de preço e fechamento cruza a primeira para baixo"
        stop = f"EMA da linha {p['trail_line']} com margem de {p['offset_atr']} × ATR"
        target = f"Primeira EMA deslocada {gap} na direção da operação"
    elif k == "stoch_ema9":
        gate = f"Estocástico lento ({p['k_period']}, suavização {p['slowing']}, D {p['d_period']})"
        buy = f"K cruza D para cima, K > {p['upper_level']} e fecha acima da EMA({p['ema_period']})"
        sell = f"K cruza D para baixo, K < {p['lower_level']} e fecha abaixo da EMA({p['ema_period']})"
        stop = f"EMA({p['ema_period']})"
    elif k == "vwap_bands":
        gate = "VWAP diário por " + {0: "seleção automática", 1: "ticks", 2: "volume real"}[p["volume_source"]]
        gate += ". Toque nas duas bandas na mesma barra descarta a entrada"
        buy = f"Mínima atinge a banda inferior de {p['entry_band_pct']}%"
        sell = f"Máxima atinge a banda superior de {p['entry_band_pct']}%"
        stop = "Banda de entrada"
        target = f"Banda de {p['target_band_pct']}% do mesmo lado do VWAP"
    elif k == "super_atr_cross":
        fast, major = PAIRS.get(strategy.major), strategy.major
        gate = (f"Super ATR (2, SMA, 1×) calculado em {fast.name} e {major.name} completos a partir de M1"
                if fast else "O alvo precisa de um par suportado com origem M1")
        buy, sell = "Nível rápido cruza acima do lento", "Nível rápido cruza abaixo do lento"
        confirm = p.get("confirmation", "immediate")
        if confirm != "immediate":
            gate += ". Entrada só se o cruzamento persistir sem empate ou lacuna até o fechamento maior"
        stop = "Sem stop de preço"
        exit_signal = ("Cruzamento contrário confirmado no fechamento maior" if confirm == "persistent" else
                       "Cruzamento contrário imediato" + (", sem inverter antes da confirmação maior"
                                                        if confirm == "exit_only" else " com inversão"))
    else:
        raise ValueError(f"Ficha de sinal ausente para {k}.")
    return gate, buy, sell, stop, target, exit_signal


def describe(strategy, rules, settings, composition=None):
    gate, buy, sell, stop, target, exit_signal = signal_text(strategy)
    if rules.stop_points:
        stop = f"{rules.stop_points} pontos a partir do preço de entrada"
    elif rules.signal_stop_offset_points:
        stop += f" com folga de {rules.signal_stop_offset_points} pontos"
    if rules.trailing_atr:
        stop += f" · móvel de {rules.trailing_atr} × ATR"
    if rules.move_guard_from_signal_stop:
        stop += " · só avança a favor pela linha do sinal"
    if getattr(rules, "stepped_trailing", None):
        t = rules.stepped_trailing
        stop += f" · móvel em pontos com gatilho {t.trigger_points}, distância {t.distance_points} e passo {t.step_points}"
    if rules.target_points:
        target = f"{rules.target_points} pontos a partir do preço de entrada"
    elif rules.target_r:
        target = f"{rules.target_r} × distância da entrada ao stop inicial (R)"
    elif rules.signal_target_points:
        target = f"{rules.signal_target_points} pontos do fechamento do sinal"
    if rules.partial_r:
        partial = f"{100*rules.partial_fraction:g}% a {rules.partial_r} R se o passo e o saldo permitirem"
        if rules.breakeven_after_partial:
            partial += " · proteger no preço de entrada após confirmação se a distância permitir"
    else:
        partial = "Sem parcial"
    if rules.max_bars:
        exit_signal += f" · máximo de {rules.max_bars} barras"
    if rules.eod_exit:
        exit_signal += " · zerar no fim do dia da série"
    if rules.temporal:
        exit_signal += " · decisão no fechamento e execução na próxima abertura"
    size = (f"{rules.signal_only_lots} lote(s) fixos, risco sem limite por stop" if rules.signal_only_lots else
            f"{100*settings.risk_per_trade:g}% do capital {'atual' if settings.compound else 'inicial'} "
            "pelo stop e passo de volume")
    sheet = {"Compra": buy, "Venda": sell}
    if gate:
        sheet["Condição"] = gate
    sheet.update({"Execução": "Sinal no fechamento, entrada a mercado na abertura seguinte. Compra no ask e venda no bid. Stop antes do alvo em empate OHLC.",
                  "Stop": stop, "Alvo": target or "Sem alvo de preço", "Parcial": partial,
                  "Saída": exit_signal, "Lote": size})
    if composition:
        for element in [*composition["filters"], composition["conditional_policy"]]:
            if element["mode"] != "disabled":
                sheet[element["mode"]] = " · ".join(f"{k}={v}" for k, v in element["params"].items())
        bar = composition["bar_policy"]
        if "gradient" in bar:
            from ..composition.ultra_gradients import LABELS
            from ..composition.gradient_options import LABELS as options
            plan = bar["gradient"]
            entry = composition["entry"]
            if composition["orientation"]["mode"] == "inverted":
                sheet["Compra"], sheet["Venda"] = sell, buy
                sheet["Sentido"] = "Invertido. Níveis do sinal refletidos no preço de fechamento."
            if entry["mode"] != "market_next_open":
                p = entry["params"]
                ret = f" · retorno de {p['return_points']:g} pontos na barra seguinte ao disparo" if "return_points" in p else ""
                sheet["Execução"] = (f"{options['entry'][entry['mode']]} · {p['distance_points']:g} pontos a partir do "
                                     "fechamento do sinal no lado de entrada. Validade de uma barra por fase"
                                     f"{ret}. Compra no Ask e venda no Bid. Stop primeiro em conflito OHLC.")
            profit = composition["profit_exit"]
            if profit["mode"] in ("session_exit", "signal_exit", "time_exit"):
                sheet["Alvo"] = "Sem alvo de preço"
                sheet["Saída"] += " · " + options["profit_exit"][profit["mode"]]
                if profit["mode"] == "time_exit":
                    sheet["Saída"] += f" · {profit['params']['minutes']} minutos"
            elif profit["mode"] == "dynamic_atr_v1":
                p = profit["params"]
                sheet["Alvo"] = f"{p['atr_multiplier']:g} × ATR entre {p['minimum_r']:g} R e {p['maximum_r']:g} R"
            elif profit["mode"] in ("planned_r_v1", "postfill_r_v1"):
                sheet["Alvo"] = f"{profit['params']['target_r']:g} × " + options["profit_exit"][profit["mode"]]
            protection = composition["protection"]
            if protection["mode"] == "managed_v1":
                p = protection["params"]
                if p["stop_mode"]:
                    sheet["Stop"] = f"{p['stop_atr']:g} × ATR desde a entrada"
                if p["breakeven_trigger_r"]:
                    sheet["Stop"] += f" · break-even em {p['breakeven_trigger_r']:g} R"
                if p["trailing_mode"]:
                    step = f"{p['trailing_points']:g} pontos" if p["trailing_mode"] == 1 else f"{p['trailing_atr']:g} × ATR"
                    sheet["Stop"] += f" · móvel de {step} após {p['trailing_trigger_r']:g} R"
                if p["exit_on_opposite"]:
                    sheet["Saída"] += " · encerrar no sinal de entrada oposto"
            elif protection["mode"] not in ("fixed_points", "strategy_default", "stepped_points_v1"):
                sheet["Stop"] += " · " + options["protection"][protection["mode"]] + " · " + " / ".join(
                    f"{v:g}" for v in protection["params"].values())
            partial_plan = composition["partial_exit_plan"]
            if partial_plan["mode"].startswith("staged_"):
                from ..composition.partials import stages
                sheet["Parcial"] = " · ".join(
                    (f"{stage['quantity']:g} lote(s) na cesta" if stage["mode"] else
                     f"{100*stage['quantity']:g}% do {'saldo' if stage['base'] else 'volume inicial'} de cada posição")
                    + f" em {stage['trigger_r']:g} R" for stage in stages(partial_plan))
                if partial_plan["params"]["breakeven_after_confirmation"]:
                    sheet["Parcial"] += " · proteger após confirmação"
            if plan.get("partial"):
                p = plan["partial"]
                sheet["Parcial"] = (f"{p['fraction_bp']/100:g}% por posição a {p['trigger_milli_r']/1000:g} R "
                                    "do preço médio após a primeira adição")
            spacing = (f"{plan['distance'] / 1000:g} × ATR anterior" if plan["unit"] == "milli_atr"
                       else f"{plan['distance']} pontos")
            sheet["Gradiente"] = (f"{LABELS[plan['mode']]} · {spacing} · {plan['levels']} adições"
                                  f" · até {plan['position_limit']} posições com a raiz e os retornos"
                                  f" · pesos {', '.join(map(str, plan['weights']))}")
            sheet["Lote"] += " · risco do ciclo completo"
            if bar["max_lots"]:
                sheet["Lote"] += f" · teto {bar['max_lots']:g} lotes"
            fixed = composition["sizing"]["params"].get("volume")
            if fixed:
                sheet["Lote"] += f" · raiz fixa de {fixed:g} lote(s)"
            if plan["mode"] == "gradiente_vetor" and sheet["Alvo"] != "Sem alvo de preço":
                sheet["Alvo"] += " · deslocado pelo preço médio da cesta"
            if rules.partial_r:
                sheet["Parcial"] += " · por posição, desde o preço médio. Após a primeira redução, sem novas adições."
    return sheet
