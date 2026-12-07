"""Presets de pesquisa vinculados às tentativas concluídas de Minha base."""
from collections import Counter, defaultdict
import hashlib
import math
from pathlib import Path

import pandas as pd

from .. import profit_factor
from ..experiments.schema import digest
from ..presets import conditional_policy
from ..robots import backtest, budget, campaign, catalog, mql, store
from ..trade_analytics import aggregate, ledger
from ..trade_analytics.trajectories.clocks import bar_end_in_source
from . import campaign_comparison, campaign_heatmap, champion_portfolio, ultra_market_preset


SCHEMA = "mt5x-campaign-presets/1"
CHUNK_SIZE = 250
PERIODS = ("search", "validation", "holdout")


def _plan(db, batch_id):
    saved = budget.checkpoint(db, batch_id)
    if not saved or saved["plan"].get("context", {}).get("workflow") != campaign.CONTEXT["workflow"]:
        raise ValueError("Escolha uma campanha salva de Minha base.")
    return saved


def assets(db, batch_id):
    return sorted({entry["symbol"] for entry in _plan(db, batch_id)["plan"]["jobs"]
                   if catalog.batch_eligible(entry["robot"])})


def _native_configuration(run):
    metrics = run["metrics"]
    if metrics.get("tester_configuration"):
        return metrics["tester_configuration"]
    raw = mql.read_text(Path(metrics["report"]))
    report_hash = metrics.get("data_quality", {}).get("report_sha256")
    if hashlib.sha256(raw.encode("utf-8")).hexdigest() != report_hash:
        raise ValueError("O relatório diverge do hash gravado.")
    return backtest.report_configuration(raw)


def _cuts(start, end):
    span = end - start
    first, second = ((start + span * fraction).ceil("D") for fraction in (0.6, 0.8))
    if not start < first < second < end:
        raise ValueError("A janela precisa comportar procura, validação e reserva em datas distintas.")
    return first, second


def _candidate(entry, run, trades):
    native = entry["kind"] == catalog.MQL5
    metrics = run["metrics"]
    identifier = run["run_id"]
    if (run["robot_key"], run["symbol"], run["timeframe"]) != (entry["robot"], entry["symbol"], entry["timeframe"]):
        raise ValueError("A execução gravada diverge do plano da campanha.")
    start, end = pd.Timestamp(run["data_start"]), pd.Timestamp(run["data_end"])
    execution = entry.get("execution", {})
    currency = metrics.get("currency")
    context = metrics.get("comparison_context") or {}
    if native:
        if (run["source"] != "strategy tester" or not metrics.get("cash_reconciled")
                or (start, end) != (pd.Timestamp(entry["start"]), pd.Timestamp(entry["end"]))
                or metrics.get("tester_model_code") != execution.get("model")):
            raise ValueError("O Tester, a janela ou a conciliação de saldo divergem do plano.")
        setup = _native_configuration(run)
        received = (run.get("native_inputs") or {}).get("values")
        parameters = received or setup.get("inputs")
        if not parameters or (currency and setup.get("currency") and currency != setup["currency"]):
            raise ValueError("Os parâmetros efetivos ou a moeda não conciliam com o relatório do Tester.")
        origin = "recibo de parâmetros nativos" if received else "parâmetros do relatório MT5"
        engine, model = "Strategy Tester", metrics["tester_model_code"]
        manifest = entry.get("local_data_manifest_id")
        currency = currency or setup.get("currency")
        economic = (setup.get("leverage"),)
    else:
        if run["source"] != "backtest" or not run["data_manifest_id"] or run["data_manifest_id"] != entry.get("data_manifest_id"):
            raise ValueError("A revisão dos dados Python diverge do plano.")
        end = bar_end_in_source(end, run["timeframe"])
        parameters, origin = run["params"], "configuração efetiva do backtest Python"
        engine, model = "Python", "OHLCV"
        manifest = run["data_manifest_id"]
        economic = tuple(context.get(key) for key in ("external_cashflows", "risk_per_trade", "price_model"))
    if not manifest:
        raise ValueError("Falta a revisão local vinculada à tentativa.")
    if "entry_calendar" in metrics:
        parameters = dict(parameters, entry_calendar=metrics["entry_calendar"])
    capital = float(metrics["initial_equity"])
    if not math.isfinite(capital) or capital <= 0 or len(trades) != metrics.get("trades"):
        raise ValueError("Capital inicial ou quantidade de operações não conciliados.")
    currency = currency or "Moeda não declarada"
    cut = _cuts(start, end)
    trades = trades.copy()
    if "entry_pattern" not in trades:
        trades["entry_pattern"] = None
    if trades.empty:
        trades = trades.astype({"entry_time": "datetime64[ns]", "exit_time": "datetime64[ns]"})
    if not trades.empty and (
        trades[["entry_time", "exit_time", "pnl", "direction"]].isna().any().any()
        or not trades["direction"].isin((1, -1)).all() or not trades["pnl"].map(math.isfinite).all()
        or not trades["entry_time"].between(start, end, inclusive="left").all()
        or not trades["exit_time"].between(start, end).all() or (trades["exit_time"] < trades["entry_time"]).any()
        or not math.isclose(float(trades["pnl"].sum()), float(metrics["net_profit"]), abs_tol=.01)
    ):
        raise ValueError("O livro precisa conciliar horários de entrada, saída e resultado líquido.")
    trades["segment"] = conditional_policy._label(trades, *cut)
    source = metrics.get("source_fingerprint") or (metrics.get("execution_identity") or {}).get("code_sha256")
    preset = run["params"].get("preset") or execution.get("preset") or "Padrão testado"
    configuration = digest({"preset": preset, "parameters": parameters})
    route = campaign_heatmap.configuration(parameters, native=native)
    features = campaign_heatmap.describe(run, trades, route, native=native)
    trades = trades.assign(**features)
    candidate = dict(run_id=identifier, robot=entry["robot"], timeframe=entry["timeframe"], preset=preset,
                     parameters=parameters, configuration_id=configuration,
                     configuration=f"{preset} · {configuration[:8]}", route=route,
                     input_source=origin, code_sha256=source, manifest_id=manifest,
                     job_key=entry["key"], report_sha256=(metrics.get("data_quality") or {}).get("report_sha256"),
                     trades=int(len(trades)), embargoed=int(trades["segment"].eq("embargo").sum()),
                     full=conditional_policy._metrics(trades, capital),
                     metrics={name: conditional_policy._metrics(trades[trades["segment"].eq(name)], capital)
                              for name in PERIODS})
    key = (engine, model, start, end, currency, capital, economic)
    return key, candidate, trades[["run_id", "seq", "direction", "entry_time", "exit_time", "entry_pattern",
                                    "pnl", "segment", *features]]


def _operational_proof(arm, run, candidate, trades):
    from ..robots import campaign_matrix, input_presets

    if not arm["expert_revision"] or candidate["code_sha256"] != arm["expert_revision"]:
        raise ValueError("A revisão do Expert no resultado diverge da campanha operacional.")
    report_hash = candidate["report_sha256"]
    if (not isinstance(report_hash, str) or len(report_hash) != 64
            or any(char not in "0123456789abcdef" for char in report_hash)):
        raise ValueError("O resultado não tem hash do recibo do Tester.")
    path = run["metrics"].get("artifact_report") or run["metrics"].get("report")
    if not path:
        raise ValueError("O recibo do Tester não está disponível para conferência.")
    if hashlib.sha256(mql.read_text(Path(path)).encode("utf-8")).hexdigest() != report_hash:
        raise ValueError("O recibo disponível diverge do hash gravado pelo Tester.")
    differences = campaign_matrix.native_input_differences(arm["effective_values"], candidate["parameters"])
    if differences:
        raise ValueError("Os inputs recebidos pelo Tester divergem do braço: " + ", ".join(differences))
    calendar = arm.get("entry_calendar")
    if calendar != run["metrics"].get("entry_calendar"):
        raise ValueError("O calendário registrado na sessão diverge do braço congelado.")
    observed = {
        "market_order": int(trades["direct"].eq("A mercado").sum()),
        "stop_limit": int(trades["stop_limit"].eq("Stop-limit").sum()),
        "linear_gradient": int(trades["gradient"].eq("Aplicado").sum()),
        "trailing_atr": int(trades["trailing"].eq("Aplicado").sum()),
        "target": int(trades["exit"].isin(("tp", "target", "alvo")).sum()),
        "signal_exit": int(trades["exit"].eq("sinal de saída").sum()),
        "time_exit": int(trades["exit"].eq("tempo máximo").sum()),
        "session_exit": int(trades["exit"].isin(("fim do dia", "fim da sessão")).sum()),
    }
    if calendar is not None:
        gate = input_presets.EntryCalendar.from_dict(calendar)
        entries = trades["entry_time"].dropna()
        if any(not gate.allows(stamp) for stamp in entries):
            raise ValueError("O livro contém entrada fora do calendário congelado.")
        if len(entries) == len(trades):
            observed["entry_calendar"] = len(entries)
    return dict(arm=arm["arm"], campaign_signature=arm["campaign_signature"], combination_revision=arm["id"],
                expert_revision=arm["expert_revision"], report_sha256=report_hash,
                observed={key: count for key, count in observed.items() if count},
                pending=sorted(set(arm["evidence_required"]) - {key for key, count in observed.items() if count}
                               | set(arm["disabled_methods"])),
                method_basis="positive_observations_only", activation_authorized=False)


def _rank(metrics):
    return -metrics["net"], metrics["max_drawdown_pct"], -metrics["n"]


def _positive(metrics, minimum):
    return metrics["n"] >= minimum and metrics["net"] > 0


def _static(candidates, minimum):
    ranked = sorted(candidates, key=lambda item: (_rank(item["metrics"]["search"]), item["run_id"]))
    leader = next((item for item in ranked if all(_positive(item["metrics"][name], minimum)
                                                 for name in PERIODS[:2])), None)
    observed = min((item for item in candidates if item["full"]["n"]),
                   key=lambda item: (_rank(item["full"]), item["run_id"]), default=None)
    return dict(ranking=[item["run_id"] for item in ranked], leader=leader and leader["run_id"],
                historical_leader=observed and observed["run_id"],
                status=("sem_candidato" if leader is None else
                        "confirmado_na_reserva" if _positive(leader["metrics"]["holdout"], minimum) else
                        "reprovado_na_reserva"))


def _robot_views(robots, minimum):
    result = {}
    for robot, items in sorted(robots.items()):
        timeframes = defaultdict(list)
        for item in items:
            timeframes[item["timeframe"]].append(item)
        result[robot] = dict(**_static(items, minimum), by_timeframe={
            timeframe: _static(trials, minimum) for timeframe, trials in timeframes.items()})
    return result


def _ultra(candidates, trades, baseline, minimum, capital):
    """Seleção por contexto antes da reserva e replay único sobre o livro conciliado."""
    frame = pd.concat(trades, ignore_index=True)
    frame["weekday"] = frame["entry_time"].dt.dayofweek
    frame["hour_start"] = frame["entry_time"].dt.hour // conditional_policy.PERIOD_HOURS * conditional_policy.PERIOD_HOURS
    tagged = int(frame["entry_pattern"].notna().sum())
    frame["entry_pattern"] = frame["entry_pattern"].fillna("")
    dimensions = ["weekday", "hour_start", "direction", "entry_pattern"]
    frame["context"] = list(zip(*(frame[key] for key in dimensions), strict=True))
    segments = {name: frame[frame["segment"].eq(name)] for name in PERIODS}
    columns = [*dimensions, "run_id"]
    fit = {key: conditional_policy._metrics(part, capital)
           for key, part in segments["search"].groupby(columns, sort=True) if len(part) >= minimum}
    check = {key: conditional_policy._metrics(part, capital)
             for key, part in segments["validation"].groupby(columns, sort=True)
             if key in fit and _positive(fit[key], minimum) and len(part) >= minimum}
    by_context = defaultdict(list)
    for key, result in check.items():
        if _positive(result, minimum):
            by_context[key[:-1]].append((key[-1], fit[key], result))
    rules, priorities = [], {}
    setups = {item["run_id"]: item for item in candidates}
    for context, items in sorted(by_context.items()):
        selected = sorted(items, key=lambda item: (_rank(item[1]), item[0]))[:conditional_policy.TOP_SETUPS]
        priorities[context] = {run_id: index for index, (run_id, _, _) in enumerate(selected)}
        weekday, hour, direction, pattern = context
        rules.append(dict(weekday=int(weekday), hour_start=int(hour), direction=int(direction),
                          entry_pattern=pattern or None, options=[
            dict(run_id=run_id, search=search, validation=validation, route=setups[run_id]["route"])
            for run_id, search, validation in selected]))
    # A chave de ordenação passa a identificar a combinação completa, inclusive o timeframe e o preset.
    frame["robot_key"] = frame["run_id"]
    results = {}
    for name in PERIODS:
        part = frame[frame["segment"].eq(name)]
        allowed = [priorities.get(row.context, {}).get(row.run_id) for row in part.itertuples(index=False)]
        replay = conditional_policy._walk(part, lambda row: priorities.get(row.context, {}).get(row.run_id))
        n_allowed = sum(value is not None for value in allowed)
        results[name] = dict(**conditional_policy._metrics(replay, capital),
                             blocked_by_context=int(len(part) - n_allowed),
                             blocked_by_overlap=int(n_allowed - len(replay)))
        if name == "holdout":
            evidence = {key: conditional_policy._metrics(rows, capital)
                        for key, rows in replay.groupby(["context", "run_id"], sort=False)}
            for rule in rules:
                context = (rule["weekday"], rule["hour_start"], rule["direction"], rule["entry_pattern"] or "")
                for option in rule["options"]:
                    option["holdout"] = evidence.get((context, option["run_id"])) or conditional_policy._metrics(
                        replay.iloc[:0], capital)
    holdout = results["holdout"]
    reference = next((item["metrics"]["holdout"] for item in candidates if item["run_id"] == baseline), None)
    reasons = []
    if len({item["robot"] for item in candidates}) < 2:
        reasons.append("O Ultra exige dados comparáveis de pelo menos dois robôs.")
    if not rules:
        reasons.append("Nenhum contexto teve amostra e resultado positivo na procura e na validação.")
    if any(not _positive(results[name], minimum) or
           not profit_factor.passes(results[name]["profit_factor"], conditional_policy.MIN_PROFIT_FACTOR)
           for name in PERIODS[1:]):
        reasons.append("A carteira não atingiu a amostra, o lucro e o piso de fator de lucro na validação e na reserva.")
    if reference is None or holdout["net"] <= reference["net"] or holdout["max_drawdown_pct"] > reference["max_drawdown_pct"]:
        reasons.append("Na reserva a carteira precisa superar a referência estática sem elevar sua queda máxima.")
    return dict(status="pesquisa_confirmada" if not reasons else "sem_ultra_confirmado", reasons=reasons,
                rules=rules, measures=results, static_baseline=baseline, period_hours=conditional_policy.PERIOD_HOURS,
                fallback="bloquear_novas_entradas", pattern_coverage=dict(tagged=tagged, total=int(len(frame))),
                basis="operações isoladas com custos gravados e uma posição por vez no replay",
                max_open_positions=1, activation_authorized=False)


def _risk_pct(candidate, default):
    try:
        value = float(candidate["parameters"].get("InpRiskPct", default))
    except (TypeError, ValueError):
        value = float(default)
    return value if math.isfinite(value) and value > 0 else float(default)


_LIMITS = (("InpDailyLossPct", "diário"), ("InpWeeklyLossPct", "semanal"), ("InpMaxDrawdownPct", "queda máxima"))


def _limit_pct(candidate, name):
    try:
        value = float(candidate["parameters"].get(name, 0))
    except (TypeError, ValueError):
        return 0.0
    return value if math.isfinite(value) and value > 0 else 0.0


def _combine(members, trades, capital, policy=None):
    """Os livros dos membros somados na mesma conta, em ordem de entrada, com o teto de risco aberto da carteira e os
    limites de perda que o HDK_RiskGuard mede sobre o patrimônio da conta inteira.

    Cada Expert do HADOUKEN bloqueia o dia ao perder o limite diário, a semana ao perder o semanal e trava ao atingir
    a queda máxima, sempre medidos no patrimônio da CONTA (perdas de um Expert bloqueiam os outros), e só abre uma
    ordem cujo risco cabe no que resta do dia. Aqui o patrimônio é o resultado fechado dos livros: perdas ainda em
    aberto não entram, então os bloqueios são uma aproximação por baixo dos do MT5.

    Com `policy` (risk_policy.interpret, chaves = Experts), vale a régua de risco: o risco por operação de cada Expert
    vem da régua (o resultado do livro escala na proporção do risco original), os limites da conta viram os da
    carteira e cada Expert para sozinho ao perder a sua queda máxima ou a sua perda do dia, medidas no próprio
    resultado fechado; os outros seguem. Expert com nível 0 sai da carteira.
    """
    import heapq
    from ..robots import ultra_market_portfolio

    cap = float(ultra_market_portfolio.CAP_PCT)
    members = list(members)
    if policy is not None:
        members = [item for item in members if policy["experts"][item["robot"]]["level"] > 0]
    members.sort(key=lambda item: (_rank(item["metrics"]["search"]), item["run_id"]))
    order = {item["run_id"]: index for index, item in enumerate(members)}
    risk = {item["run_id"]: _risk_pct(item, ultra_market_portfolio.RISK_PCT) for item in members}
    limits = {item["run_id"]: tuple(_limit_pct(item, name) for name, _ in _LIMITS) for item in members}
    scale, own_limits = {}, {}
    if policy is not None:
        account_limits = tuple(policy["portfolio"][name] for name in ("daily_pct", "weekly_pct", "drawdown_pct"))
        for item in members:
            expert = policy["experts"][item["robot"]]
            scale[item["run_id"]] = expert["risk_pct"] / risk[item["run_id"]]
            risk[item["run_id"]] = expert["risk_pct"]
            limits[item["run_id"]] = account_limits
            own_limits[item["run_id"]] = (capital * expert["daily_pct"] / 100, capital * expert["drawdown_pct"] / 100)
    books = [book for book in trades if not book.empty and book["run_id"].iloc[0] in order]
    frame = pd.concat(books, ignore_index=True) if books else pd.DataFrame(
        columns=["run_id", "seq", "entry_time", "exit_time", "pnl", "segment"])
    if scale:
        frame = frame.assign(pnl=frame["pnl"] * frame["run_id"].map(scale))
    frame = frame.assign(_order=frame["run_id"].map(order)).sort_values(["entry_time", "_order", "seq"], kind="stable")
    taken, opened, blocked, together, peak = [], [], 0, 0, 0
    limited = Counter()
    account = dict(equity=float(capital), top=float(capital), day=None, week=None, day_start=float(capital),
                   week_start=float(capital), day_low=0.0, week_low=0.0, drawdown=0.0)
    closing = []   # (saída, ordem, resultado, robô, risco em dinheiro) das operações aceitas e ainda abertas
    own = {run_id: dict(total=0.0, top=0.0, day=None, net=0.0, stopped=None, paused_until=None, pauses=[])
           for run_id in own_limits}
    pause = pd.Timedelta(days=policy["pause_days"]) if policy is not None and policy.get("pause_days") else None

    def period(when):
        day = pd.Timestamp(when).normalize()
        week = day - pd.Timedelta(days=day.weekday())
        if day != account["day"]:
            account.update(day=day, day_start=account["equity"], day_low=0.0)
        if week != account["week"]:
            account.update(week=week, week_start=account["equity"], week_low=0.0)

    def settle(until):
        while closing and closing[0][0] <= until:
            when, _, pnl, run_id, _ = heapq.heappop(closing)
            period(when)
            if run_id in own:
                book = own[run_id]
                day = pd.Timestamp(when).normalize()
                book.update(net=(book["net"] if book["day"] == day else 0.0) + pnl, day=day, total=book["total"] + pnl)
                book["top"] = max(book["top"], book["total"])
                if book["stopped"] is None and book["top"] - book["total"] >= own_limits[run_id][1] - 1e-6:
                    if pause is None:
                        book["stopped"] = pd.Timestamp(when).isoformat()
                    else:
                        # Pausa com prazo: volta depois de `pause` com a queda medida a partir do resultado atual.
                        book["paused_until"] = pd.Timestamp(when) + pause
                        book["top"] = book["total"]
                        book["pauses"].append(pd.Timestamp(when).isoformat())
            account["equity"] += pnl
            account["top"] = max(account["top"], account["equity"])
            account["day_low"] = min(account["day_low"], (account["equity"] / account["day_start"] - 1) * 100)
            account["week_low"] = min(account["week_low"], (account["equity"] / account["week_start"] - 1) * 100)
            account["drawdown"] = max(account["drawdown"], (1 - account["equity"] / account["top"]) * 100)

    for row in frame.itertuples():
        settle(row.entry_time)
        period(row.entry_time)
        opened = [(end, used) for end, used in opened if end > row.entry_time]
        need = risk[row.run_id]
        if sum(used for _, used in opened) + need > cap + 1e-9:
            blocked += 1
            continue
        daily, weekly, max_drawdown = limits[row.run_id]
        money = account["equity"] * need / 100
        pending = sum(item[4] for item in closing if item[3] == row.run_id)
        mine = own.get(row.run_id)
        cause = ("parada do Expert" if mine and mine["stopped"] else
                 "pausa do Expert" if mine and mine["paused_until"] is not None
                 and row.entry_time < mine["paused_until"] else
                 "Expert no dia" if mine and mine["day"] == pd.Timestamp(row.entry_time).normalize()
                 and -mine["net"] >= own_limits[row.run_id][0] - 1e-6 else
                 "queda máxima" if max_drawdown and account["drawdown"] >= max_drawdown else
                 "semanal" if weekly and -account["week_low"] >= weekly else
                 "diário" if daily and -account["day_low"] >= daily else
                 "folga do dia" if daily and money > account["day_start"] * daily / 100
                 + account["equity"] - account["day_start"] - pending + 1e-6 else None)
        if cause:
            limited[cause] += 1
            continue
        together += bool(opened)
        opened.append((row.exit_time, need))
        peak = max(peak, len(opened))
        taken.append(row.Index)
        heapq.heappush(closing, (row.exit_time, row.Index, float(row.pnl), row.run_id, money))
    book = frame.loc[taken]
    measures = {name: conditional_policy._metrics(book[book["segment"].eq(name)], capital) for name in PERIODS}
    contribution = {item["run_id"]: {name: round(float(book[book["run_id"].eq(item["run_id"]) &
                                                          book["segment"].eq(name)]["pnl"].sum()), 2)
                                     for name in PERIODS} for item in members}
    stopped = {run_id: book["stopped"] for run_id, book in sorted(own.items()) if book["stopped"]}
    return dict(members=[item["run_id"] for item in members], risk_pct=risk, cap_pct=cap,
                **({"stopped_experts": list(stopped), "stopped_at": stopped} if policy is not None else {}),
                **({"paused_at": {run_id: book["pauses"] for run_id, book in sorted(own.items()) if book["pauses"]}}
                   if pause is not None else {}),
                full=conditional_policy._metrics(book, capital), measures=measures, contribution=contribution,
                accepted=int(len(book)), blocked_by_cap=int(blocked), blocked_by_account_limits=dict(limited),
                book_keys=[[run_id, int(seq)] for run_id, seq in zip(book["run_id"], book["seq"], strict=True)],
                opened_together=int(together), max_open_positions=int(peak),
                basis="livros conciliados somados na mesma conta, em ordem de entrada, com teto de risco aberto e "
                      "limites de perda da conta (diário, semanal e queda máxima) aproximados pelo resultado fechado")


def _curve(result, members, trades, capital):
    """Patrimônio fechado da carteira simulada, operação a operação (saída, patrimônio)."""
    from ..robots import ultra_market_portfolio
    scale = {item["run_id"]: result["risk_pct"][item["run_id"]] / _risk_pct(item, ultra_market_portfolio.RISK_PCT)
             for item in members if item["run_id"] in result["risk_pct"]}
    taken = {(run_id, seq) for run_id, seq in result["book_keys"]}
    rows = sorted((row.exit_time, float(row.pnl) * scale[row.run_id]) for book in trades if not book.empty
                  for row in book.itertuples() if (row.run_id, int(row.seq)) in taken)
    equity, points = float(capital), []
    for when, pnl in rows:
        equity += pnl
        points.append((pd.Timestamp(when).isoformat(), round(equity, 2)))
    return points


def simulate(members, trades, capital, levels=None):
    """Régua de risco sobre os livros da carteira: `levels` = {portfolio, experts} como a aba Risco grava; sem
    `levels`, a carteira como está hoje (a referência da régua). Inclui a curva de patrimônio fechado."""
    from . import risk_policy
    if levels is None:
        result = _combine(members, trades, capital)
        return dict(result, curve=_curve(result, members, trades, capital))
    keys = list(dict.fromkeys(item["robot"] for item in members))
    policy = risk_policy.interpret(levels["portfolio"], keys, levels.get("experts"), levels.get("pause_days"))
    explanation = risk_policy.explain(policy, capital)
    if policy["portfolio"]["level"] <= 0 or not any(row["level"] > 0 for row in policy["experts"].values()):
        result = dict(_combine([], trades, capital), stopped_experts=[], stopped_at={})
    else:
        result = _combine(members, trades, capital, policy)
    return dict(result, policy=policy, explanation=explanation, curve=_curve(result, members, trades, capital))


def ruler_books(db, group, variant="experimental"):
    """Membros e livros da carteira de um grupo do relatório, para a régua recalcular sem refazer o relatório."""
    options = {item["run_id"]: item for item in group["candidates"]}
    members = [options[ident] for ident in group[variant]["members"]]
    book = ledger.load(db, run_ids=[item["run_id"] for item in members])
    cut = _cuts(pd.Timestamp(group["start"]), pd.Timestamp(group["end"]))
    books = []
    for ident, trades in (book.groupby("run_id") if not book.empty else ()):
        books.append(trades.assign(segment=conditional_policy._label(trades, *cut)))
    return members, books, float(group["initial_equity"])


def _portfolio(candidates, trades, by_robot, minimum, capital, complete):
    """Carteira parcial: os líderes por robô operando juntos na mesma conta, com teto de risco aberto.

    Os membros vêm da seleção por robô (procura e validação); a reserva só mede. A carteira é recalculada a cada
    leitura, então cresce à medida que a campanha conclui testes, e fica parcial até a cobertura fechar.
    """
    options = {item["run_id"]: item for item in candidates}
    members = [options[view["leader"]] for view in by_robot.values() if view["leader"] in options]
    combined = _combine(members, trades, capital)
    measures = combined["measures"]
    members = [options[ident] for ident in combined["members"]]
    best = max((item["metrics"]["holdout"]["net"] for item in members), default=None)
    reasons = []
    if len(members) < 2:
        reasons.append("A carteira precisa de pelo menos dois robôs com líder positivo na procura e na validação.")
    if not complete:
        reasons.append("Carteira parcial: a cobertura da campanha ainda não fechou; os membros podem mudar.")
    if not all(_positive(measures[name], minimum) for name in PERIODS[1:]):
        reasons.append("A carteira precisa de amostra e lucro na validação e na reserva.")
    if best is not None and measures["holdout"]["net"] <= best:
        reasons.append("Na reserva a carteira precisa superar o melhor membro isolado.")
    status = ("sem_carteira" if len(members) < 2 else "carteira_parcial" if not complete else
              "carteira_confirmada_no_estudo" if not reasons else "carteira_reprovada")
    return dict(combined, status=status, reasons=reasons, tester_confirmation=champion_portfolio.PENDING,
                activation_authorized=False)


def _experimental(candidates, trades, robots, by_robot, minimum, capital):
    """Ultra experimental: a carteira de campeões mais o melhor preset otimizado de cada Expert sem líder seguro.

    O Expert sem amostra mínima entra com o preset que a procura escolheria e que também foi positivo na validação,
    com qualquer quantidade de operações. Mesma conta e mesmo teto de risco da carteira; maior risco, só estudo.
    """
    options = {item["run_id"]: item for item in candidates}
    members, undersampled = [], []
    for robot, items in sorted(robots.items()):
        leader = by_robot.get(robot, {}).get("leader")
        if leader in options:
            members.append(options[leader])
            continue
        loose = _static(items, 1)["leader"]
        if loose in options:
            members.append(options[loose])
            undersampled.append(loose)
    combined = _combine(members, trades, capital)
    reasons = ["Inclui presets sem a amostra mínima de operações por etapa; o resultado ainda não é seguro."] \
        if undersampled else []
    return dict(combined, status="experimental" if undersampled else "igual_a_carteira", reasons=reasons,
                undersampled=undersampled, minimum=minimum, activation_authorized=False)


def _experimental_marginal(experimental, candidates, trades, capital, reserve):
    """Retira uma rota experimental por vez, com os mesmos livros, custos e limites de risco."""
    stages = PERIODS[:2]
    additions = experimental["undersampled"]
    result = dict(status="observed" if additions else "no_experimental_additions",
                  basis=experimental["basis"],
                  limitations=["closed_equity_only", "margin_not_simulated", "observed_entries_only"],
                  reserve_evaluated=False, activation_authorized=False, arms=[])
    if not additions:
        return result
    options = {item["run_id"]: item for item in candidates}
    members = [options[run_id] for run_id in experimental["members"]]
    books = [book.loc[book["entry_time"].lt(reserve)] for book in trades
             if not book.empty and book["run_id"].iat[0] in experimental["members"]]
    reference = {stage: experimental["measures"][stage] for stage in stages}
    for run_id in additions:
        without = _combine([item for item in members if item["run_id"] != run_id], books, capital)
        comparison = {}
        for stage in stages:
            control, included = without["measures"][stage], reference[stage]
            delta = {field: included[field] - control[field] for field in ("net", "max_drawdown_pct", "n")}
            comparison[stage] = dict(with_route=included, without_route=control, delta=delta)
        item = options[run_id]
        result["arms"].append(dict(run_id=run_id, robot=item["robot"], timeframe=item["timeframe"],
                                   without_members=without["members"], comparison=comparison))
    return result


def build(db, config, batch_id, symbol, *, batch_ids=None, reused=None, matrix_id=None, risk_levels=None,
          experimental_marginal=False, operational_arms=None, pending_definitions=()):
    """Visões de uma campanha ou de todos os lotes de uma matriz (`batch_ids`).

    `reused` mapeia (lote, chave da série) ao par (lote original, run_id) comprovado por identidade.
    """
    ids = list(batch_ids or [batch_id])
    plans = {ident: _plan(db, ident) for ident in ids}
    saved = plans[ids[0]]
    asset_entries = [(ident, entry) for ident in ids for entry in plans[ident]["plan"]["jobs"]
                     if entry["symbol"] == symbol]
    entries = [(ident, entry) for ident, entry in asset_entries if catalog.batch_eligible(entry["robot"])]
    if not entries:
        raise ValueError("Este ativo não consta na campanha selecionada.")
    eligible = sum(not entry.get("preparation_error") for _, entry in entries)
    heads = {(ident, row["job_key"]): row for ident in ids for row in plans[ident]["jobs"]}
    reused = reused or {}
    operational_arms = operational_arms or {}
    arms_by_run = {}
    origin = {}
    coverage, populated, groups = Counter(), {}, defaultdict(list)
    excluded = []
    for ident, entry in entries:
        head = heads.get((ident, entry["key"]), {})
        if not entry.get("preparation_error") and head.get("status") != "completed" and (ident, entry["key"]) in reused:
            source, run_id = reused[ident, entry["key"]]
            if source not in origin:
                prior = _plan(db, source)
                by_key = {item["key"]: item for item in prior["plan"]["jobs"]}
                origin[source] = {row["run_id"]: by_key[row["job_key"]] for row in prior["jobs"]
                                  if row["status"] == "completed" and row["job_key"] in by_key}
            if run_id in origin[source]:
                coverage["concluído"] += 1
                coverage["reaproveitado"] += 1
                populated[run_id] = dict(origin[source][run_id], execution=entry.get("execution", {}))
                if ident in operational_arms:
                    arms_by_run[run_id] = operational_arms[ident]
                continue
        if entry.get("preparation_error") or head.get("status") != "completed":
            state = "bloqueado" if entry.get("preparation_error") else head.get("status", "pendente")
            coverage[state] += 1
            continue
        coverage["concluído"] += 1
        populated[head["run_id"]] = entry
        if ident in operational_arms:
            arms_by_run[head["run_id"]] = operational_arms[ident]
    minimum = max(1, aggregate.min_trades(config))
    run_ids = list(populated)
    for offset in range(0, len(run_ids), CHUNK_SIZE):
        chunk = run_ids[offset:offset + CHUNK_SIZE]
        runs = {run["run_id"]: run for run in store.load_runs(db, run_ids=chunk, summary=True)}
        book = ledger.load(db, run_ids=chunk)
        parts = dict(tuple(book.groupby("run_id"))) if not book.empty else {}
        for ident in chunk:
            entry = populated[ident]
            try:
                run = runs[ident]
                scope, candidate, trades = _candidate(entry, run, parts.get(ident, book.iloc[:0]))
                if ident in arms_by_run:
                    candidate["operational_proof"] = _operational_proof(arms_by_run[ident], run, candidate, trades)
            except (KeyError, OSError, TypeError, ValueError, OverflowError) as error:
                excluded.append(dict(run_id=ident, robot=entry["robot"], timeframe=entry["timeframe"], reason=str(error)))
                continue
            groups[scope].append((candidate, trades))
    views = []
    for scope, pairs in sorted(groups.items(), key=lambda item: (-len(item[1]), str(item[0]))):
        engine, model, start, end, currency, capital, economic = scope
        candidates, trades = zip(*pairs, strict=True)
        robots = defaultdict(list)
        for candidate in candidates:
            robots[candidate["robot"]].append(candidate)
        asset = _static(candidates, minimum)
        by_robot = _robot_views(robots, minimum)
        ultra = _ultra(candidates, trades, asset["leader"], minimum, capital)
        complete = not (pending_definitions or currency == "Moeda não declarada" or coverage["concluído"] != eligible
                        or len(candidates) < coverage["concluído"])
        if not complete:
            ultra["status"] = "sem_ultra_confirmado"
            if pending_definitions:
                ultra["reasons"].append("O manifesto ainda tem definições de cobertura pendentes.")
            if (currency == "Moeda não declarada" or coverage["concluído"] != eligible
                    or len(candidates) < coverage["concluído"]):
                ultra["reasons"].append("A cobertura comparável ou a moeda do lote está incompleta.")
        portfolio = _portfolio(candidates, trades, by_robot, minimum, capital, complete)
        experimental = _experimental(candidates, trades, robots, by_robot, minimum, capital)
        if experimental_marginal:
            experimental["marginal"] = _experimental_marginal(experimental, candidates, trades, capital,
                                                               _cuts(start, end)[1])
        if risk_levels is not None and experimental["members"]:
            # Régua de risco (níveis gravados na aba Risco) sobre os mesmos livros: efeito simulado, só estudo.
            options = {item["run_id"]: item for item in candidates}
            ruled = simulate([options[ident] for ident in experimental["members"]], trades, capital, risk_levels)
            experimental["risk_ruler"] = {key: value for key, value in ruled.items() if key != "curve"}
        if engine == "Strategy Tester" and len(portfolio["members"]) >= 2:
            # O passe nativo só vale para a mesma carteira: membros, riscos, teto, janela e capital.
            source = f"matrix:{matrix_id}" if matrix_id else batch_id
            portfolio["identity"] = champion_portfolio.identity(
                source, symbol, dict(candidates=candidates, start=start.isoformat(), end=end.isoformat(),
                                     initial_equity=capital, leverage=economic[0], currency=currency),
                portfolio["members"], portfolio["risk_pct"], portfolio["cap_pct"])
            native = champion_portfolio.lookup(db, source, symbol, portfolio["identity"])
            if native is not None:
                portfolio["tester_confirmation"] = champion_portfolio.confirmation(native)
        if engine == "Strategy Tester" and len(experimental["members"]) >= 2:
            # O Ultra experimental tem passe nativo próprio, com a identidade dos seus membros.
            source = f"matrix:{matrix_id}" if matrix_id else batch_id
            experimental["identity"] = champion_portfolio.identity(
                source, symbol, dict(candidates=candidates, start=start.isoformat(), end=end.isoformat(),
                                     initial_equity=capital, leverage=economic[0], currency=currency),
                experimental["members"], experimental["risk_pct"], experimental["cap_pct"], "experimental")
            native = champion_portfolio.lookup(db, source, symbol, experimental["identity"])
            experimental["tester_confirmation"] = (champion_portfolio.confirmation(native) if native is not None
                                                   else champion_portfolio.PENDING)
        views.append(dict(engine=engine, model=model, start=start.isoformat(), end=end.isoformat(),
                          cut_points=[point.isoformat() for point in _cuts(start, end)], currency=currency,
                          initial_equity=capital, leverage=economic[0] if engine == "Strategy Tester" else None,
                          candidates=list(candidates),
                          heatmaps=campaign_heatmap.build(candidates, trades, minimum),
                          by_robot=by_robot, by_asset=asset, ultra=ultra, portfolio=portfolio,
                          experimental=experimental,
                          comparison=campaign_comparison.build(candidates, trades, by_robot, asset, portfolio, ultra,
                                                               experimental)))
    report = dict(schema=SCHEMA, batch_id=batch_id, plan_signature=saved["plan"]["signature"], asset=symbol,
                  coverage=dict(coverage), planned=len(entries), planned_robots=sorted({row["robot"] for _, row in entries}),
                  min_trades_per_segment=minimum, selection_basis="resultado líquido e queda na procura",
                  eligible=eligible, excluded_manual=len(asset_entries) - len(entries),
                  **({"matrix_id": matrix_id, "batch_ids": ids,
                      "plan_signatures": {ident: plans[ident]["plan"]["signature"] for ident in ids}}
                     if matrix_id else {}),
                  excluded=excluded, groups=views, activation_authorized=False)
    return dict(report, sha256=digest(report))


def build_matrix(db, config, matrix_id, symbol, *, risk_levels=None, experimental_marginal=False):
    """As três visões sobre todos os lotes da matriz, com os resultados reaproveitados por identidade."""
    from ..robots import campaign_matrix
    manifest = campaign_matrix.load(db, matrix_id)
    ids = campaign_matrix.batch_ids(manifest)
    if not ids:
        raise ValueError("A matriz ainda não tem lotes preparados.")
    arms = {}
    if "design" in manifest:
        experts = {item["robot"]: item for item in manifest["experts"]}
        controls_by_robot = {combo["robot"]: combo for combo in manifest["combinations"] if combo["default"]}
        for combo in manifest["combinations"]:
            batch = combo.get("batch_id")
            if not batch:
                continue
            robot = combo["robot"]
            expert = experts[robot]
            control = controls_by_robot[robot]
            changed = {method["key"] for method in expert["profile"]["methods"] if method["slot"] == "exit"
                       and (combo["exits"].get(method["key"]) != control["exits"].get(method["key"])
                            or any(param["input"] in combo["values"] for param in method["params"]))}
            disabled = {key for key in changed if combo["exits"].get(key) is False}
            entry = "market_order" if combo["entry"] == "market_next_open" else combo["entry"]
            required = {entry} | (changed - disabled)
            if combo.get("entry_calendar"):
                required.add("entry_calendar")
            arms[batch] = dict(combo, expert_revision=expert["fingerprint"], campaign_signature=manifest["signature"],
                               evidence_required=sorted(required), disabled_methods=sorted(disabled))
    report = build(db, config, ids[0], symbol, batch_ids=ids, reused=campaign_matrix.reused_map(manifest),
                   matrix_id=matrix_id, risk_levels=risk_levels, experimental_marginal=experimental_marginal,
                   operational_arms=arms, pending_definitions=manifest["pending"])
    report.pop("sha256")
    report.update(grid=manifest["grid"], windows=manifest.get("windows"), common_window=manifest.get("common_window"),
                  matrix_planned=manifest["planned"], matrix_excluded=len(manifest["excluded"]),
                  pending_definitions=manifest["pending"])
    return dict(report, sha256=digest(report))


STATUSES = {
    "confirmado_na_reserva": "Confirmado na reserva",
    "reprovado_na_reserva": "Reprovado na reserva",
    "sem_candidato": "Sem candidato com amostra e lucro",
    "pesquisa_confirmada": "Carteira confirmada no estudo",
    "sem_ultra_confirmado": "Sem Ultra Preset confirmado",
    "carteira_parcial": "Carteira parcial em construção",
    "carteira_confirmada_no_estudo": "Carteira confirmada no estudo",
    "carteira_reprovada": "Carteira reprovada",
    "sem_carteira": "Sem carteira: faltam dois robôs validados",
}


# Ordem do melhor para o pior nas visões de melhor preset (dashboard e painel de resultados).
TIERS = {"confirmado_na_reserva": 0, "reprovado_na_reserva": 1, "sem_candidato": 2}


def ordered(view, options, chosen=()):
    """O escolhido, os escolhidos dos robôs e líderes confirmados por timeframe, os demais líderes e o resto pela
    procura (o critério de seleção)."""
    ranking = {ident: index for index, ident in enumerate(view["ranking"])}
    leaders = {item["leader"]: item["status"] for item in view.get("by_timeframe", {}).values() if item.get("leader")}

    def order(ident):
        tier = (0 if ident == view["leader"] else 1 if ident in chosen or
                leaders.get(ident) == "confirmado_na_reserva" else
                2 if ident in leaders else 3 if options[ident]["trades"] else 4)
        return tier, ranking[ident]
    return sorted(view["ranking"], key=order)


def row_status(ident, view, options, best=None, chosen=()):
    """Estado e destaque de uma linha de melhor preset: best (melhor do ativo), leader (escolhido do robô),
    timeframe (melhor do timeframe), empty (sem operações) ou "" (demais)."""
    item = options[ident]
    frame = view.get("by_timeframe", {}).get(item["timeframe"], {})
    status, tag = ("Avaliado", "") if item["trades"] else ("Sem operações", "empty")
    if ident == view["leader"]:
        status, tag = STATUSES[view["status"]], "leader"
    elif ident == frame.get("leader"):
        status = "TF confirmado" if frame["status"] == "confirmado_na_reserva" else "TF reprovado na reserva"
        tag = "timeframe"
    elif ident == frame.get("historical_leader"):
        status = "Líder histórico do TF"
    elif ident == view["historical_leader"]:
        status = "Líder histórico"
    if ident in chosen and ident != view["leader"]:
        status, tag = "Escolhido do robô", "leader"
    if ident == best:
        status, tag = f"Melhor do ativo · {status[0].lower()}{status[1:]}", "best"
    return status, tag


def robot_order(group):
    """Robôs do melhor para o pior: estado da seleção e, depois, a procura da linha que resume cada robô."""
    options = {item["run_id"]: item for item in group["candidates"]}

    def strength(item):
        _, view = item
        top = options[ordered(view, options)[0]] if view["ranking"] else None
        return TIERS.get(view["status"], 3), -(top["metrics"]["search"]["net"] if top else float("-inf"))
    return [robot for robot, _ in sorted(group["by_robot"].items(), key=strength)]


def write(output, report):
    ultra_market_preset.write(output, report)
