"""`mt5x trades ...` (Laboratório, Fase 16). Registrado em cli.build_parser por `add_parser`; a saída usa os auxiliares
do cli. Cada tarefa da Fase 16 acrescenta aqui o seu subcomando (T16.12 fecha o conjunto)."""
import argparse
from mt5_extracao import profit_factor

DEFAULT_BY = "day_of_week,time_bucket,event_impact,volatility_bucket"


def add_parser(sub) -> None:
    p = sub.add_parser("trades", help="Laboratório: livro de operações dos robôs (importar, consultar, analisar)")
    ts = p.add_subparsers(dest="trades_command", required=True)
    q = ts.add_parser("import", help="traz para o livro os backtests já gravados que ainda não estão nele")
    q.add_argument("--include-hidden", action="store_true", help="inclui execuções auxiliares (bateria, paridade)")
    ts.add_parser("runs", help="lista os runs do livro (robô, ativo, timeframe, operações, completo ou parcial)")
    q = ts.add_parser("trajectory", help="consulta trajetória, extremos e limites temporais de um run")
    q.add_argument("--run", required=True, help="run_id do ledger")
    q.add_argument("--seq", type=int, help="operação do ledger; omitir consulta todas")
    q.add_argument("--as-of", help="corte no relógio da fonte; obrigatório para operações abertas")
    q.add_argument("--unit", choices=("money", "price", "points", "R"), default="money")
    q.add_argument("--threshold", type=float, action="append", default=[], help="limiar assinado na unidade escolhida; repetível")
    q.add_argument("--age", type=float, action="append", default=[], help="idade em minutos para a distribuição do run completo; repetível")
    c = ts.add_parser("calendar", help="calendário econômico de várias fontes (CSV e MT5)")
    cs = c.add_subparsers(dest="calendar_command", required=True)
    q = cs.add_parser("import", help="importa uma fonte para o calendário unido")
    q.add_argument("--source", required=True, choices=("csv", "mt5"))
    q.add_argument("--path", help="arquivo (padrão: [SCREENER] events_file, ou a exportação mais recente do MT5)")
    cs.add_parser("status", help="eventos por fonte, período coberto e quantos de impacto alto")
    cs.add_parser("install", help="instala e compila o script MT5X_CalendarExport no MT5")
    q = cs.add_parser("export", help="pede ao MT5 a exportação do calendário (abre o terminal com o script)")
    q.add_argument("--days-back", type=int, help="padrão: [TRADE_ANALYTICS] calendar_days_back")
    q.add_argument("--days-forward", type=int, help="padrão: [TRADE_ANALYTICS] calendar_days_forward")
    q.add_argument("--countries", help="ex.: BR,US (padrão: [TRADE_ANALYTICS] calendar_countries; vazio = todos)")
    q.add_argument("--close-terminal", action="store_true", help="fecha o MT5 antes, se estiver aberto")
    for name, helptext in (("report", "números do robô (todos os ativos) ou do ativo (todos os robôs), por dimensão"),
                           ("insights", "procura insights (validados só se confirmados na reserva final)"),
                           ("simulate", "simula regras de filtro: procura, provas do walk-forward e reserva final")):
        q = ts.add_parser(name, help=helptext)
        lens = q.add_mutually_exclusive_group(required=True)
        lens.add_argument("--robot", help="lente por robô, ex.: python:donchian")
        lens.add_argument("--symbol", help="lente por ativo, ex.: WIN$N")
        if name == "report":
            q.add_argument("--by", default=DEFAULT_BY,
                           help="dimensões separadas por vírgula")
        if name == "insights":
            q.add_argument("--save", action="store_true", help="grava em _trade_insights")
        if name == "simulate":
            q.add_argument("--exclude-days", default="", help="dias a excluir, 0 = segunda ... 4 = sexta (ex.: 4)")
            q.add_argument("--window", help="operar só entre HH:MM-HH:MM")
            q.add_argument("--no-news", action="store_true", help="excluir notícia de impacto alto")
            q.add_argument("--no-high-vol", action="store_true", help="excluir volatilidade alta")
            q.add_argument("--rules", help="regras em JSON (lista), como as do arquivo exportado")
            q.add_argument("--export", action="store_true", help="grava a proposta em exports/propostas/")
    q = ts.add_parser("compare", help="o mesmo run re-simulado em vários modos de execução")
    q.add_argument("--run", required=True, help="run_id (veja mt5x trades runs)")
    q.add_argument("--modes", default="", help="modos separados por vírgula (padrão: os de saída)")
    q.add_argument("--preset", help="preset do robô (para as travas do martingale)")
    p.set_defaults(func=run)


def run(args: argparse.Namespace, ctx) -> int:
    from mt5_extracao import cli
    from mt5_extracao.trade_analytics import importers, ledger
    out, data = cli._print, cli._data
    db = ctx.db
    if args.trades_command == "import":
        done = importers.import_existing_runs(db, include_hidden=args.include_hidden)
        out(f"{done['runs']} run(s) importado(s), {done['trades']} operação(ões); {done['skipped']} já estavam no "
            "livro ou são auxiliares.")
        data(**done)
        return cli.EXIT_OK
    if args.trades_command == "runs":
        items = ledger.runs(db)
        for r in items:
            out(f"{r['run_id'][:12]}\t{r['robot_key']}\t{r['symbol']}\t{r['timeframe']}\t{r['trades']} operações\t"
                f"{r['completeness']}")
        out(f"\n{len(items)} run(s) no livro.")
        data(runs=items)
        return cli.EXIT_OK
    if args.trades_command == "calendar":
        return _calendar(args, ctx)
    if args.trades_command == "trajectory":
        from mt5_extracao.trade_analytics import aggregate
        from mt5_extracao.trade_analytics.trajectories import service
        result = service.query(db, args.run, seq=args.seq, as_of=args.as_of, unit=args.unit, thresholds=args.threshold,
                               ages=args.age, minimum=aggregate.min_trades(ctx.config))
        out(f"{args.run}: {len(result['units'])} unidade(s); estado {result['status']}.")
        if result["reason"]:
            out({"no_trades": "Nenhuma operação no ledger para esse run.",
                 "missing_producer_observations": "Run sem observações do produtor. Refaça a execução para consultar caixa por ciclo; preço pode ser consultado separadamente."}[result["reason"]])
        data(trajectory=result)
        return cli.EXIT_OK
    if args.trades_command in ("report", "insights", "simulate"):
        return _analysis(args, ctx)
    if args.trades_command == "compare":
        return _compare(args, ctx)
    raise ValueError(f"subcomando desconhecido: {args.trades_command}")


def _calendar(args, ctx) -> int:
    from mt5_extracao import cli
    from mt5_extracao.trade_analytics import calendar as cal
    from mt5_extracao.trade_analytics.calendar import mt5_export
    out, data = cli._print, cli._data
    config = ctx.config
    sub = args.calendar_command
    if sub == "import":
        count = cal.import_source(ctx.db, config, args.source, args.path)
        out(f"{count} evento(s) importado(s) da fonte {args.source}.")
        data(source=args.source, events=count)
        return cli.EXIT_OK
    if sub == "status":
        info = cal.status(ctx.db)
        for source, s in info.items():
            out(f"{source}: {s['events']} evento(s) de {s['first']:%Y-%m-%d} a {s['last']:%Y-%m-%d}, "
                f"{s['high_impact']} de impacto alto")
        if not info:
            out("Calendário vazio. Importe o CSV (--source csv) ou exporte do MT5 (mt5x trades calendar export).")
        merged = cal.merged(ctx.db)
        out(f"Unido: {len(merged)} evento(s) depois de juntar as fontes.")
        data(sources=info, merged_events=len(merged))
        return cli.EXIT_OK
    if sub == "install":
        result = mt5_export.install(config)
        out(f"Script instalado em {result['source']}: " + ("compilado." if result["ok"] else
                                                         "NÃO compilou: " + "; ".join(result["errors"])))
        data(**result)
        return cli.EXIT_OK if result["ok"] else cli.EXIT_FAIL
    if sub == "export":
        from mt5_extracao.robots import mt5_tools
        get = lambda key, default: config.get("TRADE_ANALYTICS", key, fallback=default)  # noqa: E731
        days_back = args.days_back or int(get("calendar_days_back", "1095") or 1095)
        days_forward = args.days_forward or int(get("calendar_days_forward", "30") or 30)
        countries = args.countries if args.countries is not None else get("calendar_countries", "")
        request = mt5_export.write_request(config, days_back, days_forward, countries,
                                           int(get("calendar_min_importance", "0") or 0))
        if args.close_terminal and mt5_tools.terminal_running(config):
            mt5_tools.close_terminal(config=config)
        mt5_export.start(config)
        out(f"Pedido gravado em {request}. O MT5 abre e roda o script; quando terminar, importe com "
            "`mt5x trades calendar import --source mt5`.")
        data(request=str(request))
        return cli.EXIT_OK
    raise ValueError(f"subcomando desconhecido: {sub}")


def lens(db, config, robot=None, symbol=None):
    """(livro filtrado, escopo) da lente por robô ou por ativo: a mesma seleção da CLI e do MT5 Plus."""
    from mt5_extracao.trade_analytics import aggregate
    if bool(robot) == bool(symbol):
        raise ValueError("Escolha uma lente: por robô ou por ativo.")
    filters = {"robot_key": robot} if robot else {"symbol": symbol}
    lab = aggregate.frame(db, config, **filters)
    if lab.empty:
        raise ValueError("Nenhuma operação no livro para essa seleção (veja mt5x trades runs; importe com mt5x trades "
                         "import).")
    return lab, ("robot:" + robot) if robot else ("symbol:" + symbol)


def report_data(db, config, robot=None, symbol=None, by=DEFAULT_BY) -> dict:
    """``mt5x trades report``: totais, contexto da população, tabelas por dimensão e a lente (robô ou ativo)."""
    from mt5_extracao.trade_analytics import aggregate, context
    lab, scope = lens(db, config, robot, symbol)
    population_context = context.population(lab, aggregate._initial_equity(config))
    total = aggregate.summarize(lab, aggregate._initial_equity(config), aggregate.min_trades(config))
    tables = {}
    for dim in [d.strip() for d in by.split(",") if d.strip()]:
        if dim not in lab:
            raise ValueError(f"dimensão desconhecida: {dim}")
        tables[dim] = aggregate.by_dimension(lab, [dim], config).to_dict("records")
    view = aggregate.robot_view(lab, config) if robot else aggregate.asset_view(lab, config)
    return {"scope": scope, "total": total, "by": tables, "lens": view.to_dict("records"), "context": population_context}


def insights_data(db, config, robot=None, symbol=None, save=False) -> dict:
    """``mt5x trades insights [--save]``: grupos testados; só valem os confirmados na reserva final."""
    from mt5_extracao.trade_analytics import insights
    lab, scope = lens(db, config, robot, symbol)
    found = insights.discover(lab, config)
    if save:
        insights.save(db, scope, found)
    return {"scope": scope, "insights": [vars(i) for i in found]}


def simulate_rules(rules=None, exclude_days=(), window=None, no_news=False, no_high_vol=False) -> list:
    """As regras de ``mt5x trades simulate``: a lista JSON mais os atalhos, na mesma ordem da CLI."""
    chosen = list(rules or [])
    days = [int(d) for d in exclude_days]
    if days:
        chosen.append({"tipo": "excluir_dia", "dias": days})
    if window:
        start, end = window.split("-")
        chosen.append({"tipo": "janela_horaria", "inicio": start.strip(), "fim": end.strip()})
    if no_news:
        chosen.append({"tipo": "excluir_noticia", "impacto_min": 3})
    if no_high_vol:
        chosen.append({"tipo": "excluir_volatilidade", "faixas": ["alta"]})
    if not chosen:
        raise ValueError("informe ao menos uma regra (--exclude-days, --window, --no-news, --no-high-vol ou --rules)")
    return chosen


def simulate_data(db, config, chosen, robot=None, symbol=None, export_proposal=False) -> dict:
    """``mt5x trades simulate``: procura, provas do walk-forward e reserva final; ``--export`` grava a proposta."""
    from mt5_extracao.trade_analytics import aggregate, context, export, rules
    lab, scope = lens(db, config, robot, symbol)
    population_context = context.population(lab, aggregate._initial_equity(config))
    ev = rules.evaluate(lab, chosen, config)
    path = export.proposal(scope, chosen, ev, context=population_context) if export_proposal else None
    return {"scope": scope, "rules": chosen, "evaluation": ev, "context": population_context,
            "proposal": str(path) if path else None}


def compare_data(db, config, run_id, modes=None, preset=None, *, parameters=None) -> dict:
    """``mt5x trades compare``: o mesmo run re-simulado nos modos pedidos (padrão: os de saída)."""
    from mt5_extracao.robots import catalog
    from mt5_extracao.trade_analytics import ledger
    from mt5_extracao.trade_analytics.execution import runner
    rows = ledger.load(db, run_id=run_id)
    if rows.empty:
        raise ValueError(f"run {run_id} não está no livro (veja mt5x trades runs)")
    if not rows["completeness"].eq(ledger.COMPLETE).all():
        raise ValueError("Comparação exige entradas e direções completas. Relatórios de saída continuam disponíveis.")
    if any(rows[column].nunique(dropna=False) != 1 for column in ("source","symbol","timeframe","robot_key")):
        raise ValueError("Origem, ativo, robô ou período misturados no livro. Confira as entradas da execução.")
    robot = None
    try:
        robot = catalog.get_robot(catalog.load_catalog(config, db, summary_runs=[]), str(rows["robot_key"].iloc[0]))
    except Exception:
        robot = None
    from mt5_extracao.trade_analytics.execution import modes as registry
    allowed, reason, blocked = runner.comparison_options(
        db, run_id, registry.available(robot, preset), robot_key=rows["robot_key"].iloc[0])
    wanted = list(modes or registry.exit_modes())
    if not allowed:
        raise ValueError(reason)
    if len(wanted) != len(set(wanted)):
        raise ValueError("Marque cada modo uma única vez.")
    for key in wanted:
        if key not in allowed:
            raise ValueError(blocked.get(key) or f"Modo {key} indisponível para este robô ou preset.")
    params = registry.gradient_parameters(wanted, {} if parameters is None else parameters)
    table = runner.compare(db, config, run_id, wanted, params=params, robot=robot, preset=preset)
    result = {}
    for key, item in table.items():
        result[key] = {"name": item["name"], "metrics": item["metrics"], "study_only": item.get("study_only", False),
                       "triggers": (item.get("sequence") or {}).get("triggers"),
                       "safety_notes": item.get("safety_notes"), "additions": item.get("adds"),
                       "capped": item.get("capped"), "max_volume": item.get("max_volume"),
                       "parameters": params.get(key, registry.MODES[key].params)}
        calculated = item.get("result")
        count = int(item["metrics"]["n"])
        result[key]["coverage"] = dict(total=len(rows), used=count, skipped=len(rows)-count,
                                        approximate=calculated.approximate if calculated is not None else None)
        if calculated is not None:
            result[key]["sides"] = {}
            for direction, side in ((1, "buy"), (-1, "sell")):
                net = [t.pnl for t in item["result"].trades if t.direction == direction]
                result[key]["sides"][side] = dict(n=len(net), net=sum(net))
    return {"run": run_id, "modes": result, "binding": table[wanted[0]].get("binding"),
            "study_only": True, "activation_authorized": False,
            "scope": "Simulações independentes nas entradas originais. Novas oportunidades, margem conjunta e "
                     "sobreposições exigem o backtest completo e a carteira. Sem exportação ou ativação."}


def _lens_args(args):
    return {"robot": args.robot, "symbol": args.symbol}


def _analysis(args, ctx) -> int:
    import json
    from mt5_extracao import cli
    from mt5_extracao.trade_analytics import context
    out, data = cli._print, cli._data
    if args.trades_command == "report":
        result = report_data(ctx.db, ctx.config, by=args.by, **_lens_args(args))
        total, population_context = result["total"], result["context"]
        out(f"{result['scope']}: {total['n']} operações, acerto {total['win_rate'] * 100:.1f}%, fator de lucro "
            f"{profit_factor.text(total['profit_factor'])}, expectativa {total['expectancy']:.2f} (90%: {total['ci_low']} a "
            f"{total['ci_high']})")
        out(context.summary(population_context))
        out(context.details(population_context))
        for dim, rows in result["by"].items():
            out(f"\n{dim}:")
            for r in rows:
                out(f"  {r[dim]}\t{r['n']} op.\tacerto {r['win_rate'] * 100:.0f}%\texpectativa {r['expectancy']:.2f}"
                    + ("\t(amostra pequena)" if r["small"] else ""))
        data(**result)
        return cli.EXIT_OK
    if args.trades_command == "insights":
        result = insights_data(ctx.db, ctx.config, save=args.save, **_lens_args(args))
        for i in result["insights"]:
            out(f"[{i['state']}] {i['text']}")
        if not result["insights"]:
            out("Nenhum grupo com operações suficientes para testar.")
        data(**result)
        return cli.EXIT_OK
    chosen = simulate_rules(json.loads(args.rules) if args.rules else [],
                            [d for d in args.exclude_days.split(",") if d.strip()], args.window, args.no_news,
                            args.no_high_vol)
    result = simulate_data(ctx.db, ctx.config, chosen, export_proposal=args.export, **_lens_args(args))
    ev = result["evaluation"]
    for part, label in (("search", "Procura"), ("holdout", "Reserva final")):
        b, a = ev[part]["before"], ev[part]["after"]
        out(f"{label}: expectativa {b['expectancy']:.2f} -> {a['expectancy']:.2f}; fator de lucro "
            f"{profit_factor.text(b['profit_factor'])} -> {profit_factor.text(a['profit_factor'])}; queda {b['max_drawdown_pct'] * 100:.1f}% -> "
            f"{a['max_drawdown_pct'] * 100:.1f}%")
    out(f"Provas do walk-forward: melhorou em {ev['folds_improved']} de {len(ev['folds'])}. {ev['note']}")
    if result["proposal"]:
        out(f"Proposta gravada em {result['proposal']} (proposta: para virar preset passa por validate, bateria e paridade).")
    data(**result)
    return cli.EXIT_OK


def _compare(args, ctx) -> int:
    from mt5_extracao import cli
    out, data = cli._print, cli._data
    wanted = [m.strip() for m in args.modes.split(",") if m.strip()]
    result = compare_data(ctx.db, ctx.config, args.run, wanted, args.preset)
    for item in result["modes"].values():
        m = item["metrics"]
        out(f"{item['name']}: {m['n']} op., acerto {m['win_rate'] * 100:.1f}%, fator de lucro {profit_factor.text(m['profit_factor'])}, "
            f"expectativa {m['expectancy']:.2f}, queda {m['max_drawdown_pct'] * 100:.1f}%"
            + ("  [só estudo]" if item["study_only"] else ""))
    data(**result)
    return cli.EXIT_OK
