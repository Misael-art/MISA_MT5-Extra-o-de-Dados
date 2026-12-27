"""Backtests no MT5 Plus (§11.7, MP-PAR-04): estratégias, backtest de estratégia e lote robôs × ativos × TFs.

Estratégias é ``mt5x strategies`` (``strategies.BACKTEST_REGISTRY`` e ``AVOID``). Backtest de estratégia é
``mt5x backtest --symbol --tf --strategy [--param] [--from] [--to] [--trades-out]`` (``strategies.backtester.run_backtest``),
com o mesmo objeto ``data`` e o CSV das operações idêntico ao de ``--trades-out``. O lote é o diálogo "Iniciar backtest"
do Tk e a ação Backtest do painel: ``mt5x robots backtest <r1,r2> --symbols --tfs [--from] [--to] [--resume]``
(``robots.backtest.run_batch``, com orçamento e checkpoint), um lote por vez e cancelável entre testes. Robôs MQL5
rodam no Strategy Tester, que segue no MT5 Extração. Nada aqui envia ordem.
"""
import logging
import secrets
import threading
import time
from typing import Optional

from .studies import StudyError

log = logging.getLogger(__name__)
MAX_JOBS = 20
MAX_BATCH = 200                 # combinações por lote pedidas pela tela (a CLI aceita mais)
_RUNNING = threading.Lock()


def _jsonable(value):
    from mt5_extracao.cli import _jsonable as convert
    return convert(value)


def _cli():
    from mt5_extracao import cli
    return cli


def _refuse(error: ValueError, state: str = "parametro_invalido", status: int = 400):
    return StudyError(state, str(error), status)


def strategies() -> dict:
    """``mt5x strategies``: as estratégias com regime, acerto típico, risco:retorno, TFs, mercados e o que evitar."""
    from mt5_extracao.strategies import AVOID, BACKTEST_REGISTRY
    items = []
    for key, cls in BACKTEST_REGISTRY.items():
        i = cls.info
        source_tf = getattr(cls, "source_timeframe", None)
        items.append({"key": key, "name": i.name, "regime": i.regime, "win_rate": i.win_rate,
                      "reward_risk": i.reward_risk, "complexity": i.complexity, "timeframes": list(i.timeframes),
                      "markets": i.markets, "summary": i.summary, "params": dict(cls.default_params),
                      **({"source_timeframe": source_tf.name} if source_tf else {})})
    return {"items": items, "avoid": [{"name": n, "why": w} for n, w in AVOID],
            "warning": "Backtest não garante resultado futuro. Veja docs/estrategias.md."}


def options(config, db) -> dict:
    """Séries da base (ativo × TF), robôs do catálogo e os TFs principais, para montar os formulários."""
    from mt5_extracao import timeframes
    from mt5_extracao.robots import catalog, operational
    names = {tf.label: tf.name for tf in timeframes.Timeframe}
    inventory = db.data_inventory()
    series = [{"symbol": s["symbol"], "timeframe": names.get(s["timeframe"], s["timeframe"]), "rows": s["rows"]}
              for s in inventory]
    library = catalog.load_catalog(config, db, summary_runs=[])
    tester, omitted = _compatible_experts(library)
    robots = [{"key": r.key, "name": r.name, "kind": r.kind, "python": r.kind == catalog.PYTHON,
               **({"source_timeframe": r.backtest_source_timeframe, "timeframes": list(r.timeframes)}
                  if r.backtest_source_timeframe else {})}
              for r in library if r.kind == catalog.PYTHON]
    coverage = [{**s, "start": str(item["start"]) if item.get("start") else None,
                 "end": str(item["end"]) if item.get("end") else None} for s, item in zip(series, inventory)]
    from mt5_extracao.strategies import research
    from mt5_extracao.robots import eligibility
    settings = research.backtest_config(config)
    methods = dict(operational.catalog(), configured_risk_pct=settings.risk_per_trade*100,
                   study_costs=dict(account_currency=eligibility.currency(config),
                                    slippage_points=settings.slippage_points,
                                    commission_per_lot=settings.commission_per_lot))
    from mt5_extracao.robots import batch_review
    return {"series": series, "coverage": coverage, "mountable": batch_review.mountable(inventory),
            "operational": methods, "clock": db.time_context(),
            "robots": robots, "tester": tester, "tester_excluded": omitted,
            "timeframes": [t.name for t in timeframes.MAIN]}


def _compatible_experts(library):
    """Só oferecer uma correspondência após conferir o fonte e os inputs, mesmo com chave conhecida."""
    from mt5_extracao.robots import catalog
    from mt5_extracao.composition.profiles import native_adapter_profile
    from mt5_extracao.presets import STRATEGY_EXPERT
    by_robot = {v:k for k,v in STRATEGY_EXPERT.items()}
    ready, omitted = [], 0
    for robot in library:
        if robot.kind != catalog.MQL5:
            continue
        if robot.key not in by_robot:
            omitted += 1
            continue
        try:
            fingerprint, _, level, _ = native_adapter_profile(robot)
        except (OSError, ValueError):
            omitted += 1
            continue
        ready.append(dict(name=robot.name, key=robot.key, strategy=by_robot[robot.key],
                          reason=f"perfil {level} · {robot.version} · {fingerprint}"))
    return ready, omitted


def _params(raw) -> dict:
    if raw in (None, ""):
        return {}
    if not isinstance(raw, dict):
        raise StudyError("parametro_invalido", "params deve ser um objeto nome → valor.", 400)
    try:                                                    # mesma leitura de --param nome=valor
        return _cli()._parse_params([f"{k}={v}" for k, v in raw.items() if str(v).strip() != ""])
    except ValueError as error:
        raise _refuse(error)


def _dates(body):
    cli = _cli()
    try:
        start = cli._parse_date(str(body["date_from"])) if body.get("date_from") else None
        end = cli._parse_date(str(body["date_to"]), end_of_day=True) if body.get("date_to") else None
    except ValueError as error:
        raise _refuse(error)
    return start, end


def _tf(text):
    try:
        return _cli()._parse_tf(str(text or ""))
    except ValueError as error:
        raise _refuse(error)


def _decision_id(verdict):
    from mt5_extracao.robots import backtest, eligibility
    return eligibility.digest([backtest._execution_code_digest(), verdict])


def strategy_review(config, db, body):
    """Premissas reais do motor e cobertura observada; não roda backtest nem grava snapshot."""
    from dataclasses import asdict
    from mt5_extracao.strategies import get_strategy, research
    from mt5_extracao.strategies.super_atr_cross import resolve_backtest
    symbol=str(body.get("symbol") or "").strip()
    if not symbol:
        raise StudyError("parametro_invalido","Escolha o ativo.",400)
    tf=_tf(body.get("timeframe"))
    start,end=_dates(body)
    if start and end and start>end:
        raise StudyError("periodo_invalido","O fim deve ser igual ou posterior ao início.",400)
    try:
        strategy,source=resolve_backtest(get_strategy(str(body.get("strategy") or ""),**_params(body.get("params"))),tf)
    except ValueError as error:
        raise _refuse(error)
    from mt5_extracao.robots import eligibility
    facts = eligibility.read(db, symbol, source, start, end)
    try:
        verdict = eligibility.check(config, facts, strategy, tf)
        review_id = _decision_id(verdict)
    except (ValueError, TypeError, ArithmeticError) as error:
        raise _refuse(error)
    window = facts.coverage
    checked = window["rows"]
    structural_ok = bool(checked and facts.quality["capabilities"]["ohlcv"]["state"] == "available")
    minimum=int(strategy.min_bars)
    # EMA usa min_periods igual ao período; a EMA longa não existe antes dele.
    indicator_warmup=max(int(strategy.params[k]) for k in ("fast","slow","trend")) if strategy.key=="ema_atr" else None
    limits=[]
    if window["rows"]<minimum:
        limits.append(f"Janela inferior à referência de {minimum} barras do método; teste exploratório não é validação.")
    if indicator_warmup is not None and window["rows"]<indicator_warmup:
        limits.append(f"EMA longa/curtas exigem até {indicator_warmup} barras. Nesta janela não há aquecimento suficiente para os sinais.")
    if tf.name not in strategy.info.timeframes and source is tf:
        limits.append(f"{tf.name} fora dos intervalos de referência: teste exploratório permitido, sem evidência de adequação.")
    if not structural_ok and checked:
        limits.append("Preços ou cronologia incompatíveis à leitura OHLC na amostra; confira a qualidade.")
    spec = facts.spec if facts.spec and facts.spec.known else None
    limits.append("Especificação atual encontrada; vigência histórica será conferida na fotografia." if spec else
                  "Contrato ausente. Atualize o ativo antes de executar.")
    config_used=research.backtest_config(config)
    return _jsonable({"symbol":symbol,"timeframe":tf.name,"source":source.name,"strategy":strategy.key,
        "requested":{"start":body.get("date_from") or None,"end":body.get("date_to") or None},
        "coverage":window,"quality":{"checked":checked,"structural_ok":structural_ok,"complete":checked==window["rows"],
                                     "eligible_rows":checked if structural_ok else None,"session_verified":False},
        "warmup":{"method_reference":minimum,"indicator_minimum":indicator_warmup},
        "reference_timeframes":list(strategy.info.timeframes),"params":strategy.params,
        "modified":{k:v for k,v in strategy.params.items() if strategy.default_params.get(k)!=v},
        "motor":"Python · signals/backtester · barras fechadas e próximo open",
        "costs":asdict(config_used),"spread_profile_present":bool(spec and spec.spread_by_hour),
        "decision":verdict, "review_id":review_id,
        "spec_present":bool(spec),"limitations":limits,"clock":"broker"})


def strategy_backtest(config, db, body) -> dict:
    """``mt5x --json backtest`` (data), mais curva, operações e o CSV de ``--trades-out``."""
    from mt5_extracao.strategies import get_strategy, research
    from mt5_extracao.strategies.backtester import run_backtest
    from mt5_extracao.strategies.super_atr_cross import resolve_backtest
    body = body if isinstance(body, dict) else {}
    symbol = str(body.get("symbol") or "").strip()
    if not symbol:
        raise StudyError("parametro_invalido", "Escolha o ativo.", 400)
    tf = _tf(body.get("timeframe"))
    try:
        strategy, source_tf = resolve_backtest(get_strategy(str(body.get("strategy") or ""), **_params(body.get("params"))), tf)
    except ValueError as error:
        raise _refuse(error)
    start, end = _dates(body)
    if not _RUNNING.acquire(blocking=False):
        raise StudyError("backtest_em_andamento", "Já há um backtest de estratégia em andamento; aguarde.", 409)
    try:
        from types import SimpleNamespace
        from mt5_extracao.analytics import datasets
        from mt5_extracao.robots import catalog
        from .individual import execute
        from mt5_extracao.robots import eligibility
        from mt5_extracao.backtest_progress import current
        if not (current() and current().watch.restart):
            review = strategy_review(config, db, body)
            verdict = review["decision"]
            proof = body.get("coverage_review")
            if proof is not None:
                if not isinstance(proof, dict) or any(proof.get(k) != review["coverage"][k]
                                                      for k in ("rows", "start", "end")):
                    raise ValueError("A janela diverge da cobertura revisada. Confira novamente antes de testar.")
                if "review_id" in proof and proof["review_id"] != review["review_id"]:
                    raise StudyError("revisao_alterada", "Preços, custos, contrato ou método mudaram. Revise novamente.", 409)
            if verdict["reason"] == "missing":
                raise StudyError("sem_dados", research.missing_message([symbol], source_tf), 404)
            # Compatibilidade da consulta individual de aquecimento: nenhuma ordem, lote ou resultado financeiro.
            if (verdict["reason"] == "sample" and strategy.key == "ema_atr"
                    and review["quality"]["structural_ok"]
                    and review["coverage"]["rows"] < review["warmup"]["indicator_minimum"]):
                from mt5_extracao.strategies.backtester import BacktestResult, compute_metrics
                from mt5_extracao.strategies.specs import load_spec
                import pandas as pd
                df = db.load_ohlcv(symbol, source_tf.label, start, end)
                cfg = research.backtest_config(config)
                empty = BacktestResult(strategy.describe(), [], pd.Series(dtype=float), compute_metrics([], cfg.initial_equity))
                result = _strategy_result(empty, df, load_spec(db, symbol), strategy, symbol, tf, source_tf)
                result.update(warmup_only=True, eligible=False)
                result["view"]["notes"].insert(0, "Somente diagnóstico de aquecimento. Nenhum ensaio foi executado.")
                return result
            eligibility.require(verdict)
            body = dict(body, approved_content=verdict["fingerprint"])

        def calculate(manifest, control, prior, guard, frozen_start):
            snapshot = datasets.load(db, manifest)
            df, spec = snapshot.bars, snapshot.spec
            if snapshot.manifest["symbol"] != symbol or snapshot.manifest["timeframe"] != source_tf.name:
                raise ValueError("Série congelada incompatível.")
            reviewed=body.get("coverage_review")
            if reviewed is not None:
                actual=_jsonable({"rows":len(df),"start":df["time"].iloc[0],"end":df["time"].iloc[-1]})
                if not isinstance(reviewed,dict) or any(reviewed.get(k)!=actual[k] for k in actual):
                    raise ValueError("A janela congelada diverge da cobertura revisada. Confira novamente antes de testar.")
            frozen = eligibility.check(config, eligibility.frozen(snapshot), strategy, tf)
            eligibility.require(frozen)
            if frozen["fingerprint"] != body.get("approved_content"):
                raise ValueError("O conteúdo congelado diverge da cobertura revisada. Revise novamente.")
            from mt5_extracao.robots import backtest
            settings = research.backtest_config(config)
            result = run_backtest(df, strategy, spec, settings, check=guard.check,
                                  observation_timeframe=source_tf.name)
            response = _strategy_result(result, df, spec, strategy, symbol, tf, source_tf)
            identity = backtest._python_execution_identity(snapshot, strategy, settings,
                                                           reviewed_content=frozen["fingerprint"],
                                                           currency=eligibility.currency(config))
            response["view"].update(individual_id=guard.batch_id, execution_identity=identity,
                                    execution_receipt=backtest.receipt(result), exploratory=frozen["exploratory"])
            response["view"].update(method=frozen["method"], evidence=frozen["financial"], data_manifest_id=manifest)
            return response

        robot = SimpleNamespace(key="python:" + strategy.key, kind=catalog.PYTHON,
                                backtest_source_timeframe=source_tf.name, timeframes=[tf.name])
        request = {k: body[k] for k in ("strategy", "symbol", "timeframe", "params", "date_from", "date_to", "coverage_review", "approved_content") if k in body}
        return execute(config, db, "strategy", robot, symbol, tf, start, end, request, calculate)
    except StudyError:
        raise
    except ValueError as error:
        raise _refuse(error, "recusado_pelo_backtest")
    finally:
        _RUNNING.release()


def _strategy_result(result, df, spec, strategy, symbol, tf, source_tf):
    m = result.metrics
    if source_tf is not tf:
        m.update(source_timeframe=source_tf.name, signal_model="closed_bars_next_open")
    data = _jsonable(dict(symbol=symbol, timeframe=tf.name, strategy=strategy.key, params=strategy.params, bars=len(df),
                          data_start=df["time"].iloc[0], data_end=df["time"].iloc[-1], metrics=m, spec_known=spec.known,
                          real_spread=bool(spec.spread_by_hour), skipped_min_lot=result.skipped_min_lot))
    notes = []
    if not spec.known:
        notes.append("Especificação ausente. Atualize o contrato em Dados.")
    elif not spec.spread_by_hour:
        notes.append("Custo otimista: o spread usado é o das barras, o menor de cada período. Meça o real com "
                     f"'mt5x ticks --symbols {symbol}' e 'mt5x specs --symbols {symbol} --calibrate'.")
    if result.skipped_min_lot:
        notes.append(f"{result.skipped_min_lot} sinal(is) ignorado(s): lote para o risco configurado abaixo do mínimo.")
    if not m.get("trades") and strategy.key=="ema_atr":
        need=max(int(strategy.params[k]) for k in ("fast","slow","trend"))
        if len(df)<need:
            notes.append(f"Sem operações: {len(df)} barras não atingem as {need} necessárias à EMA de maior período.")
    if m.get("position_sizing") == "fixed_lots":
        notes.append("Simulação com lote fixo e saída por sinal oposto. Se houver posição no fim da janela, a avaliação final é marcada como fim dos dados.")
    else:
        notes.append("Um backtest isolado não valida a estratégia: use Validar (walk-forward e Monte Carlo).")
    trades = result.trades_frame()
    equity = result.equity
    step = max(1, len(equity) // 1500)                       # curva reduzida para a tela; as métricas usam a inteira
    data["view"] = {"description": strategy.describe(), "notes": notes,
                    "equity": [[str(t), float(v)] for t, v in list(equity.items())[::step]],
                    "trades": _jsonable(trades.tail(500).to_dict("records")), "trades_total": len(trades),
                    "trades_csv": trades.to_csv(index=False)}
    return data


# --- lote robôs × ativos × TFs ---------------------------------------------------------------------------

class BacktestBatches:
    """Um lote por vez (testes pesados no host); cancelar para entre testes e o checkpoint permite retomar."""

    def __init__(self):
        self._lock = threading.Lock()
        self._jobs: dict = {}

    @staticmethod
    def _selection(ctx, body):
        from mt5_extracao.robots import catalog
        body = body if isinstance(body, dict) else {}
        db = ctx.db
        if db is None:
            raise StudyError("base_indisponivel", ctx.db_error or "Base indisponível.", 503)
        items = catalog.load_catalog(ctx.config, db, summary_runs=[])
        keys = [str(k) for k in (body.get("robots") or []) if str(k).strip()]
        try:
            robots = [catalog.get_robot(items, key) for key in dict.fromkeys(keys)]
        except ValueError as error:
            raise StudyError("robo_ausente", str(error), 404)
        symbols = list(dict.fromkeys(str(s).strip() for s in (body.get("symbols") or []) if str(s).strip()))
        tfs = list({tf.name: tf for tf in (_tf(t) for t in (body.get("timeframes") or []))}.values())
        if not robots or not symbols or not tfs:
            raise StudyError("parametro_invalido", "Escolha ao menos um robô, um ativo e um timeframe.", 400)
        mql5 = [r.name for r in robots if r.kind != catalog.PYTHON]
        if mql5:
            raise StudyError("tester_no_mt5_extracao", "Robôs MQL5 exigem o Strategy Tester. Confira no livro a correspondência do Expert DEMO para "
                                                       + ", ".join(mql5) + ".", 409)
        total = len(robots) * len(symbols) * len(tfs)
        if total > MAX_BATCH:
            raise StudyError("lote_grande", f"{total} testes pedidos; pela tela o limite é {MAX_BATCH} por lote "
                                            "(use mt5x robots backtest para lotes maiores).", 400)
        start, end = _dates(body)
        request = {"robots": [r.key for r in robots], "symbols": symbols, "timeframes": [t.name for t in tfs],
                   "date_from": body.get("date_from") or None, "date_to": body.get("date_to") or None,
                   "resume": bool(body.get("resume"))}
        if start and end and start > end:
            raise StudyError("periodo_invalido", "O fim do lote deve ser igual ou posterior ao início.", 400)
        from mt5_extracao.robots.batch_review import normalize
        try:
            request.update(normalize(body))
        except ValueError as error:
            raise _refuse(error)
        return robots, symbols, tfs, start, end, request

    @staticmethod
    def _matrix(db, robots, symbols, tfs):
        from .base_view import coverage
        inventory = {(item["symbol"], item["timeframe"]): item for item in db.data_inventory()}
        matrix = []
        for robot in robots:
            for symbol in symbols:
                for tf in tfs:
                    source = _tf(robot.backtest_source_timeframe) if robot.backtest_source_timeframe else tf
                    row = inventory.get((symbol, source.label))
                    matrix.append({"robot": robot.key, "name": robot.name, "symbol": symbol, "target": tf.name,
                                   "source": source.name, "coverage": coverage(row) if row else None})
        return _jsonable(matrix)

    def review(self, ctx, body):
        """Mesmo conjunto da execução, antes de criar o orçamento, o checkpoint ou a tarefa."""
        from .base_view import quality_summary
        robots, symbols, tfs, start, end, request = self._selection(ctx, body)
        matrix = self._matrix(ctx.db, robots, symbols, tfs)
        quality = quality_summary(ctx.db)
        from mt5_extracao.robots import batch_review
        try:
            plan = batch_review.plan(ctx.config, ctx.db, matrix, request, start, end)
        except ValueError as error:
            raise _refuse(error)
        return {"request": request, "matrix": matrix, "time_basis": getattr(ctx.db, "time_basis", "broker"),
                "quality": {r["coverage"]["key"]: quality.get(r["coverage"]["key"]) for r in matrix if r["coverage"]},
                **plan}

    def resume(self, ctx, batch_id, body):
        import re
        from mt5_extracao.robots import batch_retry, budget
        if (not re.fullmatch("[0-9a-f]{32}", batch_id) or not isinstance(body, dict)
                or set(body) != {"revision", "confirm"} or body["confirm"] is not True
                or not isinstance(body["revision"], str)):
            raise StudyError("retomada_invalida", "Confirme a retomada do plano original, sem ajustes.", 400)
        if ctx.db is None:
            raise StudyError("base_indisponivel", ctx.db_error or "Base indisponível.", 503)
        saved = budget.checkpoint(ctx.db, batch_id)
        offer = batch_retry.offer(saved)
        if not offer or body["revision"] != offer["revision"]:
            raise StudyError("retomada_alterada", "O lote mudou ou não aceita retomada. Confira a última execução.", 409)
        request = saved["plan"]["context"]["request"]
        return self.submit(ctx, request, recovery_id=batch_id, expected_revision=offer["revision"])

    def submit(self, ctx, body, *, recovery_id=None, controls=None, expected_revision=None) -> dict:
        from datetime import datetime
        from mt5_extracao.robots import batch_review, budget as journal
        from mt5_extracao.robots.budget import Budget
        robots, symbols, tfs, start, end, request = self._selection(ctx, body)
        db = ctx.db
        if recovery_id:
            saved = journal.checkpoint(db, recovery_id)
            if not saved or saved["plan"].get("context", {}).get("workflow") != "plus-batch-v2":
                raise StudyError("revisao_ausente", "Plano congelado indisponível para retomada.", 409)
            context = saved["plan"]["context"]
            if expected_revision is not None:
                from mt5_extracao.robots.batch_retry import revision
                if revision(saved) != expected_revision or context["request"] != request:
                    raise StudyError("retomada_alterada", "A seleção salva mudou. Confira a última execução.", 409)
            directives = [r["directive"] for r in saved["plan"]["jobs"]]
        else:
            if "matrix" in body and body["matrix"] != self._matrix(db, robots, symbols, tfs):
                raise StudyError("cobertura_alterada", "A base ou o robô mudou. Revise o lote novamente.", 409)
            review = self.review(ctx, body)
            if ("review_id" in body or "matrix" in body or request["methods"] or request["strategy_params"] or request.get("forward")
                    or "study_risk_pct" in request or "study_costs" in request or "study_clock" in request
                    or "parameter_grid" in request) and body.get("review_id") != review["review_id"]:
                raise StudyError("revisao_alterada", "Dados, custos ou método mudaram. Revise o lote novamente.", 409)
            directives = list(batch_review.directives(review))
            context = batch_review.context(review)
            context["request"] = request
            if not directives:
                raise StudyError("sem_elegiveis", "Nenhuma combinação elegível. Confira as restrições da revisão.",
                                 422, counts=review["counts"])
        total = len(directives)
        start = datetime.fromisoformat(context["begin"]) if context["begin"] else None
        end = datetime.fromisoformat(context["finish"]) if context["finish"] else None
        with self._lock:
            if any(j["state"] in ("na_fila", "executando") for j in self._jobs.values()):
                raise StudyError("lote_em_andamento", "Já há um lote de backtests em andamento; aguarde ou cancele-o.", 409)
            try:
                local_config = batch_review.research_config(ctx.config, context)
                db = batch_review.research_database(db,context)
            except ValueError as error:
                raise _refuse(error)
            budget = Budget(db, local_config, batch_id=recovery_id)
            budget.expected_revision = expected_revision
            job = {"job_id": secrets.token_hex(8), "state": "na_fila", "stage": "na_fila", "request": request,
                   "created": time.monotonic(), "budget": budget, "batch_id": budget.batch_id, "current": 0,
                   "total": total, "lines": [], "result": None, "error": None}
            job.update(controls=controls, directives=directives, context=context,
                       excluded=len(context["exclusions"]), requested=total+len(context["exclusions"]))
            self._jobs[job["job_id"]] = job
            finished = [k for k, v in sorted(self._jobs.items(), key=lambda kv: kv[1]["created"])
                        if v["state"] not in ("na_fila", "executando")]
            for key in finished[:-MAX_JOBS]:
                self._jobs.pop(key, None)
        threading.Thread(target=self._run, args=(ctx, job, robots, symbols, tfs, start, end),
                         name=f"mt5p-lote-{job['job_id']}", daemon=True).start()
        return self.public(job)

    def _run(self, ctx, job, robots, symbols, tfs, start, end):
        from mt5_extracao.robots import backtest
        job["state"] = "executando"
        started = time.monotonic()
        names = {r.key: r.name for r in robots}
        budget = job["budget"]

        from mt5_extracao.robots.batch_review import monitor_key
        directives = job["directives"]
        index = {r.key: r for r in robots}
        selection = [(index[d["robot"]], d["symbol"], d["target"]) for d in directives]
        watch = ctx.backtest_monitor.add("Lote", [monitor_key(d) for d in directives])
        watch.excluded = job["excluded"]
        watch.batch_id = job["batch_id"]

        from .backtest_resume import Resume
        watch.recovery = Resume(ctx.db, "batch", job["request"], job["controls"])

        def progress(item):
            watch.batch_id = job["batch_id"] = budget.batch_id
            watch.finish(monitor_key(item), item["run"],
                         reused=item["skipped"], interrupted=item.get("status") == "interrupted")
            if item.get("status") != "interrupted":
                job["current"] += 1
            head = f"{names[item['robot']]} {item['symbol']} {item['timeframe']}"
            if item.get("variant"):
                head += " · " + item["variant"]
            if item["run"] is None:
                line = f"{head}: não testado: {item['error']}"
            else:
                m = item["run"]["metrics"]
                line = f"{head}: {m['trades']} operações" + (" (pulado: já testado)" if item["skipped"] else "")
            job["stage"] = line
            job["lines"].append(line)

        try:
            results = backtest.run_batch(budget.db, budget.config, robots, symbols, tfs, start, end, None,
                                         resume=job["request"]["resume"], progress=progress, budget=budget, watch=watch,
                                         batch_id=budget.batch_id if budget.explicit_id else None, compact=True,
                                         selected=selection, directives=directives, context=job["context"])
            summary, remaining = backtest.batch_counts(results, job["total"])
            failed = summary["failed"]
            partial = bool(budget.reason or remaining)
            job["current"] = job["total"] - remaining
            # Mesmo objeto de `robots backtest <r1,r2> --symbols --tfs --json` (data).
            job["result"] = _jsonable(dict(
                batch=[{**{k: r[k] for k in ("robot", "symbol", "timeframe", "error", "skipped")},
                        "reuse_basis": r.get("reuse_basis", ""), "variant": r.get("variant"),
                        "interrupted": r.get("status") == "interrupted",
                        "exploratory": r.get("exploratory", True),
                        "run": {k: v for k, v in r["run"].items() if k not in ("trades", "equity")} if r["run"] else None}
                       for r in results],
                summary=summary,
                batch_id=budget.batch_id, batch_status="interrupted" if partial else "failed" if failed else "completed",
                reason=budget.reason, remaining=remaining, exclusions=job["context"]["exclusions"],
                exploratory=sum(r.get("exploratory", True) and r["run"] is not None for r in results),
                resources=budget.measurements))
            if failed or remaining:
                from mt5_extracao.robots import batch_retry, budget as journal
                job["result"]["retry"] = batch_retry.offer(journal.checkpoint(budget.db, budget.batch_id))
            terminal = ("cancelado" if budget.measurements.get("user_canceled") and partial else "interrompido" if partial
                        else "erro" if failed == job["total"] else "parcial" if failed
                        else "concluido")
            issue = None
            if terminal in ("cancelado", "interrompido"):
                issue = {"state": terminal, "message": budget.reason or "Lote interrompido."}
            elif failed:
                issue = {"state": "falha", "message": f"{failed} falha(s) durante a execução."}
        except Exception as error:                       # falha inesperada não derruba a API
            log.exception("Lote de backtests falhou")
            terminal, issue = "erro", {"state": "falha", "message": str(error)}
            if budget.closed_here:
                try:
                    saved = self._archive(ctx.db, budget.batch_id)
                    if saved:
                        job.update(result=saved["result"], current=saved["current"])
                except Exception:
                    log.exception("Falha ao recuperar o resumo do lote")
        finally:
            watch.batch_id = job["batch_id"] = budget.batch_id
            try:
                watch.end()
            except Exception as error:
                log.exception("Falha ao encerrar o monitor do lote")
                terminal, issue = "erro", {"state": "falha", "message": str(error)}
        # Só disponibilizar o resultado terminal quando o monitor e o cronômetro fecharem.
        with self._lock:
            job.update(elapsed_s=round(time.monotonic() - started, 3), stage=terminal, error=issue, state=terminal)
        summary = (job["result"] or {}).get("summary") or {}
        ctx.events.add("backtest", f"Lote {job['batch_id'][:12]}: {job['state']} ({summary.get('tested', 0)} testado(s), "
                                   f"{summary.get('skipped', 0)} pulado(s), {summary.get('failed', 0)} sem teste; "
                                   f"{job['elapsed_s']} s).", "WARNING" if job["state"] == "erro" else "INFO")

    @staticmethod
    def _screen(data, offset, limit, *, page_already_loaded=False):
        """Resumo específico para a tabela. O contrato anterior continua disponível sem os parâmetros de página."""
        if not limit:
            return data
        from collections import Counter
        view = {k: v for k, v in data.items() if k not in ("lines", "request", "result")}
        view["lines"] = data.get("lines", [])[-8:]
        if not data.get("result"):
            return view
        record = data["result"]
        result = {k: v for k, v in record.items() if k not in ("batch", "exclusions")}
        result["exclusion_counts"] = dict(Counter(item.get("reason") or "other" for item in record.get("exclusions", [])))
        result["exclusion_examples"] = {}
        for item in record.get("exclusions", []):
            first = (item.get("reasons") or [{}])[0]
            result["exclusion_examples"].setdefault(item.get("reason") or "other", first.get("message") or "Outros")
        rows = record["batch"]
        if not page_already_loaded:
            offset = offset if offset < len(rows) else 0
            result.update(offset=offset, result_count=len(rows))
            rows = rows[offset:offset+limit]
        result.update(limit=limit, batch=[])
        for row in rows:
            compact = dict(row)
            run = row.get("run")
            if run:
                metrics = {k: run["metrics"].get(k) for k in
                           ("trades", "win_rate", "profit_factor", "profit_factor_status", "return_pct",
                            "max_drawdown_pct", "max_floating_drawdown_pct", "net_profit")}
                compact["run"] = dict(run_id=run["run_id"], source=run["source"], metrics=metrics)
            result["batch"].append(compact)
        return dict(view, result=result)

    def latest(self, db, *, offset=0, limit=None):
        with self._lock:
            if self._jobs:
                return self.public(max(self._jobs.values(), key=lambda j: j["created"]), offset=offset, limit=limit)
        from sqlalchemy import inspect, text
        import json

        if db is None or not inspect(db.engine).has_table("_robot_batch_queue"):
            return None
        batch_id = None
        with db.engine.connect() as conn:
            for identifier, payload in conn.execution_options(yield_per=8).execute(text(
                    "SELECT batch_id,plan_json FROM _robot_batch_queue ORDER BY updated_at DESC,batch_id DESC")):
                plan = json.loads(payload)
                ctx = plan.get("context") or {}
                if ctx.get("workflow") == "plus-batch-v2" or (
                        not ctx and len(plan["jobs"]) > 1 and all(r["kind"] == "python" for r in plan["jobs"])):
                    batch_id = identifier
                    break
        if not batch_id:
            return None
        return self._archive(db, batch_id, offset=offset, limit=limit)

    def _archive(self, db, batch_id, *, offset=0, limit=None):
        from mt5_extracao.robots import budget, backtest, store
        saved = budget.checkpoint(db, batch_id)
        if not saved:
            return None
        heads = {j["job_key"]: j for j in saved["jobs"]}
        items, failed, reused, interrupted, exploratory = [], 0, 0, 0, 0
        plan = saved["plan"]
        entries = [(entry, heads[entry["key"]]) for entry in plan["jobs"] if entry["key"] in heads]
        count = len(entries)
        start = offset if limit and offset < count else 0
        stop = start+limit if limit else count
        existing = store.available_runs(db, (head["run_id"] for _, head in entries if head["status"] == "completed"))
        shown = [head["run_id"] for _, head in entries[start:stop]
                 if head["status"] == "completed" and head["run_id"] in existing]
        by_id = {}
        for first in range(0, len(shown), 100):
            by_id.update({r["run_id"]: backtest.compact_run(r) for r in
                          store.load_run_summaries(db, run_ids=shown[first:first+100])})
        for i, (entry, head) in enumerate(entries):
            last = (head.get("history") or [{}])[-1]
            why = last.get("reason", "")
            exists = head["status"] == "completed" and head["run_id"] in existing
            if start <= i < stop and exists:
                exists = head["run_id"] in by_id
            if head["status"] == "completed" and not exists:
                why = "O resultado referenciado não está disponível."
            skipped = exists and why.startswith("reutilizado")
            limited = (entry.get("directive") or {}).get("exploratory", True)
            exploratory += int(bool(exists and limited))
            reused += int(skipped)
            if head["status"] in ("interrupted", "running"):
                interrupted += 1
            elif not exists:
                failed += 1
            if not start <= i < stop:
                continue
            run = by_id[head["run_id"]] if exists else None
            items.append(dict(robot=entry["robot"], symbol=entry["symbol"], timeframe=entry["timeframe"],
                              skipped=skipped, error=why if not run else "", run=run,
                              interrupted=head["status"] in ("interrupted", "running"),
                              reuse_basis=("checkpoint" if why.startswith("reutilizado do checkpoint")
                                           else "execution_identity" if skipped else ""),
                              exploratory=limited, variant=(entry.get("directive") or {}).get("variant")))
        total = len(plan["jobs"])
        remaining = total - count + interrupted
        status = saved["status"]
        state = ("cancelado" if status == "interrupted" and saved["measurements"].get("user_canceled")
                 else "interrompido" if remaining or status not in ("failed", "completed")
                 else "parcial" if failed and failed < total else "erro" if failed or status == "failed"
                 else "concluido")
        exclusions = (plan.get("context") or {}).get("exclusions", [])
        from mt5_extracao.robots.batch_retry import offer
        data = _jsonable(dict(job_id=None, batch_id=batch_id, state=state, stage=state, archived=True, lines=[],
                              current=total-remaining, total=total, requested=total+len(exclusions), excluded=len(exclusions),
                              elapsed_s=saved["elapsed"], error=None, result=dict(
                                  batch=items, batch_id=batch_id, batch_status=status, reason=saved["reason"],
                                  resources=saved["measurements"], retry=offer(saved),
                                  remaining=remaining, exclusions=exclusions, exploratory=exploratory,
                                  summary=dict(total=total, tested=total-remaining-failed-reused,
                                               skipped=reused, failed=failed))))
        if limit:
            data["result"].update(result_count=count, offset=start)
        return self._screen(data, start, limit, page_already_loaded=True)

    def get(self, job_id: str) -> Optional[dict]:
        with self._lock:
            return self._jobs.get(job_id)

    def items(self) -> list:
        with self._lock:
            return list(self._jobs.values())

    def cancel(self, job_id: str) -> Optional[dict]:
        job = self.get(job_id)
        if job is not None and job["state"] in ("na_fila", "executando"):
            job["budget"].cancel(user=True)
        return job

    @staticmethod
    def public(job: dict, *, offset=0, limit=None) -> dict:
        data = {k: job.get(k) for k in ("job_id", "state", "stage", "request", "batch_id", "current", "total",
                                        "elapsed_s", "error", "excluded", "requested")}
        data["lines"] = job["lines"][-8:] if limit else list(job["lines"])
        if data["state"] not in ("na_fila", "executando"):
            data["result"] = job["result"]
        return BacktestBatches._screen(data, offset, limit)
