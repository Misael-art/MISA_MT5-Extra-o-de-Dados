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
    from mt5_extracao.robots import catalog
    names = {tf.label: tf.name for tf in timeframes.Timeframe}
    series = [{"symbol": s["symbol"], "timeframe": names.get(s["timeframe"], s["timeframe"]), "rows": s["rows"]}
              for s in db.data_inventory()]
    robots = [{"key": r.key, "name": r.name, "kind": r.kind, "python": r.kind == catalog.PYTHON,
               **({"source_timeframe": r.backtest_source_timeframe, "timeframes": list(r.timeframes)}
                  if r.backtest_source_timeframe else {})}
              for r in catalog.load_catalog(config, db)]
    return {"series": series, "robots": robots, "timeframes": [t.name for t in timeframes.MAIN]}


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


def _window_coverage(db, symbol, tf, start=None, end=None):
    """Contagem e extremos da mesma janela de load_ohlcv, sem congelar nem criar trabalho."""
    from sqlalchemy import text
    import pandas as pd
    with db.consistent_read() as conn:
        table = db.find_table_for_symbol(symbol, tf.label, connection=conn)
        if not table:
            return {"rows":0,"start":None,"end":None,"table":None}
        where, params = [], {}
        if start is not None:
            where.append("time >= :start")
            params["start"] = db._to_storage(pd.Timestamp(start)).strftime(db._TIME_FMT)
        if end is not None:
            where.append("time <= :end")
            params["end"] = db._to_storage(pd.Timestamp(end)).strftime(db._TIME_FMT)
        quoted = conn.dialect.identifier_preparer.quote(table)
        sql=f"SELECT COUNT(*), MIN(time), MAX(time) FROM {quoted}"
        if where: sql += " WHERE " + " AND ".join(where)
        n, first, last = conn.execute(text(sql),params).one()
        return _jsonable({"rows":int(n or 0),"start":db._from_storage(pd.Timestamp(first)) if first is not None else None,
                          "end":db._from_storage(pd.Timestamp(last)) if last is not None else None,"table":table})


def strategy_review(config, db, body):
    """Premissas reais do motor e cobertura observada; não roda backtest nem grava snapshot."""
    from dataclasses import asdict
    from mt5_extracao.strategies import get_strategy, research
    from mt5_extracao.strategies.super_atr_cross import resolve_backtest
    from mt5_extracao import data_quality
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
    window=_window_coverage(db,symbol,source,start,end)
    sample=db.load_ohlcv(symbol,source.label,start,end,limit=2000) if window["rows"] else None
    checked=len(sample) if sample is not None else 0
    quality=data_quality.check_quality(sample,bar_minutes=1440) if checked else {}
    structural_ok=bool(checked) and not data_quality.blocks_price_analysis(quality)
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
    if checked != window["rows"]:
        limits.append("Estrutura verificada apenas na amostra final de até 2.000 barras; a captura de execução confere o conjunto.")
    if not structural_ok and checked:
        limits.append("Preços ou cronologia incompatíveis à leitura OHLC na amostra; confira a qualidade.")
    spec=db.get_symbol_spec(symbol)
    limits.append("Especificação atual encontrada; vigência histórica será conferida na fotografia." if spec else
                  "Especificação ausente; valores em dinheiro e lotes podem ser aproximados.")
    config_used=research.backtest_config(config)
    return _jsonable({"symbol":symbol,"timeframe":tf.name,"source":source.name,"strategy":strategy.key,
        "requested":{"start":body.get("date_from") or None,"end":body.get("date_to") or None},
        "coverage":window,"quality":{"checked":checked,"structural_ok":structural_ok,"complete":checked==window["rows"],
                                     "eligible_rows":checked if structural_ok else None,"session_verified":False},
        "warmup":{"method_reference":minimum,"indicator_minimum":indicator_warmup},
        "reference_timeframes":list(strategy.info.timeframes),"params":strategy.params,
        "modified":{k:v for k,v in strategy.params.items() if strategy.default_params.get(k)!=v},
        "motor":"Python · signals/backtester · barras fechadas e próximo open",
        "costs":asdict(config_used),"spread_profile_present":bool(spec and spec.get("spread_profile")),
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
            result = run_backtest(df, strategy, spec, research.backtest_config(config), check=guard.check)
            return _strategy_result(result, df, spec, strategy, symbol, tf, source_tf)

        robot = SimpleNamespace(key="python:" + strategy.key, kind=catalog.PYTHON,
                                backtest_source_timeframe=source_tf.name, timeframes=[tf.name])
        request = {k: body[k] for k in ("strategy", "symbol", "timeframe", "params", "date_from", "date_to", "coverage_review") if k in body}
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
        notes.append("Especificação ausente: valores em dinheiro e lotes são aproximados. Rode 'mt5x specs'.")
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
        items = catalog.load_catalog(ctx.config, db)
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
            raise StudyError("tester_no_mt5_extracao", "Robôs MQL5 rodam no Strategy Tester, que segue no MT5 Extração: "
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
        from sqlalchemy import inspect,text
        from mt5_extracao.strategies import get_strategy
        from mt5_extracao.strategies.super_atr_cross import resolve_backtest
        known=set()
        if inspect(ctx.db.engine).has_table("_robot_runs"):
            with ctx.db.engine.connect() as conn:
                known={tuple(row) for row in conn.execute(text("SELECT DISTINCT robot_key,symbol,timeframe FROM _robot_runs"))}
        windows, details = {}, []
        for r in matrix:
            key=r["symbol"],r["source"]
            if key not in windows:
                windows[key]=_window_coverage(ctx.db,r["symbol"],_tf(r["source"]),start,end)
            window=windows[key]
            reason=None
            try:
                resolve_backtest(get_strategy(r["robot"].split(":",1)[-1]),_tf(r["target"]))
            except ValueError as error:reason=str(error)
            details.append({"robot":r["robot"],"symbol":r["symbol"],"target":r["target"],"window":window,
                            "tested_before":(r["robot"],r["symbol"],r["target"]) in known,
                            "incompatible":reason,"missing":not bool(window["rows"])})
        return {"request": request, "matrix": matrix, "time_basis": getattr(ctx.db, "time_basis", "broker"),
                "quality": {r["coverage"]["key"]: quality.get(r["coverage"]["key"]) for r in matrix if r["coverage"]},
                "details":details}

    def submit(self, ctx, body, *, recovery_id=None, controls=None) -> dict:
        from mt5_extracao.robots.budget import Budget
        robots, symbols, tfs, start, end, request = self._selection(ctx, body)
        db = ctx.db
        total = len(robots) * len(symbols) * len(tfs)
        if "matrix" in body and body["matrix"] != self._matrix(db, robots, symbols, tfs):
            raise StudyError("cobertura_alterada", "A base ou o robô mudou. Revise o lote novamente.", 409)
        with self._lock:
            if any(j["state"] in ("na_fila", "executando") for j in self._jobs.values()):
                raise StudyError("lote_em_andamento", "Já há um lote de backtests em andamento; aguarde ou cancele-o.", 409)
            budget = Budget(db, ctx.config, batch_id=recovery_id)
            job = {"job_id": secrets.token_hex(8), "state": "na_fila", "stage": "na_fila", "request": request,
                   "created": time.monotonic(), "budget": budget, "batch_id": budget.batch_id, "current": 0,
                   "total": total, "lines": [], "result": None, "error": None}
            job["controls"] = controls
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

        watch = ctx.backtest_monitor.add("Lote", [(r.key, s, t.name) for r in robots for t in tfs for s in symbols])

        from .backtest_resume import Resume
        watch.recovery = Resume(ctx.db, "batch", job["request"], job["controls"])

        def progress(item):
            job["batch_id"] = budget.batch_id
            watch.finish((item["robot"], item["symbol"], item["timeframe"]), item["run"],
                         reused=item["skipped"], interrupted=item.get("status") == "interrupted")
            job["current"] += 1
            head = f"{names[item['robot']]} {item['symbol']} {item['timeframe']}"
            if item["run"] is None:
                line = f"{head}: não testado: {item['error']}"
            else:
                m = item["run"]["metrics"]
                line = f"{head}: {m['trades']} operações" + (" (pulado: já testado)" if item["skipped"] else "")
            job["stage"] = line
            job["lines"].append(line)

        try:
            results = backtest.run_batch(ctx.db, ctx.config, robots, symbols, tfs, start, end, None,
                                         resume=job["request"]["resume"], progress=progress, budget=budget, watch=watch,
                                         batch_id=budget.batch_id if budget.explicit_id else None)
            failed = [r for r in results if r["run"] is None]
            skipped = sum(1 for r in results if r["skipped"])
            partial = bool(budget.reason) or len(results) < job["total"]
            # Mesmo objeto de `robots backtest <r1,r2> --symbols --tfs --json` (data).
            job["result"] = _jsonable(dict(
                batch=[{**{k: r[k] for k in ("robot", "symbol", "timeframe", "error", "skipped")},
                        "reuse_basis": r.get("reuse_basis", ""),
                        "run": {k: v for k, v in r["run"].items() if k not in ("trades", "equity")} if r["run"] else None}
                       for r in results],
                summary={"total": job["total"], "tested": len(results) - len(failed) - skipped, "skipped": skipped,
                         "failed": len(failed)},
                batch_id=budget.batch_id, batch_status="interrupted" if partial else "failed" if failed else "completed",
                reason=budget.reason, remaining=job["total"] - sum(r["run"] is not None for r in results),
                resources=budget.measurements))
            job["state"] = "cancelado" if job.get("canceled") and partial else "concluido"
            if job["state"] == "cancelado":
                job["error"] = {"state": "cancelado", "message": budget.reason or "Lote cancelado."}
        except Exception as error:                       # falha inesperada não derruba a API
            log.exception("Lote de backtests falhou")
            job.update(state="erro", error={"state": "falha", "message": str(error)})
        finally:
            watch.end()
        job["elapsed_s"] = round(time.monotonic() - started, 3)
        job["stage"] = job["state"]
        summary = (job["result"] or {}).get("summary") or {}
        ctx.events.add("backtest", f"Lote {job['batch_id'][:12]}: {job['state']} ({summary.get('tested', 0)} testado(s), "
                                   f"{summary.get('skipped', 0)} pulado(s), {summary.get('failed', 0)} sem teste; "
                                   f"{job['elapsed_s']} s).", "WARNING" if job["state"] == "erro" else "INFO")

    def get(self, job_id: str) -> Optional[dict]:
        with self._lock:
            return self._jobs.get(job_id)

    def items(self) -> list:
        with self._lock:
            return list(self._jobs.values())

    def cancel(self, job_id: str) -> Optional[dict]:
        job = self.get(job_id)
        if job is not None and job["state"] in ("na_fila", "executando"):
            job["canceled"] = True
            job["budget"].cancel()
        return job

    @staticmethod
    def public(job: dict) -> dict:
        data = {k: job.get(k) for k in ("job_id", "state", "stage", "request", "batch_id", "current", "total",
                                        "elapsed_s", "error")}
        data["lines"] = list(job["lines"])
        if job["state"] in ("concluido", "cancelado"):
            data["result"] = job["result"]
        return data
