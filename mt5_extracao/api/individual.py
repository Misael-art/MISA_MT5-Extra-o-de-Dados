"""Plano individual do Plus. O próprio Budget congela a série e arbitra a retomada."""
import json
import logging
from datetime import datetime, timezone
from threading import Lock, Thread
from uuid import uuid4

from sqlalchemy import inspect, text

from mt5_extracao.backtest_progress import current, Stopped
from mt5_extracao.robots import budget, store
from .backtest_resume import Resume
from .studies import StudyError

log = logging.getLogger(__name__)
_TABLE = "_plus_individual_results"
_SCHEMA = """CREATE TABLE IF NOT EXISTS _plus_individual_results (
    id TEXT PRIMARY KEY, created TEXT NOT NULL, summary_json TEXT NOT NULL, result_json TEXT NOT NULL)"""
_CREATE = Lock()


def _saved(db, ident):
    if not inspect(db.engine).has_table(_TABLE):
        return None
    with db.engine.connect() as conn:
        raw = conn.execute(text("SELECT result_json FROM _plus_individual_results WHERE id=:id"),
                           {"id": ident}).scalar()
    return json.loads(raw) if raw else None


def history(db, offset=0):
    if not inspect(db.engine).has_table(_TABLE):
        return {"items": [], "more": False}
    with db.engine.connect() as conn:
        rows = conn.execute(text("SELECT summary_json FROM _plus_individual_results "
                                 "ORDER BY created DESC,id DESC LIMIT 21 OFFSET :n"), {"n": offset}).scalars().all()
    return {"items": [json.loads(row) for row in rows[:20]], "more": len(rows) > 20}


def _publish(db, guard, kind, key, response, manifest):
    data = response["run"] if kind == "robot" else response
    metrics = data["metrics"]
    now = datetime.now(timezone.utc).isoformat()
    summary = dict(id=guard.batch_id, created=now, kind=kind, name=key, symbol=data["symbol"],
                   timeframe=data["timeframe"], manifest=manifest,
                   metrics={k: metrics.get(k) for k in ("trades", "net_profit", "win_rate", "profit_factor",
                                                         "profit_factor_status", "max_drawdown_pct", "currency")})
    # O robô já está no repositório canônico. Guardar apenas a referência, sem duplicar seu livro.
    result = {"robot_run_id": data["run_id"]} if kind == "robot" else response
    payload = json.dumps(result, allow_nan=False, ensure_ascii=False, separators=(",", ":"))
    guard.check(reserve_bytes=len(payload.encode()))
    with db.engine.begin() as conn:
        conn.execute(text("INSERT INTO _plus_individual_results (id,created,summary_json,result_json) "
                          "VALUES (:id,:created,:summary,:payload)"),
                     dict(id=guard.batch_id, created=now, summary=json.dumps(summary, allow_nan=False), payload=payload))


def read(db, ident):
    data = _saved(db, ident)
    if data and "robot_run_id" in data:
        from .robots_view import _run_view, _jsonable
        runs = store.load_runs(db, run_id=data["robot_run_id"])
        if not runs:
            raise StudyError("resultado_ausente", "O resultado do robô precisa ser restaurado.", 409)
        return _jsonable({"run": _run_view(runs[0])})
    return data


def execute(config, db, kind, robot, symbol, tf, start, end, body, calculate):
    """Conserva o contrato síncrono e o mesmo motor para a tela e o cliente local."""
    row = current()
    watch = row.watch if row else None
    recovery = watch.restart if watch else None
    if recovery:
        saved, modes = recovery
        if kind == "robot":
            start = datetime.fromisoformat(saved["start"]) if saved["start"] else None
    else:
        modes = None
    request = dict(key=robot.key, body=body, start=start.isoformat() if start else None)
    if recovery and request != saved:
        raise ValueError("Pedido diferente da revisão salva.")
    guard = budget.Budget(db, config, batch_id=watch.ident if watch else None)
    if recovery and not budget.checkpoint(db, guard.batch_id):
        raise ValueError("Plano original indisponível.")
    failed = True
    try:
        entry, = guard.prepare([(robot, symbol, tf.name)], start=start, end=end,
                               context=dict(workflow="plus-individual-v1", kind=kind, request=request))
        if entry.get("preparation_error"):
            if kind == "strategy" and not recovery:
                from mt5_extracao import timeframes
                from mt5_extracao.strategies import research
                source = timeframes.parse(robot.backtest_source_timeframe)
                if db.load_ohlcv(symbol, source.label, start, end, limit=1).empty:
                    raise StudyError("sem_dados", research.missing_message([symbol], source), 404)
            raise ValueError(entry["preparation_error"])
        with _CREATE, db.engine.begin() as conn:
            conn.execute(text(_SCHEMA))
        if watch:
            watch.recovery = Resume(db, kind, request, modes)
            watch.prepared(guard)
        # Se o processo saiu logo após publicar, devolver o resultado e encerrar o plano.
        existing = read(db, guard.batch_id) if recovery else None
        if existing is not None:
            failed = False
            return existing
        if row:
            row.check()
        prior = guard.recovered(entry["key"]) if recovery and kind == "robot" else None
        control = guard.admit(entry["key"]) if kind == "robot" and prior is None else None
        result = calculate(entry["data_manifest_id"], control, prior, guard, start)
        if row:
            row.seal()
        _publish(db, guard, kind, robot.key, result, entry["data_manifest_id"])
        failed = False
        return result
    except Stopped:
        guard.cancel("Backtest individual interrompido pelo operador.")
        raise
    except budget.Interrupted as exc:
        raise StudyError("limite", str(exc), 409) from exc
    finally:
        guard.finish(failed=failed)


class Individuals:
    """Desacopla a requisição da janela do cálculo Python. Um executor por caminho."""
    def __init__(self):
        self.lock = Lock()
        self.active = {}
        self.errors = {}

    def submit(self, kind, function, *, ident=None):
        ident = ident or uuid4().hex
        with self.lock:
            if kind in self.active:
                raise ValueError("Já existe um teste individual em andamento nessa área.")
            self.active[kind] = ident

        def run():
            error = None
            try:
                result = function(ident)
                if not isinstance(result, dict):
                    data = json.loads(result.body)
                    error = data.get("message") or data.get("error") or "Teste recusado."
            except Stopped:
                error = "Teste interrompido."
            except Exception:
                log.exception("Falha no teste individual")
                error = "Falha no teste individual. Confira a revisão da base e a atividade."
            finally:
                with self.lock:
                    self.active.pop(kind, None)
                    if error:
                        self.errors[ident] = error
                        if len(self.errors) > 50:
                            self.errors.pop(next(iter(self.errors)))
        try:
            Thread(target=run, name="mt5p-individual-" + kind, daemon=True).start()
        except RuntimeError:
            with self.lock:
                self.active.pop(kind, None)
            raise
        return {"id": ident}

    def status(self, ident):
        with self.lock:
            if ident in self.active.values():
                return {"state": "running"}
            if ident in self.errors:
                return {"state": "failed", "error": self.errors[ident]}


def register_strategy(db, config, ident, *, check):
    """Publica só após reproduzir a decisão salva. O checkpoint fixa um único ID de livro."""
    from mt5_extracao import timeframes
    from mt5_extracao.robots import catalog, backtest
    from mt5_extracao.experiments.schema import digest
    data = _saved(db, ident)
    view = (data or {}).get("view") or {}
    identity = view.get("execution_identity") or {}
    if (view.get("individual_id") != ident or not identity.get("cache_eligible")
            or not view.get("execution_receipt") or view.get("data_manifest_id") != identity["data_manifest_id"]):
        raise ValueError("Resultado sem recibo reproduzível. Refaça a execução individual.")
    robot = catalog.get_robot(catalog.python_robots(config), "python:" + data["strategy"])
    tf, symbol = timeframes.parse(data["timeframe"]), data["symbol"]
    key = budget.job_key(robot.key, symbol, tf)
    batch_id = digest(dict(workflow="register-strategy-v1", individual=ident))[:32]

    def compare(job_key, run):
        check()
        m = run["metrics"]
        if (job_key != key or m["execution_identity"] != identity
                or m["execution_receipt"] != view["execution_receipt"]
                or m["method"] != view["method"] or m["financial_evidence"] != view["evidence"]
                or run["params"] != data["params"] or run["bars"] != data["bars"]
                or any(m.get(k) != data["metrics"].get(k) for k in ("trades", "net_profit", "entry_vetoes"))):
            raise ValueError("O resultado não reproduz a simulação individual. Confira versão, série e ajustes.")

    guard = budget.Budget(db, config, batch_id=batch_id, validate_run=compare, check_cancel=check)
    failed = True
    try:
        entry, = guard.prepare([(robot, symbol, tf.name)], manifest_ids={key: view["data_manifest_id"]},
                               context=dict(workflow="plus-register-v1", individual=ident, identity=identity))
        if entry.get("preparation_error"):
            raise ValueError(entry["preparation_error"])
        run = guard.recovered(key)
        if run is None:
            run = backtest.run_python(db, config, robot, symbol, tf.name, params=data["params"],
                                      control=guard.admit(key), data_manifest_id=entry["data_manifest_id"],
                                      exploratory=view["exploratory"], reviewed_content=identity.get("reviewed_content"))
        else:
            compare(key, run)
        failed = False
        return {"run_id": run["run_id"], "individual_id": ident}
    finally:
        guard.finish(failed=failed)
