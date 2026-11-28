"""Prévia e reabertura dos checkpoints de pesquisa de Minha base."""
from sqlalchemy import inspect, text

from mt5_extracao.bootstrap.paths import MT5_TERMINAL_EXE
from mt5_extracao.process_owner import is_alive
from . import budget, catalog, mt5_tools, runner


CONTEXT = {"workflow": "inventory_campaign"}


def _options(sources):
    return dict(context=CONTEXT, private_native=True, review_eligibility=True, aggregate_sources=sources)


def prepare(db, config, pairs):
    """Congela os dados para que a confirmação execute a grade que foi conferida."""
    jobs, sources = [], {}
    for robot, series in pairs:
        symbol, timeframe = series["symbol"], series["timeframe"]
        jobs.append((robot, symbol, timeframe))
        if "aggregate_from" in series:
            sources[budget.job_key(robot.key, symbol, timeframe)] = series["aggregate_from"]
    if not jobs:
        raise ValueError("Escolha ao menos um ativo com dados e um robô.")
    control = budget.Budget(db, config)
    control.prepare(jobs, claim=False, **_options(sources))
    return control.batch_id


def recent(db):
    if not inspect(db.engine).has_table("_robot_batch_queue"):
        return []
    with db.engine.connect() as conn:
        return [dict(row) for row in conn.execute(text(
            "SELECT batch_id, updated_at FROM _robot_batch_queue WHERE plan_json LIKE :marker "
            "ORDER BY updated_at DESC, batch_id DESC LIMIT 25"),
            {"marker": '%"workflow":"inventory_campaign"%'}).mappings()]


def _checkpoint(db, batch_id):
    saved = budget.checkpoint(db, batch_id)
    if saved is None or saved["plan"].get("context") != CONTEXT:
        raise ValueError("Campanha não encontrada nesta base.")
    return saved


def _native_environment(config, account, offline):
    if offline:
        return "Modo offline. Reabra o aplicativo conectado à conta DEMO para usar o Strategy Tester."
    if not account or not account.get("demo") or not account.get("server") or not account.get("login"):
        return "Conecte uma conta DEMO ao MT5 para executar este Expert."
    try:
        install = mt5_tools.install_dir(config)
        mt5_tools.find_metaeditor(config)
    except OSError as error:
        return str(error)
    if not (install / MT5_TERMINAL_EXE).is_file() or mt5_tools.common_files_dir(config) is None:
        return "Terminal ou pasta comum do MT5 indisponível. Confira a instalação e reabra a campanha."
    return ""


def review(db, config, batch_id, robots, account, *, offline=False):
    saved = _checkpoint(db, batch_id)
    history = {row["job_key"]: row for row in saved["jobs"]}
    jobs = saved["plan"]["jobs"]
    keys = {entry["robot"] for entry in jobs}
    by_key = {robot.key: robot for robot in robots if robot.key in keys}
    missing = keys - by_key.keys()
    owner = saved["owner"]
    active = bool(owner and is_alive(owner))
    native_reason = (_native_environment(config, account, offline)
                     if any(entry["kind"] == catalog.MQL5 and not entry.get("preparation_error") for entry in jobs) else "")
    rows = []
    for entry in jobs:
        prior = history.get(entry["key"], {})
        last_status = prior.get("status")
        last_reason = prior["history"][-1]["reason"] if prior else ""
        name = by_key[entry["robot"]].name if entry["robot"] in by_key else entry["robot"]
        reason = entry.get("preparation_error") or (native_reason if entry["kind"] == catalog.MQL5 else "")
        if last_status == "completed":
            state, reason = "Concluído", ""
        elif last_status == "running" and active:
            state, reason = "Em execução", ""
        elif missing:
            state, reason = "Bloqueado", "Catálogo diferente do plano. Restaure os robôs da campanha ou prepare uma nova."
        elif reason:
            state = "Bloqueado"
        elif last_status == "failed":
            state, reason = "Falhou", last_reason
        else:
            state = "Pendente" if last_status or saved["status"] != "pending" else "Elegível"
            reason = last_reason
        rows.append(dict(entry, name=name, state=state, reason=reason))
    return dict(rows=rows, active=active, reason=saved["reason"])


def executor(db, config, batch_id, entries, robots, read_account, *, offline, on_event):
    by_key = {robot.key: robot for robot in robots}
    jobs, sources = [], {}
    for entry in entries:
        robot = by_key.get(entry["robot"])
        if robot is None:
            raise ValueError("O catálogo mudou. Restaure o robô da campanha ou prepare uma nova.")
        jobs.append(runner.Job(robot, entry["symbol"], entry["timeframe"]))
        if "aggregate_from" in entry:
            sources[entry["key"]] = entry["aggregate_from"]
    native_blocked = None

    def blocker(job, account):
        nonlocal native_blocked
        if job.robot.kind != catalog.MQL5:
            return ""
        if native_blocked is None:
            native_blocked = _native_environment(config, account, offline)
        return native_blocked

    limits = runner.limits_from_config(config)
    limits["max_workers"] = 1
    return runner.BatchRunner(db, config, jobs, batch_id=batch_id, native_account=read_account,
                              governor=runner.ResourceGovernor(**limits), block_reason=blocker, on_event=on_event,
                              prepare_options=dict(_options(sources), require_checkpoint=True))
