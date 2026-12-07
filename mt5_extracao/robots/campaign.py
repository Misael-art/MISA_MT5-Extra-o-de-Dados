"""Prévia e reabertura dos checkpoints de pesquisa de Minha base."""
import json

from sqlalchemy import inspect, text

from mt5_extracao.bootstrap.paths import MT5_TERMINAL_EXE
from mt5_extracao.process_owner import is_alive
from . import budget, catalog, mt5_tools, runner


CONTEXT = {"workflow": "inventory_campaign"}


def _options(sources, same_native_window, preset=None):
    context = dict(CONTEXT, same_native_window=True) if same_native_window else CONTEXT
    options = dict(context=context, private_native=True, review_eligibility=True, aggregate_sources=sources,
                   same_native_window=same_native_window)
    # Sem preset, a assinatura permanece a das campanhas já gravadas.
    if preset is not None:
        options["preset"] = preset
    return options


def prepare(db, config, pairs, *, read_broker_calendar=None, same_native_window=False, preset=None, batch_id=None,
            native_reference=None):
    """Congela os dados para que a confirmação execute a grade que foi conferida."""
    jobs, sources = [], {}
    for robot, series in pairs:
        if not catalog.batch_eligible(robot.key):
            continue
        symbol, timeframe = series["symbol"], series["timeframe"]
        jobs.append((robot, symbol, timeframe))
        if "aggregate_from" in series:
            sources[budget.job_key(robot.key, symbol, timeframe)] = series["aggregate_from"]
    if not jobs:
        raise ValueError("Escolha ao menos um ativo com dados e um robô.")
    control = budget.Budget(db, config, batch_id=batch_id)
    control.prepare(jobs, claim=False, read_broker_calendar=read_broker_calendar, native_reference=native_reference,
                    **_options(sources, same_native_window, preset))
    return control.batch_id


def recent(db, *, symbol=None):
    if not inspect(db.engine).has_table("_robot_batch_queue"):
        return []
    selection = "batch_id, updated_at"
    order = "FROM _robot_batch_queue WHERE plan_json LIKE :marker ORDER BY updated_at DESC, batch_id DESC"
    marker = {"marker": '%"workflow":"inventory_campaign"%'}
    with db.engine.connect() as conn:
        if symbol is None:
            return [dict(row) for row in conn.execute(text(f"SELECT {selection} {order} LIMIT 25"), marker).mappings()]
        rows = []
        for row in conn.execute(text(f"SELECT {selection}, plan_json {order}"), marker).mappings():
            entries = json.loads(row["plan_json"])["jobs"]
            if any(entry["symbol"] == symbol and catalog.batch_eligible(entry["robot"]) for entry in entries):
                rows.append({name: row[name] for name in ("batch_id", "updated_at")})
            if len(rows) == 25:
                break
        return rows


def _checkpoint(db, batch_id):
    saved = budget.checkpoint(db, batch_id)
    if saved is None or saved["plan"].get("context") not in (CONTEXT, dict(CONTEXT, same_native_window=True)):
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


def _broker_servers(entries):
    return {entry["symbol"]: entry["broker_calendar"]["server"] for entry in entries if "broker_calendar" in entry}


def _broker_mismatch(servers, symbol, account):
    server = servers.get(symbol)
    if server and account is not None and account.get("server") != server:
        return f"A cobertura foi conferida em {server}. Conecte a mesma corretora para retomar."
    return ""


def review(db, config, batch_id, robots, account, *, offline=False):
    saved = _checkpoint(db, batch_id)
    history = {row["job_key"]: row for row in saved["jobs"]}
    jobs = saved["plan"]["jobs"]
    common_window = saved["plan"]["context"].get("same_native_window", False)
    servers = _broker_servers(jobs)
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
        reason = entry.get("preparation_error")
        if not reason and entry["kind"] == catalog.MQL5:
            reason = native_reason or _broker_mismatch(servers, entry["symbol"], account)
        if not catalog.batch_eligible(entry["robot"]):
            state, reason = "Bloqueado", catalog.MANUAL_BATCH_REASON
        elif last_status == "completed":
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
        rows.append(dict(entry, name=name, state=state, reason=reason, same_native_window=common_window,
                         checkpoint_status=last_status, checkpoint_reason=last_reason))
    window = next(((entry["start"], entry["end"]) for entry in jobs if entry["kind"] == catalog.MQL5
                   and not entry.get("preparation_error")), None) if common_window else None
    return dict(rows=rows, active=active, reason=saved["reason"], window=window)


def executor(db, config, batch_id, entries, robots, read_account, *, offline, on_event, run_keys=None):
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
    servers = _broker_servers(entries)
    same_native_window = any(entry.get("same_native_window") for entry in entries)

    def blocker(job, account):
        nonlocal native_blocked
        if run_keys is not None and budget.job_key(job.robot.key, job.symbol, job.timeframe) not in run_keys:
            return "Série fora da seleção de pendentes desta chamada."
        if job.robot.kind != catalog.MQL5:
            return ""
        if native_blocked is None:
            native_blocked = _native_environment(config, account, offline)
        return native_blocked or _broker_mismatch(servers, job.symbol, account)

    execution = next((entry["execution"] for entry in entries if entry.get("execution")), {})
    preset = execution.get("preset")
    limits = runner.limits_from_config(config)
    limits["max_workers"] = 1
    native_reference = _checkpoint(db, batch_id)["plan"].get("native_reference")
    options = dict(_options(sources, same_native_window, preset), require_checkpoint=True)
    if native_reference is not None:
        options["native_reference"] = native_reference
    return runner.BatchRunner(db, config, jobs, batch_id=batch_id, native_account=read_account,
                              governor=runner.ResourceGovernor(**limits), block_reason=blocker, on_event=on_event,
                              prepare_options=options)
