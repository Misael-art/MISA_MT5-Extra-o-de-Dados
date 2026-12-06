"""Matriz completa da campanha: ativo × timeframe × Expert × entrada × saída × parâmetros × filtros.

    manifest = campaign_matrix.preview(db, config, robots)        # prévia congelada, sem efeitos
    matrix_id = campaign_matrix.materialize(db, config, robots, manifest, read_broker_calendar=...)
    summary = campaign_matrix.run(db, config, matrix_id, robots, read_account)   # pendentes, um worker
    status = campaign_matrix.status(db, config, matrix_id, robots, account)

Cada combinação vira uma revisão de preset e um lote do mecanismo existente de Minha base
(`campaign.prepare`/`campaign.executor`), com checkpoint por série. A grade finita de
parâmetros é a oficial da bateria (±20% em `tunable`, um parâmetro por vez). Uma opção
sem grade aprovada fica pendente com o parâmetro e a definição necessária.
"""
from collections import Counter
from datetime import datetime, timezone
import hashlib
import itertools
import json
import math

from sqlalchemy import inspect, text

from mt5_extracao import resample, timeframes
from . import battery, campaign, catalog, controls, input_presets, operational_methods as methods, store

SCHEMA = "mt5x-campaign-matrix/1"
TABLE = "_campaign_matrices"
GRID = dict(source="bateria ±20% (battery.deep_plan)", variation=battery.VARIATION,
            rule="um parâmetro de tunable por vez, sobre cada combinação categórica")
COMPLETED, PENDING, FAILED, INELIGIBLE, REUSED = "concluído", "pendente", "falhou", "inelegível", "reaproveitado"


def _json(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"), default=str)


def _digest(value, size=12):
    return hashlib.sha256(_json(value).encode()).hexdigest()[:size]


def series(db):
    """Séries com barras e alvos deriváveis com fidelidade a partir delas (resample oficial)."""
    inventory = [item for item in db.data_inventory() if item["rows"]]
    return resample.backtest_series(inventory, inventory)


def _expert_reason(robot):
    from ..presets import NATIVE_PRESET_KEYS
    if not catalog.batch_eligible(robot.key):
        return catalog.MANUAL_BATCH_REASON
    if robot.kind != catalog.MQL5:
        return "Estratégia Python: a campanha do Strategy Tester cobre Experts MQL5."
    from . import agent_profile
    if agent_profile.declared(robot):
        if not agent_profile.ready(robot):
            return "Perfil sem adaptador instalado."
        return ""
    if robot.key in NATIVE_PRESET_KEYS:
        return "Este Expert exige um pacote de preset revisado na aba Robôs."
    if not robot.has_source:
        return "Fonte indisponível para conferir e observar a sessão privada."
    profile = methods.profile(robot)
    if profile.engine != "HDK_StrategyRobot":
        return methods.NO_STRATEGY
    return ""


def _number(value):
    try:
        number = float(str(value).replace(",", "."))
    except ValueError:
        return None
    return number if math.isfinite(number) else None


def combinations(robot):
    """Combinações executáveis, exclusões categóricas e coberturas pendentes de definição."""
    profile = methods.profile(robot)
    defaults = {item.name: str(item.default) for item in robot.inputs}
    optional = [m for m in profile.slot(methods.EXIT) if m.optional]
    excluded, pending, result = [], [], []
    for method in profile.slot(methods.ENTRY):
        if method.status != methods.AVAILABLE:
            excluded.append(dict(dimension="entrada", option=method.key, label=method.label, reason=method.reason))
    for method in profile.slot(methods.EXIT):
        if method.status == methods.UNAVAILABLE:
            excluded.append(dict(dimension="saída/proteção", option=method.key, label=method.label, reason=method.reason))
    for method in profile.research:
        excluded.append(dict(dimension="pesquisa", option=method.key, label=method.label, reason=method.reason,
                             research=True))
    pending.append(dict(dimension="filtro", option="entry_calendar", label=methods.LABELS["entry_calendar"],
                        parameters=["faixas de horário", "dias da semana", "dias do mês"],
                        reason="Não há grade aprovada de janelas do calendário; defina as faixas e os dias a testar. "
                               "As combinações com o filtro desligado seguem na matriz."))
    tunable = [name for name in (robot.manifest or {}).get("tunable") or [] if name in defaults]
    entry = next(m.key for m in profile.slot(methods.ENTRY) if m.status == methods.AVAILABLE)
    for states in itertools.product((True, False), repeat=len(optional)):
        exits = {m.key: state for m, state in zip(optional, states)}
        exits.update({m.key: True for m in profile.slot(methods.EXIT) if m.status == methods.FIXED})
        selection = dict(version=methods.VERSION, entry=entry, exits=exits, filters={"entry_calendar": False})
        base = dict(defaults)
        missing = [m for m in optional if exits[m.key] and (_number(base[m.toggle]) or 0) <= 0]
        if missing:
            for method in missing:
                pending.append(dict(dimension="saída/proteção", option=method.key, label=method.label,
                                    parameters=[method.toggle],
                                    reason=f"{method.toggle} vale {base[method.toggle]} no código (desligado) e não há "
                                           "valor aprovado para ligar o método; informe o valor ou a grade."))
            continue
        base = methods.apply(robot, selection, base)
        problems = methods.validate(robot, selection, base)
        if problems:
            excluded.append(dict(dimension="combinação", option=methods.describe(robot, selection),
                                 label=methods.describe(robot, selection), reason=" ".join(problems)))
            continue
        off = {m.toggle for m in optional if not exits[m.key]}
        variations = [("", {})]
        for name in tunable:
            if name in off:
                continue
            number = _number(base[name])
            if number is None:
                continue
            for factor in (1 - battery.VARIATION, 1 + battery.VARIATION):
                value = battery._format(number * factor, base[name])
                if value != battery._format(number, base[name]):
                    variations.append((f"{name}={value}", {name: value}))
        for label, override in variations:
            values = dict(base, **override)
            if methods.validate(robot, selection, values):
                excluded.append(dict(dimension="parâmetros", option=label, label=label,
                                     reason=" ".join(methods.validate(robot, selection, values))))
                continue
            changed = {k: v for k, v in values.items() if v != defaults[k]}
            switches = [f"{methods.LABELS[m.key].split(' (')[0].lower()} {'on' if exits[m.key] else 'off'}"
                        for m in optional]
            description = " · ".join(filter(None, (*switches, label))) or "padrão do código"
            revision = methods.revision(selection, changed)
            result.append(dict(id=revision, robot=robot.key, entry=entry, exits=exits,
                               filters=selection["filters"], values=changed, variation=label or "base",
                               description=description, default=not changed,
                               preset=None if not changed else f"Matriz {revision[:8]} · {description}"[:80]))
    return result, excluded, pending


def preview(db, config, robots, *, symbols=None):
    """Prévia congelada da matriz completa; não grava presets nem lotes."""
    from . import mt5_tools
    grid = [item for item in series(db) if symbols is None or item["symbol"] in symbols]
    natives = [item for item in grid if timeframes.parse(item["timeframe"]) is not None]
    local = [item for item in grid if timeframes.parse(item["timeframe"]) is None]
    experts, combos, excluded, pending = [], [], [], []
    for robot in sorted(robots, key=lambda r: r.key):
        if robot.kind != catalog.MQL5:
            continue
        reason = _expert_reason(robot)
        experts.append(dict(robot=robot.key, name=robot.name, eligible=not reason, reason=reason,
                            fingerprint=catalog.fingerprint(robot) if robot.has_source else "",
                            profile=methods.profile(robot).to_dict()))
        if reason:
            continue
        items, out, waiting = combinations(robot)
        combos += items
        excluded += [dict(row, robot=robot.key) for row in out]
        pending += [dict(row, robot=robot.key) for row in waiting]
    symbols = sorted({item["symbol"] for item in natives})
    per_series = len(combos)
    manifest = dict(
        schema=SCHEMA, created_at=datetime.now(timezone.utc).isoformat(), symbols=symbols,
        series=[dict(symbol=item["symbol"], timeframe=timeframes.parse_local(item["timeframe"]).name,
                     aggregate_from=item.get("aggregate_from")) for item in natives],
        local_only=dict(count=len(local), reason="Timeframe local sem período nativo no Strategy Tester."),
        experts=experts, combinations=combos, excluded=excluded, pending=pending, grid=GRID,
        tester=dict(model=mt5_tools.tester_model(config), deposit=float(config.get("STRATEGY", "initial_equity",
                                                                                   fallback="100000")),
                    same_native_window=True),
        planned=per_series * len(natives), manual_panel_excluded=catalog.MANUAL_PANEL)
    manifest["signature"] = _digest({k: v for k, v in manifest.items() if k != "created_at"}, 64)
    return manifest


def _schema(db):
    with db.engine.begin() as conn:
        conn.execute(text(f"CREATE TABLE IF NOT EXISTS {TABLE} (matrix_id TEXT PRIMARY KEY, signature TEXT NOT NULL, "
                          "manifest_json TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL)"))


def load(db, matrix_id):
    if not inspect(db.engine).has_table(TABLE):
        raise ValueError("Nenhuma matriz de campanha gravada nesta base.")
    with db.engine.connect() as conn:
        row = conn.execute(text(f"SELECT manifest_json FROM {TABLE} WHERE matrix_id=:m"), {"m": matrix_id}).fetchone()
    if row is None:
        raise ValueError("Matriz de campanha não encontrada nesta base.")
    return json.loads(row[0])


def recent(db):
    if not inspect(db.engine).has_table(TABLE):
        return []
    with db.engine.connect() as conn:
        return [dict(r) for r in conn.execute(text(f"SELECT matrix_id, created_at, updated_at FROM {TABLE} "
                                                   "ORDER BY updated_at DESC")).mappings()]


def _save(db, matrix_id, manifest):
    now = datetime.now(timezone.utc).isoformat()
    with db.engine.begin() as conn:
        conn.execute(text(f"INSERT INTO {TABLE} (matrix_id, signature, manifest_json, created_at, updated_at) "
                          "VALUES (:m,:s,:j,:n,:n) ON CONFLICT (matrix_id) DO UPDATE SET manifest_json=:j, updated_at=:n"),
                     dict(m=matrix_id, s=manifest["signature"], j=_json(manifest), n=now))


def _ensure_preset(db, robot, combo):
    if combo["preset"] is None:
        return None
    selection = dict(version=methods.VERSION, entry=combo["entry"], exits=combo["exits"], filters=combo["filters"])
    current = robot.presets.get(combo["preset"])
    if current is not None:
        if {k: v for k, v in current.items() if not k.startswith("__")} != combo["values"]:
            raise ValueError(f"O preset {combo['preset']} já existe com outros valores; renomeie-o antes da campanha.")
        return combo["preset"]
    name, payload = input_presets.save(db, robot, combo["preset"], combo["values"], None, selection)
    robot.presets[name] = payload
    return name


def _identity(run):
    metrics = run.get("metrics") or {}
    configuration = metrics.get("tester_configuration") or {}
    received = (run.get("native_inputs") or {}).get("values") or configuration.get("inputs") or {}
    return (run.get("robot_key"), run.get("symbol"), run.get("timeframe"), run.get("source"),
            metrics.get("source_fingerprint"), str(run.get("data_start")), str(run.get("data_end")),
            str(metrics.get("tester_model_code")), _number(metrics.get("initial_equity")),
            bool(metrics.get("cash_reconciled")), "entry_calendar" in metrics), received


def _completed_runs(db):
    """Execuções concluídas por campanhas de Minha base, base do reaproveitamento por identidade."""
    from . import budget
    if not inspect(db.engine).has_table("_robot_batch_queue"):
        return {}
    with db.engine.connect() as conn:
        batches = [row[0] for row in conn.execute(text(
            "SELECT batch_id FROM _robot_batch_queue WHERE plan_json LIKE :marker"),
            {"marker": '%"workflow":"inventory_campaign"%'})]
    owners = {}
    for batch_id in batches:
        saved = budget.checkpoint(db, batch_id)
        owners.update({row["run_id"]: batch_id for row in saved["jobs"] if row["status"] == "completed"})
    run_ids = list(owners)
    found = {}
    for offset in range(0, len(run_ids), 250):
        for run in store.load_runs(db, run_ids=run_ids[offset:offset + 250], summary=True):
            key, received = _identity(run)
            found.setdefault(key, []).append((dict(run, batch_id=owners[run["run_id"]]), received))
    return found


def _reusable(found, robot, combo, symbol, timeframe, window, tester):
    expected = {**{i.name: str(i.default) for i in robot.inputs}, **combo["values"]}
    expected = {name: controls._input_value(robot, item, expected[name])
                for name, item in {i.name: i for i in robot.inputs}.items()}
    export = "InpExportTrades"
    key = (robot.key, symbol, timeframe, "strategy tester", catalog.fingerprint(robot), window[0], window[1],
           str(tester["model"]), float(tester["deposit"]), True, False)
    for run, received in found.get(key, []):
        if received and all(controls._canonical(received.get(name, "")) == controls._canonical(value)
                            for name, value in expected.items() if name != export):
            return dict(run_id=run["run_id"], batch_id=run["batch_id"])
    return None


def budget_key(robot, item):
    from . import budget
    return budget.job_key(robot.key, item["symbol"], item["timeframe"])


def reused_map(manifest):
    """(lote da matriz, chave da série) → (lote original, run_id), para as visões do Laboratório."""
    return {(combo["batch_id"], match["job_key"]): (match["batch_id"], match["run_id"])
            for combo in manifest["combinations"] if combo.get("batch_id")
            for match in (combo.get("reused") or {}).values()}


def batch_ids(manifest):
    return [combo["batch_id"] for combo in manifest["combinations"] if combo.get("batch_id")]


def _window(db, batch_id):
    from . import budget
    jobs = [entry for entry in budget.checkpoint(db, batch_id)["plan"]["jobs"] if not entry.get("preparation_error")]
    windows = {(entry["start"].replace("T", " "), entry["end"].replace("T", " ")) for entry in jobs}
    return next(iter(windows)) if len(windows) == 1 else None


def save_preview(db, manifest):
    """Grava a prévia antes de qualquer execução; o identificador deriva da assinatura."""
    _schema(db)
    matrix_id = manifest["signature"][:16]
    try:
        stored = load(db, matrix_id)
    except ValueError:
        stored = None
    if stored is None:
        _save(db, matrix_id, manifest)
    return matrix_id


def materialize(db, config, robots, manifest=None, *, read_broker_calendar=None, matrix_id=None, check=lambda: None):
    """Grava as revisões de preset e um lote de campanha por combinação; reaproveita por identidade."""
    _schema(db)
    by_key = {robot.key: robot for robot in robots}
    matrix_id = matrix_id or save_preview(db, manifest)
    manifest = load(db, matrix_id)
    found = _completed_runs(db)
    native_series = manifest["series"]
    groups = Counter()
    for combo in manifest["combinations"]:
        check()
        if combo.get("batch_id"):
            continue
        robot = by_key[combo["robot"]]
        preset = _ensure_preset(db, robot, combo)
        pairs = [(robot, dict(symbol=item["symbol"], timeframe=item["timeframe"],
                              **({"aggregate_from": item["aggregate_from"]} if item.get("aggregate_from") else {})))
                 for item in native_series]
        combo["batch_id"] = campaign.prepare(db, config, pairs, read_broker_calendar=read_broker_calendar,
                                             same_native_window=True, preset=preset)
        window = _window(db, combo["batch_id"])
        combo["window"] = list(window) if window else None
        groups[tuple(window) if window else None] += 1
        combo["reused"] = {}
        if window:
            for item in native_series:
                match = _reusable(found, robot, combo, item["symbol"], item["timeframe"], window, manifest["tester"])
                if match:
                    combo["reused"][item["timeframe"]] = dict(match, job_key=budget_key(robot, item))
        _save(db, matrix_id, manifest)
    windows = sorted(groups, key=lambda w: (w is None, w))
    manifest["windows"] = [dict(start=w[0], end=w[1], combinations=groups[w]) if w else
                           dict(start=None, end=None, combinations=groups[w],
                                reason="Sem janela comum válida no lote; veja os motivos por série.")
                           for w in windows]
    manifest["common_window"] = len([w for w in windows if w]) == 1 and None not in groups
    _save(db, matrix_id, manifest)
    return matrix_id


def status(db, config, matrix_id, robots, account, *, offline=False):
    """Estado por combinação e série: concluído, reaproveitado, pendente, falhou ou inelegível, com motivo."""
    manifest = load(db, matrix_id)
    rows, counts = [], Counter()
    for combo in manifest["combinations"]:
        if not combo.get("batch_id"):
            for item in manifest["series"]:
                rows.append(dict(combo=combo["id"], robot=combo["robot"], timeframe=item["timeframe"],
                                 symbol=item["symbol"], state=PENDING, reason="Lote ainda não preparado."))
            continue
        review = campaign.review(db, config, combo["batch_id"], robots, account, offline=offline)
        for row in review["rows"]:
            reused = (combo.get("reused", {}).get(row["timeframe"]) or {}).get("run_id")
            state = {"Concluído": COMPLETED, "Falhou": FAILED}.get(row["state"], PENDING)
            if reused and state != COMPLETED:
                state = REUSED
            if row.get("preparation_error") or not catalog.batch_eligible(row["robot"]):
                state = INELIGIBLE
            rows.append(dict(combo=combo["id"], robot=combo["robot"], symbol=row["symbol"], timeframe=row["timeframe"],
                             preset=combo["preset"], description=combo["description"], batch_id=combo["batch_id"],
                             state=state, reason=row["reason"], reused_run=reused, runnable=row["state"]))
    counts.update(row["state"] for row in rows)
    return dict(matrix_id=matrix_id, planned=len(rows), counts=dict(counts), rows=rows,
                excluded=len(manifest["excluded"]), pending_definitions=manifest["pending"],
                windows=manifest.get("windows"), complete=bool(rows) and all(
                    row["state"] in (COMPLETED, REUSED, INELIGIBLE) for row in rows))


def run(db, config, matrix_id, robots, read_account, *, offline=False, retry_failed=False, max_batches=None,
        on_event=None, check=lambda: None):
    """Executa somente as séries pendentes de cada lote, com um worker, na ordem do manifesto."""
    manifest = load(db, matrix_id)
    runnable = {"Elegível", "Pendente"} | ({"Falhou"} if retry_failed else set())
    done = Counter()
    batches = 0
    for combo in manifest["combinations"]:
        check()
        if not combo.get("batch_id"):
            raise ValueError("Prepare a matriz antes de executar.")
        account = read_account()
        if not offline and not (account and account.get("demo")):
            raise ValueError("Conecte o MT5 a uma conta DEMO para executar a matriz no Strategy Tester.")
        review = campaign.review(db, config, combo["batch_id"], robots, account, offline=offline)
        pending = [row for row in review["rows"] if row["state"] in runnable
                   and row["timeframe"] not in combo.get("reused", {})]
        if not pending:
            continue
        if max_batches is not None and batches >= max_batches:
            break
        batches += 1
        # O lote inteiro mantém a assinatura do checkpoint; o executor pula as séries já concluídas.
        executor = campaign.executor(db, config, combo["batch_id"], review["rows"], robots, read_account,
                                     offline=offline, on_event=on_event or (lambda event: None))
        executor.start()
        while not executor.join(5):
            check()
        done["lotes"] += 1
        if executor.error:
            done["erros"] += 1
            raise RuntimeError(f"Lote {combo['batch_id']} interrompido: {executor.error}")
    return dict(done)


def audit_inputs(db, matrix_id, robots):
    """Confere, por teste concluído ou reaproveitado, os inputs que o relatório do Tester declara ter recebido."""
    from . import budget
    manifest = load(db, matrix_id)
    by_key = {robot.key: robot for robot in robots}
    checked, mismatches = 0, []
    for combo in manifest["combinations"]:
        if not combo.get("batch_id"):
            continue
        robot = by_key[combo["robot"]]
        saved = budget.checkpoint(db, combo["batch_id"])
        run_ids = [row["run_id"] for row in saved["jobs"] if row["status"] == "completed"]
        run_ids += [match["run_id"] for match in (combo.get("reused") or {}).values()]
        expected = {**{i.name: str(i.default) for i in robot.inputs}, **combo["values"]}
        expected = {i.name: controls._input_value(robot, i, expected[i.name]) for i in robot.inputs}
        for run in store.load_runs(db, run_ids=run_ids, summary=True):
            _, received = _identity(run)
            different = sorted(name for name, value in expected.items() if name != "InpExportTrades"
                               and controls._canonical(received.get(name, "")) != controls._canonical(value))
            checked += 1
            if different:
                mismatches.append(dict(run_id=run["run_id"], combo=combo["id"], inputs=different))
    return dict(checked=checked, mismatches=mismatches)
