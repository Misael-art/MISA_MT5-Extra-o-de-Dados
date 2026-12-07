"""Prévia controlada e retomada de campanhas operacionais em Minha base.

Cada braço gera um preset e um lote pelo mecanismo existente. O manifesto grava
o controle efetivo, o escopo, as hipóteses e o teto antes de preparar os lotes.
Manifestos anteriores continuam legíveis pelo mesmo checkpoint.
"""
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
import math
from pathlib import Path

from sqlalchemy import inspect, text

from mt5_extracao import resample, timeframes
from . import campaign, catalog, controls, input_presets, operational_methods as methods, store

SCHEMA = "mt5x-campaign-matrix/1"
TABLE = "_campaign_matrices"
GRID = dict(source="controle do Expert e variantes explícitas",
            rule="uma intervenção por braço; interações exigem hipótese")
DEFAULT_ATTEMPTS = 100
COMPLETED, PENDING, FAILED, INELIGIBLE, REUSED = "concluído", "pendente", "falhou", "inelegível", "reaproveitado"
RUNNING = "em execução"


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


def read_design(path):
    """Lê a mesma configuração de campanha na interface e na CLI."""
    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError(f"Chave repetida no plano da campanha: {key}.")
            result[key] = value
        return result

    return json.loads(Path(path).read_text(encoding="utf-8-sig"), object_pairs_hook=unique)


def _design(raw):
    if raw is None:
        raw = {}
    if not isinstance(raw, dict) or set(raw) - {"campaign", "max_attempts", "variants"}:
        raise ValueError("Use um objeto com campaign, max_attempts e variants no plano da campanha.")
    name = raw.get("campaign", "")
    limit = raw.get("max_attempts", DEFAULT_ATTEMPTS)
    variants = raw.get("variants", [])
    if not isinstance(name, str) or type(limit) is not int or limit < 1 or not isinstance(variants, list):
        raise ValueError("Informe max_attempts como inteiro positivo e variants como lista.")
    names = set()
    for row in variants:
        if (not isinstance(row, dict) or set(row) - {"id", "robot", "entry", "exits", "params", "hypothesis",
                                                      "symbols", "timeframes", "entry_calendar"}
                or any(not isinstance(row.get(key), str) or not row[key].strip() for key in ("id", "robot"))
                or row["id"] in names or row["id"] == "controle"):
            raise ValueError("Cada variante exige id único, diferente de controle, e a chave do Expert em robot.")
        names.add(row["id"])
    return dict(campaign=name.strip(), max_attempts=limit, variants=variants)


def _scope(values, label, *, timeframe=False):
    if (not isinstance(values, list) or not values
            or any(not isinstance(value, str) or not value.strip() for value in values)):
        raise ValueError(f"Informe {label} como lista de nomes.")
    if timeframe:
        frames = [timeframes.parse_local(value) for value in values]
        if any(frame is None for frame in frames):
            raise ValueError("Informe períodos válidos em timeframes.")
        values = [frame.name for frame in frames]
    return sorted(set(values))


def _variant(robot, prof, control, defaults, variant):
    selection = dict(control, exits=dict(control["exits"]), filters=dict(control["filters"]))
    hypothesis = variant.get("hypothesis", "")
    exits, inputs = variant.get("exits", {}), variant.get("params", {})
    if (not isinstance(hypothesis, str) or not isinstance(exits, dict)
            or any(type(value) is not bool for value in exits.values()) or not isinstance(inputs, dict)
            or any(type(value) not in (str, bool, int, float) for value in inputs.values())):
        raise ValueError("Use hypothesis como texto, exits como opções booleanas e params como valores de inputs.")
    entry = variant.get("entry", control["entry"])
    if entry != control["entry"]:
        method = prof.get(entry)
        reason = method.reason if method is not None and method.status != methods.AVAILABLE else ""
        # O caminho privado executa o fonte congelado. O perfil 2 pode declarar outras entradas,
        # mas ainda não existe nele um binding para trocar a entrada pelo manifesto desta matriz.
        raise ValueError(reason or "O executor desta campanha ainda não aplica a troca desse método de entrada.")
    calendar = None
    if "entry_calendar" in variant:
        method = prof.get("entry_calendar")
        if method is None or method.status != methods.AVAILABLE or prof.engine != "HDK_StrategyRobot":
            raise ValueError("O motor deste Expert não oferece calendário de entradas nesta campanha.")
        raw = variant["entry_calendar"]
        if not isinstance(raw, dict) or set(raw) != {"ranges", "weekdays", "month_days"}:
            raise ValueError("O calendário exige ranges, weekdays e month_days.")
        calendar = input_presets.EntryCalendar.from_dict(raw).to_dict()
        if (len(calendar["ranges"]) == 1 and calendar["ranges"][0][0] == calendar["ranges"][0][1]
                and len(calendar["weekdays"]) == 7 and len(calendar["month_days"]) == 31):
            raise ValueError("O calendário permite todas as entradas e equivale ao controle sem filtro.")
        selection["filters"]["entry_calendar"] = True
    for key in exits:
        method = prof.get(key)
        if method is None or method.slot != methods.EXIT or not method.optional:
            raise ValueError(f"{methods.LABELS.get(key, key)}: {method.reason if method else 'método desconhecido.'}")
    declared = robot.manifest or {}
    editable = input_presets.editable_inputs(robot)
    tunable = set(declared.get("tunable") or ())
    tunable.update(param.input for method in prof.slot(methods.EXIT) for param in method.params)
    safety = declared.get("inputs") or {}
    protected = {safety.get(key) for key in ("magic", "risk_pct", "daily_loss_pct", "weekly_loss_pct",
                                            "max_drawdown_pct", "export_trades")}
    protected.update(("InpMagicNumber", "InpRiskPct", "InpDailyLossPct", "InpWeeklyLossPct", "InpMaxDrawdownPct",
                      "InpExportTrades", "InpFixedLot", "InpLots", "InpMaxLots", "InpSlippagePoints"))
    unavailable = set(inputs) - ((editable.keys() & tunable) - protected)
    if unavailable:
        raise ValueError("Parâmetros indisponíveis para pesquisa pareada neste Expert: " + ", ".join(sorted(unavailable)))
    changes = input_presets.changed_values(robot, {k: str(v) for k, v in inputs.items()}, defaults)
    selection["exits"].update(exits)
    for method in prof.slot(methods.EXIT):
        if not method.optional:
            continue
        if method.toggle in changes and not selection["exits"][method.key]:
            raise ValueError(f"{method.label}: ative a saída para alterar {method.toggle}.")
    values = methods.apply(robot, selection, dict(defaults, **changes))
    problems = methods.validate(robot, selection, values)
    if problems:
        raise ValueError(" ".join(problems))
    changed = {k: v for k, v in values.items() if controls._canonical(v) != controls._canonical(defaults[k])}
    switched = {key for key in exits if exits[key] != control["exits"][key]}
    governed = {param.input for key in switched for param in prof.get(key).params}
    governed.update(prof.get(key).toggle for key in switched)
    factors = len(switched) + len(changed.keys() - governed) + (calendar is not None)
    if not changed and calendar is None:
        raise ValueError("A variante tem os mesmos valores efetivos do controle.")
    if factors > 1 and not hypothesis.strip():
        raise ValueError("Registre em hypothesis a interação entre as intervenções desta variante.")
    scope = {key: _scope(variant[key], key, timeframe=key == "timeframes")
             for key in ("symbols", "timeframes") if key in variant}
    return selection, changed, hypothesis.strip(), scope, calendar


def combinations(robot, variants=(), *, profile=None):
    """Controle do código e variantes explícitas, com veto pelo catálogo do Expert."""
    prof = profile or methods.profile(robot)
    defaults = controls.effective_values(robot)
    control = methods.default_selection(robot, defaults)
    control["exits"].update({m.key: True for m in prof.slot(methods.EXIT) if m.status == methods.FIXED})
    excluded = [dict(dimension=methods.SLOT_LABELS[m.slot], option=m.key, label=m.label, reason=m.reason,
                     research=m.status == methods.RESEARCH)
                for m in (*prof.methods, *prof.research) if m.status in (methods.UNAVAILABLE, methods.RESEARCH)]
    calendar_method = prof.get("entry_calendar")
    pending = [dict(dimension="filtro", option="entry_calendar", label=methods.LABELS["entry_calendar"],
                    parameters=["horários", "dias"], reason="Declare o calendário aprovado em entry_calendar.")]
    if calendar_method is None or calendar_method.status != methods.AVAILABLE or prof.engine != "HDK_StrategyRobot":
        pending = []
    if control["entry"] is None:
        return [], excluded, pending

    def arm(name, selection, changed, hypothesis="", scope=None, calendar=None):
        revision = methods.revision(selection, changed, calendar)
        default = not changed and calendar is None
        return dict(id=revision, arm=name, robot=robot.key, entry=selection["entry"], exits=selection["exits"],
                    filters=selection["filters"], values=changed, effective_values={k: changed.get(k, defaults[k]) for k in input_presets.editable_inputs(robot)},
                    variation=name, description=name, default=default, scope=scope or {},
                    hypothesis=hypothesis, preset=None if default else f"Matriz {revision} · {name}"[:80],
                    **({"entry_calendar": calendar} if calendar is not None else {}))

    baseline = arm("controle", control, {})
    result = [baseline]
    for variant in variants:
        name = variant["id"]
        try:
            selection, changed, hypothesis, scope, calendar = _variant(robot, prof, control, defaults, variant)
            item = arm(name, selection, changed, hypothesis, scope, calendar)
            item["control_id"] = baseline["id"]
            if any(row["id"] == item["id"] for row in result):
                raise ValueError("A mesma configuração efetiva já consta neste Expert; use um único escopo para ela.")
        except ValueError as error:
            excluded.append(dict(dimension="variante", option=name, label=name, reason=str(error)))
        else:
            result.append(item)
    return result, excluded, pending


def _combo_series(combo, series):
    scope = combo.get("scope", {})
    return [row for row in series if ("symbols" not in scope or row["symbol"] in scope["symbols"])
            and ("timeframes" not in scope or row["timeframe"] in scope["timeframes"])]


def preview(db, config, robots, *, symbols=None, selected_series=None, design=None):
    """Conta os passes do escopo selecionado sem alterar presets, lotes ou resultados."""
    from . import mt5_tools
    design = _design(design)
    grid = selected_series if selected_series is not None else series(db)
    routes, local = {}, set()
    for item in grid:
        if symbols is not None and item["symbol"] not in symbols:
            continue
        frame = timeframes.parse(item["timeframe"])
        if frame is None:
            local.add((item["symbol"], item["timeframe"]))
        else:
            key = (item["symbol"], frame.name)
            route = dict(symbol=key[0], timeframe=key[1], aggregate_from=item.get("aggregate_from"))
            if key in routes and routes[key] != route:
                raise ValueError(f"Mais de uma fonte selecionada para {key[0]} {key[1]}.")
            routes[key] = route
    natives = [routes[key] for key in sorted(routes)]
    experts, combos, excluded, pending = [], [], [], []
    for robot in sorted(robots, key=lambda r: r.key):
        prof = methods.profile(robot)
        reason = _expert_reason(robot)
        experts.append(dict(robot=robot.key, name=robot.name, eligible=not reason, reason=reason,
                            fingerprint=catalog.fingerprint(robot) if robot.has_source else "", profile=prof.to_dict()))
        if reason:
            continue
        choices = [row for row in design["variants"] if row["robot"] == robot.key]
        items, out, waiting = combinations(robot, choices, profile=prof)
        covered_calendar = set()
        for item in items:
            routes_for_arm = _combo_series(item, natives)
            count = len(routes_for_arm)
            if count:
                combos.append(dict(item, passes=count))
                if item.get("entry_calendar"):
                    covered_calendar.update((row["symbol"], row["timeframe"]) for row in routes_for_arm)
            elif not item["default"]:
                out.append(dict(dimension="variante", option=item["arm"], label=item["arm"],
                                reason="Nenhuma série nativa selecionada no escopo da variante."))
        excluded.extend(dict(row, robot=robot.key) for row in out)
        if len(covered_calendar) < len(natives):
            pending.extend(dict(row, robot=robot.key, uncovered_series=len(natives) - len(covered_calendar))
                           for row in waiting)
    reasons = {e["robot"]: e["reason"] for e in experts if not e["eligible"]}
    eligible = {e["robot"] for e in experts if e["eligible"]}
    for row in design["variants"]:
        if row["robot"] not in eligible:
            excluded.append(dict(robot=row["robot"], dimension="variante", option=row["id"], label=row["id"],
                                 reason=reasons.get(row["robot"], "Expert fora da seleção ou ausente no catálogo.")))
    planned = sum(item["passes"] for item in combos)
    limit = design["max_attempts"]
    url = db.engine.url
    destination = (str(Path(url.database).resolve()) if url.get_backend_name() == "sqlite" and url.database
                   and url.database != ":memory:" else f"{url.get_backend_name()} · {url.database or 'base ativa'}")
    manifest = dict(
        schema=SCHEMA, created_at=datetime.now(timezone.utc).isoformat(),
        symbols=sorted({item["symbol"] for item in natives}), series=natives,
        local_only=dict(count=len(local), reason="Timeframe local sem período nativo no Strategy Tester.",
                        series=[dict(symbol=symbol, timeframe=tf) for symbol, tf in sorted(local)]),
        experts=experts, combinations=combos, excluded=excluded, pending=pending, grid=GRID,
        tester=dict(model=mt5_tools.tester_model(config), deposit=float(config.get("STRATEGY", "initial_equity",
                                                                                   fallback="100000")),
                    same_native_window=True),
        design=design, planned=planned, max_attempts=limit, max_workers=1, results_destination=destination,
        preparation_blocker=("Escolha ao menos um Expert e uma série nativa elegíveis." if not planned else
                             f"A seleção prevê {planned} passes para um teto de {limit}. "
                             "Reduza o escopo ou revise o orçamento." if planned > limit else ""),
        reuse_reason="O Tester atual não comprova a identidade da fita nativa e das condições de execução entre lotes.",
        manual_panel_excluded=catalog.MANUAL_PANEL)
    # A base já isola o identificador. Não congele a URL/caminho no hash.
    manifest["signature"] = _digest({k: v for k, v in manifest.items()
                                    if k not in {"created_at", "results_destination"}}, 64)
    previous_id = manifest["signature"][:16]
    if inspect(db.engine).has_table(TABLE):
        try:
            previous = load(db, previous_id)
        except ValueError:
            pass
        else:
            manifest["previous_matrix_id"] = previous_id
            manifest["checkpoint"] = _pass_counts(db, previous)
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
    raw_calendar = combo.get("entry_calendar")
    calendar = input_presets.EntryCalendar.from_dict(raw_calendar) if raw_calendar is not None else None
    name = combo["preset"]
    current = robot.presets.get(name) or input_presets.load(db).get(robot.key, {}).get(name)
    if current is not None:
        if ({k: v for k, v in current.items() if not k.startswith("__")} != combo["values"]
                or current.get(input_presets.CALENDAR) != raw_calendar
                or (current.get(methods.KEY) or {}).get("revision") != combo["id"]):
            raise ValueError(f"O preset {name} já existe com outra revisão; confira-o antes da campanha.")
        robot.presets[name] = current
        return name
    name, payload = input_presets.save(db, robot, name, combo["values"], calendar, selection)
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


def native_input_differences(expected, received):
    """O exportador da sessão é forçado pelo Tester. Os demais inputs exigem recibo."""
    return sorted(name for name, value in expected.items() if name != "InpExportTrades"
                  and (name not in received or controls._canonical(received[name]) != controls._canonical(value)))


def _reused_jobs(combo):
    return {match["job_key"]: match for match in (combo.get("reused") or {}).values()}


def _check_inputs(config, robots, manifest):
    from . import mt5_tools
    tester = manifest["tester"]
    if (tester["model"] != mt5_tools.tester_model(config)
            or tester["deposit"] != float(config.get("STRATEGY", "initial_equity", fallback="100000"))):
        raise ValueError("A configuração do Tester mudou desde a prévia. Gere outra campanha.")
    experts = {expert["robot"]: expert for expert in manifest["experts"]}
    for key in {combo["robot"] for combo in manifest["combinations"]}:
        robot = robots.get(key)
        if robot is None or catalog.fingerprint(robot) != experts[key]["fingerprint"] or _expert_reason(robot):
            raise ValueError(f"A revisão do Expert {key} mudou desde a prévia. Gere outra campanha.")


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
    """Grava a prévia antes de qualquer execução; jamais sobrescreve uma retomada."""
    _schema(db)
    matrix_id = manifest["signature"][:16]
    frozen = {k: v for k, v in manifest.items() if k not in {"previous_matrix_id", "checkpoint"}}
    now = datetime.now(timezone.utc).isoformat()
    with db.engine.begin() as conn:
        conn.execute(text(f"INSERT INTO {TABLE} (matrix_id, signature, manifest_json, created_at, updated_at) "
                          "VALUES (:m,:s,:j,:n,:n) ON CONFLICT (matrix_id) DO NOTHING"),
                     dict(m=matrix_id, s=frozen["signature"], j=_json(frozen), n=now))
    return matrix_id


def _pass_counts(db, manifest):
    from . import budget
    counts = Counter(completed=0, reused=0, ineligible=0, attempts=0)
    for combo in manifest["combinations"]:
        if not combo.get("batch_id"):
            continue
        saved = budget.checkpoint(db, combo["batch_id"])
        if saved is None:
            raise ValueError("Checkpoint da matriz ausente. Restaure a base para retomar.")
        jobs = {job["key"]: job for job in saved["plan"]["jobs"]}
        history = {row["job_key"]: row for row in saved["jobs"]}
        reused = _reused_jobs(combo)
        for key, job in jobs.items():
            prior = history.get(key, {})
            counts["attempts"] += sum(event["status"] == "running" for event in prior.get("history", ()))
            if job.get("preparation_error"):
                counts["ineligible"] += 1
            elif prior.get("status") == "completed":
                counts["completed"] += 1
            elif key in reused:
                counts["reused"] += 1
    counts["new_passes"] = manifest["planned"] - counts["completed"] - counts["reused"] - counts["ineligible"]
    return dict(counts)


def materialize(db, config, robots, manifest=None, *, read_broker_calendar=None, matrix_id=None, check=lambda: None):
    """Prepara o controle e congela a mesma evidência de cobertura em cada variante."""
    by_key = {robot.key: robot for robot in robots}
    matrix_id = matrix_id or save_preview(db, manifest)
    manifest = load(db, matrix_id)
    controlled = "design" in manifest
    if manifest.get("preparation_blocker"):
        raise ValueError(manifest["preparation_blocker"])
    if controlled:
        _check_inputs(config, by_key, manifest)
    native_series = manifest["series"]
    controls_by_robot = {}
    for combo in manifest["combinations"]:
        check()
        robot = by_key[combo["robot"]]
        if not combo.get("batch_id"):
            preset = _ensure_preset(db, robot, combo)
            pairs = [(robot, {k: v for k, v in item.items() if v is not None})
                     for item in _combo_series(combo, native_series)]
            # O ID estável permite recuperar o lote se houver interrupção entre as duas gravações.
            batch_id = _digest([matrix_id, robot.key, combo["id"]], 32) if controlled else None
            combo["batch_id"] = campaign.prepare(
                db, config, pairs, read_broker_calendar=read_broker_calendar,
                same_native_window=True, preset=preset, batch_id=batch_id,
                native_reference=controls_by_robot.get(robot.key) if controlled and not combo["default"] else None)
            window = _window(db, combo["batch_id"])
            combo["window"] = list(window) if window else None
            combo["reused"] = {}
            _save(db, matrix_id, manifest)
        if controlled and combo["default"]:
            controls_by_robot[robot.key] = combo["batch_id"]
    groups = Counter(tuple(combo["window"]) if combo.get("window") else None for combo in manifest["combinations"])
    windows = sorted(groups, key=lambda w: (w is None, w))
    manifest["windows"] = [dict(start=w[0], end=w[1], combinations=groups[w]) if w else
                           dict(start=None, end=None, combinations=groups[w],
                                reason="Sem janela comum válida no lote; veja os motivos por série.")
                           for w in windows]
    manifest["common_window"] = len([w for w in windows if w]) == 1 and None not in groups
    _save(db, matrix_id, manifest)
    return matrix_id


def planned_rows(manifest):
    for combo in manifest["combinations"]:
        for item in _combo_series(combo, manifest["series"]):
            yield dict(combo=combo["id"], robot=combo["robot"], symbol=item["symbol"], timeframe=item["timeframe"],
                       preset=combo["preset"], description=combo["description"], entry=combo["entry"],
                       exits=combo["exits"], values=combo["values"], state=PENDING, reason="Lote ainda não preparado.",
                       **({"entry_calendar": combo["entry_calendar"]} if combo.get("entry_calendar") else {}))


def status(db, config, matrix_id, robots, account, *, offline=False):
    """Estado por combinação e série: concluído, reaproveitado, pendente, falhou ou inelegível, com motivo."""
    manifest = load(db, matrix_id)
    rows, counts = [], Counter()
    for combo in manifest["combinations"]:
        if not combo.get("batch_id"):
            rows.extend(planned_rows(dict(manifest, combinations=[combo])))
            continue
        review = campaign.review(db, config, combo["batch_id"], robots, account, offline=offline)
        reused_jobs = _reused_jobs(combo)
        for row in review["rows"]:
            reused = reused_jobs.get(row["key"], {}).get("run_id")
            checkpoint = row["checkpoint_status"]
            reason = row["reason"]
            if row.get("preparation_error") or not catalog.batch_eligible(row["robot"]):
                state = INELIGIBLE
            elif checkpoint == "completed":
                state = COMPLETED
            elif reused:
                state, reason = REUSED, ""
            elif checkpoint == "failed":
                state, reason = FAILED, row["checkpoint_reason"]
            elif row["state"] == "Em execução":
                state = RUNNING
            else:
                state = PENDING
                if checkpoint == "running":
                    reason = "O passe anterior foi interrompido e está pendente de retomada."
            rows.append(dict(combo=combo["id"], robot=combo["robot"], symbol=row["symbol"], timeframe=row["timeframe"],
                             preset=combo["preset"], description=combo["description"], batch_id=combo["batch_id"],
                             state=state, reason=reason, reused_run=reused, runnable=row["state"],
                             execution_blocker=row["reason"] if row["state"] == "Bloqueado" else ""))
    counts.update(row["state"] for row in rows)
    scope_complete = bool(rows) and all(row["state"] in (COMPLETED, REUSED, INELIGIBLE) for row in rows)
    return dict(matrix_id=matrix_id, planned=len(rows), counts=dict(counts), rows=rows,
                passes=_pass_counts(db, manifest) if "design" in manifest else None,
                excluded=len(manifest["excluded"]), pending_definitions=manifest["pending"],
                windows=manifest.get("windows"), scope_complete=scope_complete,
                complete=scope_complete and bool(counts[COMPLETED] or counts[REUSED]) and not manifest["pending"])


def run(db, config, matrix_id, robots, read_account, *, offline=False, retry_failed=False, max_batches=None,
        on_event=None, check=lambda: None):
    """Executa somente as séries pendentes de cada lote, com um worker, na ordem do manifesto."""
    manifest = load(db, matrix_id)
    if any(not combo.get("batch_id") for combo in manifest["combinations"]):
        raise ValueError("Prepare toda a matriz antes de executar.")
    controlled = "design" in manifest
    if controlled:
        _check_inputs(config, {robot.key: robot for robot in robots}, manifest)
    runnable = {"Elegível", "Pendente"} | ({"Falhou"} if retry_failed else set())
    done = Counter()
    batches = 0
    for combo in manifest["combinations"]:
        check()
        account = read_account()
        if not offline and not (account and account.get("demo")):
            raise ValueError("Conecte o MT5 a uma conta DEMO para executar a matriz no Strategy Tester.")
        review = campaign.review(db, config, combo["batch_id"], robots, account, offline=offline)
        if review["active"]:
            raise ValueError("A matriz tem um lote em execução. Consulte o estado antes de retomar.")
        reused = _reused_jobs(combo)
        pending = {row["key"] for row in review["rows"] if row["state"] in runnable and row["key"] not in reused}
        if not pending:
            continue
        if max_batches is not None and batches >= max_batches:
            break
        if controlled and _pass_counts(db, manifest)["attempts"] + len(pending) > manifest["max_attempts"]:
            raise ValueError("O lote excederia o orçamento restante de tentativas da campanha.")
        batches += 1
        # O lote inteiro mantém a assinatura do checkpoint; o executor pula as séries já concluídas.
        executor = campaign.executor(db, config, combo["batch_id"], review["rows"], robots, read_account,
                                     offline=offline, on_event=on_event or (lambda event: None), run_keys=pending)
        executor.start()
        # A pausa da matriz é observada entre lotes; o executor mantém a posse do passe.
        executor.join()
        done["lotes"] += 1
        if executor.error:
            done["erros"] += 1
            raise RuntimeError(f"Lote {combo['batch_id']} interrompido: {executor.error}")
    return dict(done)


def audit_inputs(db, matrix_id, robots):
    """Confere os inputs do Tester e o calendário da sessão contra o braço congelado."""
    from . import budget
    manifest = load(db, matrix_id)
    by_key = {robot.key: robot for robot in robots}
    checked, mismatches = 0, []
    for combo in manifest["combinations"]:
        if not combo.get("batch_id"):
            continue
        saved = budget.checkpoint(db, combo["batch_id"])
        run_ids = [row["run_id"] for row in saved["jobs"] if row["status"] == "completed"]
        run_ids += [match["run_id"] for match in (combo.get("reused") or {}).values()]
        if not run_ids:
            continue
        expected = combo.get("effective_values")
        if expected is None:
            robot = by_key.get(combo["robot"])
            if robot is None:
                mismatches.extend(dict(run_id=run_id, combo=combo["id"], inputs=[],
                                       reason="Expert ausente para conferir os inputs da matriz legada.") for run_id in run_ids)
                continue
            expected = {i.name: controls._input_value(robot, i, combo["values"].get(i.name, str(i.default)))
                        for i in robot.inputs}
        found = set()
        for run in store.load_runs(db, run_ids=run_ids, summary=True):
            found.add(run["run_id"])
            _, received = _identity(run)
            different = native_input_differences(expected, received)
            if combo.get("entry_calendar") != (run.get("metrics") or {}).get("entry_calendar"):
                different.append("entry_calendar")
            checked += 1
            if different:
                mismatches.append(dict(run_id=run["run_id"], combo=combo["id"], inputs=different))
        mismatches.extend(dict(run_id=run_id, combo=combo["id"], inputs=[],
                               reason="Resultado concluído ou reaproveitado ausente do livro de execuções.")
                          for run_id in sorted(set(run_ids) - found))
    return dict(checked=checked, mismatches=mismatches)
