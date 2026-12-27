"""Seleção congelada e avaliações cegas. Uma escolha por plano, uma abertura por papel."""
import json

from sqlalchemy import text

from mt5_extracao.analytics import datasets
from mt5_extracao.robots import budget, eligibility
from mt5_extracao.strategies import session_statistics, verdicts
from . import exposure, forward_plan, frozen, run_validation, store
from .schema import digest

STEPS = ("select", "confirm", "holdout")
ROLE = dict(select="train", confirm="validation", holdout="holdout")


def _scope(record):
    return (record["metrics"].get("backtest_scope") or {}).get("forward_protocol")


def _read(conn, p):
    pid, d = p["protocol_id"], p["definition"]
    result, order = {}, []
    scopes = p["context"]["roles"]
    sequence = ["registration", "train", "forward_start_select", "forward_finish_select",
                "validation", "forward_start_confirm", "forward_finish_confirm",
                "holdout", "forward_start_holdout", "forward_finish_holdout"]
    for kind, raw, key in conn.execute(text("SELECT kind,payload_json,event_id FROM _experiment_events "
                                      "WHERE protocol_id=:pid AND (kind LIKE 'forward_%' OR kind='data_access') "
                                      "ORDER BY event_seq"), dict(pid=pid)):
        item = json.loads(raw)
        if kind == "forward_registered":
            if (key != "grid:"+pid or item != dict(grid=digest(d["grid"]), batch=d["objective"]["batch_id"])):
                raise ValueError("Grade diferente da registrada no protocolo.")
            kind = "registration"
        elif kind == "data_access":
            role = item["role"]
            action, purpose = ("discover", "tuning") if role == "train" else ("open_"+role, "evaluation")
            if (role not in scopes or key != "access:"+digest([pid, action]) or
                    item != dict(role=role, scope=scopes[role], purpose=purpose, request_id="")):
                raise ValueError("Acesso não previsto no protocolo.")
            kind = role
        elif key != "forward:"+digest([pid, kind, item]):
            raise ValueError("Há registros conflitantes ou alterados na reserva.")
        order.append(kind)
        result[kind] = item
    if len(order) not in (2, 3, 4, 6, 7, 9, 10) or order != sequence[:len(order)]:
        raise ValueError("A sequência de acessos e avaliações está incompleta ou fora de ordem.")
    return result


def _state(events, run_id):
    title = None
    for step in STEPS:
        begun = events.get("forward_start_"+step)
        done = events.get("forward_finish_"+step)
        if not begun:
            if done:
                raise ValueError("O protocolo perdeu o registro de acesso.")
            return step, title
        if "members" in begun:
            raise ValueError("Protocolo de grupo. Confira no livro a seleção registrada para esta etapa.")
        if begun["run"] != run_id:
            return None, "Outra hipótese foi selecionada. Esta alternativa foi descartada."
        if not done:
            return None, "Etapa iniciada ou interrompida. O acesso registrado não poderá ser repetido."
        if not done["passed"]:
            return None, "Critérios não atendidos. Protocolo encerrado."
        title = "Etapa concluída."
    return None, "Critérios estatísticos atendidos. A paridade técnica e a carteira exigem provas separadas."


def state(db, record):
    pid = _scope(record)
    if not pid:
        return None
    p = forward_plan.protocol(db, pid)
    plan = p["definition"]["objective"]["plan"]
    with db.engine.connect() as conn:
        events = _read(conn, p)
    from . import forward_group
    members = forward_group.grid(db, p)
    group = None
    if forward_group.linked(events):
        view = forward_group.view(db, p, events, record, members)
        step, label, ids, group = view["step"], view["label"], view["evidence"], view["group"]
    else:
        step, label = _state(events, record["run_id"])
        ids = [events["forward_finish_"+k]["verdict"] for k in STEPS if "forward_finish_"+k in events
               and events["forward_start_"+k]["run"] == record["run_id"]]
    return dict(id=pid, step=step, status=label, windows=plan["windows"], criteria=plan["criteria"],
                gap_days=plan["gap_days"], evidence_ids=ids, hypotheses=len(p["definition"]["grid"]), group=group,
                choices=members if step == "select" else [], max_jobs=p["definition"]["budget"]["limits"]["max_jobs"])


def _membership(p, pack):
    """Um índice de chaves e referências para toda a grade já concluída."""
    pid, d = p["protocol_id"], p["definition"]
    obj = d["objective"]
    if (not pack or pack["status"] != "completed" or pack["batch_id"] != obj["batch_id"]
            or len(pack["jobs"]) != len(d["grid"]) or any(it["status"] != "completed" for it in pack["jobs"])
            or pack["plan"]["context"]["protocol_id"] != pid
            or len({q["run_id"] for q in pack["jobs"]}) != len(pack["jobs"])
            or d["grid"] != [v.get("directive") for v in pack["plan"]["jobs"]]):
        raise ValueError("A descoberta exige o lote íntegro e concluído, inclusive a referência.")
    members = {q["job_key"]:q["run_id"] for q in pack["jobs"]}
    by_run, origins = {}, {}
    for job in pack["plan"]["jobs"]:
        key = members.get(job["key"])
        entry = job["directive"]
        if not key or key in by_run or job["robot"] != entry["robot"]:
            raise ValueError("Execução fora da grade declarada ou repetida.")
        by_run[key] = job
        if entry["method_id"] == "reference":
            scope = entry["robot"],entry["params"].get("volume_source")
            if scope in origins:
                raise ValueError("A grade contém duas referências para a mesma seleção.")
            origins[scope] = key
    return dict(protocol=p, signature=pack["plan"]["signature"], by_run=by_run, origins=origins)


def _member(db, experiment, pid, *, membership=None):
    if membership is None:
        p = forward_plan.protocol(db, pid)
        membership = _membership(p,budget.checkpoint(db,p["definition"]["objective"]["batch_id"]))
    p = membership["protocol"]
    d = p["definition"]
    obj = d["objective"]
    record = experiment.record
    m = record["metrics"]
    scope = m["backtest_scope"]
    selected = membership["by_run"].get(record["run_id"])
    if (not selected or p["protocol_id"] != pid or scope["job_key"] != selected["key"]
            or scope["plan_signature"] != membership["signature"] or scope.get("batch_id") != obj["batch_id"]):
        raise ValueError("Execução fora da grade declarada.")
    if (d["roles"]["train"]["data_manifest_id"] != record["data_manifest_id"] or
            m["execution_identity"]["code_sha256"] != obj["code"] or m["exploratory"] or
            experiment.evidence["exploratory"] or
            obj["plan"]["settings"] != m["comparison_context"]["settings"] or
            (m["comparison_context"].get("currency") or "") != obj["plan"]["currency"]):
        raise ValueError("O ensaio não corresponde à evidência financeira e ao plano registrado.")
    entry = selected["directive"]
    if (entry["params"] != record["params"] or entry["robot"] != record["robot_key"] or
            entry.get("composition") != m.get("composition") or entry["symbol"] != record["symbol"]
            or entry["target"] != record["timeframe"]):
        raise ValueError("Controles do candidato não correspondem à hipótese.")
    origin = membership["origins"].get((entry["robot"],entry["params"].get("volume_source")))
    if origin is None:
        raise ValueError("Falta uma referência inequívoca para a comparação.")
    base = experiment if origin == record["run_id"] else frozen.load(db, origin, shared=experiment.snapshot)
    control = membership["by_run"][origin]
    base_scope = base.record["metrics"]["backtest_scope"]
    if (_scope(base.record) != pid or base.snapshot.manifest_id != experiment.snapshot.manifest_id
            or base.record["metrics"]["exploratory"] or base.evidence["exploratory"]
            or base_scope["plan_signature"]!=membership["signature"] or base_scope["job_key"]!=control["key"]
            or base_scope.get("batch_id")!=obj["batch_id"] or control["directive"]["params"]!=base.record["params"]
            or control["directive"].get("composition")!=base.record["metrics"].get("composition")
            or base.record["metrics"]["comparison_context"]!=m["comparison_context"]
            or base.record["robot_key"] != record["robot_key"] or base.start_index != experiment.start_index):
        raise ValueError("A referência não usa o mesmo período e as mesmas condições financeiras.")
    discarded = sorted(r for r in membership["by_run"] if r != record["run_id"]) if not membership.get("group") else None
    return p, base, discarded


def _consume(db, p, trial, base, step, discarded):
    pid = p["protocol_id"]
    role = ROLE[step]
    scopes = p["context"]["roles"]
    with store.transaction(db) as conn:
        current = forward_plan.protocol(db, pid, conn=conn)
        events = _read(conn, p)
        if p != current:
            raise ValueError("Protocolo sem comprovação de registro anterior à procura.")
        if _state(events, trial.record["run_id"])[0] != step:
            raise ValueError("A etapa já foi aberta ou está fora da ordem do protocolo.")
        previous = None
        for phase in STEPS[:STEPS.index(step)]:
            begin, finish = events["forward_start_"+phase], events["forward_finish_"+phase]
            if (begin["subject"] != trial.subject or begin["reference"] != base.subject or
                    begin["prior"] != previous):
                raise ValueError("A seleção diverge do ensaio congelado.")
            previous = finish["verdict"]
            row = conn.execute(text("SELECT * FROM _strategy_verdicts WHERE id=:v"), dict(v=previous)).mappings().one()
            item = verdicts._record(row)
            if (item["subject"] != trial.subject or item["payload"].get("passed") is not True
                    or item["payload"].get("protocol") != pid or item["payload"].get("step") != phase):
                raise ValueError("A evidência anterior foi alterada ou não passou nos critérios.")
        windows = {k: scopes[k] for k in (("validation", "holdout") if step != "holdout" else ("holdout",))}
        exposure.ensure_unseen(conn, trial.record["symbol"], windows, own=pid,
                               manifests=[v["data_manifest_id"] for v in p["definition"]["roles"].values()])
        data = dict(run=trial.record["run_id"], subject=trial.subject, reference=base.subject, prior=previous,
                    discarded=discarded if step == "select" else [])
        if step != "select":
            store.access(conn, pid, role, scopes[role], "open_"+role, "evaluation")
        kind = "forward_start_"+step
        store.event(conn, "forward:"+digest([pid, kind, data]), pid, "", kind, data)
        return data


def _window(db, p, step):
    d, role = p["definition"], ROLE[step]
    requested = d["roles"][role]
    snap = datasets.load(db, requested["data_manifest_id"])
    window = eligibility.frozen(snap)
    expectation = d["objective"]["plan"]
    if (window.fingerprint != expectation["windows"][role]["fingerprint"] or
            window.symbol != expectation["symbol"] or window.source.name != expectation["source"]):
        raise ValueError("Os dados da etapa divergem da janela declarada.")
    return snap, window


def _score(db, p, trial, base, step, guard, start, original=None, origin=None, issued=None, *, references=None):
    d, role = p["definition"], ROLE[step]
    pid = p["protocol_id"]
    policy = session_statistics.Protocol(**d["criteria"]["policy"])
    snap = trial.snapshot
    if step != "select":
        del original, origin
        snap, window = issued if issued is not None else _window(db, p, step)
        for item in (trial, base):
            context = frozen.financial_context(item.record["metrics"]["comparison_context"])
            proof = eligibility.check(context, window, item.strategy, item.target, settings=item.settings,
                        composition=item.record["metrics"].get("composition"),
                        rules=item.adapter.rules() if item.adapter else None, strict=True)
            eligibility.require(proof)
        original = trial.run(start_index=0, snapshot=snap, check=guard.check)
        origin = original if base is trial else base.run(start_index=0, snapshot=snap, check=guard.check)
    from mt5_extracao.robots.backtest import receipt
    verification = receipt(original)
    reference_receipt = verification if base is trial else receipt(origin)
    pair = run_validation.pair(trial, policy, baseline=original, start_index=0, snapshot=snap, check=guard.check)
    # O controle é sempre recalculado. Sua estatística adversa e as réplicas só são compartilhadas
    # após verificar o recibo integral, no mesmo protocolo e na mesma etapa.
    key = pid, step, snap.manifest_id, base.subject
    cached = references.get(key) if references is not None else None
    if cached is not None and cached[0] != reference_receipt:
        raise ValueError("O controle produziu recibos diferentes dentro da mesma etapa.")
    if trial is base:
        reference = pair
    elif cached is not None:
        reference = cached[1]
    else:
        reference = run_validation.pair(
            base, policy, baseline=origin, start_index=0, snapshot=snap, check=guard.check)
    if references is not None and cached is None:
        references[key] = reference_receipt, reference
    if not original.floating_equity.index.equals(origin.floating_equity.index):
        raise ValueError("Referência e candidato não têm as mesmas observações de mercado.")
    effect = None
    if base is not trial:
        a = session_statistics.daily_returns(original)
        b = session_statistics.daily_returns(origin)
        if len(a) and len(a) == len(b):
            effect = session_statistics.bootstrap(a-b, policy, check=guard.check)
    return dict(version=1, protocol=pid, step=step, role=role, selection=start, passed=pair["passed"],
                   manifest=snap.manifest_id, verification=verification, reference_receipt=reference_receipt,
                   statistics=pair, reference=reference, difference=effect, activation_authorized=False,
                   approved=False, selection_rule="frozen_absolute_criteria_v1")


def evaluate(db, config, run_id, pid, step, *, guard):
    guard.check()
    if step not in STEPS:
        raise ValueError("Escolha a próxima etapa do protocolo.")
    trial = frozen.load(db, run_id)
    if not pid or _scope(trial.record) != pid:
        raise ValueError("O ensaio não pertence ao protocolo solicitado.")
    p, base, discarded = _member(db, trial, pid)
    d = p["definition"]
    calculations = (1 if trial is base else 2) * (2 if step == "select" else 3)
    if any(cap and cap < calculations for cap in (guard.limits.max_jobs, d["budget"]["limits"]["max_jobs"])):
        raise ValueError("Orçamento insuficiente para os dois cenários e a referência.")
    # Reproduzir o ensaio de descoberta antes de consumir uma janela protegida.
    original = trial.reproduce(db, check=guard.check)
    origin = original if base is trial else base.reproduce(db, check=guard.check)
    guard.check()
    start = _consume(db, p, trial, base, step, discarded)
    guard.check()
    payload = _score(db, p, trial, base, step, guard, start, original, origin)
    result = dict(passed=payload["passed"])
    guard.check()
    with store.transaction(db) as conn:
        events = _read(conn, p)
        if events["forward_start_"+step] != start or "forward_finish_"+step in events:
            raise ValueError("A reserva já foi encerrada ou sua identidade mudou.")
        if forward_plan.protocol(db, pid, conn=conn) != p:
            raise ValueError("Protocolo alterado durante a avaliação.")
        scopes = p["context"]["roles"]
        windows = {k: scopes[k] for k in (("holdout",) if step == "holdout" else ("validation", "holdout"))}
        exposure.ensure_unseen(conn, trial.record["symbol"], windows, own=pid, include_own=False,
                               manifests=[v["data_manifest_id"] for v in d["roles"].values()])
        conn.execute(text(verdicts.DDL))
        result["verdict"] = verdicts.insert(conn, "forward", trial.record["symbol"], trial.target.name,
                      trial.strategy.key, payload, subject=trial.subject, run_id=run_id)
        kind = "forward_finish_"+step
        store.event(conn, "forward:"+digest([pid, kind, result]), pid, "", kind, result)
    return verdicts.get(db, result["verdict"])


def qualified(db, record):
    """A aprovação estatística só vale para essa cadeia de evidências e não libera negociação."""
    pid = _scope(record)
    if not pid:
        return None
    p = forward_plan.protocol(db, pid)
    with db.engine.connect() as conn:
        events = _read(conn, p)
    from . import forward_group
    if forward_group.linked(events):
        return forward_group.view(db, p, events, record, forward_group.grid(db, p))["qualification"]
    step, _ = _state(events, record["run_id"])
    if step or "forward_finish_holdout" not in events:
        return None
    proof = frozen.subject(record)
    if not proof:
        return None
    previous = None
    for phase in STEPS:
        finished = events["forward_finish_"+phase]
        if not finished["passed"]:
            return None
        item = verdicts.get(db, finished["verdict"])
        payload = item["payload"]
        if (item["subject"] != proof or item["run_id"] != record["run_id"]
                or payload["protocol"] != pid or payload["step"] != phase
                or payload["manifest"] != p["definition"]["roles"][ROLE[phase]]["data_manifest_id"]
                or payload["selection"] != events["forward_start_"+phase]
                or payload["selection"]["prior"] != previous or payload["passed"] is not True
                or not all(all(payload["statistics"][k]["checks"].values()) for k in ("baseline", "adverse"))):
            return None
        previous = item["id"]
    return previous
