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
    step, label = _state(events, record["run_id"])
    ids = [events["forward_finish_"+k]["verdict"] for k in STEPS if "forward_finish_"+k in events]
    return dict(id=pid, step=step, status=label, windows=plan["windows"], criteria=plan["criteria"],
                gap_days=plan["gap_days"], evidence_ids=ids, hypotheses=len(p["definition"]["grid"]))


def _member(db, experiment, pid):
    p = forward_plan.protocol(db, pid)
    d = p["definition"]
    obj = d["objective"]
    record = experiment.record
    m = record["metrics"]
    scope = m["backtest_scope"]
    pack = budget.checkpoint(db, obj["batch_id"])
    if (not pack or pack["status"] != "completed" or obj["batch_id"] != scope.get("batch_id") or
            scope["plan_signature"] != pack["plan"]["signature"] or
            len(pack["jobs"]) != len(d["grid"]) or
            any(it["status"] != "completed" for it in pack["jobs"]) or
            pack["plan"]["context"]["protocol_id"] != pid or
            len({q["run_id"] for q in pack["jobs"]}) != len(pack["jobs"]) or
            d["grid"] != [v.get("directive") for v in pack["plan"]["jobs"]]):
        raise ValueError("A descoberta exige o lote íntegro e concluído, inclusive a referência.")
    if (d["roles"]["train"]["data_manifest_id"] != record["data_manifest_id"] or
            m["execution_identity"]["code_sha256"] != obj["code"] or m["exploratory"] or
            experiment.evidence["exploratory"] or
            obj["plan"]["settings"] != m["comparison_context"]["settings"] or
            (m["comparison_context"].get("currency") or "") != obj["plan"]["currency"]):
        raise ValueError("O ensaio não corresponde à evidência financeira e ao plano registrado.")
    members = {q["job_key"]: q["run_id"] for q in pack["jobs"]}
    selected = [q for q in pack["plan"]["jobs"] if members[q["key"]] == record["run_id"]]
    if len(selected) != 1 or selected[0]["key"] != scope["job_key"]:
        raise ValueError("Execução fora da grade declarada.")
    entry = selected[0]["directive"]
    if (entry["params"] != record["params"] or entry["robot"] != record["robot_key"] or
            entry.get("composition") != m.get("composition") or entry["symbol"] != record["symbol"]
            or entry["target"] != record["timeframe"]):
        raise ValueError("Controles do candidato não correspondem à hipótese.")
    candidates = [q for q in pack["plan"]["jobs"] if q["robot"] == entry["robot"]
                  and q["directive"]["method_id"] == "reference"]
    if len(candidates) > 1:
        # VWAP pode incluir as referências de ticks e volume real.
        candidates = [q for q in candidates if q["directive"]["params"].get("volume_source")
                      == entry["params"].get("volume_source")]
    if len(candidates) != 1:
        raise ValueError("Falta uma referência inequívoca para a comparação.")
    origin = members[candidates[0]["key"]]
    base = experiment if origin == record["run_id"] else frozen.load(db, origin)
    if (_scope(base.record) != pid or base.snapshot.manifest_id != experiment.snapshot.manifest_id
            or base.record["metrics"]["exploratory"] or base.evidence["exploratory"]
            or base.record["robot_key"] != record["robot_key"] or base.start_index != experiment.start_index):
        raise ValueError("A referência não usa o mesmo período e as mesmas condições financeiras.")
    return p, base, sorted(r for r in members.values() if r != record["run_id"])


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


def evaluate(db, config, run_id, pid, step, *, guard):
    guard.check()
    if step not in STEPS:
        raise ValueError("Escolha a próxima etapa do protocolo.")
    trial = frozen.load(db, run_id)
    if not pid or _scope(trial.record) != pid:
        raise ValueError("O ensaio não pertence ao protocolo solicitado.")
    p, base, discarded = _member(db, trial, pid)
    d, role = p["definition"], ROLE[step]
    policy = session_statistics.Protocol(**d["criteria"]["policy"])
    calculations = (1 if trial is base else 2) * (2 if step == "select" else 3)
    if any(cap and cap < calculations for cap in (guard.limits.max_jobs, d["budget"]["limits"]["max_jobs"])):
        raise ValueError("Orçamento insuficiente para os dois cenários e a referência.")
    requested = d["roles"][role]
    # Reproduzir o ensaio de descoberta antes de consumir uma janela protegida.
    original = trial.reproduce(db, check=guard.check)
    origin = original if base is trial else base.reproduce(db, check=guard.check)
    guard.check()
    start = _consume(db, p, trial, base, step, discarded)
    guard.check()
    snap = trial.snapshot
    if step != "select":
        del original, origin
        snap = datasets.load(db, requested["data_manifest_id"])
        window = eligibility.frozen(snap)
        expectation = d["objective"]["plan"]
        if (window.fingerprint != expectation["windows"][role]["fingerprint"] or
                window.symbol != expectation["symbol"] or window.source.name != expectation["source"]):
            raise ValueError("Os dados da etapa divergem da janela declarada.")
        for item in (trial, base):
            context = frozen.financial_context(item.record["metrics"]["comparison_context"])
            proof = eligibility.check(context, window, item.strategy, item.target, settings=item.settings,
                        composition=item.record["metrics"].get("composition"),
                        rules=item.adapter.rules() if item.adapter else None, strict=True)
            eligibility.require(proof)
        original = trial.run(start_index=0, snapshot=snap, check=guard.check)
        origin = original if base is trial else base.run(start_index=0, snapshot=snap, check=guard.check)
    from mt5_extracao.robots.backtest import receipt
    pair = run_validation.pair(trial, policy, baseline=original, start_index=0, snapshot=snap, check=guard.check)
    reference = (pair if base is trial else run_validation.pair(
        base, policy, baseline=origin, start_index=0, snapshot=snap, check=guard.check))
    if not original.floating_equity.index.equals(origin.floating_equity.index):
        raise ValueError("Referência e candidato não têm as mesmas observações de mercado.")
    effect = None
    if base is not trial:
        a = session_statistics.daily_returns(original)
        b = session_statistics.daily_returns(origin)
        if len(a) and len(a) == len(b):
            effect = session_statistics.bootstrap(a-b, policy, check=guard.check)
    payload = dict(version=1, protocol=pid, step=step, role=role, selection=start, passed=pair["passed"],
                   manifest=snap.manifest_id, verification=receipt(original), reference_receipt=receipt(origin),
                   statistics=pair, reference=reference, difference=effect, activation_authorized=False,
                   approved=False, selection_rule="frozen_absolute_criteria_v1")
    result = dict(passed=pair["passed"])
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
