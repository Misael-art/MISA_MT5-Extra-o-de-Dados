"""Abertura única por família de hipóteses. As amostras e os pareceres injetados são só de controle."""
import json

import pytest
from sqlalchemy import text

from mt5_extracao.experiments import forward, forward_plan, run_validation, store as journal
from mt5_extracao.robots import store
from mt5_extracao.strategies import verdicts
from tests.test_mt5_plus_studies import env  # noqa: F401
from tests.test_plus_forward import observed, launch, evaluate


def _book(client, key):
    response = client.get("/api/backtests/book/"+key)
    assert response.status_code == 200, response.text
    return response.json()


def _setup(env):
    client, ctx = env()
    observed(ctx)
    request = launch(client, ctx)
    plan = _book(client, request["run_id"])["forward"]
    choices = [row["run"] for row in plan["choices"]]
    assert len(choices) == 2 and not plan["group"]
    extra, = [key for key in choices if key != request["run_id"]]
    return client, ctx.db, request, extra


def _assessment(value):
    return dict(passed=value, baseline=dict(checks=dict(sample=value)), adverse=dict(checks=dict(sample=value)))


def test_all_hypotheses_predeclared_same_access_and_selection(env, monkeypatch):
    verify_selection(env, monkeypatch)


def verify_selection(env, monkeypatch):
    client, db, request, other = _setup(env)
    pid, key = request["protocol_id"], request["run_id"]
    p = forward_plan.protocol(db, pid)
    monkeypatch.setattr(run_validation, "pair", lambda *a, **kw: _assessment(True))
    members = [other]
    ids = {key: [], other: []}
    for phase in forward.STEPS:
        state = _book(client, key)["forward"]
        assert state["step"] == phase
        body = dict(members=members) if phase == "select" else dict(group=state["group"]["signature"])
        approved = evaluate(client, "forward", step=phase, **request, **body)
        assert approved["state"] == "concluido", approved
        if phase == "confirm":
            assert evaluate(client, "forward", step="holdout", **request, **body)["state"] == "erro"
        links = []
        for subject in (key, other):
            book = _book(client, subject)
            current = book["forward"]
            assert current["group"]["active"] == current["group"]["selected"] == 2
            assert not current["choices"] and not current["group"]["incomplete"]
            assert current["evidence_ids"][:-1] == ids[subject]
            ids[subject] = current["evidence_ids"]
            entry = verdicts.get(db, ids[subject][-1])
            assert entry["subject"] == book["subject"] and entry["run_id"] == subject
            links.append(entry["payload"]["selection"]["group"])
            assert entry["payload"]["manifest"] == p["definition"]["roles"][forward.ROLE[phase]]["data_manifest_id"]
            record, = store.load_run_summaries(db, run_id=subject)
            qualification = forward.qualified(db, record)
            assert qualification == (ids[subject][-1] if phase == "holdout" else None)
            if phase == "holdout":
                assert current["step"] is None
        assert links[0] == links[1]
        assert evaluate(client, "forward", step=phase, **request, **body)["state"] == "erro"
        with db.engine.connect() as conn:
            assert len(journal.accesses(conn, [p["context"]["roles"][forward.ROLE[phase]]])) == 1
    assert not set(ids[key]).intersection(ids[other])
    from mt5_extracao.experiments.forward_group import Qualifications
    from sqlalchemy import event
    reads = []
    def track(conn, cursor, sql, parameters, context, many):
        if "FROM _strategy_verdicts WHERE id" in sql:
            reads.append(sql)
    event.listen(db.engine, "before_cursor_execute", track)
    evidence = Qualifications(db, pid, current["group"]["signature"], lambda:None)
    try:
        for _ in range(3):
            for k in (key,other):
                frozen, = store.load_run_summaries(db,run_id=k)
                assert evidence.holdout(db,frozen)==ids[k][-1]
        assert len(reads)==3
        with pytest.raises(ValueError):
            evidence.holdout(db,dict(frozen,params={"wrong":1}))
        evidence.finish()
        assert len(reads)==6
        with pytest.raises(ValueError):
            evidence.holdout(db,frozen)
    finally:
        event.remove(db.engine, "before_cursor_execute", track)
    evidence = Qualifications(db, pid, current["group"]["signature"], lambda:None)
    assert evidence.holdout(db,record)==ids[other][-1]
    with db.engine.begin() as conn:
        row = conn.execute(text("SELECT payload_json FROM _strategy_verdicts WHERE id=:id"), dict(id=ids[key][1])).scalar_one()
        doc = json.loads(row)
        doc["payload"]["passed"] = False
        conn.execute(text("UPDATE _strategy_verdicts SET payload_json=:m WHERE id=:id"),
                     dict(m=json.dumps(doc), id=ids[key][1]))
    with pytest.raises(ValueError):
        forward.qualified(db, record)
    with pytest.raises(ValueError):
        evidence.finish()


def test_discarded_members_cannot_reenter_or_reopen_reservation(env, monkeypatch):
    client, db, request, other = _setup(env)
    key = request["run_id"]
    def assess(trial, *args, **kwargs):
        return _assessment(trial.record["run_id"] == key)
    monkeypatch.setattr(run_validation, "pair", assess)
    outcome = evaluate(client, "forward", step="select", **request, members=[other])
    assert outcome["state"] == "concluido", outcome
    group = _book(client, key)["forward"]["group"]
    assert group["active"] == 1 and group["selected"] == 2
    assert not _book(client, other)["forward"]["step"]
    assert evaluate(client, "forward", step="confirm", **request)["state"] == "erro"
    assert evaluate(client, "forward", step="confirm", **dict(request, run_id=other), group=group["signature"])["state"] == "erro"
    assert evaluate(client, "forward", step="confirm", **request, group=group["signature"])["state"] == "concluido"
    def abort(*args, **kwargs):
        raise ValueError("Interrupção após a abertura")
    monkeypatch.setattr(run_validation, "pair", abort)
    current = _book(client, key)["forward"]
    assert current["step"] == "holdout"
    action = dict(request, group=current["group"]["signature"], step="holdout")
    assert "Interrupção" in evaluate(client, "forward", **action)["error"]["message"]
    assert evaluate(client, "forward", **action)["state"] == "erro"
    locked = _book(client, key)["forward"]
    assert locked["group"]["incomplete"] and locked["step"] is None
    assert len(_book(client, other)["forward"]["evidence_ids"]) == 1
    for record in store.load_run_summaries(db):
        assert not forward.qualified(db, record)


def test_only_runs_in_grid_and_no_partial_group(env):
    client, db, request, other = _setup(env)
    body = dict(request, action="forward", step="select")
    for change in (dict(members=[]), dict(members=[request["run_id"]]), dict(members=[other, other]),
                   dict(step="holdout", members=[other]), dict(group="f"*64), dict(members=[1])):
        assert client.post("/api/validation/jobs", json=dict(body, **change)).status_code == 422
    assert evaluate(client, "forward", step="select", **request, members=["0"*32])["state"] == "erro"
    outcome = evaluate(client, "forward", step="select", **request, members=[other])
    assert outcome["state"] == "concluido", outcome
    assert _book(client, other)["forward"]["group"]["active"] == 0
    with db.engine.connect() as conn:
        assert conn.execute(text("SELECT COUNT(*) FROM _experiment_events WHERE kind='data_access'")).scalar() == 1
        assert conn.execute(text("SELECT COUNT(*) FROM _strategy_verdicts WHERE kind='forward'")).scalar() == 2


def test_group_must_fit_the_original_limit_if_every_hypothesis_qualifies(env):
    client, ctx = env()
    observed(ctx)
    if "ROBOTS" not in ctx.config:
        ctx.config["ROBOTS"] = {}
    ctx.config["ROBOTS"]["batch_max_jobs"] = "6"
    request = launch(client,ctx)
    book = _book(client,request["run_id"])["forward"]
    assert book["max_jobs"] == 6
    extra, = [item["run"] for item in book["choices"] if item["run"]!=request["run_id"]]
    ctx.config["ROBOTS"]["batch_max_jobs"] = "12"
    action = evaluate(client,"forward",step="select",members=[extra],**request)
    assert action["state"]=="erro" and "9 cálculos" in action["error"]["message"]
    assert _book(client,request["run_id"])["forward"]["step"] == "select"
    assert evaluate(client,"forward",step="select",**request)["state"]=="concluido"
