"""Protocolo no lote real da API e banco de QA, sem contato com o terminal."""
import json

import pandas as pd
import pytest
from sqlalchemy import text

from mt5_extracao.analytics import data_eligibility, datasets, instruments
from mt5_extracao.api.contracts_view import observe
from mt5_extracao.experiments import forward, forward_plan, store as journal, run_validation, service
from mt5_extracao.robots import store
from mt5_extracao.strategies import verdicts

from tests.test_backtest_contract import Reference
from tests.test_mt5_plus_studies import env, _bars
from tests.test_plus_batch_review import _review, _submit, wait, REVIEW, BODY
from tests.test_plus_frozen_validation import evaluate

SPEC = dict(validation_to="2025-03-05", holdout_to="2025-04-10", gap_days=1, family=8, unseen=True)
REQUEST = dict(BODY, symbols=["Q"], timeframes=["H1"], period_mode="custom", date_from="2025-01-01",
               date_to="2025-02-01", forward=SPEC, strict=True, methods=["fixed_r"])


def observed(ctx):
    """Provedor e boletim simulados para testar o fluxo que exige prova da origem."""
    db = ctx.db
    ctx.config["STRATEGY"] = dict(account_currency="USD", slippage_points="1", commission_per_lot="2")
    demo = Reference()
    spec = observe("Q", vars(demo.account_info()), lambda name, *args: getattr(demo, name)(*args))
    spec["execution_profile"].update(source="documented", observed_at="2024-01-01T00:00:00Z",
                                     margin_rates=dict(base="EUR",fixed=True,buy=1.,sell=1.))
    spec["spread_profile"] = json.dumps(dict(hours=[2]*24, open=[2]*24))
    instruments.record(db, "Q", "specification", spec, source="synthetic_bulletin",
                       known_at="2024-01-01T00:00:00Z", valid_from="2024-01-02T00:00:00Z")
    bars = _bars(102*24, freq="h", start="2025-01-01")
    for col in ("open", "high", "low", "close"):
        bars[col] = (bars[col]/1000+1).round(5)
    assert db.save_ohlcv_data("Q", "1 hora", bars, source=dict(provider="fixture", server="Fake-Demo"))
    table = db.find_table_for_symbol("Q", "1 hora")
    saved = db.load_ohlcv("Q", "1 hora")
    proof = data_eligibility.acquisition(saved, "bars", origin="observed", symbol="Q", timeframe="H1")
    db.record_block(table, saved.time.min().to_pydatetime(), saved.time.max().to_pydatetime(),
                    len(saved), "ok", "fixture", quality=proof)


def launch(client, ctx, body=REQUEST):
    plan = _review(client, body)
    windows = plan["forward"]["windows"]
    assert set(windows) == {"train", "validation", "holdout"}
    assert min(v["days"] for v in windows.values()) >= 30
    assert pd.Timestamp(windows["train"]["last"]) < pd.Timestamp(windows["validation"]["first"])
    assert pd.Timestamp(windows["validation"]["last"]) < pd.Timestamp(windows["holdout"]["first"])
    assert plan["forward"]["criteria"]["family"] >= SPEC["family"]
    assert not store.load_run_summaries(ctx.db)
    result = wait(client, _submit(client, plan).json())
    assert result["state"] == "concluido", result
    items = client.get("/api/backtests/book").json()["items"]
    assert len(items) == plan["eligible"] == 2
    pid, = {row["protocol"] for row in items}
    assert pid
    assert all(row["data_end"].startswith(REQUEST["date_to"]) for row in items)
    rows = store.load_run_summaries(ctx.db)
    assert all(row["metrics"]["trades"] > 0 for row in rows)
    run_id, = (row["run_id"] for row in rows if row["metrics"].get("composition"))
    return dict(run_id=run_id, protocol_id=pid, acknowledge=True)


def test_exposure_before_discovery_declines_the_whole_protocol(env):
    client, ctx = env()
    observed(ctx)
    for options in (dict(SPEC, unseen=False), dict(SPEC, validation_to="2025-01-02"),
                    dict(SPEC, gap_days=0), dict(SPEC, family=True), dict(SPEC, family=999999)):
        assert client.post(REVIEW, json=dict(REQUEST, forward=options)).status_code == 400
    assert client.post(REVIEW, json=dict(REQUEST, resume=True)).status_code == 400
    _review(client, REQUEST)
    snap = datasets.capture(ctx.db, "Q", "H1", "2025-03-07", "2025-03-25")
    restored = datasets.load(ctx.db, snap.manifest_id)
    assert restored.spec.execution_profile == json.loads(snap.spec_row["execution_profile"])
    assert set(restored.spec.execution_profile["reference"]) == {"buy", "sell"}
    answer = client.post(REVIEW, json=REQUEST)
    assert answer.status_code == 400 and "já exposta" in answer.json()["message"]


def test_discovery_reproduces_control_keeps_discards_and_blocks_small_samples(env):
    client, ctx = env()
    observed(ctx)
    request = launch(client, ctx)
    key = request["run_id"]
    with pytest.raises(ValueError, match="livro"):
        service.request(ctx.db, request["protocol_id"], "attemptholdout", {}, role="holdout")
    with pytest.raises(ValueError, match="livro"):
        service.holdout_access(ctx.db, request["protocol_id"], "attemptholdout")
    body = dict(request, action="forward", step="select", acknowledge=False)
    assert client.post("/api/validation/jobs", json=body).status_code == 422
    job = evaluate(client, "forward", step="holdout", **request)
    assert job["state"] == "erro" and "ordem" in job["error"]["message"], job
    job = evaluate(client, "forward", step="select", **request)
    assert job["state"] == "concluido", job
    item = verdicts.get(ctx.db, job["result"]["id"])
    assert len(item["payload"]["selection"]["discarded"]) == 1
    assert item["payload"]["reference_receipt"]["signals"] == item["payload"]["verification"]["signals"]
    assert item["payload"]["passed"] is False
    book = client.get("/api/backtests/book/" + key).json()
    assert book["forward"]["step"] is None and "encerrado" in book["forward"]["status"]
    assert evaluate(client, "forward", step="confirm", **request)["state"] == "erro"
    assert evaluate(client, "forward", step="select", **request)["state"] == "erro"
    with ctx.db.engine.connect() as conn:
        assert conn.execute(text("SELECT COUNT(*) FROM _experiment_events WHERE kind='data_access'")).scalar() == 1


@pytest.mark.parametrize("interruption", [False, True])
def test_consumption_of_final_holdout_even_after_process_interruption(env, monkeypatch, interruption):
    # A estatística recebe seus próprios testes. Neste cenário isolamos o controle transacional
    # com um avaliador injetado. Nenhuma conclusão financeira se baseia nesse avaliador.
    client, ctx = env()
    observed(ctx)
    request = launch(client, ctx)
    def successful(*args, **kwargs):
        return dict(passed=True, baseline=dict(checks=dict(sample=True)), adverse=dict(checks=dict(sample=True)))
    monkeypatch.setattr(run_validation, "pair", successful)
    for step in ("select", "confirm"):
        job = evaluate(client, "forward", step=step, **request)
        assert job["state"] == "concluido", job
    if interruption:
        def stop(*args, **kwargs):
            raise ValueError("Interrompido depois do acesso")
        monkeypatch.setattr(run_validation, "pair", stop)
    first = evaluate(client, "forward", step="holdout", **request)
    assert first["state"] == ("erro" if interruption else "concluido"), first
    retry = evaluate(client, "forward", step="holdout", **request)
    assert retry["state"] == "erro" and "já foi aberta" in retry["error"]["message"]
    pid, key = request["protocol_id"], request["run_id"]
    p = forward_plan.protocol(ctx.db, pid)
    with ctx.db.engine.connect() as conn:
        assert len(journal.accesses(conn, [p["context"]["roles"]["holdout"]])) == 1
    record, = store.load_run_summaries(ctx.db, run_id=key)
    assert forward.qualified(ctx.db, record) == (None if interruption else first["result"]["id"])
    assert len(store.load_run_summaries(ctx.db)) == 2


def test_exposure_after_registration_and_during_assessment_invalidates_selection(env, monkeypatch):
    client, ctx = env()
    observed(ctx)
    request = launch(client, ctx)
    original = run_validation.pair
    opened = False

    def exposed(*args, **kwargs):
        nonlocal opened
        if not opened:
            datasets.capture(ctx.db, "Q", "H1", "2025-03-08", "2025-03-22")
            opened = True
        return original(*args, **kwargs)

    monkeypatch.setattr(run_validation, "pair", exposed)
    result = evaluate(client, "forward", step="select", **request)
    assert opened and result["state"] == "erro" and "já exposta" in result["error"]["message"], result
    assert not verdicts.latest(ctx.db, run_id=request["run_id"])
    assert evaluate(client, "forward", step="confirm", **request)["state"] == "erro"


def test_original_budget_and_access_journal_are_required(env):
    client, ctx = env()
    observed(ctx)
    if "ROBOTS" not in ctx.config:
        ctx.config["ROBOTS"] = {}
    ctx.config["ROBOTS"]["batch_max_jobs"] = "5"
    review = client.post(REVIEW, json=REQUEST)
    assert review.status_code == 400 and "orçamento" in review.json()["message"]
    ctx.config["ROBOTS"]["batch_max_jobs"] = "6"
    request = launch(client, ctx)
    ctx.config["ROBOTS"]["batch_max_jobs"] = "3"
    job = evaluate(client, "forward", step="select", **request)
    assert job["state"] == "erro" and "Orçamento" in job["error"]["message"]
    ctx.config["ROBOTS"]["batch_max_jobs"] = "6"
    with ctx.db.engine.begin() as conn:
        conn.execute(text("UPDATE _experiment_events SET event_id='tampered' WHERE kind='data_access'"))
    result = evaluate(client, "forward", step="select", **request)
    assert result["state"] == "erro" and "Acesso não previsto" in result["error"]["message"]
    assert not verdicts.latest(ctx.db, run_id=request["run_id"])

def test_evaluations_use_research_currency_and_return_only_this_book(env, monkeypatch):
    client, ctx = env()
    observed(ctx)
    ctx.config["STRATEGY"]["account_currency"] = ""
    conditions = dict(account_currency="USD", commission_per_lot=2, slippage_points=1)
    request = launch(client, ctx, dict(REQUEST, study_risk_pct=.5, study_costs=conditions))
    def scorer(*args, **kwargs):
        return dict(passed=True, baseline=dict(checks=dict(sample=True)), adverse=dict(checks=dict(sample=True)))
    monkeypatch.setattr(run_validation, "pair", scorer)
    for step in ("select", "confirm"):
        job = evaluate(client, "forward", step=step, **request)
        assert job["state"] == "concluido", job
    for run in store.load_run_summaries(ctx.db):
        book = client.get("/api/backtests/book/"+run["run_id"]).json()
        items = [row for row in book["evidence"] if row["kind"] == "forward"]
        if run["run_id"] == request["run_id"]:
            assert [item["payload"]["step"] for item in items] == ["select", "confirm"]
            assert [item["id"] for item in items] == book["forward"]["evidence_ids"]
        else:
            assert not items
    assert ctx.config.get("STRATEGY", "account_currency") == ""
