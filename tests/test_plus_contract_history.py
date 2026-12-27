"""Contrato histórico pelo mesmo serviço de instrumentos e pela revisão da bateria do Plus."""
from copy import deepcopy
import hashlib
import json

from sqlalchemy import inspect
import pytest

from mt5_extracao.analytics import datasets, instruments, data_eligibility
from mt5_extracao.api.contracts_view import observe
from mt5_extracao.api.instrument_history import SCHEMA, MAX_BYTES
from mt5_extracao.robots import budget
from tests.test_backtest_contract import Reference
from tests.test_mt5_plus_studies import env, _bars
from tests.test_plus_batch_review import _review, _submit, REVIEW, wait
from tests.test_plus_forward import REQUEST

ROOT = "/api/data/contracts/history"


@pytest.fixture
def new_database(env, tmp_path):
    """Isola a prova de revisão sem DDL da base de estudos que já tem instrumentos."""
    from mt5_extracao.database_manager import DatabaseManager
    client, ctx = env()
    db = ctx._db = DatabaseManager(db_path=str(tmp_path / "vazio.db"), broker_utc_offset=0)
    try:
        assert not inspect(db.engine).has_table(instruments.TABLE)
        yield client, ctx
    finally:
        db.close()


def bulletin(symbol="Q"):
    demo = Reference()
    values = observe(symbol, vars(demo.account_info()), lambda name, *args: getattr(demo,name)(*args))
    financial = values.pop("execution_profile")
    financial.update(source="documented", margin_rates=dict(base="EUR", fixed=True, buy=1., sell=1.),
                     observed_at="2024-12-14T09:00:00-03:00")
    return dict(schema=SCHEMA, symbol=symbol, bulletin="Termos 12", known_at="2024-12-21T12:00:00Z",
                valid_from="2024-12-24T00:00:00Z", valid_to="2025-07-01T00:00:00Z",
                specification=values, execution_profile=financial, spread_profile=dict(
                hours=[2]*24, open=[2]*24, measured_from="2024-12-10T00:00:00Z",
                measured_until="2024-12-20T00:00:00Z", ticks=3000, days=10))


def prepare(ctx, symbol="Q", *, select=None):
    db = ctx.db
    ctx.config["STRATEGY"] = dict(account_currency="USD", slippage_points="1", commission_per_lot="2")
    bars = _bars(102*24, freq="h", start="2025-01-01")
    if select is not None:
        bars = select(bars).reset_index(drop=True)
    for col in ("open", "high", "low", "close"):
        bars[col] = (bars[col]/1000+1).round(5)
    assert db.save_ohlcv_data(symbol, "1 hora", bars, source=dict(provider="fixture", server="Fake-Demo"))
    table = db.find_table_for_symbol(symbol, "1 hora")
    saved = db.load_ohlcv(symbol, "1 hora")
    proof = data_eligibility.acquisition(saved, "bars", origin="observed", symbol=symbol, timeframe="H1")
    db.record_block(table, saved.time.min().to_pydatetime(), saved.time.max().to_pydatetime(),
                    len(saved), "ok", "fixture", quality=proof)


def body(data, **kw):
    return dict(symbol="Q",document=json.dumps(data),**kw)


def test_contract_preview_commit_and_frozen_candidate_review(new_database):
    client,ctx = new_database
    db = ctx.db
    prepare(ctx)
    doc = bulletin()
    check = client.get(ROOT,params=dict(symbol="Q")).json()
    assert check["template"]["execution_profile"]["server"] == "Fake-Demo"
    assert check["count"] == 0
    before = client.post(REVIEW,json=REQUEST)
    assert before.status_code == 400 or before.json()["eligible"] == 0
    assert not inspect(db.engine).has_table(instruments.TABLE)
    reply = client.post(ROOT,json=body(doc))
    assert reply.status_code == 200,reply.text
    result = reply.json()
    assert not result["revision"] and result["earliest"] == "2024-12-24T00:00:00+00:00"
    assert not inspect(db.engine).has_table(instruments.TABLE)
    commit = body(doc,attested=True,review_id=result["review_id"])
    assert client.post(ROOT,json=dict(commit,attested=False)).status_code == 422
    changed = dict(doc,bulletin="Correção 2")
    assert client.post(ROOT,json=body(changed,attested=True,review_id=result["review_id"])).status_code == 409
    saved = client.post(ROOT,json=commit).json()
    assert saved["revision"] and not saved["activation_authorized"]
    assert client.post(ROOT,json=commit).json()["revision"] == saved["revision"]
    history = client.get(ROOT,params=dict(symbol="Q")).json()
    line, = history["items"]
    assert line["revision_id"] == saved["revision"]
    assert line["source"].endswith("#"+hashlib.sha256(commit["document"].encode()).hexdigest())
    assert db.get_symbol_spec("Q") is None
    assert client.post(ROOT,json=body(changed)).status_code == 422
    plan = _review(client,REQUEST)
    assert plan["eligible"] == 2 and plan["exploratory"] == 0
    task = wait(client,_submit(client,plan).json())
    assert task["state"] == "concluido" and task["result"]["summary"]["tested"] == 2
    frozen = datasets.load(db,budget.checkpoint(db,task["batch_id"])["plan"]["jobs"][0]["data_manifest_id"])
    assert frozen.spec.provenance["specification_revisions"] == [saved["revision"]]
    assert frozen.spec.spread_by_hour == (2,)*24


def test_document_guards_do_not_write_to_the_database(new_database):
    client,ctx = new_database
    prepare(ctx)
    doc = bulletin()
    assert client.get(ROOT,params=dict(symbol="Z")).status_code == 409
    assert client.post(ROOT,json={"symbol":"Q"}).status_code == 422
    for raw in ('[]','{"x":NaN}',"x"*(MAX_BYTES+1),'{"schema":"a",' + json.dumps(doc)[1:]):
        assert client.post(ROOT,json={"symbol":"Q","document":raw}).status_code == 422
    for path,value in (
        ("valid_from","2025-09-29"), ("symbol","Z"), ("bulletin","login@dominio"),
        ("known_at","2024-12-17T12:00:00Z"), ("known_at","2025-07-07T00:00:00Z"),
        ("valid_to","2024-12-21T12:02:00Z"), ("known_at","2024-12-30T12:00:00"),
        ("specification.swap_long",None), ("specification.digits",True), ("specification.tick_size",0),
        ("specification.volume_step",.03), ("specification.login",0),
        ("execution_profile.source","mt5"), ("execution_profile.server","Other-Demo"),
        ("execution_profile.observed_at","2025-01-01T00:00:00Z"),
        ("execution_profile.reference.buy.margin",.01), ("execution_profile.reference.sell.margin",.1),
        ("execution_profile.reference.sell.price",1.166242), ("execution_profile.leverage",1000),
        ("execution_profile.margin_rates.buy",0), ("execution_profile.margin_rates.sell",False),
        ("execution_profile.margin_rates.base",None), ("execution_profile.margin_rates.fixed",False),
        ("specification.point",.01), ("specification.contract_size",10), ("specification.digits",3),
        ("execution_profile.reference.buy.margin",0), ("execution_profile.reference.sell.gain",200),
        ("execution_profile.reference.buy.loss",50), ("execution_profile.swap_known",False),
        ("execution_profile.reference.sell.price",0),
        ("execution_profile.reference.buy.volume", True),
        ("spread_profile.open", [2]*23), ("spread_profile.hours", [2]*23+[None]),
        ("spread_profile.ticks",4), ("spread_profile.days",99),
        ("spread_profile.measured_until","2025-01-07T00:00:00Z"),
    ):
        changed = deepcopy(doc)
        node = changed
        *parents, key = path.split(".")
        for parent in parents:
            node = node[parent]
        node[key] = value
        answer = client.post(ROOT,json=body(changed))
        assert answer.status_code == 422, (path,answer.text)
    assert not inspect(ctx.db.engine).has_table(instruments.TABLE)


def test_history_change_requires_new_review_and_no_backfill(env):
    client,ctx = env()
    prepare(ctx)
    def check(doc):
        response = client.post(ROOT,json=body(doc))
        assert response.status_code == 200, response.text
        return body(doc,attested=True,review_id=response.json()["review_id"])

    initial = dict(bulletin(),bulletin="Boletim São José",valid_from="2024-12-01T00:00:00Z",
                   known_at="2025-01-12T12:00:00Z")
    correction = deepcopy(initial)
    correction.update(bulletin="Boletim posterior",known_at="2025-01-30T12:00:00Z")
    correction["specification"]["swap_long"] = -2.0
    first, other = check(initial),check(correction)
    result = client.post(ROOT,json=first).json()
    assert result["earliest"] == "2025-01-12T12:00:00+00:00"
    assert client.post(ROOT,json=other).status_code == 409
    corrected = client.post(ROOT,json=check(correction)).json()
    facts = instruments.history(ctx.db,"Q")
    assert len(facts) == 2
    assert instruments.specification(facts,"2025-01-12T11:59:59Z") is None
    assert instruments.specification(facts,"2025-01-12T12:00:00Z")["revision_id"] == result["revision"]
    assert instruments.specification(facts,"2025-01-30T12:00:00Z")["revision_id"] == corrected["revision"]
    assert instruments.specification(facts,"2025-07-01T00:00:00Z") is None
    late = datasets.capture(ctx.db,"Q","H1","2025-01-13","2025-01-22")
    assert late.spec.provenance["specification_status"] == "late_revision"



OFFSET = dict(hours=-3, source="Fuso A", fixed=True)


def test_user_declared_study_offset_is_reviewed_preserved_and_isolated(env):
    client,ctx = env()
    prepare(ctx)
    db = ctx.db
    db.offset_declared = False
    db.broker_utc_offset = -3.
    original = dict(ctx.config["APP"]) if "APP" in ctx.config else None
    doc = bulletin()
    check = client.post(ROOT,json=body(doc)).json()
    assert client.post(ROOT,json=body(doc,attested=True,review_id=check["review_id"])).status_code == 200
    assert client.post(REVIEW,json=REQUEST).status_code == 400
    for wrong in (None,True,dict(OFFSET,fixed=1),dict(OFFSET,hours="2"),dict(OFFSET,hours=-14.25),
                  dict(OFFSET,hours=True),dict(OFFSET,hours=1.253),dict(OFFSET,source=""),dict(OFFSET,login="x")):
        assert client.post(REVIEW,json=dict(REQUEST,study_clock=wrong)).status_code == 400
    def reviewed(**kw):
        return _review(client,dict(REQUEST,study_clock=dict(OFFSET,**kw)))
    a,b = reviewed(hours=0),reviewed(hours=2.5)
    assert b["eligible"] == 2 and b["study_clock"] == dict(OFFSET,hours=2.5)
    assert b["clock"]["broker_utc_offset"] == 2.5 and b["clock"]["offset_state"] == "declared"
    assert a["review_id"] != b["review_id"] != reviewed(hours=2.5,source="Outra")["review_id"]
    assert a["details"][0]["fingerprint"] != b["details"][0]["fingerprint"]
    assert db.time_context()["offset_state"] == "unknown"
    changed = dict(b["request"],study_clock=OFFSET)
    assert client.post("/api/backtests/batches",json=dict(changed,review_id=b["review_id"])).status_code==409
    assert client.post("/api/backtests/batches",json=changed).status_code==409
    job = wait(client,_submit(client,b).json())
    assert job["state"] == "concluido",job
    journal = budget.checkpoint(db,job["batch_id"])
    assert journal["plan"]["context"]["study_clock"] == b["study_clock"]
    for item in journal["plan"]["jobs"]:
        snap = datasets.load(db,item["data_manifest_id"])
        assert snap.manifest["time"]["broker_utc_offset_hours"] == 2.5
        assert snap.manifest["time"]["offset_state"] == "declared"
    key = job["result"]["batch"][0]["run"]["run_id"]
    assert client.get("/api/backtests/book/"+key).json()["clock"]["broker_utc_offset_hours"] == 2.5
    assert db.time_context()["offset_state"] == "unknown" and db.broker_utc_offset == -3.
    assert (dict(ctx.config["APP"]) if "APP" in ctx.config else None) == original
    db.offset_declared = True
    assert client.post(REVIEW,json=dict(REQUEST,study_clock=dict(OFFSET,hours=1))).status_code == 400
    db.time_basis = "utc"
    assert client.post(REVIEW,json=dict(REQUEST,study_clock=OFFSET)).status_code == 400


def charges():
    cases = ("buy_entry", "buy_exit", "sell_entry", "sell_exit")
    return dict(report_sha256=hashlib.sha256(b"extrato do cenario QA").hexdigest(), commission_per_lot=0,
                slippage_points=0, deals={k:dict(line=i+10, at=f"2024-12-13T10:00:0{i}Z", volume=.1, quote=1.15,
                                                price=1.15, commission=0., fee=0.) for i,k in enumerate(cases)})


def test_zero_fees_require_previous_operations_in_both_directions(env):
    client, ctx = env()
    prepare(ctx)
    doc = bulletin()
    sample = charges()
    doc["execution_profile"]["charges"] = sample
    for change in (dict(line=10), dict(volume=.012), dict(commission=-.01), dict(quote=1.15001),
                   dict(at="2024-12-22T10:00:00Z"), dict(fee=-.01)):
        other = deepcopy(doc)
        other["execution_profile"]["charges"]["deals"]["sell_exit"].update(change)
        assert client.post(ROOT, json=body(other)).status_code == 422
    sample["report_sha256"] = "incompleta"
    assert client.post(ROOT, json=body(doc)).status_code == 422
    sample.update(charges())
    preview = client.post(ROOT, json=body(doc))
    assert preview.status_code == 200, preview.text
    commit = body(doc, attested=True, review_id=preview.json()["review_id"])
    assert client.post(ROOT, json=commit).json()["revision"]
    assert client.post(REVIEW, json=REQUEST).status_code == 400  # custos da seleção divergem do extrato
    settings = dict(account_currency="USD", commission_per_lot=0., slippage_points=0.)
    plan = _review(client, dict(REQUEST, study_costs=settings))
    assert plan["eligible"] == 2 and plan["exploratory"] == 0
    snapshot = dict(plan["request"]["study_costs"])
    assert snapshot == settings


def test_unproven_zero_is_still_exploratory(env):
    client, ctx = env()
    prepare(ctx)
    doc = bulletin()
    preview = client.post(ROOT, json=body(doc))
    commit = body(doc, attested=True, review_id=preview.json()["review_id"])
    assert client.post(ROOT, json=commit).json()["revision"]
    settings = dict(account_currency="USD", commission_per_lot=0., slippage_points=0.)
    assert client.post(REVIEW, json=dict(REQUEST, study_costs=settings)).status_code == 400


@pytest.mark.parametrize("fixed", [True, False])
def test_documented_margin_rates_and_floating_restriction(env, fixed):
    client,ctx = env()
    prepare(ctx)
    doc = bulletin()
    profile = doc["execution_profile"]
    if fixed:
        profile["margin_rates"].update(buy=1.15, sell=2.)
        profile["reference"]["buy"]["margin"] = round(profile["reference"]["buy"]["margin"]*1.15, 2)
        profile["reference"]["sell"]["margin"] *= 2
    else:
        profile["margin_rates"].update(fixed=False, buy=None, sell=None)
    confirm = client.post(ROOT, json=body(doc))
    assert confirm.status_code == 200,confirm.text
    saved = body(doc, attested=True, review_id=confirm.json()["review_id"])
    assert client.post(ROOT,json=saved).json()["revision"]
    if fixed:
        assert _review(client,REQUEST)["eligible"] == 2
    else:
        assert client.post(REVIEW,json=REQUEST).status_code == 400
        request = {k:v for k,v in REQUEST.items() if k != "forward"}
        assert _review(client,dict(request,strict=False))["exploratory"] == 2


def test_reviewed_offset_belongs_to_the_battery_book(env):
    import time
    client, ctx = env()
    ctx.db.offset_declared = False
    ctx.db.broker_utc_offset = -3.
    selected = next(r["table"] for r in ctx.db.data_inventory() if r["symbol"] == "X" and r["rows"] == 800)
    body = dict(robots=["python:ema_atr"], series=[selected], study_clock=dict(OFFSET,hours=5.75))
    url = "/api/data/battery"
    request = client.post(url+"-review", json=body)
    assert request.status_code == 200, request.text
    result = request.json()
    assert result["clock"]["broker_utc_offset"] == 5.75
    assert client.post(url, json=body).status_code == 409
    confirmed = dict(body, review_id=result["review_id"])
    assert client.post(url,json=dict(confirmed, study_clock=OFFSET)).status_code == 409
    answer = client.post(url,json=confirmed)
    assert answer.status_code == 202,answer.text
    job = answer.json()
    deadline = time.monotonic()+75
    while job["state"] in ("na_fila","executando"):
        assert time.monotonic() < deadline
        time.sleep(.1)
        job = client.get(url+"/"+job["job_id"]).json()
    assert job["state"] == "concluido", job.get("lines")
    run = job["result"]["batch"][0]["run"]["run_id"]
    clock = client.get("/api/backtests/book/"+run).json()["clock"]
    assert clock["broker_utc_offset_hours"] == 5.75
    assert ctx.db.time_context()["offset_state"] == "unknown" and ctx.db.broker_utc_offset == -3.
