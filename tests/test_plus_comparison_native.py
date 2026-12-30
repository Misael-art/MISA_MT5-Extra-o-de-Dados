"""Sessão DEMO simulada. Os pedidos usam a fila de validação e o catálogo reais."""
from types import SimpleNamespace
import time

import pytest
from sqlalchemy import text

from mt5_extracao.api import comparison_native as native
from mt5_extracao.composition import ultra
from mt5_extracao.experiments.schema import digest, encoded
from mt5_extracao.laboratory import champion_portfolio as portfolio, gradient_demo, gradient_study
from mt5_extracao.presets import execution
from mt5_extracao.robots import ultra_attempts as attempts, ultra_market_runner as runner
from tests.test_mt5_plus_studies import env
from tests.test_plus_candidates import robot, saved_s09

ROOT = "/api/backtests/comparison"
TESTER = "/api/backtests/tester"
JOBS = "/api/validation/jobs"
START = 1736121600000
DAY = 86400000


def submit(client, target):
    response = client.post(TESTER, json=dict(action="comparison_pending", target=target))
    assert response.status_code == 202, response.text
    job = response.json()
    until = time.monotonic()+30
    while job["state"] in ("na_fila", "executando") and time.monotonic() < until:
        time.sleep(.03)
        job = client.get(JOBS + "/" + job["job_id"]).json()
    return job


def test_empty_and_strict_demo(env):
    client, _ = env()
    for kind in ("tester", "ultra"):
        assert client.get(ROOT+"/native?kind="+kind).json() == {"items":[]}
    assert client.get(ROOT+"/native?kind=ultra&day=2025-02-30").status_code == 422
    target = dict(action="tester_demo", run_id="b"*32, robot="r", package="c"*64,
                  fingerprint="d"*64, mode="backtest", acknowledge=True)
    request = dict(action="comparison_pending", target=target)
    assert client.post(JOBS, json=request).status_code == 422
    for change in (dict(mode="replay"),dict(acknowledge=False),dict(login="x"),dict(action="ultra_prepare")):
        assert client.post(TESTER, json=dict(request, target=dict(target, **change))).status_code == 422


@pytest.mark.parametrize("count", [0, 2])
def test_expert_older_than_replays_and_recheck_in_queue(env, robot, monkeypatch, count):
    client, ctx = env()
    doc = saved_s09(client, ctx)
    data = doc["candidate"]
    monkeypatch.setattr(native.presets,"_catalog",lambda *_:[robot])
    read = lambda: client.get(ROOT+"/native?kind=tester").json()["items"][0]
    assert read()["status"] == "blocked"
    terms = dict(currency="BRL",reference_currency="BRL",margin_model="native_reference",blockers=[])
    monkeypatch.setattr(native.store,"load_run_summaries",lambda db,run_id:[dict(metrics=dict(financial_evidence=terms))])
    target = read()["target"]
    match, = native.candidates.options([robot], doc)[0]
    assert target["package"] == match["package"] and read()["status"] == "pending"
    calls = []
    inputs = dict(session="a"*32, tester=True, demo=True, complete=True, compared=True, preset_verified=True)
    metrics = dict(trades=count, currency="BRL", net_profit=count*2, cash_reconciled=True, visual=False)
    row = dict(run_id="e"*32, source="strategy tester", native_inputs=inputs, robot_key=robot.key,
               symbol="ZETA", timeframe="M5", data_start=match["tests"]["start"], data_end=match["tests"]["end"],
               metrics=metrics)
    proof = dict(run_id=row["run_id"], session=inputs["session"], inputs=inputs, mode="backtest",
                 package_hash=match["package"], execution_hash=match["execution"], resources_released=True,
                 test_context=match["tests"], history_revision=data["history"], allows_live=False,
                 actual_mode=dict(tester=True, demo=True, visual=False), created_at="2025-01-01",
                 status="reconciled_backtest" if count else "contract_only", **metrics)

    def launch(ctx, request, **kw):
        assert request == target
        calls.append(request)
        execution._save_evidence(ctx.db,proof)
        if not count:
            raise ValueError("Só contrato")
        return dict(run_id=row["run_id"])

    monkeypatch.setattr(native.candidate_view, "execute", launch)
    monkeypatch.setattr(native.store, "load_runs", lambda db,run_id:[row] if run_id == row["run_id"] else [])
    assert submit(client,dict(target,package="0"*64))["state"] == "erro"
    first = submit(client,target)
    assert first["state"] == "concluido", first
    assert first["result"]["ids"] == ["book:"+row["run_id"]] and not first["result"]["reused"]
    for i in range(6):
        execution._save_evidence(ctx.db,dict(proof,run_id=str(i)*32, mode="replay",created_at="2025-02-01"))
    assert read()["status"] == "saved"
    assert submit(client,target)["result"]["reused"]
    row["metrics"] = dict(metrics,net_profit=100)
    assert read()["status"] == "blocked"
    assert submit(client,target)["state"] == "erro"
    assert len(calls) == 1


def make_plan(db):
    context = dict(symbol="EURUSD",timeframe="M5")
    routes = [dict(context, strategy=s, priority=i, magic=10+i, parameters={}, orientation={}, source="M5",
                   units={}, operations={}, revision=1, candidate="a", package="b", origin="c")
              for i,s in enumerate(("ema_atr","donchian"))]
    plan = dict(context, schema=portfolio.SCHEMA, variant="plus", study={"full":{}}, routes=routes,
                index=ultra.index(routes, **context), basis=dict(protocol="p"), start_msc=START,
                end_msc=START+2*DAY, deposit_cents=10000, activation_authorized=False, economic_approval=False)
    plan["plan_sha256"] = digest(plan)
    portfolio.save(db,plan)
    return plan


def test_verified_portfolio_graph_and_no_duplicate_even_after_new_ready(env, monkeypatch, tmp_path):
    client,ctx = env()
    db = ctx.db
    plan = make_plan(db)
    key = plan["plan_sha256"]
    read = lambda:client.get(ROOT+"/native?kind=ultra").json()["items"][0]
    assert read()["prepare"] == dict(action="ultra_prepare",plan=key)
    item = attempts.move(db,attempts.create(db,key),"ready",manifest="a"*64)
    target = read()["target"]
    assert target["attempt"] == item["attempt"]
    calls = []
    monkeypatch.setattr(attempts,"folder",lambda *args:tmp_path)

    def launch(ctx,request,**kw):
        calls.append(request)
        state = attempts.move(db,item,"reserved",session="d"*32)
        for stage in ("compiling","testing","collecting"):
            state = attempts.move(db,state,stage)
        def deal(offset,kind,volume,profit):
            return dict(position=12,type="DEAL_TYPE_"+("BUY" if kind=="IN" else "SELL"),
                        entry="DEAL_ENTRY_"+kind,owner=10,steps=volume,msc=START+offset,profit=profit,
                        price=1.05,commission=-1,swap=0,fee=0)
        ledger = dict(owners=[dict(magic=10)],issues=[],final=dict(cash=10047),
                      deals=[deal(5,"IN",2,0),deal(8,"OUT",1,60),deal(DAY+5,"OUT",1,-10)])
        receipt = dict(attempt=state["attempt"],manifest_hash=state["manifest"],preset=dict(policy=plan),
                       account_currency="USD",mode="portfolio",status="portfolio_matches",comparison=ledger)
        receipt_id = digest(receipt)
        (tmp_path/("receipt-"+receipt_id+".json")).write_text(encoded(receipt))
        return attempts.summary(attempts.move(db,state,"verified",result=dict(currency="USD"),receipt=receipt_id))

    monkeypatch.setattr(native.ultra_view,"execute",launch)
    job = submit(client,target)
    assert job["state"] == "concluido",job
    series_id = "ultra:"+item["attempt"]+":portfolio"
    assert job["result"]["ids"] == [series_id]
    args = dict(start="2025-01-06",end="2025-01-07",interval="day",run=series_id,side=1)
    series, = client.get(ROOT+"/series",params=args).json()["series"]
    assert series["totals"]["net"] == .47 and series["totals"]["count"] == 1
    assert not series["points"][0]["count"] and series["points"][1]["net"] == .47
    for _ in range(13):
        attempts.move(db,attempts.create(db,key),"ready")
    assert read()["ids"] == [series_id]
    assert submit(client,target)["result"]["reused"] and len(calls)==1
    next(tmp_path.glob("receipt-*.json")).write_text("{}")
    assert read()["status"] == "blocked"
    assert submit(client,target)["state"] == "erro" and len(calls)==1


def test_research_by_signature_and_day(env, monkeypatch):
    client,ctx = env()
    scope = dict(symbol="EURUSD",timeframe="M5")
    plan = dict(schema=gradient_study.SCHEMA,scope=scope,routes=[dict(preset=k,strategy=k) for k in ("a","b")])
    sig = digest(plan)
    with ctx.db.engine.begin() as conn:
        conn.execute(text(gradient_study._DDL))
        conn.execute(text("INSERT INTO _gradient_research VALUES (:s,'a',:p,'now')"),dict(s=sig,p=encoded(plan)))
    monkeypatch.setattr(gradient_demo,"offer",lambda p:dict(allowed=True))
    read = lambda d:client.get(ROOT+"/native?kind=ultra&day="+d).json()["items"][0]
    target = read("2025-01-06")["target"]
    assert target["signature"]==sig and not read("")["target"]
    cell = dict(scope,start=START,end=START+DAY)
    attempt = "2"*32
    policy = dict(scope,start_msc=START,end_msc=START+DAY,
                  routes=[dict(gradient_preset=dict(signature=k)) for k in ("x","y")])
    ids = ["ultra:"+attempt+":1","ultra:"+attempt+":2"]
    calls = []
    def launch(ctx,robots,request,guard,progress,*,only_missing):
        assert request==target and only_missing
        calls.append(request)
        proof = dict(signature=sig,attempt=attempt,receipt="z",cell=cell,
                     participants=[dict(priority=i,research=r,native=n) for i,(r,n) in enumerate(zip("ab","xy"))])
        with ctx.db.engine.begin() as conn:
            conn.execute(text(gradient_demo._DDL))
            conn.execute(text("INSERT INTO _gradient_demo_links VALUES (:a,:s,'z',:p)"),
                         dict(a=attempt,s=sig,p=encoded(proof)))
        return dict(attempt=attempt)
    monkeypatch.setattr(gradient_demo,"execute",launch)
    monkeypatch.setattr(native,"_diagnostic",lambda *_:(ids,dict(attempt=attempt,receipt="z"),
                                                        dict(preset=dict(policy=policy))))
    assert submit(client,target)["result"]["ids"]==ids
    monkeypatch.setattr(attempts,"read",lambda *_:dict(result=dict(cycle_report=dict(start=START))))
    assert read("2025-01-06")["status"]=="saved" and read("2025-01-07")["status"]=="pending"
    assert submit(client,target)["result"]["reused"] and len(calls)==1


def test_daily_exact_tape_prevents_second_preparation(env,monkeypatch):
    _,ctx=env()
    plan=dict(purpose="diagnostic_only",plan_sha256="a"*64)
    guard=SimpleNamespace(check=lambda:None,limits=SimpleNamespace(max_jobs=10))
    monkeypatch.setattr(ctx.gateway,"portfolio_observation",lambda *_:(None,{}))
    monkeypatch.setattr(native.ultra_diagnostic,"benchmark",lambda *a,**k:plan)
    monkeypatch.setattr(runner,"prepare",lambda *a,**k:pytest.fail("preparo repetido"))
    monkeypatch.setattr(attempts,"evidence",lambda db,config,s:dict(status=plan["purpose"],comparison=s["result"]))
    window=dict(symbol="EURUSD",source=dict(server="s"),account=dict(currency="USD",leverage=100))
    item=attempts.create(ctx.db,plan["plan_sha256"])
    def run():
        return runner.diagnostic(ctx,[],window,2,acknowledge=True,guard=guard,progress=lambda _:None,only_missing=True)
    with pytest.raises(ValueError,match="tentativa"):
        run()
    item=attempts.move(ctx.db,item,"ready")
    item=attempts.move(ctx.db,item,"reserved",session="a"*32)
    for stage in ("compiling","testing","collecting"):
        item=attempts.move(ctx.db,item,stage)
    item=attempts.move(ctx.db,item,"insufficient",result=dict(cycle_report=dict(rows=[{}])))
    assert run()["reused"]


def test_incomplete_native_receipt_blocks_automatic_retry(env):
    _,ctx=env()
    package="1"*64
    with ctx.db.engine.begin() as conn:
        conn.execute(text("CREATE TABLE IF NOT EXISTS _native_input_receipts "
                          "(run_id TEXT PRIMARY KEY, receipt_json TEXT NOT NULL)"))
        conn.execute(text("INSERT INTO _native_input_receipts VALUES ('x',:r)"),
                     dict(r=encoded(dict(runtime_binding=dict(preset_hash=package)))))
    with pytest.raises(ValueError,match="tentativa"):
        native._tester_result(ctx.db,{},dict(execution="0"*64,package=package))
    assert native._tester_result(ctx.db,{},dict(execution="0"*64,package="2"*64))==[]
