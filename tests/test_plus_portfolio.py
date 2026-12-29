"""Composição de pesquisa em base descartável. As provas simuladas nunca habilitam uma conta."""
from copy import deepcopy
from types import SimpleNamespace

import pytest
from sqlalchemy import text

from mt5_extracao.api import run_assessments
from mt5_extracao.api.studies import StudyError
from mt5_extracao.composition import native, ultra
from mt5_extracao.experiments import forward, run_validation
from mt5_extracao.experiments.schema import digest, encoded
from mt5_extracao.laboratory import champion_portfolio as portfolio
from mt5_extracao.presets import STRATEGY_EXPERT, manual, candidates, candidate_parity, execution
from mt5_extracao.robots import tester_history
from mt5_extracao.strategies import verdicts
from tests.test_mt5_plus_studies import env  # noqa: F401
from tests.test_plus_forward import evaluate
from tests.test_plus_forward_group import _setup, _assessment, _book
from tests.test_plus_shared_native import synthetic


def _route(i, *, entry=None, exit_mode=1):
    return dict(strategy="x", parameters=dict(a=i if entry is None else entry), orientation="normal",
                priority=i, magic=portfolio.MAGIC_BASE+i, symbol="TEST", timeframe="H1", source="H1", units=5,
                operations=dict(mode=exit_mode), origin=f"{i:032x}", candidate=digest(["qa",i]), package=digest([i]),
                comparison=digest([i,i]), revision=1, risk_pct=".5",
                inputs=dict(InpRiskPct=".50", InpDailyLossPct="2", InpWeeklyLossPct="4", InpMaxDrawdownPct="10"))


def test_identical_condition_renaming_and_only_risk_changes_cannot_duplicate_exposure():
    a, b = _route(0), _route(1, entry=0)
    b["risk_pct"] = b["inputs"]["InpRiskPct"] = ".25"
    with pytest.raises(ValueError, match="repetem"):
        ultra.index([a,b],"TEST","H1")
    b["operations"] = dict(mode=2)
    for field, value in (("magic",a["magic"]), ("priority",0), ("symbol","OTHER"), ("timeframe","H4")):
        with pytest.raises(ValueError):
            ultra.index([a,dict(b,**{field:value})],"TEST","H1")
    idx = ultra.index([a,b],"TEST","H1")
    assert idx["conditions"] == 2 and len(idx["groups"]) == 1


def test_dispatch_ten_thousand_artificial_conditions_with_sparse_and_simultaneous_events():
    items = [_route(i, entry=i//5, exit_mode=i%5) for i in range(10000)]
    idx = ultra.index(items, "TEST","H1")
    indexed = ultra.DecisionIndex([idx])
    signals = indexed.signals("TEST","H1")
    assert len(signals) == 2000 and not indexed.signals("TEST","H4")
    assert indexed.dispatch("TEST","H1","long",[signals[-1],signals[0]]) == [*range(5),*range(9995,10000)]
    assert indexed.dispatch("TEST","H1","short",reversed(signals)) == list(range(10000))
    assert indexed.dispatch("TEST","H1","protect",[]) == []
    for series,event,keys in (("H4","long",[]),("H1","other",[]),("H1","short",[signals[0]]*2),
                              ("H1","long",["unknown"])):
        with pytest.raises(ValueError):
            indexed.dispatch("TEST",series,event,keys)
    with pytest.raises(ValueError):
        ultra.DecisionIndex([idx,idx])


def _trade(i, t=1, end=4, money=100, risk=100, margin=100, seq=0):
    return dict(owner=i, seq=seq, risk_cents=risk, margin_cents=margin, entry_msc=t, exit_msc=end, net=money)


def _policy(trades, cap=1, routes=None):
    scope = dict(protocol="demo", symbol="TEST", timeframe="H1", start_msc=0, end_msc=100, deposit_cents=1000000,
                 terms=dict(leverage=100), currency="USD")
    return portfolio.freeze(scope, routes or [_route(i) for i in range(3)], trades, dict(cap_pct=cap), check=lambda:None)


def test_competition_and_non_additive_contribution_uses_fixed_order_never_profit(env):
    verify_projection(env)


def verify_projection(env):
    client, ctx = env()
    db = ctx.db
    cases = [_trade(2,money=300),_trade(1,money=-50),_trade(0,money=100)]
    policy = _policy(cases)
    assert policy == _policy(list(reversed(cases)))
    study = policy["study"]
    assert (study["full"]["n"],study["full"]["net_cents"],study["full"]["peak"],study["full"]["overlap"]) == (2,50,2,1)
    assert study["full"]["blocked"] == {"cap":1} and study["full"]["accepted_by_owner"] == {"0":1,"1":1}
    assert [row["contribution_cents"] for row in study["marginal"]] == [-200,-350,0]
    assert not policy["economic_approval"] and not policy["activation_authorized"] and not study["approved"]
    saved = portfolio.save(db, policy)
    assert portfolio.save(db, policy) == saved and portfolio.read(db, saved) == policy
    assert len(portfolio.recent(db,"demo")) == 1
    url = "/api/backtests/ultra/plans/"+saved
    assert client.get(url).json() == portfolio.summary(policy)
    doc = client.get(url+"?download=true")
    assert doc.content == encoded(policy).encode() and doc.headers["content-disposition"].startswith("attachment;")
    assert client.get(url+"0").status_code == 409
    altered = deepcopy(policy)
    altered["routes"][1]["risk_pct"] = "1"
    with pytest.raises(ValueError):
        portfolio.save(db,altered)
    with db.engine.begin() as conn:
        conn.execute(text("UPDATE _plus_ultra_plans SET payload_json=:altered"),dict(altered=encoded(altered)))
    assert client.get(url).status_code == 409


def test_position_limits_apply_gross_margin_owner_and_open_reservations_to_each_admission():
    cases = [_trade(0,margin=300000),_trade(0,seq=1),_trade(1,margin=491000),
             _trade(2,risk=5001),_trade(1,t=5,end=7,seq=1,margin=490000)]
    full = _policy(cases)["study"]["full"]
    assert full["peak_margin_cents"] == 490000 and full["overlap"] == 0 and full["n"] == 2
    assert full["blocked"] == dict(owner=1, margin=1, volume=1)
    for bad in (True,0,.49,1.01,float("inf"),float("nan")):
        with pytest.raises(ValueError):
            _policy(cases,bad)
    with pytest.raises(ValueError, match="Nenhuma entrada"):
        _policy([_trade(0,margin=800000)])
    with pytest.raises(ValueError):
        _policy([_trade(0,money=-1000000)])
    with pytest.raises(ValueError):
        _policy([_trade(0,end=100)])
    # Mesmo percentual deixa de caber após a liquidação de uma perda simultânea.
    act = _policy([_trade(0,end=2,money=-100), _trade(1,end=8), _trade(2,t=3)])["study"]["full"]
    assert act["blocked"] == {"cap":1}


def _picks():
    return [dict(run=f"{i:032x}",candidate=digest([i]),comparison=digest([i,i]),package=digest([i,0]))
            for i in range(2)]


def test_compose_typed_ids_no_program_path_or_changes_to_parameters():
    rows = _picks()
    request = dict(action="ultra_compose",run_id=rows[0]["run"],signature=digest(rows),cap_pct=1,participants=rows)
    assert run_assessments.parse(request) == request
    for patch in (dict(path="xx"),dict(activate=True),dict(cap_pct=2),dict(cap_pct=False),dict(signature=None),
                  dict(participants=[rows[0], rows[0]]), dict(participants=[rows[0],dict(rows[1], magic=4)]),
                  dict(participants=rows*50), dict(participants=[rows[1]])):
        with pytest.raises(StudyError):
            run_assessments.parse(dict(request,**patch))
    with pytest.raises(StudyError):
        run_assessments.parse(dict(action="ultra_verify",plan="../file"))


def test_statistical_pass_without_attested_manual_does_not_make_a_portfolio(env,monkeypatch):
    client, db, request, other = _setup(env)
    key = request["run_id"]
    path = "/api/backtests/ultra/groups/"
    assert client.get(path+"missing").status_code == 404
    assert not client.get(path+key).json()["items"]
    monkeypatch.setattr(run_validation,"pair",lambda *a,**kw: _assessment(True))
    for phase in forward.STEPS:
        state = _book(client, key)["forward"]
        body = dict(members=[other]) if phase=="select" else dict(group=state["group"]["signature"])
        assert evaluate(client,"forward",step=phase,**request,**body)["state"] == "concluido"
    response = client.get(path+key).json()
    assert len(response["items"]) == 2 and not any(row["ready"] for row in response["items"])
    assert all("candidata" in row["reason"] for row in response["items"])
    participants = [dict(fake,run=item["run"]) for fake,item in zip(_picks(),response["items"])]
    params = dict(run_id=key,cap_pct=1.,signature=response["signature"],participants=participants)
    assert evaluate(client,"ultra_compose",**params)["state"] == "erro"
    assert not portfolio.recent(db, request["protocol_id"])


def _proof(key, amount, terms):
    # Horário da barra igual, ordem por milissegundos e negócio. O custo é discriminado em centavos.
    a = "2025-01-01 01:00:00"
    b = "2025-01-01 02:00:00"
    events = [dict(position=5, deal=index+11, entry=index, price=1.10, volume=.01, at_msc=tester_history.epoch(at)*1000 + 20,
                   profit=amount if index else 0., commission=-.02, swap=-.03 if index else 0., fee=-.01)
              for index,at in enumerate((a,b))]
    charges = dict(commission=-.04, swap=-.03, fee=-.02, position_id=5)
    ledger = dict(direction=1, entry_time=a, exit_time=b, entry_price=1.10, stop_price=1.09,
                  volume=.01, pnl=round(amount-.09,2))
    return dict(run_id=key, tester_fills=list(reversed(events)), position_costs=[charges], ledger=[ledger],
                tester_terms=terms, net_profit=ledger["pnl"], history_revision=dict(digits=5),
                data_quality=dict(report_sha256=digest(["fixture",key])), currency="USD")


def test_two_artificial_attestations_real_named_manual_decode_projection_and_replay(env,monkeypatch,tmp_path):
    client, ctx = env()
    db = ctx.db
    picks = _picks()
    signature = digest(["g"])
    members = [dict(run=row["run"],label="Referência") for row in picks]
    robots, docs, proofs, records = [], {}, {}, {}
    spec = SimpleNamespace(money_per_price_unit=100000.,point=.00001,tick_size=.00001,volume_step=.01)
    terms = dict(leverage=100)
    scope = dict(id="qa",group=dict(signature=signature))
    monkeypatch.setattr(portfolio,"_cohort",lambda db,key:(scope,members))
    monkeypatch.setattr(portfolio.datasets,"load",lambda db,ident:SimpleNamespace(spec=spec))
    monkeypatch.setattr(portfolio.contract,"margin_required",lambda *args:10.5)
    monkeypatch.setattr(tester_history,"terms",lambda spec:terms)
    configuration = dict(initial_equity=10000.,slippage_points=1.,commission_per_lot=2.)
    for i, strategy in enumerate(("ema_atr","donchian")):
        key = STRATEGY_EXPERT[strategy]
        robot = synthetic(key,tmp_path,monkeypatch)
        robots.append(robot)
        recipe = native.default_composition(robot,symbol="TEST",timeframe="H1").to_dict()
        run = picks[i]["run"]
        data = dict(family=dict(robot="python:"+strategy),subject=run,composition=recipe,revision=1,
                    source="H1",manifest="bars",settings=configuration,run_id=run,start="2025-01-01",end="2025-01-01",
                    mapping_error=None,trade_from=None,parity_policy=dict(model="4"),cost_profile="fees",
                    receipt={"qa":run},history=dict(digits=5),protocol="qa",parameters=recipe["strategy"]["params"])
        doc = docs[run] = dict(candidate=data,fingerprint=digest(data))
        package = candidates.native(doc,robot)
        name = manual.publish_named(package,tmp_path)["manifest_path"]
        manual.import_manual(db,robot,name)
        original = _proof("original-"+run, i+10,terms)
        replay = dict(original,run_id="replay-"+run)
        records[package.package_hash] = [replay,original]
        receipts = [original,replay]
        payload = dict(holdout="reserved",robot=key,candidate=doc["fingerprint"],package=package.package_hash,
                       portfolio_eligible=True, proofs=[digest(x) for x in receipts],
                       reimport="qa", native_runs=[x["run_id"] for x in receipts])
        item = proofs[run] = dict(payload=payload,subject=run,id=digest(payload))
        picks[i].update(candidate=doc["fingerprint"],package=package.package_hash,comparison=item["id"])
    monkeypatch.setattr(candidates,"get",lambda db,run_id:docs[run_id])
    monkeypatch.setattr(verdicts,"latest",lambda db,run_id,**k:[proofs[run_id]])
    monkeypatch.setattr(execution,"load_evidence",lambda db,package_hash,**k:records[package_hash])
    monkeypatch.setattr(candidate_parity,"qualification",lambda db,doc,robot,**k:proofs[doc["candidate"]["run_id"]])
    params = dict(action="ultra_compose",signature=signature,cap_pct=1.,run_id=picks[0]["run"],participants=picks)
    guard = SimpleNamespace(check=lambda:None,limits=SimpleNamespace(max_jobs=5))
    callbacks = dict(guard=guard,progress=lambda line:None)
    assert all(r["ready"] for r in portfolio.options(db,picks[0]["run"])["items"])
    doc = portfolio.compose(db,robots,params,**callbacks)
    roster = portfolio.options(db,params["run_id"])
    catalog = dict(action="ultra_catalogue", run_id=params["run_id"], signature=signature, roster=roster["roster"])
    assert run_assessments.parse(catalog) == catalog
    with pytest.raises(StudyError):
        run_assessments.parse(dict(catalog, cap_pct=1))
    with pytest.raises(ValueError,match="disponíveis mudaram"):
        portfolio.compose(db,robots,dict(catalog,roster="0"*64),**callbacks)
    book = portfolio.compose(db,robots,catalog,**callbacks)
    assert book["index"] == doc["index"] and book["executable"] is False and "study" not in book
    saved = portfolio.save(db, book)
    with pytest.raises(ValueError,match="orçamento de risco"):
        portfolio.read(db, saved)
    with pytest.raises(ValueError,match="orçamento de risco"):
        portfolio.reproduce(db, robots, saved, **callbacks)
    assert portfolio.reproduce(db, robots, saved, include_catalogue=True, **callbacks) == book
    assert portfolio.summary(book)["conditions"] == 2
    assert doc["study"]["full"]["net_cents"] == 2082 and doc["study"]["full"]["peak_margin_cents"] == 2100
    assert [row["contribution_cents"] for row in doc["study"]["marginal"]] == [991,1091]
    ident = portfolio.save(db,doc)
    assert portfolio.reproduce(db,robots,ident,**callbacks) == doc
    guard.limits.max_jobs = 4
    with pytest.raises(ValueError,match="orçamento"):
        portfolio.compose(db,robots,params,**callbacks)
    guard.limits.max_jobs = 5
    with pytest.raises(ValueError,match="precedência"):
        portfolio.compose(db,robots,dict(params,participants=list(reversed(picks))),**callbacks)
    with pytest.raises(ValueError,match="precisa ser único"):
        portfolio.reproduce(db,robots+robots,ident,**callbacks)
    original = records[picks[0]["package"]][1]
    original["position_costs"][0].update(commission=-.05,swap=-.02)
    with pytest.raises(ValueError):
        portfolio.book_rows(0,original,spec,configuration)
    with pytest.raises(ValueError):
        portfolio.reproduce(db,robots,ident,**callbacks)


@pytest.mark.parametrize("key", sorted(portfolio.MARKET_NATIVE))
def test_rules_sheet_for_all_portfolio_profiles(key):
    from mt5_extracao.composition import base_composition
    data = base_composition(key, symbol="EURUSD", timeframe="M15", risk_fraction=.005).to_dict()
    row = dict(strategy=key, parameters=data["strategy"]["params"], symbol="EURUSD", timeframe="M15",
               risk_pct=".5", orientation=data["orientation"],
               operations={k:v for k,v in data.items() if k not in
                           ("context","strategy","orientation","sizing","composition_schema_version")})
    sheet = portfolio.method(row)
    assert all(sheet[k] for k in ("Compra","Venda","Stop","Alvo","Saída","Execução"))
    assert "0.5%" in sheet["Lote"]
