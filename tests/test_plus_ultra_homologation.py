"""Fita prévia preservada. Não exige conta, terminal ou dados privados."""
import json
from hashlib import sha256

import pytest

from mt5_extracao.experiments.schema import digest
from mt5_extracao.laboratory import ultra_history as history, ultra_market
from tests.test_mt5_plus_studies import env  # noqa: F401


def _example(root, seq=1, mode="demo"):
    raw = ("time_msc,seq,bid,ask,last,volume,flags,volume_real\n"
           "10,0,1.00,1.01,0.,0,2,0.\n"
           f"10,{seq},1.01,1.02,0.,0,3,0.\n").encode()
    file = root/"0-86400.csv"
    file.write_bytes(raw)
    doc = dict(schema="mt5x-ultra-market/1", symbol="QA",source=dict(
        provider="mt5",origin="observed_broker_ticks",server="qa-demo",mode=mode,copy_mode="COPY_TICKS_ALL"),
        time=dict(start_msc=0,end_msc=history.DAY,basis="mt5_raw_clock"),
        account=dict(margin_mode=2,currency_digits=2),
        contract=dict(current=dict(trade_tick_size=.01),historical=dict(status="unproven")),
        blocks=[dict(file=file.name,start_msc=0,end_msc=history.DAY,rows=2,first_msc=10,last_msc=10,
                     sha256=sha256(raw).hexdigest())])
    (root/"manifest.json").write_text(json.dumps(dict(doc,manifest_hash=digest(doc))))
    return file


def test_preserve_tick_sequence_and_fail_closed_on_second_import(tmp_path,env):
    _,ctx=env()
    _example(tmp_path)
    def load():
        return history.import_diagnostic(ctx.db,tmp_path,"QA",0,history.DAY,check=lambda:None)
    result = load()
    assert result["rows"] == 2 and not result["economic_approval"]
    assert result["contract"]["historical"]["status"] == "unproven"
    plan=dict(symbol="QA",basis=dict(terms=dict(server="qa-demo")),start_msc=0,end_msc=history.DAY,
              plan_sha256=digest(result))
    proof=ultra_market.capture(ctx.db,plan,result,tmp_path/"ticks",check=lambda **k:None,progress=print)
    assert proof["coverage"]["same_ms"] == 1 and proof["tick_sha256"] == result["tick_sha256"]
    with pytest.raises(ValueError, match="isolada"):
        load()


@pytest.mark.parametrize("bad",["file","manifest","real","sequence"])
def test_invalid_snapshot_is_rejected(tmp_path,bad):
    f=_example(tmp_path,seq=2 if bad=="sequence" else 1,mode=bad if bad=="real" else "demo")
    if bad=="file":
        f.write_bytes(f.read_bytes()+b"\n")
    if bad=="manifest":
        p=tmp_path/"manifest.json"
        p.write_text(p.read_text().replace("qa-demo","other"))
    with pytest.raises(ValueError):
        list(history.ticks(tmp_path,history.interval(tmp_path,"QA",0,history.DAY),lambda:None))


def test_status_uses_original_financial_evidence(monkeypatch):
    from mt5_extracao.api import ultra_view
    row=dict(source="backtest",metrics=dict(spec_known=False))
    monkeypatch.setattr(ultra_view.runs,"load_run_summaries",lambda *a,**kw:[row])
    monkeypatch.setattr(ultra_view.forward,"_scope",lambda *a:"scope")
    monkeypatch.setattr(ultra_view.portfolio,"options",lambda *a:dict(items=[dict(ready=False)]))
    monkeypatch.setattr(ultra_view.portfolio,"recent",lambda *a:[])
    response=ultra_view.options(None,"abc")
    assert response["financial"]["code"]=="missing" and response["available"]==0


def test_demo_costs_preserve_upfront_commission_and_reject_unrelated_instrument():
    from mt5_extracao.laboratory import ultra_demo_costs as costs
    terms=dict(currency="USD",contract_size=100000,point=.00001,tick_size=.00001,tick_value=1,volume_step=.01)
    model=costs.profile("EURUSD",terms)
    assert model["commission_per_lot"]==3.25 and not model["historical_evidence"]
    plan=dict(purpose="diagnostic_only",symbol="EURUSD",basis=dict(terms=terms),start_msc=0,end_msc=history.DAY,
              deposit_cents=100000,demo_costs=model)
    def fill(position, fee=0):
        return dict(position=position,msc=1,commission=fee,fee=0,swap=0,profit=100,steps=100)
    deals=[fill(1,-650),fill(1),fill(2),fill(2)]
    result=costs.scenario(plan,deals,99750)
    assert result["native_cents"]==-250 and result["estimated_cents"]==-900 and result["stressed_cents"]==-1300
    assert not result["economic_approval"]
    with pytest.raises(ValueError):
        costs.profile("GBPUSD",terms)
    with pytest.raises(ValueError):
        costs.scenario(plan,deals,99751)


def test_contract_accepts_ticks_only_but_not_unknown_symbol(tmp_path,env):
    from mt5_extracao.api.contracts_view import _local_symbols
    _,ctx=env()
    _example(tmp_path)
    history.import_diagnostic(ctx.db,tmp_path,"QA",0,history.DAY,check=lambda:None)
    assert _local_symbols(ctx.db,["QA"])
    assert not _local_symbols(ctx.db,["QA","unknown"])


def test_reconnect_waits_for_quote_and_does_not_replace_complete_reference(monkeypatch):
    from types import SimpleNamespace
    from mt5_extracao.api import contracts_view as api
    quote = dict(execution_profile=dict(reference={"buy":1,"sell":1}))
    empty = dict(execution_profile=dict(reference={}))
    replies = iter([empty,quote,empty])
    db = object()
    monkeypatch.setattr(api.specs,"load_spec",lambda *args:SimpleNamespace(**quote))
    gateway = SimpleNamespace(contract_observation=lambda *args:next(replies))
    monkeypatch.setattr(api.time,"sleep",lambda delay:None)
    assert api._synchronized(db,gateway,"QA",{},api.time.monotonic()+1)==quote
    with pytest.raises(ValueError,match="preservada"):
        api._synchronized(db,gateway,"QA",{},0)
