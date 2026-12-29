"""Auditoria e fluxo do Ultra em fixtures locais. Não há plataforma, credenciais ou consulta ao broker."""
from copy import deepcopy
from hashlib import sha256
from types import SimpleNamespace
import json

import numpy as np
import pandas as pd
import pytest
from sqlalchemy import text

from mt5_extracao.analytics import datasets
from mt5_extracao.api import run_assessments, ultra_view
from mt5_extracao.api.studies import StudyError
from mt5_extracao.api.terminal import TerminalGateway
from mt5_extracao.experiments.schema import digest, encoded
from mt5_extracao.laboratory import (ultra_market as market, ultra_market_decisions as checks,
                                      ultra_market_portfolio_audit as audit)
from mt5_extracao.laboratory.portfolio_journal import MARKER
from mt5_extracao.resources.files import _session_referenced
from mt5_extracao.robots import (sessions,ultra_market_portfolio as generator,ultra_attempts as attempts,
                                  ultra_market_runner as runner)
from tests.test_mt5_plus_studies import env  # noqa: F401
from tests.test_plus_archive import _journal, _clock
from tests.test_plus_portfolio import _policy, _trade

PLAN="e"*64
ATTEMPT="7"*32


def _feed(ctx):
    db = ctx.db
    datasets.declare_source(db, dict(provider="qa",server="qa-demo"))
    rows = [(1001,100.,100.02,0.,0,2,0.), (1001,100.01,100.02,0.,0,3,0.),
            (1010,100.01,100.02,0.,0,4,0.),(1011,100.05,100.07,0.,0,2,0.)]
    df = pd.DataFrame(rows,columns=market.FIELDS)
    table = db.get_table_name_for_symbol("QA","ticks")
    assert db.save_ticks(table,df)==4
    plan = dict(symbol="QA",plan_sha256=PLAN,start_msc=1000,end_msc=1011,
                basis=dict(terms=dict(server="qa-demo")))
    market_info = dict(source=dict(mode="demo",server="qa-demo"),
                       account=dict(currency="USD",margin_mode=2,leverage=100,currency_digits=2),
                       contract=dict(current=dict(trade_tick_size=.01)))
    return plan,market_info,rows[:3],table


def _capture(ctx,root,chunk=1):
    plan,current,rows,table=_feed(ctx)
    assert market.estimate(ctx.db,plan)==dict(rows=3,bytes_per_tick=52,per_tape=156)
    reserved=[]
    manifest=market.capture(ctx.db,plan,current,root,check=lambda **kw:reserved.append(kw),
                            progress=lambda s:None,chunk=chunk)
    raw=b"".join(market.PROBE_RECORD.pack(*r) for r in rows)
    assert reserved[0]["reserve_bytes"]==312 and (root/"ticks.bin").read_bytes()==raw
    assert manifest["coverage"]==dict(rows=3,first_msc=1001,last_msc=1010,same_ms=1,executable=True)
    return manifest,raw,rows


@pytest.mark.parametrize("chunk",[1,2,128])
def test_same_millisecond_includes_first_excludes_end_and_all_bits_count(env,tmp_path,chunk):
    _,ctx=env()
    folder=tmp_path/"observed"
    manifest,raw,rows=_capture(ctx,folder,chunk)
    assert market.verify(folder)==manifest
    key=manifest["manifest_hash"]
    journal=f"MT5X_ULTRA_MARKET|BEGIN|{key}|a|QA|5000|2\nMT5X_ULTRA_MARKET|END|a|3|1|0"
    path=tmp_path/"tester.bin"
    def compare(data,logs=journal):
        path.write_bytes(data)
        return market.compare_probe(folder,path,binding="a",agent_journal=logs,manifest_hash=key)
    exact=compare(raw)
    assert exact["status"]=="tick_stream_matches" and exact["matching_prefix"]==3
    wrong=market.PROBE_RECORD.pack(*rows[0][:5],rows[0][5]^0x400,rows[0][-1])
    mismatch=compare(wrong+raw[52:])
    assert mismatch["quotes_exact"] and mismatch["changed_flag_bits"]=={"0x400":1}
    assert mismatch["status"]=="diverged" and mismatch["first_divergence"]["field"]=="flags"
    different=compare(raw[52:104]+raw[:52]+raw[104:])
    assert not different["quotes_exact"] and different["mismatch_counts"]["bid"]==2
    assert compare(raw[:104])["status"]=="incomplete"
    with pytest.raises(ValueError):
        compare(raw[:-1])
    with pytest.raises(ValueError):
        compare(raw,journal+"\n"+journal)
    (folder/"ticks.bin").write_bytes(raw[::-1])
    with pytest.raises(ValueError):
        compare(raw)


@pytest.mark.parametrize("change",["seq=4","bid=101","ask=0","ask=100.015","flags=-1","last=NULL"])
def test_invalid_data_prevents_completion_and_has_no_manifest(env,tmp_path,change):
    _,ctx=env()
    plan,current,_,table=_feed(ctx)
    with ctx.db.engine.begin() as conn:
        conn.execute(text(f'UPDATE "{table}" SET {change} WHERE time_msc=1010'))
    path=tmp_path/"bad"
    with pytest.raises(ValueError):
        market.capture(ctx.db,plan,current,path,check=lambda **k:None,progress=lambda s:None,chunk=1)
    assert not (path/"manifest.json").exists()


def test_terminal_read_rejects_real_unknown_portfolio_and_switch():
    account=SimpleNamespace(login=1234,server="QA",trade_mode=0,leverage=100,
                            margin_mode=2,currency_digits=2,currency="USD")
    terms=dict(currency="USD",server="QA",leverage=100)
    data=SimpleNamespace(**{k:1 for k in market.CONTRACT},name="QA",custom=False)
    backend=SimpleNamespace(account_info=lambda:account,symbol_info=lambda s:data)
    provider=TerminalGateway("",provider=lambda:backend)
    login,observation=provider.portfolio_observation("QA",terms)
    assert login==1234 and "1234" not in encoded(observation) and observation["source"]["mode"]=="demo"
    for name,value in (("trade_mode",2),("margin_mode",0),("currency_digits",3),("server","otro"),
                       ("leverage",50),("login",None)):
        old=getattr(account,name)
        setattr(account,name,value)
        with pytest.raises(ValueError):
            provider.portfolio_observation("QA",terms)
        setattr(account,name,old)
    bound = dict(attempt=ATTEMPT, demo_context=digest([ATTEMPT,PLAN,login]))
    ctx = SimpleNamespace(gateway=provider)
    plan = dict(symbol="QA", basis=dict(terms=terms), plan_sha256=PLAN)
    assert runner._verified_owner(ctx,plan,bound)==login
    account.login+=1
    with pytest.raises(ValueError,match="alterada"):
        runner._verified_owner(ctx,plan,bound)
    account.login=login
    def switch(symbol):
        account.login+=1
        return data
    backend.symbol_info=switch
    with pytest.raises(ValueError):
        provider.portfolio_observation("QA",terms,expected_owner=login)


def test_consuming_a_tape_once_and_recovery_never_resubmits(env, tmp_path, monkeypatch):
    verify_single_pass(env, tmp_path, monkeypatch)


def verify_single_pass(env, tmp_path, monkeypatch):
    client,ctx=env()
    db=ctx.db
    monkeypatch.setattr(sessions,"session_root",lambda config:tmp_path/"sessions")
    a=attempts.create(db,PLAN)
    root=attempts.folder(db,ctx.config,a)
    root.mkdir(parents=True)
    package=b'{"qa":true}'
    attempts.write(root/"Ultra.json",package)
    staged=attempts.move(db,a,"ready",manifest=PLAN,package=sha256(package).hexdigest(),demo_context=digest([123]))
    assert "demo_context" not in attempts.summary(staged)
    path="/api/backtests/ultra/files/"+a["attempt"]+"/package"
    assert client.get(path).content==package
    request=dict(action="ultra_tester",acknowledge=True,attempt=a["attempt"],signature=digest(staged))
    assert ultra_view.parse(request,native=True)==request
    for changes in (dict(acknowledge=False),dict(account=1234),dict(action="ultra_recover"),dict(path="/x")):
        with pytest.raises(StudyError):
            ultra_view.parse(dict(request,**changes),native=True)
    with pytest.raises(StudyError):
        run_assessments.parse(request)
    reserved=attempts.move(db,staged,"reserved",session=ATTEMPT)
    with pytest.raises(ValueError):
        attempts.move(db,staged,"reserved",session="3"*32)
    assert _session_referenced(db,ctx.config,tmp_path/ATTEMPT,(set(),set()))
    running=attempts.move(db,attempts.move(db,reserved,"compiling"),"testing")
    monkeypatch.setattr(attempts.process_owner,"is_alive",lambda _:True)
    assert not attempts.summary(running)["can_recover"]
    monkeypatch.setattr(attempts.process_owner,"is_alive",lambda _:False)
    assert attempts.summary(running)["can_recover"]
    collecting=attempts.move(db,running,"collecting")
    recovery=attempts.interrupted(db,collecting)
    assert attempts.summary(recovery)["can_recover"]
    for state in ("ready","testing","reserved"):
        with pytest.raises(ValueError):
            attempts.move(db,recovery,state)
    checked=attempts.move(db,attempts.move(db,recovery,"collecting"),"diverged")
    assert attempts.recent(db,PLAN)==[attempts.summary(checked)]
    (root/"Ultra.json").write_bytes(package+b" ")
    assert client.get(path).status_code==409
    with db.engine.begin() as conn:
        conn.execute(text("UPDATE _plus_ultra_attempts SET payload='{}'"))
    with pytest.raises(ValueError):
        attempts.read(db,a["attempt"])


def _reference():
    rates=np.array([[100,101,99,100,10,1,2]]*5)
    keys={"1":(np.array([1,0,0,0,0]),{(0,0):(99.,0.)}),"2":(np.array([0,0,1,0,0]),{(2,0):(99.,0.)})}
    return checks.Decisions([0,60,120,180,240],rates,keys,{k:[0]*7 for k in keys},.01,list(keys))


def _artifacts(path):
    template=path/"old"
    template.mkdir()
    deals,_,_=_journal(template,["preset","1",PLAN,PLAN,PLAN],["299999","15","0","0"])
    report=(template/"report.htm").read_text(encoding="utf-16")
    book=next(template.glob("**/20000101.log")).read_text(encoding="utf-16").splitlines()
    slots=[dict(magic=i,key=f"qa{i}",inputs=dict(InpRiskPct="0.5"),preset_sha256=PLAN,inputs_sha256=PLAN)
           for i in (1,2)]
    policy=dict(deadlines_us=dict(tick=10000,bar=100000),index=dict(groups=[{},{}]),leverage=100,
                cap_pct="1.0",basis=dict(settings=dict(commission_per_lot=0,slippage_points=0)))
    bundle=dict(binding="qa",slots=slots,package_sha256=PLAN,package_size=10,preset_sha256="preset",preset_version=1,
                manifest_hash=PLAN,source_closure_sha256=PLAN,binary_sha256=PLAN,symbol="QA",tester_model="4",
                account_currency="USD",window=dict(last_msc=299999,ticks=15,start_msc=0),ultra7=dict(deposit_cents=100000),
                preset=dict(policy=policy),portfolio_cap_pct=1.)
    rows=[f"PACKAGE|{PLAN}|10|qa","POLICY|100|1|0|0|100000|10000",f"PRESET|preset|1|{PLAN}|{PLAN}|{PLAN}"]
    for i in (1,2):
        rows.extend([f"OWNER|{i}|qa{i}|1|",f"INPUTS|{i}|{PLAN}|{PLAN}",f"RULES|{i}|0|0|0|0|0|0|0"])
    rows.append("ACCOUNT|QA|1000|0.01|0.01")
    for at in (60,120,180,240):
        closed=at-60
        rows.append(f"RATE|{closed}|100|101|99|100|10|1|2")
        for i in (1,2):
            buy=int((i,at) in ((1,60),(2,180)))
            signals=f"{buy}|0|0|0|99|0|0|0"
            rows.append(f"RAW|{i}|{at}000|{at}|-18000|{closed}|300|{signals}")
            rows.append(f"BAR|{i}|{at}000|{at}|{closed}|{signals}")
            if buy:
                rows.extend([f"BUDGET|{i}|{at}000|0.01|0.01|5|5|{15-i*5}|{(i-1)*5}|5|{(i-1)*5}|1000|1000",
                             f"PLAN|{i}|{at}000|0|0.01|100|99|0|5|1000|1000|900",
                             f"ENTRY|{i}|{at}000|0|4|1|10009|{i}|{i}|0.01|",
                             f"RESPONSE|{i}|1|0|{i}|{i}|{i}|10009"])
    rows.extend(["PEAK|60000|1|1","PEAK|180000|2|1,2","BOUNDARY|299999|15|0|0"])
    for deal in deals:
        i,ticket=deal["owner"],deal["ticket"]
        t=deal["msc"]
        side=0 if ticket<3 else 1
        price=deal["price"]/100
        clock=_clock(t//1000).replace("-",".")
        rows.extend([f"ORDER|{ticket}|{i}|{i}|{t}|{side}|4|.01|0|{price}|99|0",f"DEAL_EVENT|{ticket}|{ticket}|{i}"])
        order=[clock,ticket,"QA","sell" if side else "buy",".01 / .01",price,99,0,clock,"filled",""]
        report+="<tr>"+"".join(f"<td>{v}</td>" for v in order)+"</tr>"
    rows.extend(line.partition(MARKER)[2] for line in book if MARKER+"DEAL|" in line)
    state="HDKPR2.abc_RESERVATIONS.state"
    (path/state).write_bytes(b"finished")
    key=sha256(b"finished").hexdigest()
    rows.extend(["PERFORMANCE|15|4|321|120|120|25|0|0|4|8|0","MARGIN|10|970|10|10|15",
                 f"FINAL|qa|1004.96|1004.96|0|0|2|1|1|{state}|{key}|"])
    tape=dict(status="tick_stream_matches",quotes_exact=True,account_margin_mode=2,manifest_hash=PLAN,
              binding="qa",observed_ticks=15)
    return bundle,tape,"\n".join(MARKER+row for row in rows),report


def test_closed_portfolio_order_deals_report_ownership_timing_cash(tmp_path):
    bundle,tape,log,html=_artifacts(tmp_path)
    def compare(journal=log,ticks=tape,report=html):
        return audit.compare(bundle,ticks,journal,report,tmp_path,tmp_path,reference=_reference())
    result=compare()
    assert result["status"]=="portfolio_matches",result
    assert not result["issues"] and result["synchronization"]["complete"] and result["peak"]["chronological"]==2
    assert result["report_comparison"]["deals"]==result["report_orders"]["orders"]==4
    assert result["final"]["cash"]==100496 and result["reservations"]["checked"]==2
    assert not result["economic_approval"] and not result["activation_authorized"]
    assert "complete_tape" in compare(ticks=dict(tape,status="diverged"))["issues"]
    assert "tester_report" in compare(report=html.replace("1004.96","1004.95"))["issues"]
    for old,new,issue in [
        ("|PACKAGE|"+PLAN,"|PACKAGE|"+"0"*64,"preset_file"),
        ("|PLAN|2|180000|0|0.01","|PLAN|2|180000|0|0.02","plan_and_mt5_response"),
        ("|BAR|1|60000|60|0|1","|BAR|1|60000|60|0|0","decision_coverage"),
        ("|PERFORMANCE|15|4|321|120|120|25|0|0","|PERFORMANCE|15|4|200100|200000|200000|25|1|0","deadline"),
        ("|BUDGET|2|180000|0.01|0.01|5","|BUDGET|2|180000|0.01|0.01|6","risk_and_margin"),
        ("|BUDGET|2|180000|0.01|0.01|5","|BUDGET|2|180000|0.01|0.01|4","reservation_plan"),
        ("|DEAL_EVENT|1|1|1","|DEAL_EVENT|1|1|2","deal_notification"),
        ("|PEAK|180000|2|1,2","|PEAK|180000|2|1,1","concurrent_owners"),
        ("|DEAL_EVENT|1|1|1","|DEAL_EVENT|1|4|1","deal_notification"),
        ("|BOUNDARY|299999","|BOUNDARY|299998","window_settlement"),
        ("|FINAL|qa|1004.96|1004.96","|FINAL|qa|1004.96|1004.95","cash_and_equity"),
    ]:
        assert old in log and issue in compare(log.replace(old,new))["issues"],issue
    with pytest.raises(ValueError):
        compare(log.replace("|PACKAGE|","|UNKNOWN|"))


def test_multi_day_log_single_agent_rejects_drift(tmp_path):
    path=tmp_path/"Tester"/"Agent-127.0.0.1-12000"/"logs"
    path.mkdir(parents=True)
    first=path/"20250201.log"
    first.write_bytes("primeiro\r\n".encode("utf-16"))
    (path/"20250202.log").write_bytes("último\r\n".encode("utf-8"))
    journal=runner.AgentLogs(tmp_path,12000,lambda:None)
    assert list(journal.splitlines())==["primeiro","último"] and journal.unchanged()
    (path/"20250203.log").write_bytes(b"more")
    assert not journal.unchanged()
    journal=runner.AgentLogs(tmp_path,12000,lambda:None)
    first.write_bytes(b"changed")
    assert not journal.unchanged()
    with pytest.raises(ValueError):
        runner.AgentLogs(tmp_path,12001,lambda:None)


def test_mql_template_fail_closed_checks_and_package_hash():
    host=(generator._TEMPLATES/"UltraMarketPortfolio.mq5.tmpl").read_text(encoding="utf-8")
    assert host.index("if(!UltraPackage())")<host.index("$init")<host.index("AcquireLeader")
    assert all(name in host for name in ("CRYPT_HASH_SHA256","FileReadArray","ACCOUNT_TRADE_MODE_DEMO",
                "MQL_TESTER","ACCOUNT_MARGIN_MODE_RETAIL_HEDGING","GetMicrosecondCount","OrderCalcProfit",
                "OrderCalcMargin","UltraMeasure","$check_contract","UltraReconcile"))
    assert not any(name in host for name in ("OrderSend(","OrderSendAsync(","WebRequest("))
    policy=_policy([_trade(0),_trade(1)])
    packet=dict(preset=policy,package_size=len(encoded(policy).encode()),package_sha256=digest(policy))
    assert generator.package_bytes(packet)==encoded(policy).encode()
    packet["preset"]["routes"][0]["risk_pct"]="5"
    with pytest.raises(ValueError):
        generator.package_bytes(packet)


@pytest.mark.parametrize("defect, state", [("", "verified"), ("history", "diverged"), ("coverage", "diverged"),
                                            ("offset", "diverged"), ("ms", "diverged"), ("cost", "diverged"),
                                            ("fill", "diverged")])
def test_readback_reconciles_protected_session_after_process_loss(env, tmp_path, monkeypatch, defect, state):
    """A recuperação consome os artefatos, preserva a posição e jamais cria outra sessão."""
    _, ctx = env()
    db = ctx.db
    monkeypatch.setattr(sessions,"session_root",lambda config:tmp_path/"sessions")
    item = attempts.create(db, PLAN)
    root = attempts.folder(db,ctx.config,item)
    root.mkdir(parents=True)
    bundle, ticks, log, report = _artifacts(root)
    routes = [dict(risk_pct="0.5",inputs=dict(InpRiskPct=".5", InpDailyLossPct="2",
                    InpWeeklyLossPct="4", InpMaxDrawdownPct="10")) for i in range(2)]
    book = [dict(_trade(i, start*1000, end*1000, net), steps=1, side=1, entry=start, exit=end,
                 costs=dict(commission=-2,fee=0,swap=0)) for i,(start,end,net) in
            enumerate(((60,241,998),(180,242,-502)))]
    for row in book:
        gross = row["net"] + 2
        row["fills"] = [[row["entry_msc"],10000,1,0,-1,0,0],
                        [row["exit_msc"],10000+gross//10,1,gross,-1,0,0]]
    if defect == "fill":
        book[0]["fills"][0][1] += 1
    if defect == "offset":
        book[0]["net"] += 1
        book[1]["net"] -= 1
    if defect == "ms":
        book[0]["exit_msc"] += 1
    if defect == "cost":
        book[0]["costs"].update(commission=-1, fee=-1)
    plan = bundle["preset"]["policy"]
    plan.update(variant="plus", study_contract="position_reserves_v1", margin_buffer_pct=20,
                deposit_cents=100000, routes=routes, plan_sha256=PLAN,
                study=dict(source_digest=digest(book),full=dict(signature=digest(book),n=2,net=4.96,win_rate=.5)))
    if defect == "history":
        book[1]["net"] += 1
    first = attempts.move(db,item,"ready",manifest=PLAN,package=PLAN)
    reserved = attempts.move(db,first,"reserved",session=ATTEMPT)
    item = attempts.move(db,attempts.move(db,reserved,"compiling"),"testing",binary=PLAN,port=17077,
                         ini=digest("input"),set_sha256=digest("set"))
    interrupted = attempts.interrupted(db,item)
    assert attempts.summary(interrupted)["can_recover"]
    agent = root/"Tester"/"Agent-127.0.0.1-17077"/"logs"
    agent.mkdir(parents=True)
    (agent/"20000101.log").write_text(log, encoding="utf-16")
    journal = runner.AgentLogs(root,17077,lambda:None)
    html, tape = root/"report.htm",root/"tape.bin"
    html.write_text(report,encoding="utf-16")
    tape.write_bytes(b"synthetic")
    ticks.update(tape_sha256=runner._hash(tape),expected_ticks=15)
    progress = []
    from contextlib import nullcontext
    monkeypatch.setattr(runner.mt5,"tester_lease",lambda *args:nullcontext())
    monkeypatch.setattr(runner.mt5,"run_tester",lambda *a,**kw:pytest.fail("Reenvio do passe"))
    monkeypatch.setattr(runner.sessions,"Session",lambda *a,**kw:pytest.fail("Sessão repetida"))
    monkeypatch.setattr(runner, "_artifacts", lambda *a:(root,root,journal,html,tape,runner._hash(html)))
    monkeypatch.setattr(runner, "_load", lambda *a:(root,{},bundle))
    monkeypatch.setattr(runner.portfolio,"reproduce",lambda *a,collected,**kw:collected.extend(book) or plan)
    monkeypatch.setattr(market,"compare_probe",lambda *a,**kw:ticks)
    monkeypatch.setattr(checks,"reference",lambda *a,**kw:_reference())
    monkeypatch.setattr(runner,"tester_report",lambda *a:dict(real_tick_coverage_status="reported",
                        real_tick_fraction_reported=.999 if defect=="coverage" else 1.))
    guard = SimpleNamespace(limits=SimpleNamespace(max_jobs=30),check=lambda **kw:None)
    request = dict(action="ultra_recover",attempt=item["attempt"],signature=digest(interrupted))
    result = runner.evaluate(ctx,[],request,guard=guard,progress=progress.append)
    assert result["state"] == state, result
    assert not result["can_recover"] and not result["activation_authorized"] and progress
    saved = attempts.read(db,item["attempt"])
    receipt = attempts.evidence(db,ctx.config,saved)
    assert receipt["tester_request_sha256"] == digest("input") and receipt["parameters_sha256"] == digest("set")
    if defect == "history":
        assert "portfolio_attribution" in result["result"]["issues"]
    else:
        assert receipt["attribution"]["journal_verified"]
        assert receipt["attribution"]["matched"] == 2 and receipt["attribution"]["delta"] == 0
    if defect in ("offset","ms","cost","fill"):
        assert "projection_mismatch" in result["result"]["issues"]
        assert result["result"]["attribution"]["differences"] == {
            {"offset":"net","ms":"exit_msc","cost":"costs","fill":"fills"}[defect]: 2 if defect=="offset" else 1}
    if defect == "coverage":
        assert "real_ticks_report" in result["result"]["issues"]
    assert result["result"]["cash"] == 100496
    with pytest.raises(ValueError):
        runner.evaluate(ctx,[],request,guard=guard,progress=progress.append)
    (root/("receipt-"+saved["receipt"]+".json")).write_text("{}",encoding="utf-8")
    with pytest.raises(ValueError):
        attempts.evidence(db,ctx.config,saved)


@pytest.mark.parametrize("bad", [[], ["0"]*6, ["0"]*8, ["0","0","NaN","0","0","0","0"], ["1"]*7])
def test_incomplete_or_nonfinite_rules_cannot_qualify(bad):
    observer = _reference()
    observer.rules["1"][2] = None
    observer.consume("RULES", ["1", *bad])
    assert observer.reasons["rules"] == 1


def test_measured_latency_covers_every_cycle_and_bounds_tail(tmp_path):
    bundle,ticks,log,report = _artifacts(tmp_path)
    bundle["latency_schema"]="upper_us_v1"
    hist = "\n".join(MARKER+"LATENCY|"+v for v in ("0|1|10","0|3|1","1|1|3","1|2|1"))
    def compare(lines):
        return audit.compare(bundle,ticks,log+"\n"+lines,report,tmp_path,tmp_path,reference=_reference())
    assert "latency_coverage" in compare("")["issues"]
    receipt = compare(hist)
    assert receipt["status"]=="portfolio_matches", receipt["issues"]
    times = receipt["performance"]["latency"]
    assert times["tick"]==dict(samples=11,width_us=10,p50_upper_us=10,p95_upper_us=25,p99_upper_us=25)
    assert times["bar"]["p99_upper_us"]==120
    for invalid in (hist+"\n"+hist,hist.replace("|1|10","|1|9"),hist.replace("0|1|10","0|0|10").replace("1|1|3","1|0|3")):
        assert "latency_coverage" in compare(invalid)["issues"]


def test_no_common_tick_and_overflow_bin_are_not_interpolated():
    perf=dict(ticks=1,bars=1,tick_max_us=0,bar_max_us=987654,total_us=987654)
    hist=audit.latency([["1","1001","1"]],perf)
    assert hist["tick"]["samples"]==0 and hist["bar"]["p95_upper_us"]==987654


def test_demo_history_and_event_projection_are_strict_and_separate(env,tmp_path):
    _,ctx=env()
    base = tmp_path/"original"
    manifest,raw,_ = _capture(ctx,base)
    data = np.frombuffer(raw,dtype=market.TICK).copy()
    data["flags"][1:] |= 0x400
    raw_history = data.tobytes()
    (base/"ticks.bin").write_bytes(raw_history)
    manifest.update(symbol="EURUSD",tick_sha256=sha256(raw_history).hexdigest())
    del manifest["manifest_hash"]
    key = digest(manifest)
    (base/"manifest.json").write_text(json.dumps(dict(manifest,manifest_hash=key)))

    def read(content, *, history=False, count=3, build=6410):
        prefix = "MT5X_ULTRA_HISTORY|" if history else market.PROBE_MARKER
        log = f"{prefix}BEGIN|{key}|ab|EURUSD|{build}|2\n{prefix}END|ab|{count}|1|0"
        target=tmp_path/"read.bin"
        target.write_bytes(content)
        return market.compare_probe(base,target,binding="ab",agent_journal=log,manifest_hash=key,history=history)
    exact = read(raw_history,history=True)
    assert exact["status"]=="tick_stream_matches"
    events = read(raw)
    assert events["status"]=="diverged" and events["quotes_exact"]
    proof = events["projection"]
    assert proof["removed"]==2 and proof["reconstructed_sha256"]==exact["tape_sha256"]
    assert not any(proof[k] for k in ("raw_identical","economic_approval","activation_authorized"))
    assert market.diagnose_history(events,exact)["status"]=="event_difference"
    copied = read(raw,history=True)
    assert market.diagnose_history(events,copied)["status"]=="tester_history_difference"
    assert market.diagnose_history(exact,exact)["status"]=="exact"
    assert "projection" not in read(raw,build=6411)
    short = read(raw[:104],count=2)
    assert short["status"]=="incomplete" and not short["quotes_exact"]
    assert market.diagnose_history(short,exact)["status"]=="incomplete"
    with pytest.raises(ValueError):
        market.diagnose_history(events,dict(exact,binding="different"))
    for field,value in (("flags",0x402),("flags",3),("bid",100.01),("volume",1),("time_msc",1002)):
        change = np.frombuffer(raw,dtype=market.TICK).copy()
        change[field][0] = value
        assert "projection" not in read(change.tobytes())
    assert (base/"ticks.bin").read_bytes()==raw_history


def test_tester_history_hypothesis_does_not_adapt_to_another_cutoff(tmp_path):
    size=131077
    data=np.zeros(size,dtype=market.TICK)
    data["flags"]=0x486
    data["time_msc"]=np.arange(size)
    data["bid"]=1.11
    data["ask"]=1.12
    source=tmp_path/"source"
    source.mkdir()
    (source/"ticks.bin").write_bytes(data.tobytes())
    doc=dict(schema=market.SCHEMA,coverage=dict(rows=size,executable=True),bytes=data.nbytes,
             symbol="EURUSD",source=dict(mode="demo"),tick_sha256=sha256(data.tobytes()).hexdigest())
    key=digest(doc)
    (source/"manifest.json").write_text(json.dumps(dict(doc,manifest_hash=key)))
    log=f"MT5X_ULTRA_HISTORY|BEGIN|{key}|ab|EURUSD|6410|2\nMT5X_ULTRA_HISTORY|END|ab|{size}|1|0"
    out=tmp_path/"tester.bin"
    def read():
        out.write_bytes(data.tobytes())
        return market.compare_probe(source,out,binding="ab",agent_journal=log,manifest_hash=key,history=True)
    data["flags"][5:]=0x86
    assert read()["projection"]["from_ordinal"]==5
    data["flags"][4]=0x86
    assert "projection" not in read()


def test_spread_guard_checks_trigger_quote_before_intent():
    host = (generator._TEMPLATES/"UltraMarketPortfolio.mq5.tmpl").read_text(encoding="utf-8")
    code = host[host.index("bool UltraStopAllowed"):host.index("bool UltraAmounts")]
    assert "buy ? tick.bid : tick.ask" in code
    assert "buy ? close_points-stop_points : stop_points-close_points" in code
    assert "distance>0 && distance>=level" in code
    assert "SYMBOL_TRADE_STOPS_LEVEL" in code


@pytest.mark.parametrize("side,stop,minimum,valid", [
    ("0",109013,0,False), ("0",108995,0,False), ("0",108994,0,True),
    ("0",108993,2,True), ("0",108994,2,False),
    ("1",109013,0,False), ("1",109055,0,False), ("1",109056,1,True), ("1",109056,2,False)])
def test_spread_guard_rejects_unjustified_refusal(side,stop,minimum,valid):
    entry=["7","1000",side,"1","0","0","0","0","0","ultra:stop_"+("bid" if side=="0" else "ask")]
    trace=["7","1000",side,"108995","109055",str(stop),str(minimum)]
    assert audit.stop_checks([entry],[trace]) is (not valid)
    assert not audit.stop_checks([entry],[])
    assert not audit.stop_checks([entry],[trace,trace])
    entry[4]="1"
    assert not audit.stop_checks([entry],[trace])
