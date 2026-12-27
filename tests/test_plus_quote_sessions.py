"""Aberturas esperadas no servidor. Nenhum preenchimento ou presunção de calendário."""
from types import SimpleNamespace

import pandas as pd
import pytest

from mt5_extracao.analytics import quote_sessions as sessions
from mt5_extracao.robots import budget, eligibility
from mt5_extracao.analytics import datasets
from mt5_extracao.strategies import contract
from mt5_extracao.timeframes import Timeframe
from tests.test_mt5_plus_studies import env
from tests.test_plus_batch_review import _review, _submit, wait, REVIEW
from tests.test_plus_contract_history import prepare, body, bulletin, ROOT
from tests.test_plus_forward import REQUEST


def schedule():
    return dict(clock="server", document_sha256="d"*64,
                week={d:[["00:00","24:00"]] for d in sessions.WEEK},exceptions={})


def _spec(grid, state="known"):
    return SimpleNamespace(execution_profile={} if not grid else dict(source="documented",quote_schedule=grid),
                           provenance=dict(specification_status=state))


@pytest.mark.parametrize("width",[1,3,5,10,15,20,30,60,120,180,240,360,480,720,1440])
def test_count_covers_closed_days_holidays_variable_sessions_and_partial_slots(width):
    grid = schedule()
    grid["week"]["sat"] = grid["week"]["sun"] = []
    for d in sessions.WEEK[:5]:
        grid["week"][d]=[["09:45","11:20"],["13:00","18:00"]]
    grid["exceptions"] = {"2025-02-05":[], "2025-02-09":[["12:30","14:00"]]}
    start,end = pd.Timestamp("2025-01-30"),pd.Timestamp("2025-02-13 23:59:59")
    # Oráculo por minuto, independente da aritmética semanal do serviço.
    expected = []
    for day in pd.date_range(start,end,freq="D"):
        for a,b in grid["exceptions"].get(str(day.date()),grid["week"][sessions.WEEK[day.weekday()]]):
            expected.extend(pd.date_range(f"{day.date()} {a}", f"{day.date()} {b}",freq="min",inclusive="left"))
    stamps = pd.DatetimeIndex(expected).floor(f"{width}min").unique()
    def inspect(seq):
        return sessions.review(seq,width,_spec(grid),start=start,end=end)
    good=inspect(stamps)
    assert good["expected"]==len(stamps) and good["state"]=="verified"
    assert not sessions.limitation(good)
    assert inspect(stamps[1:-1])["unaccounted"]==2
    sample = stamps.delete(1).union(pd.DatetimeIndex(["2025-02-05"]))
    changed = inspect(sample)
    assert changed["state"]=="mismatch" and changed["outside"]==changed["unaccounted"]==1


def test_midnight_unexplained_discontinuity_boundaries_and_no_fictitious_calendar():
    stamps=pd.date_range("2025-01-01",periods=72,freq="h")
    spec=_spec(None)
    assert sessions.review(stamps,60,spec)["state"]=="continuous"
    changed = stamps.delete([2,23,24,25])
    proof = sessions.review(changed,60,spec)
    assert proof["state"]=="unresolved" and proof["unaccounted"]==4 and sessions.limitation(proof)
    assert sessions.review(stamps[1:],60,spec,start=stamps[0])["unaccounted"]==1
    assert sessions.review(changed,60,_spec(schedule(),"partial"))["state"]=="unknown"
    assert sessions.review(stamps,10080,spec)["state"]=="unknown"
    wrong = stamps.delete(5).union(pd.DatetimeIndex(["2025-01-01 05:01"]))
    disrupted = sessions.review(wrong,60,_spec(schedule()))
    assert disrupted["unaccounted"]==disrupted["outside"]==1


def test_malformed_and_non_documented_hours_refused():
    profile = bulletin()["execution_profile"]
    calendar = schedule()
    for bad in (dict(clock="utc"),dict(document_sha256="fake"),dict(week={}),dict(week=dict.fromkeys(sessions.WEEK,[])),
                dict(exceptions={"2025-02-29":[]}),dict(exceptions={"2025-01-05":[["09:00","24:01"]]}),
                dict(week=dict(calendar["week"],mon=[["09:00","15:00"],["14:55","17:00"]])),
                dict(week=dict(calendar["week"],mon=[["22:00","06:00"]])),dict(week=dict(calendar["week"],mon=True)),
                dict(exceptions=None),dict(trading=True)):
        with pytest.raises(ValueError):
            contract.profile(dict(profile,quote_schedule=dict(calendar,**bad)))
    with pytest.raises(ValueError):
        contract.profile(dict(profile,quote_schedule=calendar,source="mt5"))


def register(client, grid=None):
    note = bulletin()
    if grid is not None:
        note["execution_profile"]["quote_schedule"]=grid
    preview = client.post(ROOT,json=body(note))
    assert preview.status_code==200,preview.text
    response=client.post(ROOT,json=body(note,attested=True,review_id=preview.json()["review_id"]))
    assert response.status_code==200,response.text
    return response.json()


def test_overnight_gap_blocks_strict_even_when_intraday_diagnostic_has_no_alarm(env):
    client,ctx = env()
    prepare(ctx,select=lambda f:f[f.time!=pd.Timestamp("2025-01-10 02:00")])
    register(client)
    window=eligibility.read(ctx.db,"Q",Timeframe.H1)
    assert window.quality["ohlcv_diagnostic"]["gaps"]["count"]==0
    assert client.post(REVIEW,json=REQUEST).status_code==400
    request = {k:v for k,v in REQUEST.items() if k!="forward"}
    strict = _review(client,request)
    assert strict["eligible"]==0 and strict["counts"]["evidence"]==2
    exploratory = _review(client,dict(request,strict=False))
    assert exploratory["eligible"]==exploratory["exploratory"]==2
    row = exploratory["details"][0]
    assert row["quote_check"]["unaccounted"]==1
    assert any("intervalos sem barra" in m for m in row["limitations"])


def verify_pause(env):
    client,ctx=env()
    prepare(ctx,select=lambda f:f[f.time.dt.hour!=12])
    calendar = schedule()
    calendar["week"]={d:[["00:00","12:00"],["13:00","24:00"]] for d in sessions.WEEK}
    saved=register(client,calendar)
    assert saved["execution_profile"]["quote_schedule"]==calendar
    plan=_review(client,REQUEST)
    assert plan["eligible"]==2 and plan["exploratory"]==0
    proof=plan["details"][0]["quote_check"]
    assert proof["state"]=="verified" and proof["expected"]==23*32
    task=wait(client,_submit(client,plan).json())
    assert task["state"]=="concluido",task
    key=budget.checkpoint(ctx.db,task["batch_id"])["plan"]["jobs"][0]["data_manifest_id"]
    frozen=eligibility.frozen(datasets.load(ctx.db,key))
    assert frozen.facts["quote_check"]==proof
    assert frozen.quality["ohlcv_diagnostic"]["gaps"]["count"]>0
    assert task["result"]["exploratory"]==0


def test_documented_pause_reconciles_and_preserves_original_report(env):
    verify_pause(env)


def test_known_holiday_without_price_change_in_calibration_set_blocks_confirmation(env):
    client,ctx=env()
    prepare(ctx)
    calendar=schedule()
    calendar["exceptions"]["2025-02-10"]=[]
    register(client,calendar)
    confirmed = client.post(REVIEW,json=REQUEST)
    assert confirmed.status_code==400
    direct = _review(client,{k:v for k,v in REQUEST.items() if k!="forward"})
    assert direct["eligible"]==2
