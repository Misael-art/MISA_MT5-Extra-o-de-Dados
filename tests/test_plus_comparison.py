"""O recorte só usa resultados salvos. A seleção não inicia outro ensaio."""
from datetime import date
import json

import pytest

from mt5_extracao.api import comparison, comparison_sources as source, comparison_stats as stats
from mt5_extracao.api.studies import StudyError
from mt5_extracao.database_manager import DatabaseManager


def sample(root):
    directory = root / "exports" / "comparacoes"
    directory.mkdir(parents=True)
    runs=[]
    for name, mode in (("Única", "next"), ("Dinâmica", "signal"), ("Controle", "close")):
        runs.append(dict(info=dict(name=name, robot="Expert A", symbol="EURUSD", timeframe="M1",
                                   start="2025-01-06", end="2025-01-24", currency="USD", entry=[name],
                                   filters=["Horário"], exit=["15 minutos"], preset="Ultra A", moment=mode),
                         cycles=[dict(when="2025-01-06",direction=1,pnl=10,high=12,low=-2,dd=3),
                                 dict(when="2025-01-10",direction=-1,pnl=-4,high=2,low=-8,dd=8),
                                 dict(when="2025-01-20",direction=1,pnl=2,high=2,low=-1,dd=1)]))
    (directory/"teste.mt5cmp.json").write_text(json.dumps({"format":"mt5x-comparison/1","runs":runs}))
    return directory


@pytest.fixture
def books(tmp_path):
    directory=sample(tmp_path)
    db=DatabaseManager(db_path=str(tmp_path/"local.db"),broker_utc_offset=0)
    config=tmp_path/"config.ini"
    (directory/"invalid.mt5cmp.json").write_text('[]')
    try:
        items=comparison.catalog(db,config)
        assert items["skipped"]==1 and [m["moment"] for m in items["items"]]==["next","signal","close"]
        yield db,config,dict(runs=[dict(id=r["id"],side=0) for r in items["items"]],
                             start="2025-01-06",end="2025-01-24",interval="week")
    finally:
        db.close()


def test_sample_results_and_drawdown(books):
    db,c,b=books
    data=comparison.compare(db,c,b)
    assert len(data["series"])==3 and len(data["periods"])==3
    run=data["series"][0]
    assert run["totals"]==dict(net=8,count=3,rate=200/3,pf=3,dd=10,no_loss=False)
    assert [p["net"] for p in run["points"]]==[6,None,2]
    assert run["points"][1]["count"]==0 and run["points"][2]["no_loss"]
    b["runs"]=[dict(b["runs"][0],side=s) for s in (1,-1)]
    buys,sells=comparison.compare(db,c,dict(b,interval="month"))["series"]
    assert buys["totals"]["net"]==12 and sells["totals"]["pf"]==0
    one=comparison.compare(db,c,dict(b,interval="day",start="2025-01-10",end="2025-01-10"))["series"]
    assert one[0]["totals"]["net"] is None and one[1]["totals"]["dd"]==8
    assert comparison.compare(db,c,dict(b,start="2025-01-01"))["series"][0]["points"][0] is None


@pytest.mark.parametrize("change",[dict(interval="x"),dict(start="2025-01-29"),dict(runs=[]),dict(end="not a date"),
                                  dict(runs=[dict(id="file:unknown",side=0)]),dict(start="2025-01-09",end="2025-01-08"),
                                  dict(extra=True),dict(runs=[dict(id="a:b",side=True)])])
def test_invalid_request(books,change):
    db,c,b=books
    with pytest.raises(StudyError):
        comparison.compare(db,c,dict(b,**change))


def test_saved_composition():
    opts=source._axes(dict(entry=dict(mode="market_next_open"),profit_exit=dict(mode="time_exit"),
                            filters=[dict(mode="adx_min"),dict(mode="cooldown_v1")]),"gradiente_dinamico")
    assert opts["moment"]=="next" and len(opts["entry"])==len(opts["filters"])==2 and opts["exit"]
    assert source._axes({})["moment"]=="unknown"
    with pytest.raises(StudyError):
        stats.event("2025-01-01",1,float("nan"))
    with pytest.raises(StudyError):
        stats.boundaries(date(2000,1,1),date(2020,1,1),"day")


def test_ledger_is_source_for_saved_run(tmp_path):
    from tests.test_plus_book_reader import seed_run
    db=DatabaseManager(db_path=str(tmp_path/"base.db"),broker_utc_offset=0)
    try:
        record=seed_run(db)
        config=tmp_path/"config.ini"
        item=comparison.catalog(db,config)["items"][0]
        result=comparison.compare(db,config,dict(runs=[dict(id=item["id"],side=0)],interval="month",
                                                 start=item["start"],end=item["end"]))["series"][0]
        assert result["totals"]["net"]==pytest.approx(record["metrics"]["net_profit"])
        assert result["totals"]["count"]==record["metrics"]["trades"]
    finally:
        db.close()


def test_older_ultra_only_supports_full_day():
    ranges=stats.boundaries(date(2025,1,1),date(2025,1,8),"week")
    item={"id":"ultra:test:7","start":"2025-01-07"}
    raw=dict(net=1240,cycles=2,win_rate=100,losses=0,wins=2,pf=None,dd=390)
    result=comparison._legacy(item,raw,ranges,0)
    assert result["points"][0] is None and result["points"][1]["partial"]
    assert result["totals"]["dd"]==3.9 and result["totals"]["net"]==12.4
    with pytest.raises(StudyError):
        comparison._legacy(item,raw,ranges,-1)


def test_ultra_sides_and_missing_data():
    item=dict(id="ultra:test:8",start="2025-01-06",end="2025-01-06",count=2,net=1)
    raw=dict(closed_cycles=[[1736160840000,1,210],[1736161750000,-1,-110]])
    trades=source.events(None,item,raw)
    ranges=stats.boundaries(date(2025,1,6),date(2025,1,6),"day")
    assert stats.series(item,trades,ranges,-1)["totals"]["net"]==-1.1
    with pytest.raises(StudyError):
        stats.series(item,trades[:1],ranges,0)
    with pytest.raises(StudyError):
        stats.series(dict(item,net=2),trades,ranges,0)
    with pytest.raises(StudyError):
        stats.series(item,[stats.event("2025-01-06",0,2.1),trades[1]],ranges,1)


def test_catalog_does_not_mix_currencies(books,monkeypatch):
    db,config,request=books
    original=comparison.sources
    def changed(*args):
        for item,data in original(*args):
            if item and item["name"]=="Controle":
                item["currency"]="BRL"
            yield item,data
    monkeypatch.setattr(comparison,"sources",changed)
    with pytest.raises(StudyError,match="mesma moeda"):
        comparison.compare(db,config,request)


def test_signed_ultra_result_and_calendar():
    from mt5_extracao.experiments.schema import digest
    row=dict(strategy="ema_atr",mode="gradiente_dinamico",owner=7,preset="a"*64,net=-100,cycles=1,
             closed_cycles=[[1736160840000,-1,-100]],rules={"entry":{"mode":"market_next_open"}})
    report=dict(start=1736121600000,symbol="EURUSD",timeframe="M1",currency="USD",rows=[row],
                entry_window="weekdays_09_17")
    attempt=dict(attempt="b"*32,plan="a"*64,session=None,created="then",result=dict(cycle_report=report))
    record=dict(attempt=attempt["attempt"],session_id=None,plan_sha256=attempt["plan"],created="then",
                payload=json.dumps(attempt),signature=digest(attempt))
    item,raw=next(source._ultra(record))
    assert item["moment"]=="next" and item["filters"]==["Seg–sex · 09h–17h"]
    assert item["start"]==item["end"]=="2025-01-06"
    with pytest.raises(ValueError):
        next(source._ultra(dict(record,signature="0"*64)))
    with pytest.raises(StudyError):
        stats.series(dict(item,end="2024-01-01"),source.events(None,item,raw),[],0)
