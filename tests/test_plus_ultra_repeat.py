from copy import deepcopy
import pytest

from mt5_extracao.laboratory import ultra_repeat as repeat


@pytest.fixture
def pair():
    flags = dict(activation_authorized=False,economic_approval=False,purpose=repeat.PURPOSE)
    policy = dict(flags,shared={"origins":4096},routes=["A","B"])
    policy["plan_sha256"] = repeat.digest(policy)
    histogram = dict(samples=10,p50_upper_us=10,p95_upper_us=50,p99_upper_us=60)
    timing = dict(ticks=20,bars=10,bar_max_us=100,tick_max_us=80,limits=dict(tick=100,bar=200),
                  late_ticks=0,late_bars=0,latency=dict(bar=histogram,tick=histogram.copy()))
    result = dict(flags,conditions=4096,owners=2,orders=2,deals=2,ticks=20,trace={"DEAL":"xxx"},
                  peak=1,costs={},equity_cents=100,margin={},quotes_exact=True,stream="tick_stream_matches",
                  issues=[],build=1,tape="ticks",performance=timing)
    a = dict(flags,manifest_hash="m",package_sha256="p",source_closure_sha256="s",preset_sha256="f",
             preset=dict(policy=policy),window=dict(ticks=20),attempt="1",session="a",binding="aa",
             comparison=result,status=repeat.PURPOSE)
    return a,dict(deepcopy(a),attempt="2",session="b",binding="bb")


def test_repeat_does_not_require_identical_cpu_durations(pair):
    a,b=pair
    b["comparison"]["performance"]["tick_max_us"]=85
    report = repeat._compare(a,b)
    assert report["repeatable"] and not report["economic_approval"] and not report["activation_authorized"]
    assert report["cycles"][1]["tick"]["max_us"]==85
    b["comparison"]["performance"].update(tick_max_us=110,late_ticks=1)
    summary = repeat._compare(a,b)
    assert summary["issues"]==["deadline"] and summary["same_trajectory"] and not summary["repeatable"]
    b["comparison"]["trace"]["DEAL"]="changed"
    assert repeat._compare(a,b)["differences"]==["trace.DEAL"]


def test_reject_duplicate_rebound_and_missing_coverage(pair):
    a,b=pair
    for key in ("session","binding","attempt"):
        with pytest.raises(ValueError,match="distintos"):
            repeat._compare(a,dict(b,**{key:a[key]}))
    with pytest.raises(ValueError,match="mesmo plano"):
        repeat._compare(a,dict(b,package_sha256="other"))
    with pytest.raises(ValueError,match="promoção"):
        repeat._compare(a,dict(b,economic_approval=True))
    b["comparison"]["performance"]["latency"]["tick"]["samples"]=7
    with pytest.raises(ValueError,match="incompleta"):
        repeat._compare(a,b)


def test_full_coverage_with_different_flags_remains_ineligible(pair):
    for item in pair:
        item["comparison"]["stream"] = "diverged"
    status = repeat._compare(*pair)
    assert status["issues"]==["tick_stream"] and status["same_trajectory"] and not status["repeatable"]


def test_archive_identity_matters_but_elapsed_journal_time_does_not(pair):
    a,b = pair
    for item in pair:
        item["comparison"]["performance"]["journal"] = dict(load_us=1, save_us=2, loads=3, events="same")
    history = b["comparison"]["performance"]["journal"]
    history.update(load_us=20,save_us=35)
    assert repeat._compare(a,b)["repeatable"]
    history["events"] = "other"
    assert repeat._compare(a,b)["differences"]==["performance.journal"]
