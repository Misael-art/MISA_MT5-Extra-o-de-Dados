"""Contratos de pesquisa da biblioteca, em perfis e registros artificiais."""
from copy import deepcopy
from dataclasses import replace
from math import isfinite
from pathlib import Path
from types import SimpleNamespace

import pytest

from mt5_extracao.composition import BaseAdapter, Capabilities, native, profiles, shared_native, base_composition
from mt5_extracao.presets import candidates, STRATEGY_EXPERT, compiler, strategy_context, candidate_parity
from mt5_extracao.robots import catalog, mql, sessions, tester_history
from tests.test_mt5_plus_studies import _bars
from tests.test_plus_tester_history import BEGIN, END, SID
from tests.test_pullback_native_profile import robot

MAGIC = dict(ema_atr=20251212, donchian=20251211, bb_rsi=20251213, orb=20251214, squeeze=20251216)


def synthetic(key, tmp_path, monkeypatch):
    src = tmp_path/"QA.mq5"
    src.write_text("int OnInit(){return INIT_SUCCEEDED;}\nvoid OnTick(){}\n")
    types = shared_native.types_for(key)
    r = catalog.Robot(key,catalog.MQL5,"QA",version="1.00",has_source=True,files=[str(src)],path=str(src),
                      inputs=[mql.MqlInput(name,kind,"0") for name,kind in types.items()])
    strategy,_,magic,mapping = shared_native.PROFILES[key]
    monkeypatch.setitem(shared_native.PROFILES,key,(strategy,catalog.fingerprint(r),magic,mapping))
    return r


@pytest.mark.parametrize("strategy",MAGIC)
def test_every_shared_profile_fields_set_file_recompilation_and_tester_observer(strategy,tmp_path,monkeypatch):
    key = STRATEGY_EXPERT[strategy]
    expert = synthetic(key,tmp_path,monkeypatch)
    fp, types, version, commit = profiles.native_adapter_profile(expert)
    assert len(fp)==16 and version == 1 and commit == native.RESIDUAL_HADOUKEN_REVISION
    assert set(types)=={i.name for i in expert.inputs}
    composition = native.default_composition(expert,symbol="TEST",timeframe="M5")
    item = compiler.compile_package(composition,expert,compiler.PresetIdentity("test-qa"),
                                    compiler.TestContext("2025-01-01","2025-01-02",100000,"4"))
    assert compiler.load_package(item.manifest,item.set_bytes,expert) == item
    desc = item.manifest["native"]
    assert Capabilities(desc["capabilities"],composition).to_dict() == desc["capabilities"]
    assert desc["observation"] == "HDK_STRATEGY_OBSERVE_ENTRIES"
    assert desc["operational_acceptance"] is False and desc["profile_id"] == "hadouken."+strategy
    assert set(desc["receipt_fields"]) == set(desc["parameters"]) == set(types)
    assert mql.parse_set(item.set_bytes.decode("utf-16")) == desc["parameters"]
    native_values = desc["expected_native_inputs"]
    assert native_values["InpMagicNumber"] == MAGIC[strategy]
    assert native_values["InpRiskPct"] == .5 and native_values["InpExportTrades"] is False
    assert native_values["InpDailyLossPct"] == 2 and native_values["InpWeeklyLossPct"] == 4
    assert native_values["InpMaxDrawdownPct"] == 10 and native_values["InpDeviationPoints"] == 20
    for k,param in composition.to_dict()["strategy"]["params"].items():
        field = desc["capabilities"]["bindings"]["strategy.params."+k]["input"]
        assert native_values[field] == param
    input_receipt = dict(filename="mt5x_session_"+SID+"_inputs.csv", session_id=SID, fields=desc["receipt_fields"])
    plain = sessions.telemetry_source(expert,"status.txt",trades_filename="book.csv",input_receipt=input_receipt)
    assert "#define HDK_STRATEGY_OBSERVE_ENTRIES" not in plain
    wrapper = sessions.telemetry_source(expert,"status.txt",trades_filename="book.csv",
                                        input_receipt=input_receipt,rates_window=(BEGIN,END))
    assert "#define HDK_STRATEGY_OBSERVE_ENTRIES" in wrapper and "MT5X_CaptureRates" in wrapper
    with pytest.raises(ValueError):
        profiles.native_adapter_profile(replace(expert,inputs=expert.inputs[:-1]))
    with pytest.raises(ValueError):
        profiles.native_adapter_profile(replace(expert,version="1.01"))
    with pytest.raises(ValueError,match="0,5%"):
        native.native_adapter(base_composition(strategy,symbol="TEST",timeframe="M5"),expert)
    changed = composition.to_dict()
    changed["profit_exit"] = dict(mode="fixed_r",params=dict(target_r=2.75))
    with pytest.raises(ValueError,match="método original"):
        native.native_adapter(changed,expert)
    if strategy == "orb":
        changed=composition.to_dict()
        changed["strategy"]["params"]["range_minutes"] = 37.5
        with pytest.raises(ValueError):
            native.native_adapter(changed,expert).describe("orb")
    Path(expert.path).write_text("// source changed")
    with pytest.raises(ValueError):
        compiler.load_package(item.manifest,item.set_bytes,expert)


def test_pullback_preserves_partial_after_confirmation_for_diagnostics_only(robot):
    from mt5_extracao.strategies import get_strategy
    from mt5_extracao.strategies.backtester import BacktestConfig
    from mt5_extracao.timeframes import Timeframe
    from mt5_extracao.composition.pullback_native import PARTIAL
    strategy = get_strategy("pullback")
    trial = SimpleNamespace(strategy=strategy,adapter=None,source=Timeframe.H1,target=Timeframe.H1,
                            settings=BacktestConfig(risk_per_trade=.005),
                            record=dict(symbol="TEST", params=strategy.params))
    data,reason = candidates._method(trial)
    assert reason is None and data["partial_exit_plan"] == PARTIAL
    assert data == native.default_composition(robot,symbol="TEST",timeframe="H1").to_dict()
    with pytest.raises(ValueError,match="Pullback legado"):
        BaseAdapter(data)
    assert not native.native_adapter(data,robot).describe("test")["operational_acceptance"]


def _journal(tmp_path):
    at = 301*60
    path = tmp_path/"Tester"/"Agent-local"/"logs"/"qa.log"
    path.parent.mkdir(parents=True)
    context = ("HDK_STRATEGY_CONTEXT event_at={} confirmed_at={} available_at={} count={} reset={} "
               "point=0.01 tick=0.01 long={} short=0 stop_long=99 stop_short=0 target_long=0 target_short=0 "
               "guard_long=0 guard_short=0")
    history = ["HDK_STRATEGY_BAR event_at={} at={} open=100 high=101 low=99 close=100".format(
        at if i < 300 else at+60, 120+i*60) for i in range(301)]
    lines = [context.format(at,at+60,at+61,300,1,1),*history[:-1],
             context.format(at+60,at+120,at+120,301,0,0),history[-1]]
    path.write_text("\n".join(lines)+"\n", encoding="utf-16")
    return path, at


def test_proposal_record_includes_no_order_and_bar_without_entry_and_rejects_truncated_context(tmp_path):
    path, at = _journal(tmp_path)
    empty = strategy_context.observations(tmp_path,[])
    assert empty["proposals"] == [[at,at+60,1,99.,0.]]
    assert empty["events"] == [[at,at+60],[at+60,at+120]]
    assert len(empty["clock"]) == 64
    attempt = dict(event_at=at,confirmed_at=at+60,available_at=at+61,direction=1)
    assert strategy_context.observations(tmp_path,[attempt]) == empty
    for row in (dict(attempt,direction=-1),dict(attempt,available_at=at+60),dict(attempt,confirmed_at=at+59)):
        with pytest.raises(ValueError,match="incompleto"):
            strategy_context.observations(tmp_path,[row])
    path.write_text("\n".join(path.read_text(encoding="utf-16").splitlines()[:-1]),encoding="utf-16")
    with pytest.raises(ValueError):
        strategy_context.observations(tmp_path,[])


def test_exact_proposals_including_non_filled_vs_python_signals():
    bars = _bars(950)
    trial = SimpleNamespace(snapshot=SimpleNamespace(spec=SimpleNamespace(point=.01,tick=.01),bars=bars))
    comp = base_composition("ema_atr",symbol="TEST",timeframe="M5",risk_fraction=.005)
    signals = BaseAdapter(comp).signals(bars)
    times = [tester_history.epoch(t) for t in bars.time]
    data = dict(composition=comp.to_dict(),parity_policy=dict(price=.005))
    context = dict(terms=dict(point=.01,tick=.01),schema="shared_hdk_signals_v1",
                   events=[list(v) for v in zip(times,times[1:])],proposals=[])
    for i,row in enumerate(signals.iloc[:-1].itertuples()):
        for side,d in (("long",1),("short",-1)):
            if getattr(row,"entry_"+side):
                target = getattr(row,"target_"+side)
                context["proposals"].append([times[i],times[i+1],d,getattr(row,"stop_"+side),
                                             target if isfinite(target) else 0.])
    assert context["proposals"]
    def compare(item):
        return candidate_parity._proposal_differences(trial,data,item,times)
    assert compare(context) == []
    missing = deepcopy(context)
    missing["events"].pop()
    assert compare(missing)[0]["field"] == "decision_window"
    changed = deepcopy(context)
    changed["proposals"][0][-2] += .006
    assert compare(changed)[0]["field"] == "proposal"
    changed["proposals"].pop(0)
    assert compare(changed)[0]["field"] == "proposal"
    with pytest.raises(ValueError):
        compare(None)
    with pytest.raises(ValueError):
        compare(dict(context,proposals=context["proposals"]*2))


def test_tester_section_omits_changed_source_and_non_strategy(tmp_path, monkeypatch):
    from mt5_extracao.api.backtests_view import _compatible_experts
    expert = synthetic("mql5:hdk_emaatr", tmp_path, monkeypatch)
    panel = replace(expert, key="mql5:panel")
    registry = [panel, expert, *catalog.python_robots()]
    ready, count = _compatible_experts(registry)
    assert [r["strategy"] for r in ready] == ["ema_atr"] and count == 1
    Path(expert.path).write_text("void OnTick(){}")
    assert _compatible_experts(registry) == ([],2)


def test_window_hash_covers_the_entire_reset_and_cancellation(tmp_path):
    path, _ = _journal(tmp_path)
    baseline = strategy_context.observations(tmp_path,[])
    changed = path.read_text(encoding="utf-16").replace("high=101", "high=102", 1)
    path.write_text(changed,encoding="utf-16")
    after = strategy_context.observations(tmp_path,[])
    assert baseline["events"] == after["events"] and baseline["proposals"] == after["proposals"]
    assert baseline["clock"] != after["clock"]
    def cancel():
        raise InterruptedError("Pedido de cancelamento")
    with pytest.raises(InterruptedError):
        strategy_context.observations(tmp_path, [], check=cancel)
    path.write_text(changed.replace("high=102","high=98"),encoding="utf-16")
    with pytest.raises(ValueError):
        strategy_context.observations(tmp_path,[])


def test_vwap_does_not_retain_windows_and_checks_the_last_pair(tmp_path,monkeypatch):
    from tests.test_vwap_events import trace, PARAMS
    from mt5_extracao.presets import vwap_events
    _,_,signals = trace(tmp_path,count=1500)
    before = vwap_events.validate(tmp_path,PARAMS,signals)
    recorded=[]
    underlying=vwap_events.get_strategy
    def strategy(*args,**kwargs):
        recorded.append(True)
        return underlying(*args,**kwargs)
    def windows(*args,**kwargs):
        for i,item in enumerate(strategy_context.windows(*args,**kwargs)):
            assert len(recorded) == i
            yield item
    monkeypatch.setattr(vwap_events,"get_strategy",strategy)
    monkeypatch.setattr(vwap_events,"windows",windows)
    assert vwap_events.validate(tmp_path,PARAMS,signals)==before
    assert len(recorded)==2
    recorded.clear()
    def truncated(*args,**kwargs):
        yield next(windows(*args,**kwargs))
    monkeypatch.setattr(vwap_events,"windows",truncated)
    with pytest.raises(ValueError,match="VWAP"):
        vwap_events.validate(tmp_path,PARAMS,signals)
