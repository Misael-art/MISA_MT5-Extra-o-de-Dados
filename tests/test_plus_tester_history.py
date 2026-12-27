"""Recibo de sessão do Tester e leitura de extrato sintético do observador."""
from datetime import datetime
from types import SimpleNamespace

import pandas as pd
import pytest

from mt5_extracao.robots import tester_history as history, sessions
from tests.test_native_inputs import robot, FIELDS, SID

BEGIN, END = datetime(2025, 1, 1), datetime(2025, 1, 2)


def test_only_tester_with_input_receipt_can_collect_rates(robot):
    receipt = dict(filename=f"mt5x_session_{SID}_inputs.csv", session_id=SID, fields=FIELDS)
    plain = sessions.telemetry_source(robot, "status.txt", trades_filename="book.csv")
    assert "CaptureRates" not in plain
    options = dict(trades_filename="book.csv", rates_window=(BEGIN,END))
    with pytest.raises(ValueError, match="Tester"):
        sessions.telemetry_source(robot, "status.txt", **options)
    wrapper = sessions.telemetry_source(robot, "status.txt", input_receipt=receipt, **options)
    assert "MT5X_CaptureRates" in wrapper and "DEAL_TIME_MSC" in wrapper and "OrderSend(" not in wrapper
    assert 'CopyTicks(_Symbol,opening,COPY_TICKS_ALL' in wrapper and "rates-v2" in wrapper
    assert "mt5x_session_"+SID+"_rates.csv" in wrapper
    assert "MQLInfoInteger(MQL_TESTER)" in wrapper and "ACCOUNT_TRADE_MODE_DEMO" in wrapper
    assert "CopyRates(_Symbol,_Period,at,until,rows)" in wrapper and "HistoryDealGetTicket(index)" in wrapper
    assert "@SESSION@" not in wrapper and "@FIRST@" not in wrapper and "@STOP@" not in wrapper
    with pytest.raises(ValueError):
        history.source("a/../b", BEGIN, END)
    with pytest.raises(ValueError):
        history.source(SID, datetime(2025,1,1,9,30), END)


def test_compare_exact_rates_and_observed_fills(tmp_path):
    a, b = history.epoch(BEGIN), history.epoch(END)
    head = f"rates-v1;{SID};ZETA;M1;{a};{b};2"
    rate = f"{a};100.00;102.00;99.00;101.00;12;2;0"
    terms = "terms;USD;100;Synthetic-Demo;0.01;0.01;1;0.01;0.01;100;100;5;5;0"
    enter = f"fill;12;14;16;{a*1000};0;0;1;100.00;0;-1;0;0"
    leave = f"fill;12;15;17;{a*1000+1234};1;1;1;100.50;50;-1;0;0"
    valid = [head, rate, "end;1", terms, enter, leave, "verified;2"]
    file = tmp_path/"qa.csv"
    def read(rows):
        file.write_text("\n".join(rows)+"\n", encoding="utf-16")
        return history.read(file, ident=SID, start=BEGIN, end=END, symbol="ZETA", timeframe="M1")
    saved = read(valid)
    bars = pd.DataFrame([dict(time=BEGIN,open=100.,high=102.,low=99.,close=101.,tick_volume=12,spread=2,real_volume=0)])
    snap = SimpleNamespace(spec=SimpleNamespace(digits=2), bars=bars, manifest=dict(symbol="ZETA",timeframe="M1"))
    assert history.digest_python(snap) == saved["revision"]
    assert history.first_difference(bars,file,2) is None
    assert history.first_difference(bars.iloc[0:0],file,2)["changed"] == ["rows"]
    assert saved["terms"]["server"] == "Synthetic-Demo"
    assert saved["fills"][1]["at_msc"] == a*1000+1234 and saved["fills"][0]["commission"] == -1
    observed = [head.replace("rates-v1", "rates-v2"), rate, "end;1", terms,
                enter+f";{a};{a*1000}", leave+f";{a};{a*1000}", "verified;2"]
    captured = read(observed)
    assert captured["revision"] == saved["revision"]
    assert captured["fills"][1]["first_msc"] == captured["fills"][0]["at_msc"]
    for ending in (f";{a};{a*1000+1}", f";{a+1};0", f";{a};-1", ""):
        with pytest.raises(ValueError):
            read(observed[:4]+[enter+ending]+observed[5:])
    for field in ("close", "tick_volume", "spread", "real_volume"):
        snap.bars = bars.copy()
        snap.bars.loc[0,field] += 1
        assert history.digest_python(snap) != saved["revision"]
        assert history.first_difference(snap.bars,file,2)["changed"] == [field]
    for wrong in (valid[:-1], valid+[rate], [head,rate,rate]+valid[2:], [head.replace("M1","M5")]+valid[1:],
                  [head, rate.replace(str(a), str(b))]+valid[2:], valid[:4]+[enter,enter,"verified;2"],
                  valid[:5]+[leave.replace("50;-1", "nan;-1"),"verified;2"], valid[:-1]+["verified;3"]):
        with pytest.raises(ValueError):
            read(wrong)


def test_tester_declares_currency_and_leverage_without_reading_account_defaults():
    from mt5_extracao.robots.mt5_tools import tester_ini
    def ini(currency, leverage):
        return tester_ini("QA.ex5", "ZETA", "M5", BEGIN, END, 10000., "qa", model="4", visual=False,
                          currency=currency, leverage=leverage)
    assert "Currency=BRL\r\nLeverage=1:100\r\n" in ini("BRL",100)
    assert "Currency=" not in ini(None,None) and "Leverage=" not in ini(None,None)
    for fields in (("USD\nModel=0",100), ("usd",10), ("BRL",True), ("USD",-1), ("USD",1.0), ("USD","1:100")):
        with pytest.raises(ValueError):
            ini(*fields)


@pytest.mark.parametrize("terms, seconds, expected", [(None,300,300), ({"currency":"USD"},300,900),
                                                       ({"currency":"USD"},60,60)])
def test_observed_graph_has_separate_compile_deadline(terms, seconds, expected):
    from mt5_extracao.presets.execution import PresetExecution
    session = SimpleNamespace(tester_terms=terms, _run_command=lambda *args, compiling: (args[-1],compiling))
    guard = SimpleNamespace(session=session)
    assert PresetExecution._run_command(guard,'editor /compile:"profile"',None,None,seconds) == (expected,True)


def test_signal_log_rollover_always_follows_agent_calendar(tmp_path, monkeypatch):
    from pathlib import Path
    from mt5_extracao.presets import execution
    folder = tmp_path/"Tester"/"Agent-1"/"logs"
    folder.mkdir(parents=True)
    files = []
    for stamp, date in ((220,"20250102"), (100,"20250101")):
        path = folder/(date+".log")
        path.write_text(f"S09_SIGNAL event_at={stamp} confirmed_at={stamp+60} available_at={stamp+62} "
                        "direction=1 opened=0 execution_state=0 volume=0 order=0 deal=0 reason=limite\n",
                        encoding="utf-16")
        files.append(path)
    glob = Path.glob
    monkeypatch.setattr(Path, "glob", lambda p,pattern: iter(files) if p == tmp_path/"Tester" else glob(p,pattern))
    assert [s["event_at"] for s in execution.native_signals(tmp_path)] == [100,220]
