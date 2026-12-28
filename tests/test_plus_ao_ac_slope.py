"""Sinais do painel, execução Python e pacote MQL5 sem conectar um terminal."""
import hashlib

import numpy as np
import pandas as pd
import pytest

from mt5_extracao import cli
from mt5_extracao.robots import battery, catalog, contract, mql, store
from mt5_extracao.strategies import get_strategy, indicators
from mt5_extracao.strategies.ao_ac_slope import MODES, slope_events
from mt5_extracao.strategies.backtester import SymbolSpec, run_backtest
from scripts.study_ao_ac_slope import outcomes, read_bars, study
from tests.test_mt5_plus_studies import _bars, env
from tests.test_plus_batch_review import BODY, _review, _submit, wait


def controlled(monkeypatch, ao, ac):
    bars = _bars(38 + len(ao), "min")
    levels = pd.DataFrame({"ao_slope_1": [np.nan]*38 + ao, "ac_slope_1": [np.nan]*38 + ac})
    monkeypatch.setattr(indicators, "ao_ac", lambda _: levels)
    return bars


def test_strict_cross_after_equality_once_per_direction(monkeypatch):
    bars = controlled(monkeypatch, [-1, 0, 1, 1, 1, 1, 0, -1, -1],
                       [0, 1, 2, 1, .5, 2, 0, -2, -.5])
    events = slope_events(bars).iloc[38:]
    assert list(events.initial) == [0, 0, 1, 0, 0, 0, 0, -1, 0]
    assert list(events.lines) == [0, 0, 0, 0, 1, 0, 0, 0, -1]
    assert not events.ac_zero.any()  # AC cruzou antes do aviso ou na própria virada.


def test_first_missing_time_cannot_generate_a_trade(monkeypatch):
    bars = controlled(monkeypatch, [-1, 1, -1], [-1, -1, 1])
    bars.loc[39:, "time"] += pd.Timedelta(minutes=1)
    assert not slope_events(bars)[list(MODES)].any().any()


def test_expiry_simultaneous_confirmation_and_first_only(monkeypatch):
    bars = controlled(monkeypatch, [-1, 1, 1, 1, 1, 1, 1, 1], [-.1, -.1, -.2, .2, -.2, .1, -.2, .1])
    events = slope_events(bars)
    assert not events.lines.any()  # ΔAO−ΔAC já virou junto com ΔAO
    assert events.index[events.ac_zero.ne(0)].tolist() == [41]
    for delay in (5, 6):
        bars = controlled(monkeypatch, [-1] + [1]*(delay+1), [-.1] + [2]*delay + [.1])
        assert slope_events(bars).lines.iloc[-1] == (1 if delay == 5 else 0)


def test_flipping_cancels_the_old_arm_and_invalid_observation_reseeds(monkeypatch):
    bars = controlled(monkeypatch, [-1, 1, -1, -1, 0, -1, np.nan, 1, 1],
                       [0, 2, -2, -2, 0, -.5, 0, .2, 2])
    events = slope_events(bars).iloc[38:]
    assert list(events.initial) == [0, 1, -1, 0, 0, 0, 0, 0, 0]
    assert list(events.lines) == [0, 0, 0, 0, 0, -1, 0, 0, 0]


@pytest.mark.parametrize("mode", range(3))
def test_price_identity_no_lookahead_gaps_execution(mode):
    bars = _bars(620, "min")
    close = 100 + np.random.default_rng(407).normal(size=len(bars)).cumsum()
    bars[["open", "high", "low", "close"]] = np.column_stack([close-.1, close+.5, close-.5, close])
    bars.loc[300:, "time"] += pd.Timedelta(minutes=1)
    bars.index = bars.index * 3
    strategy = get_strategy("ao_ac_slope", entry_mode=mode)
    events = slope_events(bars)
    levels = indicators.ao_ac(bars)
    np.testing.assert_allclose(levels.ao_slope_1 - levels.ac_slope_1, levels.ao.diff(5)/5, atol=1e-13)
    assert not events.valid.iloc[:38].any() and events.valid.iloc[38]
    assert not events.valid.iloc[300:338].any() and events.valid.iloc[338]
    assert not events[list(MODES)].iloc[300:339].any().any()
    assert not events.initial.iloc[338] and not events.waiting.iloc[338]
    signals = strategy.gerar_sinais(bars)
    pd.testing.assert_frame_equal(signals.iloc[:457], strategy.gerar_sinais(bars.iloc[:457]))
    signed = signals.entry_long.astype(int) - signals.entry_short.astype(int)
    assert signed.any() and signed.eq(events[MODES[mode]]).all()
    assert signals.exit_short.eq(events.initial.gt(0)).all()
    assert signals.exit_long.eq(events.initial.lt(0)).all()
    np.testing.assert_allclose(signals.stop_long, bars.close - 2*indicators.atr(bars))
    np.testing.assert_allclose(signals.stop_short, bars.close + 2*indicators.atr(bars))
    spec = SymbolSpec(symbol="X", point=.01, tick_size=.01, volume_step=.01, volume_min=.01)
    result = run_backtest(bars, strategy, spec, observation_timeframe="M1")
    assert result.trades
    for trade in result.trades:
        i = bars.time.searchsorted(trade.entry_time)
        assert i > 0 and signed.iloc[i-1] == trade.direction
    assert all(a.exit_time <= b.entry_time for a, b in zip(result.trades, result.trades[1:]))


@pytest.mark.parametrize("params", [{"entry_mode": True}, {"entry_mode": 3}, {"entry_mode": 1.2},
                                    {"stop_atr": 0}, {"stop_atr": np.inf}])
def test_invalid_params(params):
    with pytest.raises(ValueError):
        get_strategy("ao_ac_slope", **params)


def test_read_only_study_and_cost_side(env):
    _, ctx = env()
    db = ctx.db
    bars = _bars(150, "min")
    bars["open"] = 1 + np.arange(len(bars)) * .00001
    bars["spread"] = np.arange(len(bars))
    assert db.save_ohlcv_data("EURUSD", "1 minuto", bars)
    from pathlib import Path
    path = Path(db.db_path)
    before = hashlib.sha256(path.read_bytes()).digest()
    frame = read_bars(path, bars.time.iloc[0], bars.time.iloc[-1])
    assert study(frame)["rows"] == 150 and before == hashlib.sha256(path.read_bytes()).digest()
    events = pd.DataFrame(dict(initial=[1, -1] + [0]*148, age=0))
    assert list(outcomes(frame, events, "initial", 5).net) == [4, -12]
    frame.loc[5:, "time"] += pd.Timedelta(minutes=1)
    assert outcomes(frame, events, "initial", 5).empty
    with pytest.raises(ValueError, match="crescentes"):
        slope_events(frame.iloc[::-1])


def test_plus_grid_and_replay(env):
    client, ctx = env()
    body = dict(BODY, robots=["python:ao_ac_slope"], parameter_grid=dict(registered=True, extra=[]))
    plan = _review(client, body)
    assert plan["eligible"] == 3
    assert [item["params"]["entry_mode"] for item in plan["details"]] == [0, 1, 2]
    assert "AO slope cruza AC slope" in plan["details"][1]["method"]["Compra"]
    job = wait(client, _submit(client, plan).json())
    assert job["state"] == "concluido", job["lines"]
    from mt5_extracao.experiments import frozen
    runs = store.load_run_summaries(ctx.db)
    assert {row["params"]["entry_mode"] for row in runs} == {0, 1, 2}
    for row in runs:
        frozen.load(ctx.db, row["run_id"]).reproduce(ctx.db)


def test_template_cli_contract_and_tester_guard(tmp_path):
    config = tmp_path / "config.ini"
    config.write_text(f"[DATABASE]\ntype=sqlite\npath={tmp_path/'demo.db'}\n", encoding="utf-8")
    root = tmp_path / "robots"
    args = ["--config", str(config), "robots", "new", "AoAcTeste", "--template", "ao-ac-slope", "--dir", str(root)]
    assert cli.main(args) == cli.EXIT_OK
    source = root / "Experts/AoAcTeste/AoAcTeste.mq5"
    robot = catalog.robot_from_file(source)
    assert not contract.validate(robot)
    code = mql.read_text(source)
    assert "{{" not in code and "if(!MQLInfoInteger(MQL_TESTER)) return INIT_FAILED;" in code
    assert "if(!InpResearchOrders || !MQLInfoInteger(MQL_TESTER)) return;" in code
    assert "CopyRates(_Symbol, PERIOD_CURRENT, 1, 39" in code
    assert "g_exec.ClosePosition" in code and "g_exec.Open" in code
    assert not mql.ORDER_CALL.search(code)
    preset = robot.presets["AoAcTeste_Conservador"]
    assert preset["InpResearchOrders"] == "false" and preset["InpEntryMode"] == "0"
    assert float(preset["InpStopAtrMult"]) == 2 and float(preset["InpTakeProfitR"]) == 0
    failures = {i.id for i in battery.static_items(robot, None, [robot]) if i.status == battery.FAIL}
    assert failures == {"compile", "safety_lib"}
    assert cli.main(args) == cli.EXIT_USAGE and mql.read_text(source) == code
