"""Métodos de entrada e saída lidos do fonte do Expert e gravados no preset."""
import pytest

from mt5_extracao.robots import catalog, controls, input_presets, operational_methods as methods
from mt5_extracao.robots.mql import MqlInput
from tests.test_robots_batch import env  # noqa: F401  (fixture)

EXPERT = """
#include <Framework/HADOUKEN/Strategies/HDK_StrategyRobot.mqh>
input double InpStopAtrMult = 1.5; // Stop (x ATR)
input double InpTrailAtrMult = 2.5; // Trailing stop (x ATR)
input int InpMaxBars = 10; // Tempo máximo (barras)
input double InpTakeProfitR = 2.0; // Alvo (x risco)
void StrategyRules(HDKExitRules &rules)
{
   rules.trailing_atr = InpTrailAtrMult;
   rules.max_bars = InpMaxBars;
   rules.target_r = InpTakeProfitR;
   rules.partial_r = 1.0;
   rules.partial_fraction = 0.5;
   rules.breakeven_after_partial = true;
}
void StrategySignal(const HDKBars &b, HDKSignal &s)
{
   double atr = b.atr[i];
   s.stop_long = b.close[i] - InpStopAtrMult * atr;
   s.stop_short = b.close[i] + InpStopAtrMult * atr;
   s.exit_long = b.close[i] < 0;
}
"""


@pytest.fixture
def robot(tmp_path):
    main = tmp_path / "HDK_Teste.mq5"
    main.write_text(EXPERT, encoding="utf-8")
    engine = tmp_path / "HDK_StrategyRobot.mqh"
    engine.write_text("// motor", encoding="utf-8")
    inputs = [MqlInput("InpStopAtrMult", "double", "1.5", "Stop (x ATR)"),
              MqlInput("InpTrailAtrMult", "double", "2.5", "Trailing stop (x ATR)"),
              MqlInput("InpMaxBars", "int", "10", "Tempo máximo (barras)"),
              MqlInput("InpTakeProfitR", "double", "2.0", "Alvo (x risco)")]
    return catalog.Robot(key="mql5:hdk_teste", kind=catalog.MQL5, name="HDK_Teste", path=str(main),
                         files=[str(main), str(engine)], inputs=inputs)


def test_profile_reads_engine_rules_and_explains_unavailable_entries(robot):
    profile = methods.profile(robot)
    status = {m.key: m.status for m in profile.methods}
    assert status["market_next_open"] == methods.AVAILABLE
    assert {status[k] for k in ("limit", "stop", "stop_limit", "linear_gradient")} == {methods.UNAVAILABLE}
    assert "somente ordem a mercado" in profile.get("limit").reason
    assert [m.key for m in profile.research] == ["linear_gradient"]
    assert status["trailing_atr"] == status["time_exit"] == status["target"] == methods.AVAILABLE
    assert status["partial"] == status["breakeven"] == status["signal_exit"] == methods.FIXED
    assert status["session_exit"] == methods.UNAVAILABLE
    assert [p.input for p in profile.get("initial_stop").params] == ["InpStopAtrMult"]
    assert profile.get("trailing_atr").toggle == "InpTrailAtrMult"


def test_validation_blocks_incompatible_combinations(robot):
    values = {i.name: i.default for i in robot.inputs}
    selection = methods.default_selection(robot, values)
    assert selection["exits"] == {"target": True, "trailing_atr": True, "time_exit": True}
    assert methods.validate(robot, selection, values) == []
    assert "mercado" in methods.validate(robot, dict(selection, entry="limit"), values)[0]
    low = dict(values, InpTakeProfitR="0.8")
    assert any("acima da parcial" in p for p in methods.validate(robot, selection, low))
    off = dict(values, InpTrailAtrMult="0")
    assert any("maior que zero" in p for p in methods.validate(robot, selection, off))
    fixed = dict(selection, exits=dict(selection["exits"], partial=False))
    assert any("Parcial" in p for p in methods.validate(robot, fixed, values))


def test_preset_revision_persists_combination_and_neutralizes_disabled_methods(env, robot):
    selection = methods.default_selection(robot)
    selection["exits"]["trailing_atr"] = False
    name, payload = input_presets.save(env.db, robot, "Sem trailing", {"InpMaxBars": "7"}, None, selection)
    assert payload["InpTrailAtrMult"] == "0" and payload["InpMaxBars"] == "7"
    saved = payload[methods.KEY]
    assert saved["exits"]["trailing_atr"] is False and len(saved["revision"]) == 16
    robot.presets.update(input_presets.load(env.db)[robot.key])
    assert methods.saved(robot, name) == saved
    assert controls.native_values(robot, name) == {"InpMaxBars": "7", "InpTrailAtrMult": "0"}
    with pytest.raises(ValueError, match="Calendário"):
        input_presets.save(env.db, robot, "Calendário", {}, None,
                           dict(selection, filters={"entry_calendar": True}))


def test_experts_without_strategy_or_with_package_have_no_editable_methods(robot):
    robot.key = catalog.MANUAL_PANEL
    robot.files = [robot.path]
    assert methods.profile(robot).engine == "sem estratégia"
    robot.key = "mql5:hdk_s09_referencia"
    profile = methods.profile(robot)
    assert profile.engine == "pacote nativo" and "pacote de preset" in profile.get("market_next_open").reason


def test_matrix_combines_categorical_options_with_official_grid(robot):
    from mt5_extracao.robots import campaign_matrix
    robot.manifest = {"tunable": ["InpStopAtrMult", "InpTrailAtrMult"]}
    combos, excluded, pending = campaign_matrix.combinations(robot)
    # 2³ estados opcionais (alvo, trailing, tempo); a grade ±20% só varia o que está ligado.
    descriptions = [c["description"] for c in combos]
    assert len(set(c["id"] for c in combos)) == len(combos)
    assert sum(c["default"] for c in combos) == 1 and next(c for c in combos if c["default"])["preset"] is None
    assert any("InpTrailAtrMult=3" in d for d in descriptions)
    assert not any("trailing stop off" in d and "InpTrailAtrMult" in d for d in descriptions)
    off = next(c for c in combos if c["exits"]["trailing_atr"] is False and c["variation"] == "base")
    assert off["values"]["InpTrailAtrMult"] == "0"
    assert {row["option"] for row in excluded if row["dimension"] == "entrada"} == {"limit", "stop", "stop_limit",
                                                                                     "linear_gradient"}
    assert any(row.get("research") for row in excluded)
    assert [row["option"] for row in pending] == ["entry_calendar"]
    assert len(combos) == 8 * 3 + 4 * 2  # stop ±20% em todos; trailing ±20% só quando ligado


def test_editor_saves_and_reopens_operational_combination(env, robot):
    import tkinter as tk
    from types import SimpleNamespace
    from mt5_extracao.ui.input_preset import InputPresetEditor
    from mt5_extracao.ui.theme import Theme

    try:
        root = tk.Tk()
    except tk.TclError as error:
        pytest.skip(str(error))
    try:
        applied = []
        controller = SimpleNamespace(ui=SimpleNamespace(app=SimpleNamespace(db_manager=env.db), theme=Theme(root)),
                                     _select=lambda _, _label, name: applied.append(name))
        editor = InputPresetEditor(root, controller, robot, None)
        editor.name.set("Sem trailing")
        editor.methods.exits["trailing_atr"].set(False)
        editor.values["InpTakeProfitR"].set("0.5")
        editor.methods.refresh()
        assert "acima da parcial" in editor.methods.status.cget("text")
        editor.save.invoke()
        assert applied == [] and "acima da parcial" in editor.status.cget("text")
        editor.values["InpTakeProfitR"].set("3")
        editor.save.invoke()
        assert applied == ["Sem trailing"]
        robot.presets.update(input_presets.load(env.db)[robot.key])
        reopened = InputPresetEditor(root, controller, robot, "Sem trailing")
        assert reopened.methods.exits["trailing_atr"].get() is False
        assert "revisão" in reopened.window.title()
        assert robot.presets["Sem trailing"]["InpTrailAtrMult"] == "0"
    finally:
        root.destroy()


def test_matrix_window_shows_preview_exclusions_and_pending_definitions(env, robot):
    import tkinter as tk
    from types import SimpleNamespace
    from mt5_extracao.robots import campaign_matrix
    from mt5_extracao.ui.campaign_matrix import CampaignMatrixWindow
    from mt5_extracao.ui.theme import Theme

    try:
        root = tk.Tk()
    except tk.TclError as error:
        pytest.skip(str(error))
    try:
        Theme(root)
        combos, excluded, pending = campaign_matrix.combinations(robot)
        manifest = dict(schema=campaign_matrix.SCHEMA, symbols=["EURUSD"], planned=len(combos),
                        series=[dict(symbol="EURUSD", timeframe="M1", aggregate_from=None)],
                        experts=[dict(robot=robot.key, name=robot.name, eligible=True, reason="")],
                        combinations=combos, excluded=[dict(r, robot=robot.key) for r in excluded],
                        pending=[dict(r, robot=robot.key) for r in pending], grid=campaign_matrix.GRID,
                        signature="f" * 64)
        matrix_id = campaign_matrix.save_preview(env.db, manifest)
        ui = SimpleNamespace(root=root, app=SimpleNamespace(db_manager=env.db, config=env.config, offline=True),
                             robots_panel=SimpleNamespace(robots=[robot]), call_in_ui=lambda fn, *a: fn(*a))
        window = CampaignMatrixWindow(SimpleNamespace(ui=ui, tester_account=lambda: None,
                                                      backtests_running=False), matrix_id)
        assert len(window.states.get_children()) == len(combos)
        assert len(window.exclusions.get_children()) == len(excluded)
        assert len(window.pending.get_children()) == 1
        assert window.run_button.instate(["disabled"]) and not window.prepare_button.instate(["disabled"])
        assert f"{len(combos)} teste(s) previstos" in window.summary.cget("text")
    finally:
        root.destroy()


def test_matrix_run_refuses_without_demo_account(env):
    from mt5_extracao.robots import campaign_matrix
    manifest = dict(signature="e" * 64, combinations=[dict(id="a", robot="mql5:x", batch_id="lote")])
    matrix_id = campaign_matrix.save_preview(env.db, manifest)
    with pytest.raises(ValueError, match="DEMO"):
        campaign_matrix.run(env.db, env.config, matrix_id, [], lambda: None)
    assert campaign_matrix.recent(env.db)[0]["matrix_id"] == matrix_id
