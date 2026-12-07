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
    assert {m.key for m in profile.research} == {
        "linear_gradient", "gradiente_dinamico", "gradiente_direcional", "gradient_lot_vector", "harmonic_cash"}
    assert all(m.status == methods.RESEARCH for m in profile.research)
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


def test_matrix_isolates_interventions_and_requires_an_interaction_hypothesis(robot):
    from mt5_extracao.robots import campaign_matrix
    robot.manifest = {"tunable": ["InpStopAtrMult", "InpTrailAtrMult"]}
    variants = [
        dict(id="sem trailing", exits={"trailing_atr": False}),
        dict(id="trailing diferente", params={"InpTrailAtrMult": 3}),
        dict(id="interação sem hipótese", exits={"trailing_atr": False}, params={"InpMaxBars": 6}),
        dict(id="interação declarada", exits={"trailing_atr": False}, params={"InpMaxBars": 6},
             hypothesis="O tempo reduz devolução sem trailing."),
        dict(id="pendente indisponível", entry="stop_limit"),
        dict(id="alvo incompatível", params={"InpTakeProfitR": 1}),
    ]
    combos, excluded, pending = campaign_matrix.combinations(robot, variants)
    assert [row["arm"] for row in combos] == ["controle", "sem trailing", "trailing diferente", "interação declarada"]
    control = combos[0]
    assert control["default"] and control["preset"] is None and control["effective_values"]["InpTrailAtrMult"] == "2.5"
    assert all(row["control_id"] == control["id"] for row in combos[1:])
    assert combos[1]["values"] == {"InpTrailAtrMult": "0"} and combos[1]["exits"]["trailing_atr"] is False
    assert combos[2]["values"] == {"InpTrailAtrMult": "3"} and combos[2]["exits"] == control["exits"]
    assert combos[3]["hypothesis"] == variants[3]["hypothesis"]
    refused = {row["option"]: row["reason"] for row in excluded if row["dimension"] == "variante"}
    assert "hypothesis" in refused["interação sem hipótese"]
    assert "mercado" in refused["pendente indisponível"]
    assert "acima da parcial" in refused["alvo incompatível"]
    assert any(row.get("research") for row in excluded)
    assert [row["option"] for row in pending] == ["entry_calendar"]


def test_matrix_preview_reports_scope_budget_and_shares_frozen_control(env, robot):
    from mt5_extracao.robots import budget, campaign_matrix
    from tests.market_data import trend

    offered = [
        dict(symbol="EURUSD", timeframe="M10", aggregate_from="M1"),
        dict(symbol="GBPUSD", timeframe="M10", aggregate_from="M1"),
        dict(symbol="EURUSD", timeframe="M7", aggregate_from="M1"),
    ]
    for symbol, start in (("EURUSD", "2026-11-25"), ("GBPUSD", "2026-11-26")):
        assert env.db.save_ohlcv_data(symbol, "1 minuto", trend(60 * 72, freq="min", start=start))
    variant = dict(id="sem trailing", robot=robot.key, symbols=["EURUSD"], exits={"trailing_atr": False})
    design = dict(max_attempts=2, variants=[variant])
    preview = campaign_matrix.preview(env.db, env.config, [robot], design=design, selected_series=offered)
    assert (preview["planned"], preview["max_workers"], preview["local_only"]["count"]) == (3, 1, 1)
    assert [(c["arm"], c["passes"]) for c in preview["combinations"]] == [("controle", 2), ("sem trailing", 1)]
    assert {(r["symbol"], r["description"]) for r in campaign_matrix.planned_rows(preview)} == {
        ("EURUSD", "controle"), ("GBPUSD", "controle"), ("EURUSD", "sem trailing")}
    assert campaign_matrix.recent(env.db) == [] and not robot.presets
    with pytest.raises(ValueError, match="teto de 2"):
        campaign_matrix.materialize(env.db, env.config, [robot], preview)
    assert not robot.presets

    design["max_attempts"] = 3
    preview = campaign_matrix.preview(env.db, env.config, [robot], design=design, selected_series=offered)
    matrix_id = campaign_matrix.save_preview(env.db, preview)
    # Interrompe após a gravação do controle. Seu dataset precisa prevalecer ao retomar o preparo.
    checks = iter([None])

    def pause_after_control():
        if next(checks, "pause") == "pause":
            raise InterruptedError

    with pytest.raises(InterruptedError):
        campaign_matrix.materialize(env.db, env.config, [robot], matrix_id=matrix_id, check=pause_after_control)
    frames = env.db.load_ohlcv("EURUSD", "1 minuto")
    frames.loc[0, "close"] += .001
    assert env.db.save_ohlcv_data("EURUSD", "1 minuto", frames)
    campaign_matrix.materialize(env.db, env.config, [robot], matrix_id=matrix_id)
    stored = campaign_matrix.load(env.db, matrix_id)
    first, second = [budget.checkpoint(env.db, c["batch_id"]) for c in stored["combinations"]]
    frozen = [row for row in first["plan"]["jobs"] if row["symbol"] == "EURUSD"][0]
    actual, = second["plan"]["jobs"]
    for key in ("start", "end", "local_data_manifest_id"):
        assert actual[key] == frozen[key]
    assert second["plan"]["native_reference"] == first["batch_id"]

    campaign_matrix.materialize(env.db, env.config, [robot], matrix_id=matrix_id)
    assert campaign_matrix.load(env.db, matrix_id) == stored
    assert campaign_matrix.preview(env.db, env.config, [robot], selected_series=offered, design=design)["checkpoint"] == {
        "completed": 0, "reused": 0, "ineligible": 0, "attempts": 0, "new_passes": 3}
    assert len(robot.presets) == 1


def test_calendar_arm_freezes_the_filter_and_reuses_the_control_window(env, robot):
    from mt5_extracao.robots import budget, campaign_matrix, input_presets
    from tests.market_data import trend

    for symbol in ("EURUSD", "GBPUSD"):
        assert env.db.save_ohlcv_data(symbol, "1 minuto", trend(60 * 72, freq="min", start="2026-11-25"))
    routes = [dict(symbol=symbol, timeframe="M10", aggregate_from="M1") for symbol in ("EURUSD", "GBPUSD")]
    calendar = dict(ranges=[[540, 720]], weekdays=[0, 1, 2, 3, 4], month_days=list(range(1, 32)))
    arm = dict(id="janela", robot=robot.key, entry_calendar=calendar, symbols=["EURUSD"])
    variation = dict(arm, id="interação", exits={"trailing_atr": False})
    preview = campaign_matrix.preview(env.db, env.config, [robot], design={"variants": [arm, variation]},
                                     selected_series=routes)
    control, limited = preview["combinations"]
    assert not control["filters"]["entry_calendar"] and limited["filters"]["entry_calendar"]
    assert not limited["values"] and not limited["default"] and limited["preset"]
    assert limited["control_id"] == control["id"] and limited["id"] != control["id"]
    assert preview["pending"][0]["uncovered_series"] == 1
    assert "hypothesis" in next(row["reason"] for row in preview["excluded"] if row["option"] == "interação")
    assert campaign_matrix.preview(env.db, env.config, [robot], design={"variants": [arm]},
                                  selected_series=routes[:1])["pending"] == []
    matrix = campaign_matrix.materialize(env.db, env.config, [robot], preview)
    stored = campaign_matrix.load(env.db, matrix)
    control, limited = stored["combinations"]
    saved = input_presets.load(env.db)[robot.key][limited["preset"]]
    assert saved[input_presets.CALENDAR] == calendar
    assert saved[methods.KEY]["revision"] == limited["id"]
    standard = budget.checkpoint(env.db, control["batch_id"])["plan"]
    filtered = budget.checkpoint(env.db, limited["batch_id"])["plan"]
    reference = next(job for job in standard["jobs"] if job["symbol"] == "EURUSD")
    assert filtered["native_reference"] == control["batch_id"]
    for field in ("start", "end", "local_data_manifest_id"):
        assert filtered["jobs"][0][field] == reference[field]
    assert campaign_matrix.materialize(env.db, env.config, [robot], matrix_id=matrix) == matrix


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


def test_matrix_status_preserves_failure_and_interruption_without_mt5(env, robot):
    import json

    from sqlalchemy import text
    from mt5_extracao.robots import budget, campaign_matrix
    from tests.market_data import trend

    for symbol in ("EURUSD", "GBPUSD"):
        assert env.db.save_ohlcv_data(symbol, "1 minuto", trend(60 * 72, freq="min", start="2026-11-25"))
    routes = [dict(symbol=symbol, timeframe="M10", aggregate_from="M1") for symbol in ("EURUSD", "GBPUSD")]
    preview = campaign_matrix.preview(env.db, env.config, [robot], selected_series=routes)
    matrix_id = campaign_matrix.materialize(env.db, env.config, [robot], preview)
    batch, = campaign_matrix.batch_ids(campaign_matrix.load(env.db, matrix_id))
    jobs = budget.checkpoint(env.db, batch)["plan"]["jobs"]
    with env.db.engine.begin() as connection:
        for job, status in zip(jobs, ("failed", "running"), strict=True):
            connection.execute(text("INSERT INTO _robot_batch_jobs (batch_id,job_key,run_id,status,history_json) "
                                    "VALUES (:batch,:key,:run,:status,:history)"),
                               dict(batch=batch, key=job["key"], run=job["symbol"], status=status,
                                    history=json.dumps([dict(status=status, reason="Histórico incompleto")])))
    result = campaign_matrix.status(env.db, env.config, matrix_id, [robot], None, offline=True)
    assert result["counts"] == {"falhou": 1, "pendente": 1}
    failure, pending = result["rows"]
    assert failure["reason"] == "Histórico incompleto" and failure["runnable"] == "Bloqueado"
    assert "Modo offline" in failure["execution_blocker"]
    assert "interrompido" in pending["reason"] and not result["scope_complete"]
