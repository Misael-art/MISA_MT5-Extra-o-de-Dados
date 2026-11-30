from datetime import datetime
from types import SimpleNamespace

import pytest

from mt5_extracao.robots import backtest, catalog, controls, input_presets, session_control
from mt5_extracao.robots.mql import MqlInput
from tests.test_robots_batch import env


def test_calendar_combines_month_weekdays_separate_windows_and_overnight_anchor():
    calendar = input_presets.EntryCalendar.parse("09:00-12:00, 14:00-16:00, 22:00-02:00", [0], "31")
    stamps = ("2026-08-31T09:00", "2026-08-31T12:00", "2026-08-31T14:00", "2026-09-01T01:59",
              "2026-09-01T02:00", "2026-08-24T09:00")
    assert [calendar.allows(datetime.fromisoformat(value)) for value in stamps] == [True, False, True, True, False, False]
    assert input_presets.EntryCalendar.from_dict(calendar.to_dict()) == calendar
    source = session_control.prelude(calendar)
    assert source.count("MT5X_CtlIsOpening(request) && (MT5X_CtlState!=0 || !MT5X_CalendarAllows())") == 3
    with pytest.raises(ValueError, match="horários"):
        input_presets.EntryCalendar.parse("25:00-26:00", [0], "")


def test_manual_inputs_persist_calendar_without_leaking_metadata_to_tester(env):
    robot = env.robots("alfa")[0]
    robot.inputs = [MqlInput("Risk", "double", ".5"), MqlInput("Entry", "Signal", "MARKET"),
                    MqlInput("ApiToken", "string", "")]
    robot.enums = {"Signal": {"MARKET": 0, "LIMIT": 1}}
    assert set(input_presets.editable_inputs(robot)) == {"Risk", "Entry"}
    original = controls.effective_values(robot)
    values = input_presets.changed_values(robot, {"Risk": "0.3", "Entry": "LIMIT"}, original)
    assert values == {"Risk": "0.3", "Entry": "1"}
    rule = input_presets.EntryCalendar.parse("08:00-12:00", [0, 3], "1, 15")
    name, payload = input_presets.save(env.db, robot, "Janela 1", values, rule)
    robot.presets.update(input_presets.load(env.db)[robot.key])
    assert robot.presets[name] == payload
    assert controls.native_values(robot, name) == values
    assert all(key in {"Risk", "Entry"} for key in backtest.tester_values(robot, name))
    assert input_presets.calendar_for(robot, name) == rule
    with pytest.raises(ValueError, match="nome novo"):
        input_presets.save(env.db, robot, "janela 1", values, rule)


def test_tester_identity_only_accepts_connected_demo_without_trade_permissions():
    terminal = SimpleNamespace(connected=True)
    account = SimpleNamespace(trade_mode=0, login=17, server="Demo", trade_allowed=False)
    backend = SimpleNamespace(terminal_info=lambda: terminal, account_info=lambda: account)
    assert controls.tester_identity(backend) == {"login": 17, "server": "Demo", "demo": True}
    account.trade_mode = 2
    with pytest.raises(ValueError, match="DEMO"):
        controls.tester_identity(backend)


def test_editor_creates_and_applies_preset_with_calendar(env):
    import tkinter as tk
    from mt5_extracao.ui.input_preset import InputPresetEditor
    from mt5_extracao.ui.theme import Theme

    try:
        root = tk.Tk()
    except tk.TclError as error:
        pytest.skip(str(error))
    try:
        robot = env.robots("alfa")[0]
        robot.inputs = [MqlInput("Risk", "double", ".5", "Risco (%)", "Gestão")]
        applied = []
        controller = SimpleNamespace(ui=SimpleNamespace(app=SimpleNamespace(db_manager=env.db), theme=Theme(root)),
                                     _select=lambda _, _label, name: applied.append(name))
        editor = InputPresetEditor(root, controller, robot, None)
        editor.name.set("Sexta de manhã")
        editor.values["Risk"].set("0.25")
        editor.calendar.active.set(True)
        editor.calendar.ranges.set("08:00-12:00")
        editor.calendar.month_days.set("1, 15")
        for index, var in enumerate(editor.calendar.weekdays):
            var.set(index == 4)
        editor.save.invoke()
        assert applied == ["Sexta de manhã"]
        stored = input_presets.load(env.db)[robot.key][applied[0]]
        assert stored["Risk"] == "0.25" and stored[input_presets.CALENDAR]["weekdays"] == [4]
    finally:
        root.destroy()
