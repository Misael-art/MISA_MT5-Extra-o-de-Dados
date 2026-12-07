import configparser
from types import SimpleNamespace

import pandas as pd
import pytest

from mt5_extracao import asset_table
from mt5_extracao.analytics import datasets
from mt5_extracao.robots import backtest, backtest_scope, budget, campaign, catalog, runner, store
from tests.market_data import trend
from tests.test_batch_budget import local
from tests.test_robots_batch import env


def test_preview_freezes_data_and_explains_incompatible_combinations(env):
    expert = env.robots("alfa")[0]
    strategy = next(robot for robot in catalog.python_robots() if robot.key == "python:ema_atr")
    robots = [expert, strategy]
    assert env.db.save_ohlcv_data("EURUSD", "1 minuto", trend(60, freq="min", start="2026-11-25"))
    pairs = [
        (expert, {"symbol": "EURUSD", "timeframe": "M10", "aggregate_from": "M1"}),
        (expert, {"symbol": "EURUSD", "timeframe": "M7", "aggregate_from": "M1"}),
        (strategy, {"symbol": "EURUSD", "timeframe": "M10", "aggregate_from": "M1"}),
        (strategy, {"symbol": "EURUSD", "timeframe": "D1", "aggregate_from": "M1"}),
    ]
    batch_id = campaign.prepare(env.db, env.config, pairs)
    rows = campaign.review(env.db, env.config, batch_id, robots, None, offline=True)["rows"]
    assert [row["state"] for row in rows] == ["Bloqueado"] * 4
    assert "offline" in rows[0]["reason"]
    assert "não possui período nativo" in rows[1]["reason"]
    assert "6 no período" in rows[2]["reason"]
    assert "Sem janelas completas" in rows[3]["reason"]
    snapshot = datasets.load(env.db, rows[0]["local_data_manifest_id"])
    assert len(snapshot.bars) == 6 and snapshot.manifest["derivation"]["aggregation"]["source_timeframe"] == "M1"
    saved = budget.checkpoint(env.db, batch_id)
    assert saved["status"] == "pending" and not saved["jobs"] and not store.load_runs(env.db)
    assert [item["batch_id"] for item in campaign.recent(env.db)] == [batch_id]


def test_resume_reopens_checkpoint_and_reuses_completed_run_and_pending_revision(local):
    db, robot = local
    config = configparser.ConfigParser()
    assert db.save_ohlcv_data("QB", "1 hora", trend(350, freq="h"))
    pairs = [(robot, {"symbol": symbol, "timeframe": "H1"}) for symbol in ("QA", "QB")]
    batch_id = campaign.prepare(db, config, pairs)
    rows = campaign.review(db, config, batch_id, [robot], None)["rows"]
    assert [row["state"] for row in rows] == ["Elegível", "Elegível"]
    frozen = rows[1]["data_manifest_id"]

    def stop_after_first_result(event):
        if event["kind"] == runner.DONE:
            first.cancel()

    first = campaign.executor(db, config, batch_id, rows, [robot], lambda: None,
                              offline=True, on_event=stop_after_first_result)
    first.start()
    assert first.join(20)
    results = store.load_runs(db)
    assert len(results) == 1 and results[0]["symbol"] == "QA"
    completed_id = results[0]["run_id"]
    changed = db.load_ohlcv("QB", "1 hora")
    changed.loc[0, "close"] += .001
    assert db.save_ohlcv_data("QB", "1 hora", changed)
    assert datasets.capture(db, "QB", "H1").manifest_id != frozen
    db.close()
    from mt5_extracao.database_manager import DatabaseManager
    reopened = DatabaseManager(db_path=db.db_path)
    rows = campaign.review(reopened, config, batch_id, [robot], None)["rows"]
    assert [row["state"] for row in rows] == ["Concluído", "Pendente"]
    events = []
    second = campaign.executor(reopened, config, batch_id, rows, [robot], lambda: None,
                               offline=True, on_event=events.append).start()
    assert second.join(20) and not second.error
    assert [event["job"].symbol for event in events if event["kind"] == runner.STARTED] == ["QB"]
    results = {row["symbol"]: row for row in store.load_runs(reopened)}
    assert results["QA"]["run_id"] == completed_id and results["QB"]["data_manifest_id"] == frozen
    assert [row["state"] for row in campaign.review(reopened, config, batch_id, [robot], None)["rows"]] == [
        "Concluído", "Concluído"]
    reopened.close()


def test_offline_defers_expert_until_native_environment_is_available(env, monkeypatch, tmp_path):
    from mt5_extracao.robots import mt5_tools, sessions

    expert = env.robots("alfa")[0]
    assert env.db.save_ohlcv_data("EURUSD", "1 minuto", trend(60, freq="min", start="2026-11-25"))
    pair = (expert, {"symbol": "EURUSD", "timeframe": "M10", "aggregate_from": "M1"})
    batch_id = campaign.prepare(env.db, env.config, [pair])
    offline = campaign.review(env.db, env.config, batch_id, [expert], None, offline=True)
    first = campaign.executor(env.db, env.config, batch_id, offline["rows"], [expert], lambda: None,
                              offline=True, on_event=None).start()
    assert first.join(20) and not first.error
    checkpoint = budget.checkpoint(env.db, batch_id)
    assert checkpoint["status"] == "interrupted" and not checkpoint["jobs"]

    account = {"login": 123, "server": "Demo", "demo": True}
    monkeypatch.setattr(mt5_tools, "common_files_dir", lambda config: tmp_path)

    class FakeSession:
        def __init__(self, db, config, robot, symbol, timeframe, *, native_options, start, end, **options):
            assert options["account"] == account
            self.db, self.control = db, native_options["control"]
            self.trades_file, self.exception, self.state = "qa.csv", None, "created"
            self.record = dict(run_id=self.control.run_id, robot_key=robot.key, source="strategy tester",
                               symbol=symbol, timeframe=timeframe, data_start=start.isoformat(" "),
                               data_end=end.isoformat(" "), bars=6, metrics={}, equity=[],
                               created_at="2026-11-28 11:00:00")

        def run(self):
            store.save_run(self.db, self.record, control=self.control)
            self.state = "completed"

    monkeypatch.setattr(sessions, "Session", FakeSession)
    rows = campaign.review(env.db, env.config, batch_id, [expert], account)["rows"]
    assert rows[0]["state"] == "Pendente"
    second = campaign.executor(env.db, env.config, batch_id, rows, [expert], lambda: account,
                               offline=False, on_event=None).start()
    assert second.join(20) and not second.error and second.results[0]["run"]["timeframe"] == "M10"
    assert budget.checkpoint(env.db, batch_id)["status"] == "completed"


def test_campaign_omits_manual_panel_from_new_plans_and_blocks_it_in_saved_plans(env):
    expert = env.robots("alfa")[0]
    panel = catalog.Robot(catalog.MANUAL_PANEL, catalog.MQL5, "HDK_HADOUKEN_Painel")
    item = {"symbol": "EURUSD", "timeframe": "M1"}
    batch_id = campaign.prepare(env.db, env.config, [(panel, item), (expert, item)])
    saved = budget.checkpoint(env.db, batch_id)
    assert [entry["robot"] for entry in saved["plan"]["jobs"]] == [expert.key]
    assert campaign.recent(env.db, symbol="GBPUSD") == []
    assert [row["batch_id"] for row in campaign.recent(env.db, symbol="EURUSD")] == [batch_id]
    manual = dict(saved["plan"]["jobs"][0], robot=panel.key, key=budget.job_key(panel.key, "EURUSD", "M1"))
    old = budget.Budget(env.db, env.config)
    old.begin(dict(saved["plan"], jobs=[manual]), claim=False)
    row, = campaign.review(env.db, env.config, old.batch_id, [panel], None)["rows"]
    assert row["state"] == "Bloqueado" and row["reason"] == catalog.MANUAL_BATCH_REASON
    with pytest.raises(ValueError, match="operação manual"):
        backtest_scope.preview(env.db, env.config, panel, "EURUSD", start="2026-08-01", end="2026-09-01")
    with pytest.raises(ValueError, match="operação manual"):
        backtest.run_many(env.db, env.config, panel, ["EURUSD"], "M1")
    executor = runner.BatchRunner(env.db, env.config, [runner.Job(panel, "EURUSD", "M1")],
                                  run=lambda *_: pytest.fail("Painel chegou ao executor")).start()
    assert executor.join(10) and not executor.error and not executor.results


def test_inventory_counts_extracted_ticks_and_uses_only_the_latest_visible_result(env):
    table = env.db.get_table_name_for_symbol("EURUSD", "ticks")
    env.db.save_ticks(table, pd.DataFrame({"time_msc": [1787568005000, 1787568005000]}))
    assert asset_table.tick_counts(env.db, ["EURUSD", "GBPUSD", "EURUSD"]) == {"EURUSD": 2}
    current = dict(robot_key="mql5:alfa", symbol="EURUSD", timeframe="M12", source="strategy tester",
                   metrics={"return_pct": 0.05})
    older = dict(current, metrics={"return_pct": .99})
    hidden = dict(current, source="strategy tester (bateria)")
    results = {}
    for run in (hidden, current, older):
        asset_table.add_inventory_run(results, run, latest_first=True)
    assert results == {"EURUSD": {"mql5:alfa": {"M12": current}}}


def test_inventory_expands_only_the_chosen_expert_and_selects_all_asset_series():
    import tkinter as tk
    from mt5_extracao.ui.inventory import InventoryPanel, TICKS
    from mt5_extracao.ui.theme import Theme

    try:
        root = tk.Tk()
    except tk.TclError as error:
        pytest.skip(str(error))
    try:
        expert = catalog.Robot("mql5:alfa", catalog.MQL5, "Alfa")
        panel = catalog.Robot(catalog.MANUAL_PANEL, catalog.MQL5, "Painel")
        results = {"EURUSD": {expert.key: {"M12": {"metrics": {"return_pct": .05}}}}}
        dashboard = []
        ui = SimpleNamespace(root=root, theme=Theme(root), refresh_inventory=lambda: None,
                             robots_panel=SimpleNamespace(robots=[expert, panel]), favorite_symbols=set(),
                             volumes={}, profit_cells={}, benchmarks={}, inventory_runs=results,
                             inventory_ticks={"EURUSD": 12000},
                             laboratory_panel=SimpleNamespace(open_campaign_presets=lambda **x: dashboard.append(x)))
        ui.cell_texts = lambda row: tuple(ui.theme.glyphs(value) for value in asset_table.display(row))
        inventory = InventoryPanel(root, ui)
        series = [dict(table=tf, timeframe=tf, symbol="EURUSD", rows=20, end=pd.Timestamp("2026-11-26"))
                  for tf in ("M1", "H1")]
        inventory.show(series)
        assert inventory.tree.get_children() == ("EURUSD",)
        assert inventory.tree.set("EURUSD", TICKS) == "12.000"
        assert inventory.tree.set("EURUSD", panel.key) == "Operação manual"
        assert expert.key + "/M12" not in inventory.tree["displaycolumns"]
        inventory._toggle_expert(expert.key)
        assert expert.key + "/M12" in inventory.tree["displaycolumns"]
        assert inventory.tree.set("EURUSD", expert.key + "/M12") == "5,00%"
        inventory.toggle_checked(["EURUSD"])
        assert inventory.checked_items() == series
        inventory.tree.selection_set("EURUSD")
        inventory._choose_series()
        inventory.open_dashboard()
        assert dashboard == [{"symbol": "EURUSD", "heatmap": True}]

        from mt5_extracao.ui.backtest_dialog import BacktestDialog
        dialog = BacktestDialog(ui, series, [expert, panel], lambda *args: None, inventory=series, checked=series)
        assert dialog.chosen() == [expert]
        dialog.set_all(True)
        assert dialog.chosen() == [expert]
        dialog.vars[panel.key].set(True)
        assert dialog.chosen() == [expert]
    finally:
        root.destroy()


def test_campaign_batch_freezes_preset_and_resume_keeps_the_same_signature(env):
    from mt5_extracao.robots import controls, input_presets
    expert = env.robots("alfa")[0]
    name = next(item.name for item in expert.inputs if item.type in ("double", "int"))
    value = "7" if next(i for i in expert.inputs if i.name == name).type == "int" else "0.7"
    preset, _ = input_presets.save(env.db, expert, "Matriz teste", {name: value}, None)
    expert.presets.update(input_presets.load(env.db)[expert.key])
    assert env.db.save_ohlcv_data("EURUSD", "1 minuto", trend(60, freq="min", start="2026-11-25"))
    pair = (expert, {"symbol": "EURUSD", "timeframe": "M10", "aggregate_from": "M1"})
    batch_id = campaign.prepare(env.db, env.config, [pair], same_native_window=True, preset=preset)
    entry = budget.checkpoint(env.db, batch_id)["plan"]["jobs"][0]
    assert entry["execution"]["preset"] == preset and entry["execution"]["params"] == controls.native_values(expert, preset)
    rows = campaign.review(env.db, env.config, batch_id, [expert], None, offline=True)["rows"]
    executor = campaign.executor(env.db, env.config, batch_id, rows, [expert], lambda: None,
                                 offline=True, on_event=lambda event: None)
    assert executor._prepare_options["preset"] == preset
    again = budget.Budget(env.db, env.config, batch_id=batch_id)
    again.prepare([(expert, "EURUSD", "M10")], claim=False, **executor._prepare_options)
    other = campaign.prepare(env.db, env.config, [pair], same_native_window=True)
    assert other != batch_id


def test_matrix_run_resumes_partially_completed_batch_with_the_same_signature(local):
    from mt5_extracao.robots import campaign_matrix
    db, robot = local
    config = configparser.ConfigParser()
    assert db.save_ohlcv_data("QB", "1 hora", trend(350, freq="h"))
    pairs = [(robot, {"symbol": symbol, "timeframe": "H1"}) for symbol in ("QA", "QB")]
    batch_id = campaign.prepare(db, config, pairs)
    rows = campaign.review(db, config, batch_id, [robot], None)["rows"]

    def stop_after_first_result(event):
        if event["kind"] == runner.DONE:
            first.cancel()

    first = campaign.executor(db, config, batch_id, rows, [robot], lambda: None,
                              offline=True, on_event=stop_after_first_result)
    first.start()
    assert first.join(20) and len(store.load_runs(db)) == 1
    manifest = dict(signature="d" * 64, combinations=[dict(id="c", robot=robot.key, batch_id=batch_id, reused={})])
    matrix_id = campaign_matrix.save_preview(db, manifest)
    assert campaign_matrix.run(db, config, matrix_id, [robot], lambda: None, offline=True) == {"lotes": 1}
    assert [row["state"] for row in campaign.review(db, config, batch_id, [robot], None)["rows"]] == [
        "Concluído", "Concluído"]
    assert len(store.load_runs(db)) == 2
    assert campaign_matrix.run(db, config, matrix_id, [robot], lambda: None, offline=True) == {}


def test_matrix_does_not_rerun_a_reused_series_or_skip_another_asset_of_the_same_timeframe(local):
    from mt5_extracao.robots import campaign_matrix
    db, robot = local
    config = configparser.ConfigParser()
    assert db.save_ohlcv_data("QB", "1 hora", trend(350, freq="h"))
    pair = (robot, {"symbol": "QA", "timeframe": "H1"})
    source = campaign.prepare(db, config, [pair])
    rows = campaign.review(db, config, source, [robot], None)["rows"]
    first = campaign.executor(db, config, source, rows, [robot], lambda: None, offline=True, on_event=None).start()
    assert first.join(20) and not first.error
    previous = budget.checkpoint(db, source)["jobs"][0]

    batch_id = campaign.prepare(db, config, [pair, (robot, {"symbol": "QB", "timeframe": "H1"})])
    reused = dict(job_key=previous["job_key"], run_id=previous["run_id"], batch_id=source)
    combo = dict(id="c", robot=robot.key, batch_id=batch_id, reused={"H1": reused}, preset=None, description="Controle")
    manifest = dict(signature="c" * 64, combinations=[combo], excluded=[], pending=[])
    matrix_id = campaign_matrix.save_preview(db, manifest)
    events = []
    assert campaign_matrix.run(db, config, matrix_id, [robot], lambda: None, offline=True,
                               on_event=events.append) == {"lotes": 1}
    assert [event["job"].symbol for event in events if event["kind"] == runner.STARTED] == ["QB"]
    state = campaign_matrix.status(db, config, matrix_id, [robot], None, offline=True)
    assert {row["symbol"]: row["state"] for row in state["rows"]} == {"QA": "reaproveitado", "QB": "concluído"}
    assert campaign_matrix.run(db, config, matrix_id, [robot], lambda: None, offline=True) == {}


def test_backtest_starts_from_the_asset_or_expert_cell_with_the_timeframes_to_choose(monkeypatch):
    import tkinter as tk
    from mt5_extracao.ui.inventory import InventoryPanel
    from mt5_extracao.ui.theme import Theme

    try:
        root = tk.Tk()
    except tk.TclError as error:
        pytest.skip(str(error))
    try:
        # O menu nativo do Windows aguarda interação antes de devolver o controle ao teste.
        posted = []
        monkeypatch.setattr(tk.Menu, "tk_popup", lambda menu, x, y: posted.append((menu, x, y)))
        expert = catalog.Robot("mql5:alfa", catalog.MQL5, "Alfa")
        panel = catalog.Robot(catalog.MANUAL_PANEL, catalog.MQL5, "Painel")
        ran = []
        ui = SimpleNamespace(root=root, theme=Theme(root), refresh_inventory=lambda: None, update_status=ran.append,
                             robots_panel=SimpleNamespace(robots=[expert, panel]), favorite_symbols=set(),
                             volumes={}, profit_cells={}, benchmarks={},
                             inventory_runs={"EURUSD": {expert.key: {"M12": {"metrics": {"return_pct": .05}}}}},
                             inventory_ticks={}, laboratory_panel=SimpleNamespace(open_campaign_presets=lambda **x: None))
        ui.cell_texts = lambda row: tuple(ui.theme.glyphs(value) for value in asset_table.display(row))
        inventory = InventoryPanel(root, ui)
        series = [dict(table=tf, timeframe=tf, symbol="EURUSD", rows=20, end=pd.Timestamp("2026-11-26"))
                  for tf in ("M1", "M12", "H1")]
        inventory.show(series)
        inventory.run_backtests = lambda scope, chosen, expanded=False: ran.append((scope, chosen, expanded))
        assert inventory._expert_at(expert.key) == (expert.key, None)
        assert inventory._expert_at(expert.key + "/M12") == (expert.key, "M12")
        assert inventory._expert_at(asset_table.COL_SYMBOL) == (None, None)
        menu = inventory._cell_menu("EURUSD", expert.key, "M12", 35, 70)
        labels = [menu.entrycget(index, "label") for index in range(menu.index("end") + 1)
                  if menu.type(index) == "command"]
        assert posted == [(menu, 35, 70)]
        assert labels[:2] == ["Backtest de Alfa em EURUSD M12…", "Backtest de EURUSD…"]
        manual = inventory._cell_menu("EURUSD", panel.key)
        assert manual.entrycget(0, "state") == "disabled"
        # Timeframe que não está gravado (M3, montado do M1): entra como adicional e é derivado na hora.
        derived = inventory.backtest_from("EURUSD", expert.key, "M3")
        assert derived.extra_timeframes.get() == "M3" and not any(var.get() for var in derived.timeframe_vars.values())
        assert derived.scoped_series() == [dict(symbol="EURUSD", timeframe="M3", aggregate_from="M1")]
        derived.window.destroy()
        # Do Expert na coluna M12: o Expert vem marcado e só o M12 entre os timeframes do ativo.
        menu.invoke(0)
        dialog = inventory.dialog
        assert dialog.chosen() == [expert] and sorted(dialog.timeframe_vars) == ["H1", "M1", "M12"]
        assert [item["timeframe"] for item in dialog.scoped_series()] == ["M12"]
        dialog.timeframe_vars["H1"].set(True)
        dialog._update()
        dialog.confirm()
        scope, chosen, _ = ran[-1]
        assert chosen == [expert] and sorted(item["timeframe"] for item in scope) == ["H1", "M12"]
        # Do ativo: nenhum Expert marcado e todos os timeframes gravados.
        menu.invoke(1)
        dialog = inventory.dialog
        assert dialog.chosen() == [] and len(dialog.scoped_series()) == 3
        dialog.window.destroy()
    finally:
        root.destroy()


def test_robots_tab_puts_the_panel_expert_first_with_a_yellow_card():
    import tkinter as tk
    from tkinter import ttk
    from mt5_extracao.ui.robots import RobotsPanel
    from mt5_extracao.ui.theme import Theme

    try:
        root = tk.Tk()
    except tk.TclError as error:
        pytest.skip(str(error))
    try:
        robots = [catalog.Robot("python:ema", catalog.PYTHON, "Ema"), catalog.Robot("mql5:alfa", catalog.MQL5, "Alfa"),
                  catalog.Robot(catalog.MANUAL_PANEL, catalog.MQL5, "Painel")]
        view = RobotsPanel.__new__(RobotsPanel)
        view.ui, view.theme, view.render = SimpleNamespace(), Theme(root), lambda: None
        view.filters = {"regime": (None, ttk.Combobox(root))}
        view._loaded(robots, None)
        assert [robot.key for robot in view.robots] == [catalog.MANUAL_PANEL, "mql5:alfa", "python:ema"]
        view.inner = ttk.Frame(root)
        card = ttk.Frame(view.inner, style="Card.TFrame")
        label = ttk.Label(card, text="Painel", style="Heading.TLabel")
        label.pack()
        view._spotlight(card)
        assert card.cget("style") == "Spotlight.Card.TFrame" and label.cget("style") == "Spotlight.Heading.TLabel"
        assert ttk.Style(root).lookup("Spotlight.Card.TFrame", "background").lower() == "#fff3c4"
        view.cards, view.selected_key = {catalog.MANUAL_PANEL: card}, catalog.MANUAL_PANEL
        view._mark_selected()
        assert card.cget("style") == "Spotlight.Selected.Card.TFrame"
    finally:
        root.destroy()
