"""T16.11 (parte 1): aba Laboratório — lentes, filtros, guias e estados vazios."""
import configparser
import queue
import threading
import time
import types

import numpy as np
import pandas as pd
import pytest

from mt5_extracao.database_manager import DatabaseManager
from mt5_extracao.strategies.backtester import Trade
from mt5_extracao.trade_analytics import ledger

tk = pytest.importorskip("tkinter")


def _trades(seed, n=120):
    rng = np.random.default_rng(seed)
    entries = pd.date_range("2025-01-06 09:05", periods=n, freq="23h")   # ~115 dias
    return [Trade(1, e, e + pd.Timedelta(minutes=30), 100, 101, 1, float(rng.normal(0, 10)) - (20 if e.dayofweek == 4
                  else 0), 0.1, 6, "alvo", 0) for e in entries]


@pytest.fixture
def panel(tmp_path):
    try:
        root = tk.Tk()
    except tk.TclError as e:
        pytest.skip(f"sem display gráfico: {e}")
    original_scaling = root.tk.call("tk", "scaling")
    pytest.importorskip("matplotlib")
    from tkinter import ttk
    from mt5_extracao.ui.laboratory import LaboratoryPanel
    from mt5_extracao.ui.theme import Theme
    db = DatabaseManager(db_path=str(tmp_path / "lab.db"))
    jobs = queue.Queue()

    class UI:
        def __init__(self):
            self.root, self.theme = root, Theme(root)
            self.app = type("App", (), {"db_manager": db, "config": configparser.ConfigParser()})()
            self.logs = []

        def run_bg(self, work, done):
            def target():
                try:
                    jobs.put((done, (work(), None)))
                except Exception as e:                 # noqa: BLE001
                    jobs.put((done, (None, e)))
            threading.Thread(target=target, daemon=True).start()

        def log(self, text):
            self.logs.append(text)

        def call_in_ui(self, fn, *args):
            if threading.current_thread() is threading.main_thread():
                fn(*args)
            else:
                jobs.put((fn, args))

    ui = UI()
    notebook = ttk.Notebook(root)
    notebook.pack()
    p = LaboratoryPanel(notebook, ui)
    notebook.add(p.frame, text="Laboratório")

    def pump(until=lambda: False, seconds=15):
        end = time.time() + seconds
        while time.time() < end:
            while not jobs.empty():
                fn, args = jobs.get()
                fn(*args)
            root.update()
            if until():
                return
            time.sleep(0.02)
    p.pump, p.db = pump, db
    yield p
    root.tk.call("tk", "scaling", original_scaling)
    root.destroy()
    # lixo do Tk tem de ser coletado AQUI, na thread principal: se sobrar, o coletor pode rodar numa thread de
    # segundo plano do próximo teste e o Tk derruba o processo ("Illegal instruction")
    import gc
    gc.collect()
    db.close()


def test_empty_book_explains_how_to_start(panel):
    panel.on_show()
    panel.pump(lambda: "ainda não tem operações" in panel.note.cget("text"))
    assert "Importar backtests antigos" in panel.note.cget("text")
    assert panel._note_kind == "empty"


def test_campaign_presets_opens_three_views_before_any_campaign_exists(panel):
    panel.presets_button.invoke()
    view = panel.campaign_presets
    panel.pump(lambda: "Prepare uma campanha" in view.note.cget("text"))
    assert tuple(view.tabs.tab(tab)["text"] for tab in view.tabs.tabs()) == (
        "Melhor preset por robô", "Melhor preset por ativo", "Ultra Preset", "Carteira parcial", "Comparativo", "Mapa de calor",
        "Régua de risco", "Curadoria")
    assert view.save.instate(["disabled"])
    member = dict(run_id="a", robot="mql5:alfa", timeframe="M12", configuration="Padrão testado · 1234abcd",
                  metrics={"holdout": {"n": 35, "net": 6437.0}})
    measure = lambda n, net: {"n": n, "net": net, "max_drawdown_pct": 0.071}
    view._render_portfolio(dict(status="carteira_parcial", members=["a"], risk_pct={"a": 0.5}, cap_pct=1.0,
                                full=measure(489, 23724.0), measures={"search": measure(300, 12520.0),
                                "validation": measure(100, 4659.0), "holdout": measure(89, 6545.0)},
                                contribution={"a": {"search": 7540.0, "validation": 4404.0, "holdout": 6437.0}},
                                opened_together=128, blocked_by_cap=0, max_open_positions=2,
                                reasons=["Carteira parcial: a cobertura da campanha ainda não fechou."],
                                tester_confirmation="pendente"), {"a": member})
    summary = view.summaries["portfolio"].cget("text")
    assert "Carteira parcial em construção" in summary and "Reserva 6.545,00 (89)" in summary
    row, = view.tables["portfolio"].get_children()
    assert view.tables["portfolio"].item(row)["values"][3] == "0,50%"
    view.window.destroy()


def test_best_preset_rows_go_from_best_to_worst_and_highlight_the_choice(panel):
    panel.presets_button.invoke()
    view = panel.campaign_presets
    panel.pump(lambda: "Prepare uma campanha" in view.note.cget("text"))
    metric = lambda net, n=40: {"n": n, "net": net, "max_drawdown_pct": 0.05}
    item = lambda ident, tf, search, trades=10: dict(run_id=ident, robot="mql5:alfa", timeframe=tf, trades=trades,
                                                    configuration=f"Preset {ident}", full=metric(search),
                                                    metrics={name: metric(search) for name in
                                                             ("search", "validation", "holdout")})
    options = {ident: item(ident, tf, net, trades) for ident, tf, net, trades in
               (("a", "M1", 90, 10), ("b", "M5", 50, 10), ("c", "M1", 70, 10), ("d", "H1", 0, 0))}
    view_data = dict(ranking=["a", "c", "b", "d"], leader="b", status="confirmado_na_reserva", historical_leader="a",
                     by_timeframe={"M5": dict(leader="b", status="confirmado_na_reserva"),
                                   "M1": dict(leader="c", status="reprovado_na_reserva", historical_leader="a")})
    view._rank_rows("robot", view_data, options, best="b")
    tree = view.tables["robot"]
    head, = tree.get_children()
    rows = [tree.item(head)] + [tree.item(row) for row in tree.get_children(head)]
    assert [row["values"][2] for row in rows] == ["Preset b", "Preset c", "Preset a", "Preset d"]
    assert rows[0]["values"][-1].startswith("Melhor do ativo") and rows[0]["tags"] == ["best"]
    assert rows[1]["tags"] == ["timeframe"] and rows[3]["tags"] == ["empty"]
    # Na aba por ativo, o escolhido de cada robô sobe logo depois do melhor do ativo.
    asset = dict(ranking=["a", "c", "b", "d"], leader="a", status="confirmado_na_reserva", historical_leader="a")
    view._rank_rows("asset", asset, options, best="a", chosen={"a", "b"})
    table = view.tables["asset"]
    order = [table.item(row)["values"][2] for row in table.get_children()]
    assert order[:2] == ["Preset a", "Preset b"] and table.item(table.get_children()[1])["tags"] == ["leader"]
    view.window.destroy()


@pytest.mark.parametrize("values,shown,reason", [([1, 5], "—", "Sem perdas"),
                                                ([2000, -1], "2.000,00", "")])
def test_pf_card_keeps_undefined_reason_or_full_finite_ratio(panel, values, shown, reason):
    panel.view = pd.DataFrame({"pnl": values, "run_id": ["controlled"] * len(values),
                               "completeness": ["completo"] * len(values)})
    before = panel.view.copy(deep=True)
    panel._show_kpis()
    card = panel.metric_cards["profit_factor"]
    assert card.value_label.cget("text") == shown
    assert card.detail_label.cget("text") == reason
    pd.testing.assert_frame_equal(panel.view, before)


def test_relations_view_is_available_without_ledger_and_restores_trade_filters(panel):
    from mt5_extracao.ui.laboratory import RELATIONS_TAB

    panel.tabs.select(panel.tab_frames[RELATIONS_TAB])
    panel.render_visible()
    panel.ui.root.update()
    assert panel.relations_panel is not None
    assert RELATIONS_TAB in panel._drawn
    assert not panel.filter_bar.winfo_manager()
    assert not panel.kpi_row.winfo_manager()

    panel.tabs.select(panel.tab_frames["Visão geral"])
    panel.render_visible()
    assert panel.filter_bar.winfo_manager()
    assert panel.kpi_row.winfo_manager()


def test_lenses_filters_and_tabs(panel):
    ledger.save_trades(panel.db, "a", _trades(1), robot_key="python:a", symbol="WIN$N", timeframe="M5")
    ledger.save_trades(panel.db, "b", _trades(2), robot_key="python:a", symbol="WDO$N", timeframe="M5")
    ledger.save_trades(panel.db, "c", _trades(3), robot_key="python:b", symbol="WIN$N", timeframe="M5")
    panel.on_show()
    panel.pump(lambda: panel.view is not None)
    assert panel.selected.get() == "python:a" and panel.kpi["n"][0].cget("text") == "240"
    assert [panel.overview_notebook.tab(i, "text") for i in range(3)] == ["Horários", "Curvas", "Calendário"]
    assert panel.overview_heat_table.master is panel.overview_views["heat"]
    assert len(panel.overview_heat_matrix.cells) == 24
    cells = [[cell.cget("text") for cell in row] for row in panel.overview_heat_matrix.cells]
    assert any("n=" in cell for row in cells for cell in row)
    empty_cells = [cell for row in cells for cell in row if cell == "—"]
    assert empty_cells and "sem operações (n=0)" in panel.overview_heat_notice.message.cget("text")
    assert any(cell.endswith("*") and "n=0" not in cell for row in cells for cell in row)
    for k, name in enumerate(("Tempo e calendário", "Microestrutura", "Comparativo")):
        panel.tabs.select(k + 1)
        panel.pump(lambda: name in panel._drawn, 10)
        assert name in panel._drawn
    assert [panel._analysis_notebooks["Comparativo"].tab(i, "text") for i in range(2)] == [
        "Ativos e timeframes", "Correlação"]
    assert [panel._analysis_notebooks["Tempo e calendário"].tab(i, "text") for i in range(4)] == [
        "Dia da semana", "Dia do mês", "Expectativa e acerto", "Ganhos, perdas e zeradas"]
    winloss = panel._charts["t_winloss"]
    assert not any(text.get_rotation() == 90 for text in winloss.figure.axes[0].texts)
    tip = winloss.hover[0](types.SimpleNamespace(inaxes=winloss.figure.axes[0], xdata=0))
    assert tip and "n=" in tip and "ganhos" in tip
    assert [panel._analysis_notebooks["Microestrutura"].tab(i, "text") for i in range(4)] == [
        "Volatilidade × resultado", "Faixa de volatilidade", "Volume na entrada", "Volatilidade × horário"]
    assert len(panel.compare_tree.get_children()) == 2                  # o robô em dois ativos
    assert str(panel.tabs.tab(4, "state")) == "normal"                 # Execução e Insights habilitadas (T16.11b)
    panel.lens.set("asset")
    panel._lens_changed()
    panel.pump(lambda: panel.view is not None and panel.selected.get() == "WDO$N")
    panel.selected.set("WIN$N")
    panel.load_lab()
    panel.pump(lambda: panel.view is not None and set(panel.view["robot_key"]) == {"python:a", "python:b"})
    assert panel.kpi["n"][0].cget("text") == "240"
    correlation = panel._charts["c_corr"]
    assert correlation.figure.axes[0].images[0].norm.vmin == -1
    assert correlation.figure.axes[-1].get_ylabel() == "Correlação"
    assert "escala fixa de −1 a 1" in panel._chart_panels["c_corr"].notice.message.cget("text")
    panel.period.set("Últimos 3 meses")
    panel.apply_filters()
    assert int(panel.kpi["n"][0].cget("text").replace(".", "")) < 240


def test_same_preset_revision_chart_uses_stored_runs_only(panel):
    from mt5_extracao.robots import store
    from tests.test_laboratory_preset_assets import _run
    ledger.save_trades(panel.db, "a", _trades(1), robot_key="python:a", symbol="WIN$N", timeframe="M5")
    store.save_run(panel.db, _run("eur", "EURUSD", "2025-03-01 00:00:00"))
    store.save_run(panel.db, _run("gbp", "GBPUSD", "2025-03-01 00:00:01", currency="GBP", initial=2000,
                                 equity=[["2025-01-01", 2000], ["2025-02-01", 2200]]))
    panel.on_show()
    panel.pump(lambda: panel.view is not None)
    panel.tabs.select(panel.tab_frames["Comparativo"])
    panel.pump(lambda: "Comparativo" in panel._drawn, 10)
    assert [panel._analysis_notebooks["Comparativo"].tab(i, "text") for i in range(3)] == [
        "Ativos e timeframes", "Correlação", "Mesma revisão"]
    assert "não dispara backtest" in panel._charts["c_preset"].figure.axes[0].texts[0].get_text()
    panel.selected.set("python:qa")
    panel._preset_revision_chart()
    ax = panel._charts["c_preset"].figure.axes[0]
    assert "Revisão" in ax.get_title(loc="left")
    assert len(ax.lines) >= 2
    notice = panel._chart_panels["c_preset"].notice.message.cget("text")
    assert "não é a prova" in notice and "execução" in notice


def test_import_button_brings_old_runs(panel):
    from mt5_extracao.robots import store
    store.save_run(panel.db, {"run_id": "old", "robot_key": "mql5:x", "source": "teste", "symbol": "EURUSD",
                              "timeframe": "H1", "data_start": "", "data_end": "", "bars": 0, "metrics": {},
                              "equity": [], "trades": [["2025-01-06 10:00:00", 3.0, 1.0]] * 3,
                              "created_at": "2025-01-07 00:00:00"})
    panel.import_runs()
    panel.pump(lambda: panel.view is not None)
    assert panel.selected.get() == "mql5:x"
    assert "sem horário de entrada" in panel.note.cget("text")
    assert panel._note_kind == "partial"


@pytest.mark.parametrize("dpi", [100, 144])
def test_chart_height_does_not_follow_backend_or_other_notebook_pages(panel, dpi):
    """DPI/Map e página grande não podem realimentar a altura pedida dos gráficos."""
    from mt5_extracao.ui import charts

    root = panel.ui.root
    root.tk.call("tk", "scaling", dpi / 72)
    panel.frame.master.pack_configure(fill=tk.BOTH, expand=True)
    series = pd.Series([0.0, -12.0, 3.0], index=pd.date_range("2025-01-01", periods=3))
    chart_list = []
    for tab in ("Microestrutura", "Execução"):
        parent = panel._analysis_view(tab, "test_dpi", "Geometria controlada")
        chart = panel._chart(tab, "controlled_" + tab, 0, 0, parent=parent)
        charts.overlay(chart, chart.figure.add_subplot(111), {"Ativo controlado": series}, "Resultado")
        chart.draw()
        chart_list.append((tab, parent, chart))
    for geometry, oversized in (("1920x1080", True), ("1280x800", False), ("1920x1080", False)):
        root.geometry(geometry)
        panel.tabs.configure(height=2000 if oversized else 0)
        panel.ui.theme.toggle()
        for tab, parent, chart in chart_list:
            panel.tabs.select(panel.tab_frames[tab])
            panel._analysis_notebooks[tab].select(parent)
            root.update()
            minimum = max(480, panel.theme.font.metrics("linespace") * 24)
            assert chart.widget.winfo_height() <= minimum + 2
            assert chart.widget.winfo_height() >= minimum
            assert chart.widget.winfo_width() > 800
            np.testing.assert_array_equal(chart.figure.axes[0].lines[0].get_ydata(), series.values)


def test_execution_insights_simulate_and_export(panel, tmp_path, monkeypatch):
    """T16.11b: comparar modos de um run real, procurar insights, simular uma regra e exportar a proposta."""
    from mt5_extracao import robots
    from mt5_extracao.robots import backtest
    from mt5_extracao.trade_analytics import export
    from tests.market_data import random_walk
    panel.db.save_ohlcv_data("BBB", "15 minutos", random_walk(3000, seed=4, vol=0.6, freq="15min", spread=10))
    robot = next(r for r in robots.load_catalog(None, panel.db) if r.key == "python:donchian")
    backtest.run_python(panel.db, None, robot, "BBB", "M15")
    panel.on_show()
    panel.pump(lambda: panel.view is not None)
    panel.tabs.select(4)
    panel.pump(lambda: "Execução" in panel._drawn, 10)
    assert panel.run_var.get() and "martingale" not in panel.mode_vars          # Python: sem martingale
    from mt5_extracao.ui import charts as lab_charts
    actual_heatmap = lab_charts.heatmap
    matrices = []

    def record_heatmap(chart, ax, value, n, small, title, *args, **kwargs):
        if title == "Expectativa: faixa horária × modo":
            matrices.append(n.copy())
        return actual_heatmap(chart, ax, value, n, small, title, *args, **kwargs)

    monkeypatch.setattr(lab_charts, "heatmap", record_heatmap)
    panel.compare_modes()
    panel.pump(lambda: bool(panel.mode_metrics), 60)
    assert {"ponto_fixo", "trailing_atr"} <= set(panel.mode_metrics)
    assert len(panel.mode_tree.get_children()) == len(panel.mode_metrics)
    assert matrices and all(n == panel.mode_metrics["ponto_fixo"]["metrics"]["n"]
                            for n in matrices[-1].sum())
    execution = panel._analysis_notebooks["Execução"]
    assert [execution.tab(i, "text") for i in range(3)] == ["Resultados", "Curvas", "Horários"]
    panel.frame.master.pack_configure(fill=tk.BOTH, expand=True)
    panel.ui.root.geometry("1280x800")
    for index, key in ((1, "e_curves"), (2, "e_heat")):
        execution.select(index)
        panel.pump(lambda: panel._charts[key].widget.winfo_ismapped() and
                   panel._charts[key].widget.winfo_height() >= 200)
        assert panel._charts[key].widget.winfo_height() >= 200
    execution.select(1)
    panel.ui.root.geometry("1920x1080")
    panel.pump(lambda: panel._charts["e_curves"].widget.winfo_width() > 1400)
    curve = panel._charts["e_curves"]
    assert curve.figure.axes[0].bbox.width > curve.widget.winfo_width() * .45
    panel.tabs.select(5)
    panel.find_insights()
    panel.pump(lambda: "candidato" in panel.insight_note.cget("text"), 60)
    panel.day_vars[4].set(True)
    panel.simulate()
    panel.pump(lambda: panel.evaluation is not None, 30)
    assert "Reserva final" in panel.sim_text.cget("text") and "Não operar Sex" in panel.sim_text.cget("text")
    monkeypatch.setattr(export, "_folder", lambda: tmp_path)
    panel.export_proposal()
    assert list(tmp_path.glob("robot_python_donchian_*.json"))
    import json
    from mt5_extracao.trade_analytics import context
    exported = json.loads(next(tmp_path.glob("robot_python_donchian_*.json")).read_text())
    assert exported["contexto_populacao"] == context.population(panel.view)


def test_temporal_population_updates_without_changing_matrix_values(panel):
    """Entrada e saída em horas distintas: rótulo e n acompanham a população existente."""
    ledger.save_trades(panel.db, "complete", _trades(5, n=3), robot_key="python:full", symbol="AAA", timeframe="H1")
    panel.on_show()
    panel.pump(lambda: panel.view is not None)
    original = panel.view.copy(deep=True)
    parent = panel.overview_views["heat"]
    panel._overview_matrix(parent, original)
    rows = [[cell.cget("text") for cell in row] for row in panel.overview_heat_matrix.cells]
    assert "Entrada · 3 operações" in panel.overview_heat_notice.message.cget("text")
    partial = original.copy(deep=True)
    partial["time_ref"] = "saida"
    panel.view = partial
    panel._overview_matrix(parent, partial)
    assert "Saída (entrada indisponível) · 3 operações" in panel.overview_heat_notice.message.cget("text")
    assert rows == [[cell.cget("text") for cell in row] for row in panel.overview_heat_matrix.cells]
    mixed = pd.concat([original, partial], ignore_index=True)
    panel.view = mixed
    panel._overview()
    text = panel.overview_heat_notice.message.cget("text")
    assert "Entrada · 3 operações" in text and "3 operações sem entrada ficam fora" in text
    assert rows == [[cell.cget("text") for cell in row] for row in panel.overview_heat_matrix.cells]
    panel._time()
    for key in ("t_week", "t_month", "t_hours", "t_winloss"):
        text = panel._chart_panels[key].notice.message.cget("text")
        assert "Referência mista" in text and "6 operações" in text
    panel._time()
    assert panel._chart_panels["t_winloss"].notice.message.cget("text").count("Referência mista") == 1
    pd.testing.assert_frame_equal(mixed, panel.view)
    panel.view = original
    panel._overview()
    assert "ficam fora" not in panel.overview_heat_notice.message.cget("text")
    pd.testing.assert_frame_equal(original, panel.view)


def test_small_window_keeps_filters_and_scrollable_results_reachable(panel):
    root = panel.ui.root
    root.geometry("900x620")
    panel.frame.master.pack(fill=tk.BOTH, expand=True)
    ledger.save_trades(panel.db, "a", _trades(1), robot_key="python:a", symbol="AAA", timeframe="H1")
    panel.on_show()
    panel.pump(lambda: panel.view is not None)
    root.update()
    assert panel._filter_columns < 4
    for cell in panel.filter_cells:
        assert cell.winfo_ismapped()
        assert cell.winfo_x() + cell.winfo_width() <= panel.filter_bar.winfo_width()
    assert panel.refresh_button.winfo_ismapped()
    viewport = panel.results_viewport
    assert viewport.scrollbar.winfo_manager() == "grid"
    assert viewport.content.winfo_height() > viewport.canvas.winfo_height()
    viewport.canvas.yview_moveto(1)
    root.update()
    assert panel.filter_bar.winfo_ismapped()
    assert panel.selector.winfo_ismapped()
    matrix = panel.overview_heat_matrix
    assert matrix.canvas.winfo_height() >= 100
    for row in matrix.cells:
        assert all(cell.winfo_width() >= cell.winfo_reqwidth() for cell in row)
    assert str(matrix.horizontal.cget("orient")) == "horizontal"
    root.geometry("1920x1080")
    root.update()
    # O tamanho pedido não fixa a largura efetiva nem as métricas das fontes no Windows.
    # Verificamos acesso real aos controles, inclusive quando o leiaute precisa de duas linhas.
    for cell in panel.filter_cells:
        assert cell.winfo_ismapped()
        assert cell.winfo_rootx() >= panel.filter_bar.winfo_rootx()
        assert cell.winfo_rootx() + cell.winfo_width() <= panel.filter_bar.winfo_rootx() + panel.filter_bar.winfo_width()
    for button in (panel.import_button, panel.refresh_button):
        assert button.winfo_ismapped()
        assert button.winfo_rootx() + button.winfo_width() <= panel.frame.winfo_rootx() + panel.frame.winfo_width()
    assert panel.kpi["n"][0].cget("text") == "120"


def test_outcome_chart_separates_zero_and_refreshes_in_both_themes(panel):
    from dataclasses import replace
    mixed = [replace(trade, pnl=value) for trade, value in zip(_trades(8, n=6), [12, -7, 0, 0, 3, -2])]
    positive = [replace(trade, pnl=1.0) for trade in _trades(9, n=3)]
    ledger.save_trades(panel.db, "mixed", mixed, robot_key="python:a", symbol="AAA", timeframe="H1")
    ledger.save_trades(panel.db, "positive", positive, robot_key="python:b", symbol="AAA", timeframe="H1")
    panel.on_show()
    panel.pump(lambda: panel.view is not None)
    original = panel.view.copy(deep=True)
    panel.tabs.select(1)
    for _ in range(2):
        panel._time()
        axis = panel._charts["t_winloss"].figure.axes[0]
        totals = {container.get_label(): sum(bar.get_height() for bar in container.patches)
                  for container in axis.containers}
        assert totals == {"ganhos (>0)": 2, "perdas (<0)": 2, "zeradas (=0)": 2}
        assert sum(totals.values()) == len(panel.view)
        assert "6 operações" in panel._chart_panels["t_winloss"].notice.message.cget("text")
        pd.testing.assert_frame_equal(panel.view, original)
        panel.theme.toggle()
    panel.selected.set("python:b")
    panel.load_lab()
    panel.pump(lambda: panel.view is not None and set(panel.view["robot_key"]) == {"python:b"})
    axis = panel._charts["t_winloss"].figure.axes[0]
    assert [container.get_label() for container in axis.containers] == ["ganhos (>0)"]
    assert sum(bar.get_height() for bar in axis.containers[0].patches) == 3


def test_hourly_curve_preserves_real_spacing_and_gaps_in_both_themes(panel):
    from dataclasses import replace
    from matplotlib.path import Path
    entries = pd.to_datetime(["2025-01-06 00:05", "2025-01-06 02:35", "2025-01-06 03:35", "2025-01-06 04:05"])
    trades = [replace(trade, entry_time=entry, exit_time=entry + pd.Timedelta(minutes=10), pnl=pnl)
              for trade, entry, pnl in zip(_trades(11, n=4), entries, [0.0, 5.0, -2.0, 2.0])]
    ledger.save_trades(panel.db, "gaps", trades, robot_key="python:gaps", symbol="AAA", timeframe="H1")
    panel.on_show()
    panel.pump(lambda: panel.view is not None)
    original = panel.view.copy(deep=True)
    panel.tabs.select(1)
    expected = np.full(48, np.nan)
    expected[[0, 5, 7, 8]] = [0, 100, 0, 100]
    for _ in range(2):
        panel._time()
        panel.ui.root.update()
        chart = panel._charts["t_hours"]
        line = chart.figure.axes[1].lines[0]
        np.testing.assert_equal(line.get_xdata(), np.arange(48))
        np.testing.assert_equal(line.get_ydata(), expected)
        codes = [code for _vertices, code in line.get_path().iter_segments()]
        assert codes.count(Path.MOVETO) == 3
        assert not chart.figure.axes[0].texts  # LAB-04: amostra na legenda/hover, não repetida nas barras
        assert chart.figure.axes[0].get_legend().get_title().get_text().startswith("n total=")
        assert len(chart.figure.axes[0].get_xticks()) <= 12
        assert "30 min" in chart.figure.axes[0].get_xlabel()
        notice = panel._chart_panels["t_hours"].notice.message.cget("text")
        assert "Lacunas (n=0)" in notice and "não equivalem a zero" in notice
        pd.testing.assert_frame_equal(panel.view, original)
        panel.theme.toggle()
    panel.view = original.copy(deep=True)
    panel.view["time_bucket"] = None
    panel._time()
    chart = panel._charts["t_hours"]
    assert len(chart.figure.axes) == 1 and not chart.figure.axes[0].lines
    assert "Sem operações com horário e resultado válidos" in chart.figure.axes[0].texts[0].get_text()
    assert "4 operações sem faixa horária válida ficam fora" in panel._chart_panels["t_hours"].notice.message.cget("text")


def test_monthday_chart_selects_date_without_compressing_gaps(panel):
    from dataclasses import replace
    from matplotlib.backend_bases import MouseEvent
    from mt5_extracao.trade_analytics import aggregate

    dates = pd.to_datetime(["2025-01-03", "2025-01-15", "2025-01-31", "2025-02-03"])
    trades = [replace(trade, entry_time=entry, exit_time=entry + pd.Timedelta(minutes=10), pnl=pnl)
              for trade, entry, pnl in zip(_trades(12, n=4), dates, [2.0, 0.0, -7.0, 8.0])]
    ledger.save_trades(panel.db, "monthdays", trades, robot_key="python:calendar", symbol="AAA", timeframe="H1")
    root = panel.ui.root
    root.geometry("1280x800")
    panel.frame.master.pack_configure(fill=tk.BOTH, expand=True)
    panel.on_show()
    panel.pump(lambda: panel.view is not None)
    panel.tabs.select(panel.tab_frames["Tempo e calendário"])
    panel.pump(lambda: "Tempo e calendário" in panel._drawn)
    panel._analysis_notebooks["Tempo e calendário"].select(1)
    root.update()
    chart = panel._charts["t_month"]
    ax = chart.figure.axes[0]
    minimum = max(480, panel.theme.font.metrics("linespace") * 24)
    assert chart.widget.winfo_height() >= minimum and ax.bbox.height > minimum * 0.5
    bars = ax.containers[0].patches
    assert len(bars) == 31
    assert bars[2].get_height() == 5 and bars[14].get_height() == 0 and bars[30].get_height() == -7
    assert np.isnan(bars[1].get_height())
    assert all(label.get_rotation() == 0 for label in ax.get_xticklabels())
    assert "5,00 por operação · n=2" in panel.monthday_detail.cget("text")
    assert "4 operações com dia e resultado válidos" in panel._chart_panels["t_month"].notice.message.cget("text")

    x, y = ax.transData.transform((14, 0))
    chart.canvas.callbacks.process("button_press_event", MouseEvent("button_press_event", chart.canvas, x, y, button=1))
    assert panel.monthday_picker.get() == "15" and panel._monthday_highlight.get_x() == 13.5
    assert "0,00 por operação · n=1" in panel.monthday_detail.cget("text")
    panel.monthday_picker.current(1)
    panel.monthday_picker.event_generate("<<ComboboxSelected>>")
    assert panel._monthday_highlight.get_x() == 0.5
    assert "Sem operações com resultado válido" in panel.monthday_detail.cget("text")

    panel.theme.toggle()
    root.geometry("1000x740")
    panel._time()
    root.update()
    assert panel.monthday_picker.get() == "02" and panel._monthday_highlight.get_x() == 0.5
    panel.results_viewport.canvas.yview_moveto(1)
    root.update()
    assert panel.results_viewport.canvas.yview()[0] > 0
    assert chart.widget.winfo_height() >= minimum and chart.figure.axes[0].bbox.height > minimum * 0.5
    legend = chart.figure.axes[0].get_legend().get_window_extent(chart.canvas.get_renderer())
    assert chart.figure.bbox.contains(legend.x1, legend.y1)
    panel._draw_monthdays(aggregate.monthday_summary(pd.DataFrame()))
    assert panel.monthday_picker.instate(["disabled"]) and panel._monthday_highlight is None
    assert "Nenhum valor" in chart.figure.axes[0].texts[0].get_text()


def test_population_details_stay_collapsed_refresh_and_hide_for_synthetic_relations(panel):
    from mt5_extracao.trade_analytics import context
    from mt5_extracao.ui.laboratory import RELATIONS_TAB
    from tests.test_trade_context import book

    panel.view = book()
    panel._drawn.add("Visão geral")  # Este teste exercita o contexto, sem fornecer features de gráficos.
    original = panel.view.copy(deep=True)
    panel._show_kpis()
    panel.ui.root.update()
    assert panel.population_context == context.population(panel.view)
    assert panel.context_text.cget("text") == context.details(panel.population_context)
    assert panel.context_details.expanded is False
    assert not panel.context_details.body.winfo_manager()
    assert "MQL5" not in panel.note.cget("text")
    assert "não carteira executável" in panel.note.cget("text")
    assert "Capital ref." in panel.metric_cards["max_drawdown_pct"].detail_label.cget("text")
    assert panel.metric_cards["max_drawdown_pct"].detail_label.winfo_manager()
    panel.context_details.toggle_button.invoke()
    assert panel.context_details.body.winfo_manager()
    panel.context_details.collapse()
    panel.view = panel.view.iloc[[0]].copy()
    panel._show_kpis()
    assert panel.context_details.expanded is False
    assert panel.population_context["n"] == 1
    assert "sem horário de entrada" not in panel.note.cget("text")
    panel.tabs.select(panel.tab_frames[RELATIONS_TAB])
    panel.render_visible()
    assert not panel.context_details.winfo_manager()
    panel.tabs.select(panel.tab_frames["Visão geral"])
    panel._drawn.add("Visão geral")
    panel.render_visible()
    assert panel.context_details.winfo_manager()
    panel.view = pd.DataFrame()
    panel._show_kpis()
    assert panel.population_context is None and not panel.context_details.winfo_manager()
    pd.testing.assert_frame_equal(book(), original)



def test_legacy_comparison_explains_unavailability_without_seq_error(panel):
    ledger.save_trades(panel.db, "old", [{"exit_time": "2025-01-06 10:00", "pnl": -2.0}],
                       robot_key="mql5:legacy", symbol="X", timeframe="M5")
    panel.on_show()
    panel.pump(lambda: panel.view is not None)
    panel.tabs.select(panel.tab_frames["Execução"])
    panel.pump(lambda: "Execução" in panel._drawn)
    panel.compare_button.invoke()
    panel.pump(lambda: not panel.compare_button.instate(["disabled"]))
    assert "horário de entrada" in panel.exec_note.cget("text")
    assert "refaça o backtest" in panel.exec_note.cget("text")
    assert not panel.mode_metrics and not panel.mode_tree.get_children()


def test_execution_choices_are_distinct_prefer_complete_and_ignore_stale_callback(panel, monkeypatch):
    from tests.market_data import random_walk
    bars = random_walk(50, seed=4, vol=.2, freq="5min")
    panel.db.save_ohlcv_data("X", "5 minutos", bars)
    full = {"entry_time": bars.time.iloc[30], "exit_time": bars.time.iloc[35], "direction": 1,
            "entry_price": 100, "stop_price": 1, "volume": 1, "pnl": 5, "exit_reason": "fim dos dados"}
    for run_id, rows in (("a-old", [{"exit_time": bars.time.iloc[35], "pnl": 2}]),
                          ("b-old", [{"exit_time": bars.time.iloc[35], "pnl": 2}]), ("z-full", [full])):
        ledger.save_trades(panel.db, run_id, rows, robot_key="mql5:r", symbol="X", timeframe="M5")
    panel.on_show()
    panel.pump(lambda: panel.view is not None)
    panel.tabs.select(panel.tab_frames["Execução"])
    panel.pump(lambda: "Execução" in panel._drawn)
    assert len(panel._run_labels) == 3
    assert panel._run_labels[panel.run_var.get()] == "z-full"
    pending = []
    monkeypatch.setattr(panel.ui, "run_bg", lambda work, done: pending.append((work, done)))
    panel.compare_button.invoke()
    panel.run_var.set(next(k for k, v in panel._run_labels.items() if v == "a-old"))
    work, done = pending[0]
    done(work(), None)
    assert not panel.mode_metrics and not panel.mode_tree.get_children()
    assert not panel.compare_button.instate(["disabled"])
    assert "Escolha um run" in panel.exec_note.cget("text")
    panel.run_var.set(next(k for k, v in panel._run_labels.items() if v == "z-full"))
    panel.compare_button.invoke()
    previous_work, previous_done = pending[-1]
    panel.selected.set("mql5:outro")
    panel.load_lab()
    previous_done(previous_work(), None)
    assert not panel.mode_metrics and not panel.mode_tree.get_children()
    assert panel.view is None
    assert panel.kpi["n"][0].cget("text") == "—"
    assert all(not item.notice or not item.notice.winfo_manager() for item in panel._chart_panels.values())


def test_microstructure_reports_population_and_handles_each_missing_feature(panel):
    ledger.save_trades(panel.db, "old", [{"exit_time": "2025-01-06 10:00", "pnl": -2.0}],
                       robot_key="mql5:legacy", symbol="X", timeframe="M5")
    panel.on_show()
    panel.pump(lambda: panel.view is not None)
    panel._micro()
    for key in ("m_scatter", "m_vol", "m_volume", "m_heat"):
        message = panel._chart_panels[key].notice.message.cget("text")
        assert "0 de 1 operações" in message and "Refaça o backtest" in message
    panel.view.loc[:, "time_ref"] = "entrada"
    panel.view.loc[:, "atr_pct"] = .01
    panel.view.loc[:, "volume_rank"] = .5
    panel.view.loc[:, "volatility_bucket"] = None
    panel._micro()
    assert "1 de 1 operações" in panel._chart_panels["m_scatter"].notice.message.cget("text")
    assert "1 de 1 operações" in panel._chart_panels["m_volume"].notice.message.cget("text")
    assert "0 de 1 operações" in panel._chart_panels["m_vol"].notice.message.cget("text")
    assert "0 de 1 operações" in panel._chart_panels["m_heat"].notice.message.cget("text")


@pytest.mark.parametrize("dark", [False, True])
def test_volatility_hour_matrix_keeps_full_values_counts_and_keyboard_at_small_width(panel, dark):
    hours = [f"{i // 2:02d}:{(i % 2) * 30:02d}" for i in range(48)]
    data = pd.DataFrame([{"time_bucket": hour, "volatility_bucket": band, "pnl": amount}
                         for hour in hours for band, amount in (("baixa", -1234567.89), ("média", 0.), ("alta", 98765.43))
                         for _ in range(2) if (hour, band) != ("00:00", "alta")])
    before = data.copy(deep=True)
    if panel.theme.dark != dark:
        panel.theme.toggle()
    panel._micro_matrix(data, len(data) + 1, 1)
    panel.tabs.select(panel.tab_frames["Microestrutura"])
    panel._analysis_notebooks["Microestrutura"].select(panel._analysis_views["Microestrutura"]["heat"])
    matrix = panel.micro_heat_matrix
    for geometry in ("1280x800", "900x620"):
        panel.ui.root.geometry(geometry)
        panel.frame.master.pack_configure(fill=tk.BOTH, expand=True)
        panel.pump(lambda: matrix.winfo_viewable(), 2)
        panel.ui.root.update()
        assert len(matrix.cells) == 48 and matrix.columns == ("Horário", "Baixa", "Média", "Alta")
        assert matrix.cells[0][0].cget("text") == "-1.234.567,89\nn=2*"
        assert matrix.cells[0][1].cget("text") == "0,00\nn=2*"
        assert matrix.cells[0][2].cget("text") == "—\nn=0"
        assert matrix.cells[-1][2].cget("text") == "+98.765,43\nn=2*"
        for cell in matrix.cells[0]:
            assert cell.winfo_reqwidth() <= cell.winfo_width()
            assert cell.winfo_reqheight() <= cell.winfo_height()
        matrix.cells[0][0].focus_force()
        matrix.cells[0][0].event_generate("<Down>")
        panel.ui.root.update()
        assert panel.ui.root.focus_get() is matrix.cells[1][0]
        matrix._move_focus(47, 2)
        panel.ui.root.update()
        assert matrix.canvas.yview()[1] >= .99
    message = panel._chart_panels["m_heat"].notice.message.cget("text")
    assert f"{len(data)} de {len(data) + 1}" in message and "1 sem horário de entrada" in message
    assert "* = amostra" in message and "Cor indica sinal" in message
    pd.testing.assert_frame_equal(data, before)
    panel._micro_matrix(data.iloc[:0], len(data), 0)
    assert not matrix.cells
    assert "Extraia o ativo" in panel._chart_panels["m_heat"].notice.message.cget("text")


def test_hour_matrix_header_tracks_body_after_scroll_and_resize(panel):
    data = pd.DataFrame(
        {"time_bucket": f"{hour:02d}:00", "volatility_bucket": band, "pnl": float(hour)}
        for hour in range(24) for band in ("baixa", "média", "alta")
    )
    panel._micro_matrix(data, len(data), 0)
    panel.tabs.select(panel.tab_frames["Microestrutura"])
    panel._analysis_notebooks["Microestrutura"].select(
        panel._analysis_views["Microestrutura"]["heat"])
    matrix = panel.micro_heat_matrix
    for geometry in ("640x520", "960x650", "700x540"):
        panel.ui.root.geometry(geometry)
        panel.frame.master.pack_configure(fill=tk.BOTH, expand=True)
        panel.pump(lambda: matrix.winfo_viewable(), 2)
        panel.ui.root.update()
        for position in (0.0, 0.5, 1.0):
            matrix.canvas.xview_moveto(position)
            matrix.canvas.yview_moveto(1.0)
            panel.ui.root.update()
            assert abs(matrix.header_canvas.xview()[0] - matrix.canvas.xview()[0]) < 0.002
            for column, header in enumerate(matrix.headers):
                body = matrix.row_headers[0] if column == 0 else matrix.cells[0][column - 1]
                assert abs(header.winfo_rootx() - body.winfo_rootx()) <= 1
                assert abs(header.winfo_width() - body.winfo_width()) <= 1


def test_empty_lens_cannot_be_repopulated_by_context_already_loading(panel, monkeypatch):
    ledger.save_trades(panel.db, "r", _trades(1, 3), robot_key="python:r", symbol="X", timeframe="M5")
    panel.on_show()
    panel.pump(lambda: panel.view is not None)
    pending = []
    monkeypatch.setattr(panel.ui, "run_bg", lambda work, done: pending.append((work, done)))
    panel.load_lab()
    work, done = pending[-1]
    panel.runs = []
    panel._lens_changed()
    done(work(), None)
    assert panel.lab is None and panel.view is None
    assert not panel.selected.get() and not panel.selector.cget("values")
    assert "ainda não tem operações" in panel.note.cget("text")


def test_only_last_selection_starts_after_current_context_read(panel, monkeypatch):
    for name in ("a", "b", "c"):
        ledger.save_trades(panel.db, name, _trades(1, 3), robot_key=f"python:{name}", symbol="X", timeframe="M5")
    panel.on_show()
    panel.pump(lambda: panel.view is not None)
    pending = []
    monkeypatch.setattr(panel.ui, "run_bg", lambda work, done: pending.append((work, done)))
    for name in ("a", "b", "c"):
        panel.selected.set(f"python:{name}")
        panel.load_lab()
    assert len(pending) == 1
    work, done = pending[0]
    assert work() is None
    done(None, None)
    assert len(pending) == 2
    work, done = pending[1]
    done(work(), None)
    assert set(panel.view.run_id) == {"c"}


def test_book_kpis_arrive_before_context_and_only_visible_overview_draws(panel, monkeypatch):
    from mt5_extracao.trade_analytics import cache
    ledger.save_trades(panel.db, "a", _trades(1, 3), robot_key="python:a", symbol="X", timeframe="M5")
    gate = threading.Event()
    features = cache.features

    def blocked(*args, **kwargs):
        assert gate.wait(15)
        return features(*args, **kwargs)

    monkeypatch.setattr(cache, "features", blocked)
    panel.on_show()
    try:
        panel.pump(lambda: panel.kpi["n"][0].cget("text") == "3", 8)
        assert panel.kpi["n"][0].cget("text") == "3" and panel.view is None
    finally:
        gate.set()
    panel.pump(lambda: panel.view is not None)
    assert "ov_curves" not in panel._charts and "ov_news" not in panel._charts
    panel.overview_notebook.select(panel.overview_views["curves"])
    panel.pump(lambda: "ov_curves" in panel._charts)
    assert "ov_curves" in panel._charts and "ov_news" not in panel._charts


def test_only_newest_book_reload_can_replace_choices(panel, monkeypatch):
    pending = []
    monkeypatch.setattr(panel.ui, "run_bg", lambda work, done: pending.append((work, done)))
    panel.reload()
    first = pending[-1][1]
    panel.reload()
    newest = pending[-1][1]
    newest([{"robot_key": "mql5:new", "symbol": "NEW"}], None)
    first([{"robot_key": "mql5:old", "symbol": "OLD"}], None)
    assert panel._options() == ["mql5:new"] and panel.selected.get() == "mql5:new"


def test_context_error_has_retry_action_and_refresh_restores_comparison(panel, monkeypatch):
    ledger.save_trades(panel.db, "r", _trades(1, 3), robot_key="python:r", symbol="X", timeframe="M5")
    panel.on_show()
    panel.pump(lambda: panel.view is not None)
    original = panel.lab
    panel.tabs.select(panel.tab_frames["Execução"])
    panel.pump(lambda: "Execução" in panel._drawn)
    pending = []
    monkeypatch.setattr(panel.ui, "run_bg", lambda work, done: pending.append((work, done)))
    panel.load_lab()
    pending[-1][1](None, RuntimeError("falha controlada de leitura"))
    assert panel.compare_button.instate(["disabled"]) and not panel._run_labels
    assert "Atualizar" in panel.note.cget("text")
    panel.reload()
    work, done = pending[-1]
    done(work(), None)
    pending[-1][1](original, None)
    assert panel.view is not None and len(panel.view) == 3
    assert not panel.compare_button.instate(["disabled"])
    assert len(panel._run_labels) == 1 and "falha controlada" not in panel.note.cget("text")
