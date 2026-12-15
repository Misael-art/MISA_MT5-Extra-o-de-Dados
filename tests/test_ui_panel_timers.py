"""Cada painel cancela apenas a tarefa que agendou no Tk."""
import pytest

from tests.test_ui_main_window import ui


def test_resources_cancel_owned_ticks_and_preserve_other_timers(ui):
    panel, root = ui.resources_panel, ui.root
    other = root.after(60_000, lambda: None)

    def ticks():
        return {key for key in root.tk.call("after", "info")
                if str(root.tk.call("after", "info", key)[0]).endswith("_tick")}

    try:
        old = ticks()
        assert old
        panel.frame.destroy()
        assert other in root.tk.call("after", "info")
        assert len(old - ticks()) == 1
    finally:
        root.after_cancel(other)


def test_robot_reveal_keeps_only_last_render_and_stops_at_canvas_destruction(ui, monkeypatch):
    panel = ui.robots_panel
    ui.root.update_idletasks()
    seen = []
    reveal = panel._reveal

    def observe(key):
        seen.append(key)
        return reveal(key)

    monkeypatch.setattr(panel, "_reveal", observe)
    panel.render()
    panel.render()
    seen.clear()
    ui.root.update_idletasks()
    assert seen == [panel.selected_key]
    before = set(ui.root.tk.call("after", "info"))
    panel.render()
    canvas_work = set(ui.root.tk.call("after", "info")) - before
    assert canvas_work
    panel.frame.destroy()
    assert not canvas_work.intersection(ui.root.tk.call("after", "info"))




def test_resource_scheduler_rearms_then_stops_on_destroy(ui, monkeypatch):
    from types import SimpleNamespace
    from mt5_extracao.ui import resources
    panel, root = ui.resources_panel, ui.root
    first = panel._timer
    command = root.tk.call("after", "info", first)[0]
    root.tk.call("after", "cancel", first)
    monkeypatch.setattr(resources.policy_mod, "load", lambda config: SimpleNamespace(auto_enabled=False))
    root.tk.call(command)
    assert panel._timer != first and panel._timer in root.tk.call("after", "info")
    before = panel._timer
    panel.frame.destroy()
    assert panel._timer is None and before not in root.tk.call("after", "info")
    panel._tick()
    assert panel._timer is None


@pytest.mark.parametrize("source", ["lab", "analysis"])
def test_close_chart_before_idle_never_removes_another_canvas_draw(ui, source):
    from mt5_extracao.ui.charts import Chart
    root = ui.root
    other = Chart(root, ui.theme)
    if source == "lab":
        target = Chart(root, ui.theme).canvas
    else:
        panel = ui.analysis_panel
        _, target = panel._figure("chart", panel.chart_tab)
    # Agendar no mesmo ciclo do Tk. Não processar a fila entre desenho e destruição.
    other.canvas.draw_idle()
    before = set(root.tk.call("after", "info"))
    target.draw_idle()
    work = set(root.tk.call("after", "info")) - before
    assert work
    draws = []
    other.canvas.mpl_connect("draw_event", lambda event: draws.append(event.canvas))
    if source == "lab":
        target.get_tk_widget().destroy()
    else:
        _, replacement = panel._figure("chart", panel.chart_tab)
        assert replacement is not target
    remaining = set(root.tk.call("after", "info"))
    root.update_idletasks()
    assert not (work & remaining)
    assert draws == [other.canvas]
