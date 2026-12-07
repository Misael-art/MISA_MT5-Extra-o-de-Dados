"""Fonte suportada não pode deixar o corpo dos robôs sem caminho de acesso."""
import pytest
from tests.test_ui_main_window import ui, _set_ui_scaling


def test_large_header_actions_wrap_into_two_rows_before_stacking(ui, request):
    from tkinter import ttk

    previous_scaling = float(ui.root.tk.call("tk", "scaling"))
    request.addfinalizer(lambda: ui.root.tk.call("tk", "scaling", previous_scaling))
    _set_ui_scaling(ui, 2.0)
    ui.theme.set_scale(1.5)
    buttons = ui.header_action_buttons
    if len(buttons) == 3:
        buttons.insert(0, ttk.Button(ui._header_actions, text="Iniciar MT5 como administrador"))
    # Garante uma largura entre o requisito de duas colunas e o de uma linha,
    # mesmo quando as métricas de fonte nativas do runner são diferentes.
    ui.root.update_idletasks()
    widths = [button.winfo_reqwidth() for button in buttons]
    pair = max(widths[::2]) + max(widths[1::2]) + 8
    full = sum(widths) + 8 * (len(widths) - 1)
    ui.root.geometry(f"{(pair + full) // 2 + 28}x620+0+0")
    ui.pump(.3)
    assert pair <= ui.main_header.winfo_width() < full
    assert [(b.grid_info()["row"], b.grid_info()["column"]) for b in buttons] == [(0, 0), (0, 1), (1, 0), (1, 1)]
    for button in buttons:
        assert button.winfo_viewable()
        assert button.winfo_rootx() + button.winfo_width() <= ui.main_header.winfo_rootx() + ui.main_header.winfo_width()


def test_maximum_supported_reading_scale_keeps_body_reachable(ui, request):
    previous_scaling = float(ui.root.tk.call("tk", "scaling"))
    request.addfinalizer(lambda: ui.root.tk.call("tk", "scaling", previous_scaling))
    _set_ui_scaling(ui, 2.0)
    ui.theme.set_scale(1.5)
    ui.notebook.select(ui.robots_panel.frame)
    ui.robots_panel.select("python:donchian")
    ui.root.geometry("900x620+0+0")
    ui.pump(.3)
    page = ui.robots_panel.page_viewport.canvas
    page.focus_force()
    ui.pump(.05)
    page.event_generate("<Home>")
    ui.pump(.05)
    initial = page.yview()
    page.event_generate("<Next>")
    ui.pump(.05)
    assert page.yview()[0] > initial[0]
    page.event_generate("<End>")
    ui.pump(.05)
    assert page.yview()[1] >= .999
    viewport = ui.robots_panel.body_canvas
    bounds = []
    node = viewport
    while node is not None:
        bounds.append((str(node), node.winfo_ismapped(), node.winfo_rooty(), node.winfo_height(), node.winfo_reqheight()))
        node = node.master
    assert viewport.winfo_viewable(), bounds
    assert max(y for name, mapped, y, h, req in bounds) < min(y+h for name, mapped, y, h, req in bounds), bounds
    assert ui.robots_panel.detail.robot.key == "python:donchian"
    page.event_generate("<Home>")
    ui.pump(.05)
    assert page.yview()[0] == initial[0] == 0


@pytest.mark.timeout(60)
@pytest.mark.parametrize("size", ("1340x880", "1335x880", "1280x800", "1366x768"))
def test_robots_tab_settles_at_window_sizes_that_used_to_oscillate(ui, size):
    """Em 1340x880 a quebra do detalhe e a grade 3:2 trocavam 1 px sem fim e prendiam o Tk."""
    detail = ui.robots_panel.detail
    resizes = []

    def guard(_event):
        # Sem a correção o laço nunca devolve o controle: quebra-o aqui para o teste falhar, não travar.
        resizes.append(1)
        if len(resizes) > 400:
            for label in detail._wrapped:
                label.configure(width=1)

    for label in detail._wrapped:
        label.bind("<Configure>", guard, add="+")
    ui.root.geometry(f"{size}+0+0")
    ui.pump(.3)
    ui.notebook.select(ui.robots_panel.frame)
    ui.pump(.5)
    assert len(resizes) <= 400, f"o detalhe dos robôs não estabilizou em {size}"
    for label in detail._wrapped:
        before = label.winfo_reqwidth()
        label.configure(wraplength=int(float(label.cget("wraplength"))) + 37)
        assert label.winfo_reqwidth() == before, str(label)
    ui.pump(.3)
    assert detail.frame.winfo_ismapped()
