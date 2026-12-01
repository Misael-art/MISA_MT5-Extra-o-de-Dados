"""Comparativo do dashboard: Expert padrão × preset otimizado × Ultra, patrimônio e abertura qualitativa."""
from types import SimpleNamespace

import pytest

from mt5_extracao.laboratory import campaign_comparison as comparison, campaign_presets
from tests.test_campaign_presets import _publish, _trades
from tests.test_robots_batch import env  # noqa: F401  (fixture)

DAYS = ("2026-08-10", "2026-09-14", "2026-09-21")


def test_classifies_method_entry_and_exit():
    assert comparison.method({"preset": "Padrão testado"}) == "Padrão do Expert"
    assert comparison.method({"preset": "Matriz 1234abcd · trailing stop off · InpRsiLow=8"}) == \
        "trailing stop off · InpRsiLow=8"
    row = SimpleNamespace(direction=-1, direct="A mercado", exit="sl", trailing="Aplicado")
    assert comparison.entry_kind(row) == "A mercado · Venda"
    assert comparison.exit_kind(row) == "Trailing stop"
    assert comparison.exit_kind(SimpleNamespace(exit="sl", trailing="Não aplicado")) == "Stop"
    assert comparison.exit_kind(SimpleNamespace(exit="tp")) == "Alvo"
    assert comparison.entry_kind(SimpleNamespace(direction=1, direct="Sem registro")) == "Compra"


def test_equity_participation_and_breakdown_reconcile_with_the_book():
    trades = [dict(exit_time="2026-01-0%d" % day, pnl=pnl, segment=segment, robot=robot, method="m", entry=entry,
                   exit=exit_, run_id=robot, seq=day)
              for day, pnl, segment, robot, entry, exit_ in ((1, 30, "search", "a", "Compra", "Alvo"),
                                                             (2, -10, "validation", "b", "Venda", "Stop"),
                                                             (3, 20, "holdout", "a", "Compra", "Alvo"))]
    curve = comparison.equity(trades, 1000, by="robot")
    assert curve["equity"][-1] == ("2026-01-03", 1040)
    assert curve["parts"]["a"][-1] == ("2026-01-03", 50) and curve["parts"]["b"][-1] == ("2026-01-03", -10)
    stats = comparison.summary(trades, 1000)
    assert stats["net"] == 40 and stats["holdout_net"] == 20 and round(stats["max_drawdown_pct"], 4) == round(10 / 1030, 4)
    exits = comparison.breakdown(trades, "exit")
    assert [(item["label"], item["net"]) for item in exits] == [("Alvo", 50), ("Stop", -10)]
    best = comparison.highlights(trades)
    assert best["entry"]["label"] == "Compra" and best["exit"]["label"] == "Alvo"


def test_report_carries_default_optimized_and_ultra_series(env):
    batch_id, (alfa, beta) = _publish(env, [("mql5:alfa", "M1", _trades(DAYS, 8, (20, -2, 15)), {}),
                                            ("mql5:beta", "H1", _trades(DAYS, 12, (12, -1, 9)), {})])
    group, = campaign_presets.build(env.db, env.config, batch_id, "EURUSD")["groups"]
    data = group["comparison"]
    assert data["default_robot"] == "mql5:alfa"
    assert data["robots"]["mql5:alfa"] == dict(default=alfa, optimized=alfa, reason=None)
    ultra = comparison.rows(data, "ultra", None)
    assert len(ultra) == group["portfolio"]["accepted"] == 18
    assert round(sum(row["pnl"] for row in ultra), 2) == round(group["portfolio"]["full"]["net"], 2)
    assert {row["robot"] for row in ultra} == {"mql5:alfa", "mql5:beta"}
    assert len(comparison.rows(data, "default", "mql5:beta")) == 9


def test_comparison_tab_renders_cards_participation_and_breakdown(env):
    import tkinter as tk
    from mt5_extracao.ui.campaign_comparison import ComparisonView
    from mt5_extracao.ui.theme import Theme

    pytest.importorskip("matplotlib")
    try:
        root = tk.Tk()
    except tk.TclError as error:
        pytest.skip(str(error))
    try:
        batch_id, _ = _publish(env, [("mql5:alfa", "M1", _trades(DAYS, 8, (20, -2, 15)), {}),
                                     ("mql5:beta", "H1", _trades(DAYS, 12, (12, -1, 9)), {})])
        group, = campaign_presets.build(env.db, env.config, batch_id, "EURUSD")["groups"]
        view = ComparisonView(root, SimpleNamespace(theme=Theme(root)), {"mql5:alfa": "Alfa", "mql5:beta": "Beta"})
        view.frame.pack()
        view.set_group(group)
        assert view.robot.get() == "Alfa"
        assert view.cards["ultra"]["value"].cget("text").startswith("+")
        assert "próprio padrão" in view.cards["optimized"]["detail"].cget("text")
        view.select("ultra")
        view.mode.set("robot")
        view._render()
        labels = [view.table.item(item)["values"][0] for item in view.table.get_children()]
        assert labels == ["Alfa", "Beta"] and "Entrada que mais contribuiu" in view.highlight.cget("text")
        view.mode.set("exit")
        view._render()
        assert "tipo de saída" in view.table_title.cget("text")
        view.set_group(None)
        assert view.cards["default"]["value"].cget("text") == "—"
    finally:
        root.destroy()
