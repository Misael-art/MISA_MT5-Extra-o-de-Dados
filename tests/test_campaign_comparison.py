"""Comparativo do dashboard: Expert padrão × preset otimizado × Ultra × Ultra experimental."""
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
    assert comparison.entry_kind(row) == "A mercado na abertura seguinte · Venda"
    assert comparison.exit_kind(row) == "Trailing stop (ATR)"
    assert comparison.exit_kind(SimpleNamespace(exit="sl", trailing="Não aplicado")) == "Stop (inicial ou guiado)"
    assert comparison.exit_kind(SimpleNamespace(exit="tp")) == "Alvo"
    assert comparison.entry_kind(SimpleNamespace(direction=1, direct="Sem registro")) == "Ordem sem registro · Compra"
    gradient = SimpleNamespace(direction=1, direct="A mercado", gradient="Aplicado")
    assert comparison.entry_kind(gradient) == "Gradiente linear · Compra"


def test_pillar_lists_every_method_with_its_state_when_evidence_is_partial():
    from mt5_extracao.robots import operational_methods as methods

    Method = methods.Method
    profile = methods.Profile("mql5:alfa", "HDK_StrategyRobot", (
        Method("market_next_open", methods.ENTRY, methods.AVAILABLE),
        Method("limit", methods.ENTRY, methods.UNAVAILABLE, methods.MARKET_ONLY),
        Method("linear_gradient", methods.ENTRY, methods.UNAVAILABLE, methods.GRADIENT_RESEARCH),
        Method("trailing_atr", methods.EXIT, methods.AVAILABLE, toggle="InpTrailAtrMult"),
        Method("time_exit", methods.EXIT, methods.AVAILABLE, toggle="InpMaxBars"),
        Method("signal_exit", methods.EXIT, methods.FIXED)),
        research=(Method("linear_gradient", methods.ENTRY, methods.RESEARCH),))
    setups = {"r": comparison.setup(profile, {"InpTrailAtrMult": "2.5", "InpMaxBars": "0"})}
    assert setups["r"]["trailing_atr"] == (methods.AVAILABLE, True) and setups["r"]["time_exit"][1] is False
    trades = [dict(run_id="r", pnl=pnl, segment="search", entry=entry, exit=exit_, order="A mercado",
                   gradient="Sem registro", trailing="Não aplicado", reason="sl")
              for pnl, entry, exit_ in ((10, "A mercado na abertura seguinte · Venda", "Saída por sinal ou tempo"),
                                        (-4, "A mercado na abertura seguinte · Compra", "Stop (inicial ou guiado)"))]
    entries = {item["label"]: item["state"] for item in comparison.pillar(trades, "entry", setups)}
    assert entries["A mercado na abertura seguinte · Venda"] == "Aplicado"
    assert entries["Ordem limite"] == "Indisponível no Expert"
    assert entries["Gradiente linear"] == "Só na re-simulação do Laboratório"
    assert entries["Ordem stop"] == "Sem registro" and "A mercado na abertura seguinte" not in entries
    exits = {item["label"]: item for item in comparison.pillar(trades, "exit", setups)}
    assert exits["Trailing stop (ATR)"]["state"] == "Configurado sem aplicação" and exits["Trailing stop (ATR)"]["empty"]
    # Sem registro de trailing por operação, o método ligado não pode ser dado como "sem aplicação".
    silent = [dict(row, trailing="Sem registro") for row in trades]
    assert {item["label"]: item["state"] for item in comparison.pillar(silent, "exit", setups)}[
        "Trailing stop (ATR)"] == "Ativo no preset · sem registro por operação"
    assert exits["Saída por sinal ou tempo"]["state"] == "Aplicado · junta sinal, tempo e fim da sessão"
    assert "Saída por tempo" not in exits and "Saída por sinal" not in exits
    assert comparison.evidence(trades)["gradient"] == 0 and comparison.evidence(trades)["order"] == 1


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
    # Sem Expert abaixo da amostra mínima, o Ultra experimental é a própria carteira.
    assert group["experimental"]["status"] == "igual_a_carteira"
    assert comparison.rows(data, "experimental", None) == ultra


def test_experimental_ultra_adds_the_expert_without_minimum_sample(env):
    batch_id, (alfa, beta, gama) = _publish(env, [("mql5:alfa", "M1", _trades(DAYS, 8, (20, -2, 15)), {}),
                                                  ("mql5:beta", "H1", _trades(DAYS, 12, (12, -1, 9)), {}),
                                                  ("mql5:gama", "M5", _trades(DAYS, 16, (7,)), {})])
    group, = campaign_presets.build(env.db, env.config, batch_id, "EURUSD")["groups"]
    assert group["by_robot"]["mql5:gama"]["leader"] is None and gama not in group["portfolio"]["members"]
    experimental = group["experimental"]
    assert experimental["status"] == "experimental" and experimental["undersampled"] == [gama]
    assert set(experimental["members"]) == {alfa, beta, gama} and experimental["reasons"]
    data = group["comparison"]
    assert data["experimental"]["undersampled"] == ["mql5:gama"]
    rows = comparison.rows(data, "experimental", None)
    assert {row["robot"] for row in rows} == {"mql5:alfa", "mql5:beta", "mql5:gama"}
    assert round(sum(row["pnl"] for row in rows), 2) == round(experimental["full"]["net"], 2)
    # A carteira segura não muda por causa do Expert sem amostra.
    assert {row["robot"] for row in comparison.rows(data, "ultra", None)} == {"mql5:alfa", "mql5:beta"}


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
        assert "Igual ao padrão" in view.cards["optimized"]["detail"].cget("text")
        assert view.cards["optimized"]["tag"].cget("text") == "Com amostra"
        assert view.cards["experimental"]["tag"].cget("text") == "Igual ao Ultra"
        assert len(view.chart.figure.axes[0].get_lines()) == 5  # quatro séries e a linha do capital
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


def test_strategy_board_serves_the_four_series_pillar_and_best_preset(env):
    import json

    from mt5_extracao.laboratory import strategy_board
    from mt5_extracao.robots import panel, panel_server

    batch_id, (alfa, beta, gama) = _publish(env, [("mql5:alfa", "M1", _trades(DAYS, 8, (20, -2, 15)), {}),
                                                  ("mql5:beta", "H1", _trades(DAYS, 12, (12, -1, 9)), {}),
                                                  ("mql5:gama", "M5", _trades(DAYS, 16, (7,)), {})])
    entry = strategy_board.compute(env.db, env.config, "EURUSD")
    assert entry["state"] == "pronto" and entry["source"] == batch_id
    data = strategy_board.board(entry, "mql5:beta", names={"mql5:alfa": "Alfa", "mql5:beta": "Beta"})
    json.dumps(data, allow_nan=False)           # o navegador recebe JSON válido
    assert [card["key"] for card in data["series"]] == ["default", "optimized", "ultra", "experimental"]
    assert data["robot"] == "mql5:beta" and data["series"][3]["tag"] == "Maior risco"
    assert set(data["views"]["ultra"]["modes"]) == {"robot", "method", "entry", "exit", "timeframe"}
    timeframes = data["views"]["ultra"]["modes"]["timeframe"]["table"]["rows"]
    assert {row["label"] for row in timeframes} == {"M1", "H1"}
    entry_rows = data["views"]["ultra"]["modes"]["entry"]["table"]["rows"]
    assert {row["label"] for row in entry_rows} >= {"Gradiente linear", "Ordem stop-limit"}
    assert all(len(card["curve"]) <= strategy_board.POINTS for card in data["series"])
    robots = data["best"]["robots"]
    assert robots[0]["head"]["tag"] == "best" and [item["name"] for item in robots][:2] == ["Alfa", "Beta"]
    # o painel vivo: endpoint protegido pela chave, cálculo em segundo plano e a aba na página
    app = panel_server.PanelApp(env.db, env.config)
    app.strategy_symbols = lambda: ["EURUSD"]
    app.catalog = lambda **_options: []
    assert app.strategies("EURUSD")["state"] in ("calculando", "pronto")
    app._compute_board("EURUSD")
    served = app.strategies("EURUSD", "mql5:alfa")
    assert served["state"] == "pronto" and served["robot"] == "mql5:alfa" and served["symbols"] == ["EURUSD"]
    page = panel.render(dict(robots=[], symbols=[], cells=[], timeframes=[], inventory={}, statuses={},
                             generated_at="agora"), live=True)
    assert 'id="tab-strategies"' in page and "function renderStrategies" in page
