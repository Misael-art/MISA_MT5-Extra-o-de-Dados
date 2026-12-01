"""Jornada do ativo em Minha base: estado dos quatro passos e navegação para os fluxos existentes."""
from types import SimpleNamespace

import pytest

from mt5_extracao.laboratory import asset_journey
from tests.test_campaign_presets import _publish, _trades
from tests.test_robots_batch import env  # noqa: F401  (fixture)

DAYS = ("2026-08-10", "2026-09-14", "2026-09-21")


def test_empty_asset_starts_at_data_and_blocks_the_rest(env):
    state = asset_journey.summary(env.db, env.config, "EURUSD", [])
    assert state["data"]["state"] == asset_journey.CURRENT
    assert {state[key]["state"] for key in ("test", "results", "decision")} == {asset_journey.BLOCKED}


def test_asset_with_data_and_no_test_asks_for_the_wide_test(env):
    state = asset_journey.summary(env.db, env.config, "EURUSD", [dict(timeframe="M1", rows=500)])
    assert state["data"]["state"] == asset_journey.DONE
    assert state["test"] == dict(state=asset_journey.CURRENT, source=None)


def test_validated_campaign_offers_the_asset_preset_and_keeps_portfolio_gated(env):
    batch_id, (alfa, beta) = _publish(env, [("mql5:alfa", "M1", _trades(DAYS, 8, (20, -2, 15)), {}),
                                            ("mql5:beta", "H1", _trades(DAYS, 12, (12, -1, 9)), {})])
    state = asset_journey.summary(env.db, env.config, "EURUSD", [dict(timeframe="M1", rows=500)])
    assert state["test"]["source"] == batch_id and state["test"]["kind"] == "campaign"
    assert state["test"]["state"] == asset_journey.DONE
    results = state["results"]
    assert results["asset"]["leader"]["run_id"] == alfa and results["asset"]["status"] == "confirmado_na_reserva"
    assert [item["run_id"] for item in results["portfolio"]["members"]] == [alfa, beta]
    assert state["decision"]["state"] == asset_journey.CURRENT and state["decision"]["preset"]["run_id"] == alfa
    # A carteira só é oferecida para execução depois do passe nativo no Strategy Tester.
    assert state["decision"]["portfolio_ready"] is False


@pytest.fixture
def journey(env):
    import tkinter as tk
    from mt5_extracao.ui.journey import AssetJourney
    from mt5_extracao.ui.theme import Theme

    try:
        root = tk.Tk()
    except tk.TclError as error:
        pytest.skip(str(error))
    selected, notebook = [], SimpleNamespace(selected=None)
    notebook.select = lambda frame=None: setattr(notebook, "selected", frame)
    robot = SimpleNamespace(key="mql5:alfa", name="Alfa", presets={"Matriz x": {}})
    robots = SimpleNamespace(robots=[robot], frame="robôs", controls=SimpleNamespace(chosen={}),
                             render=lambda: None, select=selected.append)
    ui = SimpleNamespace(root=root, theme=Theme(root), app=SimpleNamespace(db_manager=env.db, config=env.config),
                         robots_panel=robots, notebook=notebook, run_bg=lambda work, done: done(work(), None))
    panel = SimpleNamespace(ui=ui, series_by_symbol={})
    view = AssetJourney(root, panel)
    yield SimpleNamespace(view=view, robots=robots, notebook=notebook, selected=selected)
    root.destroy()


def _state(preset="Matriz x"):
    leader = dict(run_id="a", robot="mql5:alfa", timeframe="M12", preset=preset, configuration="c",
                  full={"n": 10, "net": 100.0}, holdout={"n": 35, "net": 6437.0}, validation={"n": 3, "net": 1.0})
    return dict(symbol="EURUSD", data=dict(state=asset_journey.DONE, rows=10, series=[dict(timeframe="M1", rows=10)]),
                test=dict(state=asset_journey.CURRENT, source="matrix:m", kind="matrix",
                          coverage=dict(planned=10, done=2, reused=0, failed=1, ineligible=0, pending=8)),
                results=dict(state=asset_journey.DONE, source="matrix:m", partial=True,
                             asset=dict(status="confirmado_na_reserva", leader=leader),
                             portfolio=dict(status="carteira_parcial", members=[leader],
                                            measures={"holdout": {"n": 89, "net": 6545.0}}, reasons=[], tester="pendente"),
                             ultra=dict(status="sem_ultra_confirmado")),
                decision=dict(state=asset_journey.CURRENT, preset=leader, portfolio_ready=False))


def test_card_highlights_one_next_step_and_gates_the_portfolio(journey):
    view = journey.view
    view.symbol = "EURUSD"
    view.state = _state()
    view._render(view.state)
    badges = {key: widgets["badge"].cget("text") for key, widgets in view.steps.items()}
    assert badges == {"data": "Feito", "test": "Em andamento", "results": "Feito", "decision": "Próximo passo"}
    assert "2 de 10 testes" in view.steps["test"]["text"].cget("text")
    assert "+6.437,00" in view.steps["results"]["text"].cget("text")
    use, portfolio = view.steps["decision"]["buttons"]
    assert portfolio.instate(["disabled"]) and not use.instate(["disabled"])
    use.invoke()
    assert journey.robots.controls.chosen["mql5:alfa"] == ("EURUSD", "M12", "Matriz x")
    assert journey.notebook.selected == "robôs" and journey.selected == ["mql5:alfa"]


def test_default_preset_maps_to_the_expert_defaults(journey):
    view = journey.view
    view.symbol = "EURUSD"
    view.use_preset(_state("Padrão testado")["decision"]["preset"])
    assert journey.robots.controls.chosen["mql5:alfa"] == ("EURUSD", "M12", None)
