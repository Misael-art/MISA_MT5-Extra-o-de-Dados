"""Régua de risco: níveis 0–10 da carteira e de cada Expert viram limites que param só o Expert ou a carteira."""
import pytest

from mt5_extracao.laboratory import campaign_presets, champion_portfolio as champions, risk_policy
from tests.test_champion_portfolio import _champions
from tests.test_robots_batch import env  # noqa: F401  (fixture)


def test_suggestion_splits_the_portfolio_by_the_square_root_of_the_experts():
    assert [risk_policy.suggestion(level, 4) for level in (10, 4, 2)] == [5.0, 2.0, 1.0]
    assert risk_policy.suggestion(10, 1) == 10.0
    policy = risk_policy.interpret(10, ["a", "b", "c", "d"], {"b": 8, "c": 30 / 3, "d": 0})
    assert policy["portfolio"] == dict(level=10.0, drawdown_pct=10.0, daily_pct=2.0, weekly_pct=4.0)
    assert policy["experts"]["a"] == dict(level=5.0, drawdown_pct=5.0, risk_pct=0.5, daily_pct=2.0, manual=False)
    assert policy["experts"]["b"]["manual"] and policy["experts"]["d"]["risk_pct"] == 0
    # Nenhum Expert passa a carteira, e o máximo é o risco usado hoje (0,5% por operação, 10% de queda da conta).
    assert risk_policy.interpret(3, ["a"], {"a": 9})["experts"]["a"]["level"] == 3.0
    assert max(row["risk_pct"] for row in policy["experts"].values()) <= risk_policy.MAX["risk_pct"]
    for wrong in (-1, 10.5, float("nan")):
        with pytest.raises(ValueError, match="0 a 10"):
            risk_policy.interpret(wrong, ["a"])


def test_explanation_translates_levels_into_money_and_losing_streaks():
    lines = risk_policy.explain(risk_policy.interpret(10, ["a", "b"], {"b": 0}), 1000)
    assert lines[0].startswith("A carteira toda para ao perder 10% da conta (100)")
    assert "a: arrisca 0,5% por operação e para sozinho ao perder 7,1% (71), cerca de 14 stops" in lines[1]
    assert lines[2] == "b: parado."


def test_saved_levels_survive_and_are_reinterpreted_for_the_current_experts(env):
    assert risk_policy.load(env.db, "carteira") is None
    risk_policy.save(env.db, "carteira", 6, {"x": 2, "y": None})
    assert risk_policy.load(env.db, "carteira") == dict(schema=risk_policy.SCHEMA, portfolio=6.0, experts={"x": 2.0})


def test_native_plan_takes_risk_and_individual_stops_from_the_ruler(env):
    batch_id, _ = _champions(env)
    report = campaign_presets.build(env.db, env.config, batch_id, "EURUSD")
    assert champions.robots(report) == ["mql5:hdk_squeeze", "mql5:hdk_bbrsi"]
    assert champions.policy_for(env.db, report) is None
    risk_policy.save(env.db, "EURUSD", 4, {"mql5:hdk_bbrsi": 1})
    policy = champions.policy_for(env.db, report)
    plan = champions.freeze(report, policy=policy)
    squeeze, bbrsi = plan["routes"]
    assert (squeeze["risk_pct"], bbrsi["risk_pct"]) == ("0.28", "0.1")
    assert squeeze["owner_rules"] == dict(risk=dict(daily_loss_cents=1120, max_drawdown_cents=2800))
    assert bbrsi["owner_rules"] == dict(risk=dict(daily_loss_cents=400, max_drawdown_cents=1000))
    assert plan["risk_policy"] == policy and plan["identity"] != champions.freeze(report)["identity"]
    risk_policy.save(env.db, "EURUSD", 4, {"mql5:hdk_bbrsi": 0})
    with pytest.raises(ValueError, match="menos de dois"):
        champions.freeze(report, policy=champions.policy_for(env.db, report))
    risk_policy.save(env.db, "EURUSD", 0, {})
    with pytest.raises(ValueError, match="carteira parada"):
        champions.freeze(report, policy=champions.policy_for(env.db, report))


def test_projection_stops_only_the_expert_that_lost_its_own_limit():
    import pandas as pd
    from mt5_extracao.laboratory.campaign_presets import _combine

    def member(run_id, robot):
        return dict(run_id=run_id, robot=robot, parameters={"InpRiskPct": "0.5"},
                    metrics=dict(search=dict(net=1, max_drawdown_pct=0, n=1)))

    def book(run_id, pnls):
        times = pd.date_range("2026-09-01 10:00", periods=len(pnls), freq="2D")
        return pd.DataFrame(dict(run_id=run_id, seq=range(len(pnls)), entry_time=times,
                                 exit_time=times + pd.Timedelta(hours=1), pnl=pnls, segment="search"))

    members = [member("a", "perde"), member("b", "ganha")]
    trades = [book("a", [-60.0] * 10), book("b", [40.0] * 10)]
    # Sugestão (10/√2 = 7,1): risco 0,5% e parada em 7,1% (710); os dez stops de 60 somam 600.
    ruled = _combine(members, trades, 10000, risk_policy.interpret(10, ["perde", "ganha"]))
    assert ruled["stopped_experts"] == [] and ruled["accepted"] == 20
    # "perde" no nível 1: risco 0,1% (o livro escala 0,1/0,5 → stops de 12) e parada em 1% (100) após 9 stops;
    # só ele para, "ganha" segue até o fim.
    ruled = _combine(members, trades, 10000, risk_policy.interpret(10, ["perde", "ganha"], {"perde": 1}))
    assert ruled["risk_pct"] == {"a": 0.1, "b": 0.5} and ruled["stopped_experts"] == ["a"]
    assert ruled["blocked_by_account_limits"] == {"parada do Expert": 1} and ruled["accepted"] == 19
    assert ruled["stopped_at"] == {"a": "2026-09-17T11:00:00"}
    assert ruled["contribution"]["a"]["search"] == -108.0 and ruled["contribution"]["b"]["search"] == 400.0


def test_timed_pause_lets_the_expert_return_with_a_fresh_limit():
    import pandas as pd
    from mt5_extracao.laboratory.campaign_presets import _combine

    def member(run_id, robot):
        return dict(run_id=run_id, robot=robot, parameters={"InpRiskPct": "0.5"},
                    metrics=dict(search=dict(net=1, max_drawdown_pct=0, n=1)))

    def book(run_id, pnls):
        times = pd.date_range("2026-09-01 10:00", periods=len(pnls), freq="2D")
        return pd.DataFrame(dict(run_id=run_id, seq=range(len(pnls)), entry_time=times,
                                 exit_time=times + pd.Timedelta(hours=1), pnl=pnls, segment="search"))

    members = [member("a", "perde"), member("b", "ganha")]
    trades = [book("a", [-60.0] * 10 + [60.0] * 4), book("b", [40.0] * 14)]
    levels = dict(portfolio=10, experts={"perde": 1})
    # Nível 1: stops de 12, parada em 100 após o 9º stop (17/09). Com pausa de 3 dias, a 10ª entrada (19/09) ainda
    # está na pausa e a 11ª (21/09) volta, com a queda medida de novo a partir dali.
    from mt5_extracao.laboratory import campaign_presets
    ruled = campaign_presets.simulate(members, trades, 10000, dict(levels, pause_days=3))
    assert ruled["policy"]["pause_days"] == 3 and ruled["stopped_experts"] == []
    assert ruled["paused_at"] == {"a": ["2026-09-17T11:00:00"]}
    assert ruled["blocked_by_account_limits"] == {"pausa do Expert": 1}
    assert ruled["contribution"]["a"]["search"] == -108.0 + 48.0
    assert _combine(members, trades, 10000, risk_policy.interpret(10, ["perde", "ganha"], {"perde": 1})
                    )["contribution"]["a"]["search"] == -108.0
    with pytest.raises(ValueError, match="1 a 60"):
        risk_policy.interpret(10, ["a"], pause_days=0.5)
