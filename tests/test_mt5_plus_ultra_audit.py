"""A leitura não inicia pesquisa, Tester ou negociação."""
import copy
import json

import pytest

from mt5_extracao.api import ultra_replay
from mt5_extracao.experiments.schema import digest
from tests.test_mt5_plus_ultra_replay import example


def seal(data):
    return dict(data, sha256=digest(data))


def trial(name, net):
    def stats(n):
        return dict(n=n, net=net, profit_factor_status="no_losses", profit_factor=None,
                    max_drawdown_pct=0, win_rate=1)
    inputs = {"period": name}
    return dict(robot="robot", timeframe="M1", run_id=name, parameters=inputs, preset="manual",
                configuration_id=digest(dict(preset="manual", parameters=inputs)), report_sha256="f"*64,
                trades=9, embargoed=0, full=stats(9),
                metrics={part: stats(3) for part in ("search", "validation", "holdout")})


def report():
    group = dict(engine="Strategy Tester", model="QA", currency="USD", initial_equity=100,
                 start="2026-01-01", end="2026-06-01", candidates=[trial("big", 10), trial("small", .01)],
                 portfolio=dict(members=["big"]), experimental=dict(members=["big"]))
    return dict(schema="mt5x-campaign-presets/1", asset="TEST", batch_id="batch", min_trades_per_segment=3,
                activation_authorized=False, planned=2, groups=[group], coverage={"concluído": 2}, excluded=[])


def test_keep_smaller_positive_without_leaking_holdout():
    from mt5_extracao.api.ultra_audit import audit
    data = report()
    view = audit(seal(data))["groups"][0]
    assert [r["id"] for r in view["rows"]] == ["big", "small"]
    assert view["retained"] == 2 and view["alternatives"] == 1
    assert view["rows"][1]["holdout_ok"] and view["rows"][1]["status"] == "alternativa"
    small = data["groups"][0]["candidates"][1]
    small["metrics"]["holdout"].update(net=-1, profit_factor=.8, profit_factor_status="defined", win_rate=.3)
    item = audit(seal(data))["groups"][0]["rows"][1]
    assert item["status"] == "alternativa" and not item["holdout_ok"]
    data["min_trades_per_segment"] = 5
    assert audit(seal(data))["groups"][0]["retained"] == 0


@pytest.mark.parametrize("case", ["hash", "params", "run", "duplicate", "counts", "factor"])
def test_audit_blocks_bad_campaign(case):
    from mt5_extracao.api.ultra_audit import audit
    data = report()
    group = data["groups"][0]
    if case == "params":
        group["candidates"][0]["parameters"]["period"] = "changed"
    if case == "run":
        group["portfolio"]["members"] = ["unknown"]
    if case == "duplicate":
        group["candidates"][1] = copy.deepcopy(group["candidates"][0])
    if case == "counts":
        group["candidates"][1]["embargoed"] = 1
    if case == "factor":
        group["candidates"][0]["full"].update(profit_factor=.5, profit_factor_status="defined")
    with pytest.raises(ValueError):
        audit(dict(data, sha256="0"*64) if case == "hash" else seal(data))


def test_owner_cycle_includes_entry_and_all_partial_costs():
    result = ultra_replay.read_receipt(json.dumps(example()))
    a, b = result["attribution"]
    assert a["net"] == 4 and a["cycles"] == 1 and a["wins"] == 1 and a["peak_steps"] == 2
    assert a["profit_factor_status"] == "no_losses" and a["profit_factor"] is None
    assert b["net"] == -11 and b["wins"] == 0 and b["profit_factor"] == 0
    assert result["cash_dd"] == 10


def test_resealed_module_cannot_substitute_an_input():
    src = example()
    slot = src["slots"][0]
    route = src["preset"]["policy"]["routes"][0]
    route.update(inputs={"period": "1"}, risk_pct="1")
    slot.update(priority=0, inputs={"period": "2"}, timeframe="M1", inputs_sha256="0"*64, preset_sha256="0"*64)
    plan = src["preset"]["policy"]
    plan.pop("plan_sha256")
    plan["plan_sha256"] = digest(plan)
    src["ultra7"]["plan_sha256"] = digest(plan)
    preset = src["preset"]
    preset.pop("preset_sha256")
    preset["preset_sha256"] = src["preset_sha256"] = digest(preset)
    src["comparison"]["observations"]["preset"][0][0] = src["preset_sha256"]
    with pytest.raises(ValueError):
        ultra_replay.replay(src)


def portfolio_fixture():
    src = report()
    g = src["groups"][0]
    for c in g["candidates"]:
        c["parameters"]["InpRiskPct"] = "0.5"
        c["configuration_id"] = digest(dict(preset=c["preset"], parameters=c["parameters"]))
    stages = g["candidates"][0]["metrics"]
    g["cut_points"] = ["2026-04-01", "2026-05-01"]
    full = dict(stages["search"], n=3, net=10)
    g["portfolio"].update(activation_authorized=False, accepted=3, measures=stages, full=full,
                          cap_pct=1, max_open_positions=1, opened_together=0, blocked_by_cap=1,
                          blocked_by_account_limits={"diário": 2}, book_keys=[["big", i] for i in range(3)])
    fields = ["seq", "pnl", "order", "gradient", "stop_limit", "trailing", "reason"]
    rows = [[i, pnl, "A mercado", "Sem registro", "Outro tipo de ordem", "Aplicado", "sl"]
            for i, pnl in enumerate([3, 2, 5])]
    g["comparison"] = dict(columns=fields, books={"big": rows})
    source = seal(src)
    base = dict(members=["big"], risk_pct={"big": 0.5}, cap_pct=1, max_open_positions=1, opened_together=0,
                accepted=6, blocked_by_cap=1, blocked_by_account_limits={"diário": 1}, book_sha256="a"*64,
                measures={k: dict(stages[k]) for k in ("search", "validation")})
    alt = dict(copy.deepcopy(base), members=["big", "small"], risk_pct={"big": .5, "small": .5}, book_sha256="b"*64)
    extra = dict(schema="comparacao-livros/1", activation_authorized=False, reserve_evaluated=False,
                 cut=g["cut_points"][1], source=source["sha256"], runs=[base, alt])
    return src, extra


def test_shared_books_and_evidence_separate_configured_from_observed():
    from mt5_extracao.api.ultra_audit import audit
    src, extra = portfolio_fixture()
    data = audit(dict(campaign=seal(src), comparison=seal(extra)))["groups"][0]
    book = data["portfolios"][0]
    assert book["accepted"] == 3 and book["limits"] == 2 and book["verified"]
    assert book["observed"]["trailing"] == 3 and book["observed"]["market"] == 3
    assert book["observed"]["gradient"] == 0 and book["unknown_gradient"] == 3
    assert len(data["comparisons"]) == 2 and data["comparisons"][1]["added"] == ["robot · M1"]
    assert audit(seal(src))["groups"][0]["comparisons"] == []


@pytest.mark.parametrize("case", ["repeated", "pnl", "source", "reserve", "membership", "cap", "risk", "control"])
def test_portfolio_rejects_mixed_or_unreconciled_evidence(case):
    from mt5_extracao.api.ultra_audit import audit
    src, extra = portfolio_fixture()
    g = src["groups"][0]
    if case == "repeated":
        g["portfolio"]["book_keys"][2] = ["big", 0]
    if case == "pnl":
        g["comparison"]["books"]["big"][0][1] += .02
    if case == "reserve":
        extra["reserve_evaluated"] = True
    if case == "membership":
        extra["runs"][1]["members"][1] = "not-in-group"
    if case == "cap":
        extra["runs"][1]["cap_pct"] = 2
    if case == "risk":
        extra["runs"][1]["risk_pct"]["small"] = 1
    if case == "control":
        extra["runs"][0]["measures"]["validation"]["net"] += .1
    extra["source"] = "0"*64 if case == "source" else seal(src)["sha256"]
    with pytest.raises(ValueError):
        audit(dict(campaign=seal(src), comparison=seal(extra)))
