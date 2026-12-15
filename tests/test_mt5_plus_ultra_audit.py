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
