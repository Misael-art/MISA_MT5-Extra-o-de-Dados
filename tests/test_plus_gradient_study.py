"""Cestas independentes recebem limites comuns sem consultar o resultado futuro."""
from copy import deepcopy
from types import SimpleNamespace

import pytest
from sqlalchemy import text

from mt5_extracao.composition import ultra_gradients as grids
from mt5_extracao.experiments.schema import digest
from mt5_extracao.laboratory import gradient_study as study
from mt5_extracao.presets import candidates
from tests.test_gradient_compatibility import profile
from tests.test_plus_gradient_batch import fractional_contract
from tests.test_mt5_plus_studies import env
from tests.test_plus_candidates import ROOT, JOBS, TESTER
from tests.test_plus_frozen_validation import samples, evaluate


def _row(owner, seq=0, start=1, end=2, **opts):
    proposal = dict(owner=owner,seq=seq,start=start,end=end,net=50,risk=40,margin=200,lots=3.,
                    peak=3, additions=2, partials=1,
                    observed=dict(signed_peak=3., favorable=30., adverse=-5., duration=(500, 1000),
                                  entry_method="Compra", exit_method="alvo"))
    return {**proposal, **opts}


def test_a_larger_later_profit_cannot_buy_priority_or_release_risk_early():
    rows = [_row(1, net=5000), _row(0, net=-100), _row(2, start=2,end=4), _row(3, start=3,end=5)]
    result = study.project(rows, 4, 10000, 50, lambda:None)
    assert result["cycles"]==2 and result["net"]==-50 and result["closed_drawdown_pct"]==1
    assert result["peak_cycles"]==1 and result["lots_reserved_peak"]==3
    assert result["blocked"]==dict(risk=2)
    assert [r["cycles"] for r in result["participants"]]==[1,0,0,1]
    assert study.project(rows[::-1],4,10000,50,lambda:None)==result
    altered = [dict(r,net=1000000,peak=5) for r in rows]
    assert study.project(altered,4,10000,50,lambda:None)["selection"]==result["selection"]


def test_shared_reservations_include_margin_and_full_ladder_with_independent_exits():
    rows = [_row(0,end=3), _row(1,net=-70), _row(2,risk=1,margin=9800)]
    result = study.project(rows,3,10000,100,lambda:None)
    assert result["cycles"]==result["peak_cycles"]==2
    assert result["reserved_peak"]==80 and result["lots_reserved_peak"]==6
    assert result["blocked"]=={"margin":1} and result["balance"]==9980
    assert result["margin_known"] and result["closed_drawdown_pct"]==.7
    rows[0]["margin"] = None
    assert not study.project(rows,3,10000,100,lambda:None)["margin_known"]


def test_revisions_assembled_for_two_experts_reimport_and_replay_full_portfolio(env):
    client, ctx = env()
    fractional_contract(ctx)
    runs = samples(client,ctx,robots=["python:ema_atr","python:donchian"],
                   gradients="all",study_risk_pct=.2,
                   gradient_profile=profile(profit_exit="postfill_r_v1",protection="fixed_points",
                                            partial_exit_plan="staged_fraction"))
    selected = [r for r in runs if r["metrics"].get("gradient")]
    assert len(selected)==12
    key = selected[0]["run_id"]
    assert evaluate(client,"candidate",run_id=key)["state"]=="concluido"
    group = client.get(ROOT+key).json()["gradient_cohort"]
    assert len(group["rows"])==12 and group["rows"][0]["run_id"]==key
    members = [dict(run_id=r["run_id"], subject=r["subject"]) for r in group["rows"]]
    request = dict(action="ultra_research", members=members, cap_bp=100)
    result = evaluate(client,**request)
    assert result["state"]=="concluido", result.get("error")
    packet = result["result"]
    doc, signature = packet["plan"], packet["signature"]
    assert not packet["verified"] and digest(doc)==signature
    assert doc["research_only"] and not any(doc[k] for k in
        ("economic_approval","independent_test","activation_authorized"))
    assert {r["strategy"] for r in doc["routes"]}=={"ema_atr","donchian"}
    assert {r["composition"]["bar_policy"]["gradient"]["mode"] for r in doc["routes"]}==set(grids.MODES)
    info = doc["report"]
    assert info["cycles"]>0 and info["source_cycles"]==sum(r["metrics"]["gradient"]["cycles"] for r in selected)
    assert sum(x["net"] for x in info["participants"])==pytest.approx(info["net"])
    assert info["cycles"]+sum(info["blocked"].values())==info["source_cycles"]
    for route in doc["routes"]:
        pocket = client.get(ROOT+route["run_id"]+"/file").json()
        assert pocket["candidate"]["composition"]==route["composition"]
        assert pocket["fingerprint"]==route["preset"]
        assert not pocket["candidate"]["activation_authorized"]
    assert signature in client.get(ROOT+key).json()["gradient_cohort"]["recent"]
    replay = evaluate(client,"ultra_research_verify",signature=signature)
    assert replay["state"]=="concluido", replay.get("error")
    assert replay["result"]==dict(packet,verified=True)
    corrupt = deepcopy(members)
    corrupt[0]["subject"] = "0"*64
    invalid = evaluate(client, **dict(request, members=corrupt))
    assert invalid["state"]!="concluido"
    with ctx.db.engine.begin() as conn:
        conn.execute(text("UPDATE _gradient_research SET payload='{}' WHERE signature=:s"), dict(s=signature))
    with pytest.raises(ValueError,match="assinatura"):
        study._read(ctx.db,signature)


def test_tampering_and_duplicate_conditions_never_create_a_portfolio(env):
    client, ctx = env()
    fractional_contract(ctx)
    items = [dict(run_id="a"*32,subject="1"*64),dict(run_id="b"*32,subject="2"*64)]
    request = dict(action="ultra_research", cap_bp=50,members=items)
    for changes in ({"cap_bp":True},{"cap_bp":101},{"cap_bp":0},{"activation_authorized":True},
                    {"members":items[:1]},{"members":items*2},{"members":[items[0],dict(items[1],entry="stop")]}):
        error = client.post(JOBS, json={**request, **changes})
        assert error.status_code == 422 and error.json()["state"] == "parametro_invalido"
    assert client.post(TESTER, json=request).status_code == 422
    with pytest.raises(ValueError,match="excede"):
        study.assemble(ctx.db, request, SimpleNamespace(limits=SimpleNamespace(max_jobs=1)),lambda s:None)
    rows = samples(client,ctx,gradients=[grids.MODES[0]],study_risk_pct=.4)
    original, = [r for r in rows if r["metrics"].get("gradient")]
    change = deepcopy(original)
    change["metrics"]["composition"]["sizing"]["params"]["risk_fraction"]=.001
    assert study._detail(original)["condition"]==study._detail(change)["condition"]
    assert study._detail(original)["revision"]!=study._detail(change)["revision"]
    assert candidates.get(ctx.db, run_id=original["run_id"]) is None


def test_admitted_metrics_attribute_each_cycle_once_and_keep_intervals():
    from mt5_extracao.laboratory.gradient_statistics import interval
    t0, t1, t2, t3 = [f"2024-01-01T00:0{k}:00" for k in range(4)]
    assert interval(dict(start_time=t0, available_at=t1), dict(start_time=t2, available_at=t3)) == (60000, 180000)
    rows = [_row(0, seq=i, start=3*i, end=3*i+1, net=net) for i, net in enumerate((50, 0, -20, 10))]
    rows[2]["observed"].update(signed_peak=-4, adverse=-30, entry_method="Venda",
                               exit_method="stop", duration=(1000, 3000))
    # O participante recusado não contribui para as estatísticas de duração ou excursão.
    rows.append(_row(1, net=5000, start=0, end=2, risk=1000))
    report = study.project(rows, 2, 10000, 50, lambda:None)
    a, b = [r["statistics"] for r in report["participants"]]
    assert (a["flat"], a["gain"], a["loss"], a["profit_factor"]) == (1, 30, -20, 3)
    assert a["closed_drawdown"] == 20
    assert a["closed_drawdown_pct"] == pytest.approx(20 / 10050 * 100)
    assert a["buy_lots"] == 3 and a["sell_lots"] == -4
    assert a["favorable"] == 30 and a["adverse"] == -30
    assert a["entries"]["Compra"] == dict(cycles=3, wins=2, losses=0, net=60)
    assert a["exits"]["stop"] == dict(cycles=1, wins=0, losses=1, net=-20)
    assert a["duration_ms"] == {"all":[625, 1500], "win":[500, 1000], "loss":[1000, 3000]}
    assert b["duration_ms"]["all"] is None and b["entries"] == {} and b["profit_factor"] is None


def test_one_timeframe_accepts_the_same_strategy_with_distinct_complete_rules(env):
    from mt5_extracao.experiments.frozen import subject
    from tests.test_gradient_compatibility import choice

    client, ctx = env()
    fractional_contract(ctx)
    variants = [
        profile(entry=choice("entry", "limit", distance_points=2),
                profit_exit="time_exit", protection="trailing_points",
                partial_exit_plan="fixed_r"),
        profile(entry=choice("entry", "stop_limit", distance_points=2, return_points=1),
                profit_exit="postfill_r_v1", protection="managed_v1",
                partial_exit_plan="staged_fraction", orientation="inverted"),
    ]
    for rules in variants:
        runs = samples(client, ctx, gradients=[grids.MODES[0]], study_risk_pct=.2, gradient_profile=rules)
    selected = [r for r in runs if r["metrics"].get("gradient")]
    assert len(selected) == 2
    selected.sort(key=lambda r: r["metrics"]["composition"]["entry"]["mode"])
    members = [dict(run_id=r["run_id"], subject=subject(r)) for r in selected]
    response = evaluate(client, "ultra_research", members=members, cap_bp=100)
    assert response["state"] == "concluido", response.get("error")
    plan = response["result"]["plan"]
    assert len(plan["routes"]) == 2
    assert plan["report"]["peak_cycles"] == 2
    for route, original in zip(plan["routes"], variants):
        assert route["strategy"] == "ema_atr"
        assert route["composition"]["bar_policy"]["gradient"]["mode"] == grids.MODES[0]
        for slot, rule in original.items():
            assert route["composition"][slot] == rule
        assert client.get(ROOT+route["run_id"]+"/file").json()["candidate"]["composition"] == route["composition"]
    replay = evaluate(client, "ultra_research_verify", signature=response["result"]["signature"])
    assert replay["state"] == "concluido" and replay["result"]["plan"] == plan
