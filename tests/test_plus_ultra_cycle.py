"""Ciclo do Ultra sem conta, ordem ou terminal externo."""
from types import SimpleNamespace

import pytest

from mt5_extracao.api import run_assessments, ultra_view
from mt5_extracao.api.studies import StudyError
from mt5_extracao.experiments.schema import digest
from mt5_extracao.laboratory import champion_portfolio as portfolio
from tests.test_mt5_plus_studies import env
from tests.test_plus_ultra_groups import fake_group


def guard(n=40):
    return SimpleNamespace(limits=SimpleNamespace(max_jobs=n), check=lambda:None)


def test_automatic_is_replayable_and_waits_for_every_member(env, monkeypatch):
    _, ctx = env()
    cat, routes = fake_group(ctx.db, monkeypatch, digest("auto"))
    source = portfolio.read(ctx.db, cat, include_catalogue=True)["request"]
    request = dict(source, action="ultra_auto", cap_pct=1)
    assert run_assessments.parse(request) == request
    for change in (dict(activate=True), dict(cap_pct=True), dict(acknowledge=True), dict(roster=None)):
        with pytest.raises(StudyError):
            run_assessments.parse(dict(request, **change))
    with pytest.raises(ValueError, match="orçamento"):
        ultra_view._automatic(ctx, [], request, guard(4), print)
    result = ultra_view._automatic(ctx, [], request, guard(), print)
    assert not result["activation_authorized"] and result["catalogue"] == cat
    assert result["id"] == ultra_view._automatic(ctx, [], request, guard(), print)["id"]
    assert result["shared"]["owners"] == 2
    members = portfolio.options(ctx.db, None)["items"]
    members[0]["ready"] = False
    def pending(*args):
        raise ValueError("Aguardando replay")
    monkeypatch.setattr(ultra_view, "_prepare_member", pending)
    stopped = ultra_view._automatic(ctx, [], request, guard(), print)
    assert stopped["incomplete"] and stopped["pending"] == [dict(run=routes[0]["origin"],reason="Aguardando replay")]


def test_prepare_member_roundtrip_and_only_existing_demo_evidence(monkeypatch):
    from mt5_extracao.api import candidate_view
    from mt5_extracao.presets import candidates, STRATEGY_EXPERT
    doc = dict(candidate=dict(family=dict(robot="python:ema_atr")), fingerprint=digest(1))
    calls = []
    monkeypatch.setattr(candidates, "create", lambda *a, **k:doc)
    monkeypatch.setattr(candidates, "reimport_receipt", lambda *a:None)
    monkeypatch.setattr(candidates, "reimport", lambda db, copy, **k:calls.append(copy == doc and copy is not doc))
    monkeypatch.setattr(candidates, "native", lambda *a:SimpleNamespace(package_hash=digest(2)))
    monkeypatch.setattr(candidate_view, "execute", lambda ctx, body, **k:calls.append(body["action"]))
    robots = [SimpleNamespace(key=STRATEGY_EXPERT["ema_atr"])]
    ultra_view._prepare_member(SimpleNamespace(db=None), robots, "a"*32, guard(), print)
    assert calls == [True, "parity", "save_qualified"]
