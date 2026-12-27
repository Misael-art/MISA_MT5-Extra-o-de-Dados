"""Capacidade lógica da pesquisa. Nenhum orçamento de risco do Tester é ampliado por este teste."""
from copy import deepcopy
from types import SimpleNamespace

import pytest

from mt5_extracao.api import run_assessments, ultra_view
from mt5_extracao.api.studies import StudyError
from mt5_extracao.composition import ultra
from mt5_extracao.experiments.schema import digest
from mt5_extracao.laboratory import champion_portfolio as portfolio
from mt5_extracao.robots.operational import MAX_VARIANTS
from tests.test_mt5_plus_studies import env
from tests.test_plus_portfolio import _route


def _roster(routes):
    return [dict(run=r["origin"], ready=True, candidate=r["candidate"], comparison=r["comparison"],
                 package=r["package"]) for r in routes]


def test_all_conditions_index_4096_sources_without_changing_native_limit():
    routes = [_route(i, entry=i%1024, exit_mode=i//1024) for i in range(MAX_VARIANTS)]
    scope = dict(symbol="TEST", timeframe="H1", protocol=digest("group"))
    request = dict(action="ultra_catalogue", signature=digest("order"), run_id=routes[0]["origin"],
                   roster=digest(portfolio._roster(_roster(routes))))
    note = portfolio._archive(scope, routes, request)
    brief = portfolio.summary(note)
    assert brief["max_owners"] == 32 and brief["conditions"] == 4096 and brief["groups"] == 1024
    assert not brief["executable"] and not brief["economic_approval"] and not brief["activation_authorized"]
    assert run_assessments.parse(request) == request
    with pytest.raises(StudyError):
        run_assessments.parse(dict(request, action="ultra_compose", participants=_roster(routes),cap_pct=1.))
    indexed = ultra.DecisionIndex([note["index"]])
    ids = indexed.signals("TEST", "H1")
    assert indexed.dispatch("TEST", "H1", "long", [ids[3],ids[1]]) == [j for j in range(4096) if j%1024 in (1,3)]
    assert indexed.dispatch("TEST", "H1", "short", ids) == list(range(4096))


@pytest.mark.parametrize("invalid", ["id","condition","magic","priority","count","clock","empty"])
def test_corrupt_index_rejects_routing(invalid):
    idx = ultra.index([_route(i) for i in range(2)], "TEST", "H1")
    a, b = idx["groups"]
    if invalid == "id":
        b["id"] = a["id"]
    elif invalid == "count":
        idx["conditions"] += 1
    elif invalid == "clock":
        idx["input_clock"] = "tick"
    elif invalid == "empty":
        a["actions"].clear()
    else:
        b["actions"][0][invalid] = a["actions"][0][invalid]
    with pytest.raises(ValueError):
        ultra.DecisionIndex([idx])


def test_bulk_archive_order_and_block_exclusive_tester(env, monkeypatch):
    _, ctx = env()
    pid = digest("qa")
    routes = [_route(i) for i in range(45)]
    members = _roster(routes)
    state = dict(id=pid, group=dict(signature=digest("order")))
    basis = dict(symbol="TEST", timeframe="H1", protocol=pid, manifest="m", terms={"kind":"synthetic"})
    key = members[0]["run"]
    signature = digest(portfolio._roster(members))
    request = dict(action="ultra_catalogue", run_id=key, signature=state["group"]["signature"], roster=signature)
    hits = []

    monkeypatch.setattr(portfolio,"_cohort",lambda db,run:(state,members))
    monkeypatch.setattr(portfolio,"options",lambda db,run:dict(items=members,roster=signature))
    monkeypatch.setattr(portfolio.datasets,"load",lambda db,m:SimpleNamespace(spec=1))
    monkeypatch.setattr(portfolio.tester_history,"terms",lambda spec:basis["terms"])

    def route(db, robots, item, i, check, *, qualifications):
        hits.append(i)
        assert item["run"] == routes[i]["origin"]
        return routes[i], basis, {}

    monkeypatch.setattr(portfolio,"_route",route)
    params = dict(guard=SimpleNamespace(limits=SimpleNamespace(max_jobs=45), check=lambda:None),
                  progress=lambda message:None)
    doc = portfolio.compose(ctx.db, [], request, **params)
    assert hits == list(range(45))
    ident = portfolio.save(ctx.db, doc)
    assert ultra_view.document(ctx.db, ident, False)["conditions"] == 45
    assert ultra_view.document(ctx.db, ident, True) == doc
    with pytest.raises(StudyError):
        ultra_view.attempts(ctx.db, ident)
    damaged = deepcopy(doc)
    damaged["executable"] = True
    with pytest.raises(ValueError):
        portfolio.save(ctx.db, damaged)
    params["guard"].limits.max_jobs = 44
    with pytest.raises(ValueError, match="orçamento"):
        portfolio.compose(ctx.db, [], request, **params)
    assert len(hits)==45
