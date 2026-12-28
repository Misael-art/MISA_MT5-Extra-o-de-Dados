"""Do catálogo Manual e das provas de paridade a um plano de carteira de pesquisa.

Atribuição marginal a volumes do livro individual. A competição na carteira real do
Tester precisa de nova medição. A reserva individual já foi usada e não é reutilizada.
"""
from collections import Counter, defaultdict
from datetime import datetime, timezone
from decimal import Decimal
import json
import math
import re

from sqlalchemy import inspect, text

from ..analytics import datasets
from ..composition import ultra
from ..experiments import forward, store
from ..experiments.schema import digest, encoded
from ..presets import candidate_parity, candidates, execution, manual, STRATEGY_EXPERT
from ..robots import store as runs, tester_history
from ..strategies import contract, verdicts
from . import portfolio_attribution as attribution
from .ultra_catalog import MARKET_NATIVE, method

SCHEMA = "mt5x-carteira-campeoes/1"
CATALOGUE = "mt5x-ultra-catalogue/1"
MAGIC_BASE = 9701901
TABLE = "_plus_ultra_plans"
DDL = """CREATE TABLE IF NOT EXISTS _plus_ultra_plans (
 plan_sha256 TEXT PRIMARY KEY, protocol TEXT NOT NULL, symbol TEXT NOT NULL, timeframe TEXT NOT NULL,
 created_at TEXT NOT NULL, payload_json TEXT NOT NULL)"""


def _require(accepted, message="Vínculo de pesquisa incompatível com a carteira. Confira a origem."):
    if not accepted:
        raise ValueError(message)


def _candidate(db, run):
    doc = candidates.get(db, run_id=run)
    _require(doc, "Gere e reimporte a revisão candidata no livro desta execução.")
    data = doc["candidate"]
    strategy = data["family"]["robot"].removeprefix("python:")
    key = STRATEGY_EXPERT.get(strategy)
    _require(strategy in MARKET_NATIVE and key, "Perfil sem contrato de carteira para o mesmo motor operacional.")
    rows = verdicts.latest(db, run_id=run, kind="parity", limit=1)
    _require(rows and rows[0]["payload"].get("portfolio_eligible") is True,
             "Falta conferir o pacote no Tester ou concluir os critérios de reserva.")
    proof = rows[0]
    item = proof["payload"]
    _require(item["robot"] == key and proof["subject"] == data["subject"]
             and item["candidate"] == doc["fingerprint"] and item["holdout"])
    identity = "research-" + digest([doc["fingerprint"], key])[:24]
    saved = manual.get_manual(db, identity, data["revision"])
    _require(saved.record.package_hash == item["package"],
             "A revisão Manual salva precisa corresponder ao pacote comparado.")
    return doc, saved, proof


def _cohort(db, run_id):
    records = runs.load_run_summaries(db, run_id=run_id)
    _require(len(records) == 1, "Ensaio original ausente.")
    state = forward.state(db, records[0])
    group = (state or {}).get("group")
    _require(group and not group["incomplete"] and
             all(not row["passed"] or row["assessed"] == 3 for row in group["entries"]),
             "Selecione a grade em conjunto e encerre as três etapas antes de compor.")
    return state, [row for row in group["entries"] if row["passed"]]


def _roster(rows):
    return [{k: row[k] for k in ("run", "candidate", "comparison", "package")} for row in rows if row["ready"]]


def _archive(scope, routes, request):
    """Todas as condições do grupo. O catálogo não distribui os limites de risco de um plano."""
    symbol, tf = scope["symbol"], scope["timeframe"]
    idx = ultra.index(routes, symbol, tf)
    view = ultra.DecisionIndex([idx])
    keys = view.signals(symbol, tf)
    expected = list(range(len(routes)))
    _require(all(view.dispatch(symbol, tf, event, reversed(keys)) == expected for event in ultra.EVENTS),
             "O despacho simultâneo omitiu ou repetiu condições.")
    archive = dict(schema=CATALOGUE, source="plus:"+scope["protocol"], variant="catalogue", symbol=symbol,
                   timeframe=tf, index=idx, routes=routes, request=request, basis=scope, executable=False,
                   economic_approval=False, activation_authorized=False)
    archive["plan_sha256"] = digest(archive)
    return archive


def options(db, run_id):
    try:
        state, members = _cohort(db, run_id)
    except ValueError as exc:
        return dict(items=[], message=str(exc), activation_authorized=False)
    items = []
    for member in members:
        item = dict(member, ready=False)
        try:
            doc, saved, proof = _candidate(db, member["run"])
            item.update(ready=True, manual=saved.label, revision=saved.identity.revision,
                        candidate=doc["fingerprint"], comparison=proof["id"], package=proof["payload"]["package"])
        except ValueError as exc:
            item["reason"] = str(exc)
        items.append(item)
    return dict(items=items, message="" if items else "Nenhuma hipótese atendeu às três etapas.",
                signature=state["group"]["signature"], max_owners=ultra.MAX_OWNERS, roster=digest(_roster(items)),
                activation_authorized=False)


def _route(db, robots, selected, i, check, *, qualifications):
    doc, saved, proof = _candidate(db, selected["run"])
    data = doc["candidate"]
    ident, body = proof["id"], proof["payload"]
    _require(selected == dict(run=data["run_id"], candidate=doc["fingerprint"], comparison=ident,
                              package=body["package"]), "Parecer ou revisão diferente da seleção. Reabra o grupo.")
    matched = [robot for robot in robots if robot.key == body["robot"]]
    _require(len(matched) == 1, "O Expert de origem precisa ser único e estar disponível na biblioteca.")
    robot, = matched
    package = saved.record.package(robot)
    _require(package.package_hash == candidates.native(doc, robot).package_hash == selected["package"])
    current = candidate_parity.qualification(db, doc, robot, check=check, qualifications=qualifications)
    _require(current == proof)
    native = execution.load_evidence(db, execution_hash=package.execution_hash, package_hash=body["package"], limit=2)
    _require(len(native) == 2 and [digest(v) for v in reversed(native)] == body["proofs"])
    original = native[1]
    parameters = package.manifest["native"]["parameters"]
    _require(all(isinstance(value, str) for value in parameters.values()) and
             Decimal(parameters["InpRiskPct"]).is_finite() and 0 < Decimal(parameters["InpRiskPct"]) <= Decimal(".5"))
    args = package.manifest["composition"]
    scope = args["context"]
    _require(scope["timeframe"] == data["source"] and data["history"] == original["history_revision"])
    operations = {k:v for k,v in args.items() if k not in
                  {"context", "orientation", "strategy", "sizing", "composition_schema_version"}}
    route = dict(strategy=args["strategy"]["key"], symbol=scope["symbol"], source=data["source"],
                 timeframe=scope["timeframe"], priority=i, magic=MAGIC_BASE+i, risk_pct=parameters["InpRiskPct"],
                 inputs=parameters, configuration=package.manifest["config_hash"],
                 report_sha256=original["data_quality"]["report_sha256"], run_id=original["run_id"],
                 revision=data["revision"], candidate=doc["fingerprint"], package=package.package_hash,
                 preset=saved.record.identity.id, origin=data["run_id"], subject=data["subject"], comparison=ident,
                 python_receipt=digest(data["receipt"]), native_proofs=body["proofs"], native_runs=body["native_runs"],
                 robot=body["robot"], source_fingerprint=package.manifest["native"]["robot"]["fingerprint"],
                 holdout=body["holdout"], reimport=body["reimport"], parameters=data["parameters"],
                 units=data["history"]["digits"], orientation=args["orientation"], operations=operations)
    _require(args["strategy"]["params"] == data["parameters"] and
             args["strategy"]["key"] == data["family"]["robot"].removeprefix("python:")
             and args["orientation"]["mode"] == "normal" and method(route),
             "A estratégia, o sentido ou o método diverge do pacote da carteira.")
    window = package.manifest["test_context"]
    basis = dict(symbol=scope["symbol"], timeframe=scope["timeframe"], currency=original["currency"],
                 deposit_cents=attribution.cents(window["deposit"]), manifest=data["manifest"],
                 history=data["history"], protocol=data["protocol"], model=window["model"],
                 terms=original["tester_terms"], settings=data["settings"], costs=data["cost_profile"],
                 start_msc=tester_history.epoch(window["start"])*1000,
                 end_msc=tester_history.epoch(window["end"])*1000)
    return route, basis, original


def book_rows(i, proof, spec, settings):
    """No relógio do Tester, com custos e SL anteriores ao uso do resultado de saída."""
    by_id = defaultdict(list)
    for deal in proof["tester_fills"]:
        by_id[str(deal["position"])].append(deal)
    costs = proof["position_costs"]
    _require(len(costs) == len(proof["ledger"]) == len(by_id) and costs)
    rows = []
    for seq, (trade, charges) in enumerate(zip(proof["ledger"], costs)):
        events = sorted(by_id.pop(str(charges["position_id"]), []),
                        key=lambda order: (order["at_msc"], int(order["deal"])))
        _require(len(events) >= 2 and events[0]["entry"] == 0 and all(e["entry"] == 1 for e in events[1:]))
        a, b = events[0]["at_msc"], events[-1]["at_msc"]
        entry, price, qty, side = trade["entry_time"], trade["entry_price"], trade["volume"], trade["direction"]
        _require(attribution._time(entry) == a // 1000 <= b // 1000 == attribution._time(trade["exit_time"]))
        margin = contract.margin_required(spec, side, price, qty)
        _require(margin is not None, "A carteira exige uma referência de margem por lado.")
        distance = (price - trade["stop_price"]) * side
        _require(distance > 0 and qty > 0 and side in (-1, 1))
        risk = qty * ((distance + settings["slippage_points"]*spec.point) * spec.money_per_price_unit
                      + 2*settings["commission_per_lot"])
        parts = {k:attribution.cents(charges[k]) for k in ("commission", "swap", "fee")}
        net = attribution.cents(trade["pnl"])
        _require(all(sum(attribution.cents(e[k]) for e in events) == parts[k] for k in parts))
        _require(sum(attribution.cents(e["profit"]) for e in events) + sum(parts.values()) == net)
        fills = [[e["at_msc"], attribution._exact(e["price"], spec.tick_size),
                  attribution._exact(e["volume"], spec.volume_step),
                  *(attribution.cents(e[k]) for k in ("profit","commission","swap","fee"))] for e in events]
        _require(fills[0][2] == sum(f[2] for f in fills[1:]) == attribution._exact(qty, spec.volume_step)
                 and all(f[1] > 0 and f[2] > 0 for f in fills),
                 "Os preenchimentos individuais não liquidam a posição.")
        rows.append(dict(owner=i, seq=seq, side=side, fills=fills, entry=a//1000, exit=b//1000, entry_msc=a, exit_msc=b,
                         net=net, costs=parts, margin_cents=math.ceil(100*margin-1e-7),
                         risk_cents=math.ceil(100*risk-1e-7), steps=attribution._exact(qty, spec.volume_step)))
    _require(not by_id and sum(t["net"] for t in rows) == attribution.cents(proof["net_profit"]))
    return rows


def _study(plan, trades, check):
    def run(without=None):
        check()
        outcome = attribution._project(plan, [t for t in trades if t["owner"] != without], True)
        rows = outcome["rows"]
        net = sum(t["net"] for t in rows)
        return dict(n=len(rows), wins=sum(t["net"] > 0 for t in rows), net_cents=net,
                    signature=digest(rows), overlap=outcome["overlap"], peak=outcome["peak"],
                    peak_margin_cents=outcome["peak_margin"], blocked=dict(Counter(t["reason"] for t in outcome["blocked"])),
                    accepted_by_owner=dict(Counter(str(t["owner"]) for t in rows)))
    trades.sort(key=lambda r:(r["entry_msc"], r["owner"], r["seq"]))
    _require(all(plan["start_msc"] <= t["entry_msc"] <= t["exit_msc"] < plan["end_msc"] for t in trades))
    full = run()
    _require(full["n"] > 0, "Nenhuma entrada coube nas proteções da carteira. Confira margem e risco.")
    full.update(net=full["net_cents"]/100, win_rate=full["wins"]/full["n"])
    marginal = []
    for i, route in enumerate(plan["routes"]):
        reduced = run(i)
        origin = (dict(set_hash=digest(route["pool"]), members=len(route["pool"]["members"]))
                  if "pool" in route else dict(run=route["origin"]))
        marginal.append(dict(priority=i, **origin, without=reduced,
                             contribution_cents=full["net_cents"]-reduced["net_cents"]))
    return dict(full=full, marginal=marginal, source_trades=len(trades), source_digest=digest(trades),
                projection="observed_fills_at_fixed_volume", independent_test=False, approved=False)


def compose(db, robots, request, *, guard, progress, alternatives=None, collected=None):
    catalogue = request.get("action") == "ultra_catalogue"
    grouped = request.get("action") == "ultra_grouped"
    source = request
    if grouped:
        from .ultra_group_study import Selection
        saved = read(db, request["catalogue"], include_catalogue=True)
        _require(saved["schema"] == CATALOGUE, "Escolha um catálogo com condições qualificadas.")
        source = saved["request"]
        selection = Selection(saved, MAGIC_BASE, alternatives)
    state, survivors = _cohort(db, source["run_id"])
    if catalogue or grouped:
        from ..robots.operational import MAX_VARIANTS
        _require(not catalogue or collected is None, "Um catálogo não é uma carteira executável.")
        choices = options(db, source["run_id"])
        picks = _roster(choices["items"])
        _require(digest(picks) == source["roster"], "As revisões disponíveis mudaram. Atualize a seleção.")
        if "subset" in source:
            keep = set(source["subset"])
            picks = [row for row in picks if row["run"] in keep]
            _require([row["run"] for row in picks] == source["subset"], "A seleção reduzida mudou.")
        limit = MAX_VARIANTS
    else:
        picks = request["participants"]
        limit = ultra.MAX_OWNERS
    selected = [row["run"] for row in picks]
    chosen = set(selected)
    _require(state["group"]["signature"] == source["signature"] and
             selected == [row["run"] for row in survivors if row["run"] in chosen] and
             2 <= len(picks) <= limit and len(chosen) == len(picks),
             "Grupo alterado, duplicado ou fora da precedência da grade.")
    # Uma reprodução, o estudo completo e um estudo sem cada participante.
    required = len(picks)
    if not catalogue:
        required += (len(selection.routes) if grouped else len(picks)) + 1
    _require(not guard.limits.max_jobs or guard.limits.max_jobs >= required,
             "Aumente o orçamento para conferir todas as origens e contribuições.")
    routes, trades, scope, snap = [], [], None, None
    from ..experiments.forward_group import Qualifications
    evidence = Qualifications(db, state["id"], state["group"]["signature"], guard.check)
    for i, item in enumerate(picks):
        guard.check()
        progress(f"Revalidando origem e paridade {i+1} de {len(picks)}…")
        route, basis, proof = _route(db, robots, item, i, guard.check, qualifications=evidence)
        if scope is None:
            scope = basis
            snap = datasets.load(db, basis["manifest"])
        _require(scope == basis and scope["protocol"] == state["id"]
                 and scope["terms"] == tester_history.terms(snap.spec),
                 "As rotas precisam da mesma série, tempos, contrato, moeda, janela e custos.")
        if grouped:
            _require(route == saved["routes"][i], "Uma revisão do catálogo mudou.")
            selection.add(i, book_rows(i, proof, snap.spec, scope["settings"]))
        elif not catalogue:
            trades.extend(book_rows(i, proof, snap.spec, scope["settings"]))
        routes.append(route)
        del proof
    evidence.finish()
    if catalogue or grouped:
        guard.check()
        _require(options(db, source["run_id"]).get("roster") == source["roster"],
                 "A seleção mudou durante a conferência.")
        rebuilt = _archive(scope, routes, source)
        if catalogue:
            return rebuilt
        _require(rebuilt == saved, "O catálogo diverge das revisões de origem.")
        routes, trades = selection.routes, list(selection.rows.values())
    plan = freeze(scope, routes, trades, request, check=guard.check,
                  shared=selection.summary() if grouped else None)
    if collected is not None:
        collected.extend(trades)
    return plan


def freeze(scope, routes, trades, request, *, check, shared=None):
    cap = request["cap_pct"]
    _require(type(cap) in (int, float) and 0 < cap <= 1 and all(0 < float(r["risk_pct"]) <= min(cap, .5) for r in routes),
             "O teto de carteira deve cobrir cada risco individual e respeitar o limite de 1% do estudo.")
    idx = ultra.index(routes, scope["symbol"], scope["timeframe"])
    policy = dict(schema=SCHEMA, source="plus:"+scope["protocol"], symbol=scope["symbol"], timeframe=scope["timeframe"],
                  clock="mt5_raw_clock", routes=routes, hours=list(range(24)), max_spread_points=0,
                  cap_pct=str(cap), risk_pct=max(float(r["risk_pct"]) for r in routes),
                  start_msc=scope["start_msc"], end_msc=scope["end_msc"], deposit_cents=scope["deposit_cents"],
                  leverage=scope["terms"]["leverage"], index=idx, margin_buffer_pct=20,
                  study_contract="fill_reserves_v2" if any("fills" in t for t in trades) else "position_reserves_v1",
                  basis=scope, request=request,
                  variant="plus", deadlines_us=dict(bar=100000,tick=10000),
                  economic_approval=False, activation_authorized=False)
    if shared is not None:
        policy["shared"] = shared
    policy["identity"] = digest(policy)
    policy["study"] = _study(policy, trades, check)
    policy["plan_sha256"] = digest(policy)
    return policy


def _read(raw, ident):
    plan = json.loads(raw)
    same_kind = (plan.get("schema") == SCHEMA and plan.get("variant") == "plus" and
                 2 <= len(plan["routes"]) <= ultra.MAX_OWNERS and plan.get("study") or
                 plan.get("schema") == CATALOGUE and plan.get("variant") == "catalogue" and
                 plan.get("executable") is False and plan["request"]["action"] == "ultra_catalogue")
    _require(same_kind and plan["plan_sha256"] == ident and
             digest({k:v for k,v in plan.items() if k != "plan_sha256"}) == ident
             and plan["activation_authorized"] is False and plan["economic_approval"] is False
             and plan["index"] == ultra.index(plan["routes"], plan["symbol"], plan["timeframe"]),
             "O conteúdo da carteira diverge da composição congelada.")
    return plan


def save(db, plan):
    ident = plan["plan_sha256"]
    raw = encoded(plan)
    _read(raw, ident)
    with store.transaction(db) as conn:
        conn.execute(text(DDL))
        conn.execute(text("INSERT INTO _plus_ultra_plans(plan_sha256, protocol, symbol, timeframe, created_at, payload_json)"
                          " VALUES (:i,:p,:s,:tf,:t,:j) ON CONFLICT(plan_sha256) DO NOTHING"),
                     dict(i=ident, p=plan["basis"]["protocol"], s=plan["symbol"], tf=plan["timeframe"],
                          t=datetime.now(timezone.utc).isoformat(), j=raw))
        expected = conn.execute(text("SELECT payload_json FROM _plus_ultra_plans WHERE plan_sha256=:i"),
                                dict(i=ident)).scalar_one()
        _require(expected == raw)
    return ident


def read(db, ident, *, include_catalogue=False):
    if re.fullmatch("[0-9a-f]{64}", ident) and inspect(db.engine).has_table(TABLE):
        with db.engine.connect() as conn:
            raw = conn.execute(text("SELECT payload_json FROM _plus_ultra_plans WHERE plan_sha256=:i"),
                               dict(i=ident)).scalar_one_or_none()
        if raw:
            plan = _read(raw, ident)
            _require(include_catalogue or plan["schema"] == SCHEMA,
                     "O catálogo de condições não reserva orçamento de risco. Selecione uma carteira para o Tester.")
            return plan
    raise ValueError("Carteira não encontrada na base do ensaio.")


def recent(db, protocol):
    if protocol and inspect(db.engine).has_table(TABLE):
        with db.engine.connect() as conn:
            return [dict(row) for row in conn.execute(
                text("SELECT plan_sha256, created_at FROM _plus_ultra_plans WHERE protocol=:p "
                     "ORDER BY created_at DESC, plan_sha256 LIMIT 25"), dict(p=protocol)).mappings()]
    return []


def summary(plan):
    if plan["schema"] == CATALOGUE:
        counts = Counter(r["strategy"] for r in plan["routes"])
        return dict(id=plan["plan_sha256"], variant=plan["variant"], symbol=plan["symbol"], timeframe=plan["timeframe"],
                    conditions=plan["index"]["conditions"], groups=len(plan["index"]["groups"]), counts=dict(counts),
                    digest=digest(plan["index"]), events=len(ultra.EVENTS), max_owners=ultra.MAX_OWNERS,
                    executable=False, economic_approval=False, activation_authorized=False)
    from ..composition.ultra_groups import count
    shared = {"shared": plan["shared"]} if "shared" in plan else {}
    return dict(id=plan["plan_sha256"], study=plan["study"], currency=plan["basis"]["currency"], **shared,
                symbol=plan["symbol"], timeframe=plan["timeframe"], cap_pct=plan["cap_pct"],
                start_msc=plan["start_msc"], end_msc=plan["end_msc"],
                conditions=sum(map(count, plan["routes"])), groups=len(plan["index"]["groups"]),
                routes=[dict({k:item[k] for k in ("priority", "strategy", "risk_pct", "origin", "package", "revision",
                                                   "comparison", "candidate", "magic")},
                             method=method(item), **({"members": count(item), "set_hash": digest(item["pool"])} if "pool" in item else {}))
                        for item in plan["routes"]],
                economic_approval=False, activation_authorized=False)


def reproduce(db, robots, ident, *, guard, progress, alternatives=None, collected=None, include_catalogue=False):
    plan = read(db, ident, include_catalogue=include_catalogue)
    rebuilt = compose(db, robots, plan["request"], guard=guard, progress=progress, collected=collected,
                      **({"alternatives": alternatives} if alternatives is not None else {}))
    _require(encoded(plan) == encoded(rebuilt), "O estudo ou a carteira mudou. Preserve a revisão anterior.")
    return plan
