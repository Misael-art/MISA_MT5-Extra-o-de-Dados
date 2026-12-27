"""Congelar procura, confirmação e reserva antes de avaliar a primeira alternativa."""
from dataclasses import asdict, replace
from datetime import date, datetime, time, timedelta

from mt5_extracao import timeframes
from mt5_extracao.analytics import datasets
from mt5_extracao.composition import BaseAdapter
from mt5_extracao.robots import eligibility
from mt5_extracao.strategies import get_strategy, research, session_statistics as statistics
from . import exposure, service, store
from .schema import digest, closed, ProtocolRevision

OBJECTIVE = "plus_frozen_forward"
ROLES = ("train", "validation", "holdout")


def dates(spec):
    closed(spec, ("validation_to", "holdout_to", "gap_days", "family", "unseen"), "Reserva")
    try:
        val = date.fromisoformat(spec["validation_to"])
        end = date.fromisoformat(spec["holdout_to"])
    except (TypeError, ValueError):
        raise ValueError("Defina os dois finais por data completa.") from None
    if (spec["unseen"] is not True or type(spec["gap_days"]) is not int or not 1 <= spec["gap_days"] <= 366
            or type(spec["family"]) is not int or not 1 <= spec["family"] <= 1000000):
        raise ValueError("Declare dados inéditos, quantidade total de hipóteses e embargo de 1 a 366 dias.")
    return val, end


def review(config, db, plan, request, start, end):
    spec = request["forward"]
    val, last = dates(spec)
    if not start or not end or request["period_mode"] != "custom" or request["resume"]:
        raise ValueError("A reserva exige início e fim da procura e nova execução sem pular tentativas.")
    rows = [r for r in plan["details"] if r["eligible"]]
    unique = {(r["symbol"], r["source"], r["target"]) for r in rows}
    if len(unique) != 1:
        raise ValueError("Um protocolo por ativo, fonte e tempo. Separe os métodos com fontes diferentes.")
    symbol, source, target = unique.pop()
    if any(r["exploratory"] for r in rows):
        raise ValueError("A confirmação exige dados, contrato e custos completos. Confira o diagnóstico da série.")
    max_jobs = plan["cost_limits"]["max_jobs"]
    needed = 6 if any(r["method_id"] != "reference" for r in rows) else 3
    if max_jobs and max_jobs < max(len(rows), needed):
        raise ValueError("Ajuste o orçamento para o lote completo e a comparação em dois cenários.")
    if spec["gap_days"] + 1 >= min((val - end.date()).days, (last - val).days):
        raise ValueError("Reserve duas janelas cronológicas completas com o embargo declarado entre elas.")
    with db.engine.connect() as conn:
        n = exposure.attempts(conn, symbol, plan["begin"], plan["finish"])
    family = max(spec["family"], n + len(plan["details"]) + len(plan["method_exclusions"]))
    policy = statistics.Protocol.for_config(config, family=family)
    draws = min(100000, max(policy.draws, int(2 * family / policy.alpha)))
    if family > policy.alpha * (draws + 1):
        raise ValueError("A resolução de 100 mil sorteios é insuficiente para esta família de hipóteses.")
    policy = replace(policy, draws=draws)
    windows = {}
    gap = timedelta(days=spec["gap_days"]+1)
    for role, a, b in (("train", start, end),
                       ("validation", datetime.combine(end.date()+gap, time.min), datetime.combine(val, time(23,59,59))),
                       ("holdout", datetime.combine(val+gap, time.min), datetime.combine(last, time(23,59,59)))):
        window = eligibility.read(db, symbol, timeframes.parse(source), a, b)
        if window.error or not window.facts:
            raise ValueError(window.error or "Não há dados nas três janelas solicitadas.")
        count = len(window.facts["times"].normalize().unique())
        if count < policy.min_sessions:
            raise ValueError(f"Cada etapa exige pelo menos {policy.min_sessions} dias observados. "
                             f"A janela iniciada em {a.date()} contém {count}.")
        if role != "train":
            for r in rows:
                adapter = BaseAdapter(r["composition"]) if r["composition"] else None
                strategy = get_strategy(r["strategy"], **r["params"])
                verdict = eligibility.check(config, window, strategy, timeframes.parse(target), strict=True,
                      settings=research.backtest_config(config), composition=r["composition"],
                      rules=adapter.rules() if adapter else None)
                eligibility.require(verdict)
        elif any(r["fingerprint"] != window.fingerprint for r in rows):
            raise ValueError("Mudança de dados durante a revisão. Revise novamente.")
        windows[role] = dict(start=a.isoformat(), end=b.isoformat(), first=window.coverage["start"],
                             last=window.coverage["end"], days=count, rows=window.coverage["rows"],
                             fingerprint=window.fingerprint)
    scope = protected(windows)
    with db.engine.connect() as conn:
        exposure.ensure_unseen(conn, symbol, scope)
    evidence = dict(version=1, symbol=symbol, source=source, target=target, gap_days=spec["gap_days"],
                    windows=windows, criteria=asdict(policy), unseen=True, currency=eligibility.currency(config),
                    settings=asdict(research.backtest_config(config)), limits=plan["cost_limits"])
    plan["forward"] = evidence
    plan["review_id"] = digest([plan["review_id"], evidence])


def protected(windows):
    return {k: windows[k] for k in ("validation", "holdout")}


def register(db, config, *, directives, context, guard):
    """Fixa os papéis no journal antes do cálculo. A retomada só relê o protocolo original."""
    if context.get("protocol_id"):
        return protocol(db, context["protocol_id"])
    spec = context["forward"]
    scope, symbol = protected(spec["windows"]), spec["symbol"]
    with db.engine.connect() as conn:
        exposure.ensure_unseen(conn, symbol, scope)
    roles = {}
    for role, window in spec["windows"].items():
        snap = datasets.capture(db, symbol, spec["source"], datetime.fromisoformat(window["start"]),
                                datetime.fromisoformat(window["end"]), guard=guard.check)
        if eligibility.snapshot_content(snap) != window["fingerprint"]:
            raise ValueError("A referência de dados mudou após a revisão. Crie outro plano com intervalos inéditos.")
        roles[role] = dict(data_manifest_id=snap.manifest_id, evaluation_start=window["first"])
        del snap
    grid = list(directives)
    if not grid or any(v["exploratory"] for v in grid):
        raise ValueError("Só são aceitas alternativas com evidência completa.")
    criteria = dict(id="two_cost_moving_blocks", version=1, policy=spec["criteria"])
    objective = dict(id=OBJECTIVE, version=1, review_id=context["review_id"], batch_id=guard.batch_id,
                     code=context["code"], plan=spec, exclusions=context["exclusions"],
                     methods_excluded=context["method_exclusions"])
    result = service.create(db, dict(schema_version=1, name="plus-"+guard.batch_id, revision=1, grid=grid,
                                     criteria=criteria, objective=objective, seed=spec["criteria"]["seed"],
                                     roles=roles, budget=dict(scope="evaluation_request", limits=spec["limits"])))
    pid = result["protocol_id"]
    with store.transaction(db) as conn:
        exposure.ensure_unseen(conn, symbol, scope, own=pid,
                               manifests=[r["data_manifest_id"] for r in roles.values()])
        store.event(conn, "grid:"+pid, pid, "", "forward_registered", dict(grid=digest(grid), batch=guard.batch_id))
        store.access(conn, pid, "train", result["context"]["roles"]["train"], "discover", "tuning")
    context["protocol_id"] = pid
    return result


def protocol(db, pid, *, conn=None):
    item = store.protocol(db, pid, conn)
    d = item["definition"]
    if (d.get("objective", {}).get("id") != OBJECTIVE or ProtocolRevision(d).protocol_id != pid):
        raise ValueError("Protocolo cronológico alterado ou incompatível.")
    obj = d["objective"]
    for role, spec in obj["plan"]["windows"].items():
        scope = item["context"]["roles"][role]
        if any(datetime.fromisoformat(scope[k]) != datetime.fromisoformat(spec[k]) for k in ("first", "last")):
            raise ValueError("As datas da reserva não correspondem ao protocolo.")
    return item
