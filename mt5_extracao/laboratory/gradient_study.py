"""UltraPreset de pesquisa por série. Sem código de terminal, permissão de ativação ou promoção.

Cada método é reproduzido pelo mesmo motor que gerou o seu livro. A carteira conserva
os lotes dos livros, reserva todos os níveis na entrada e só libera o risco na saída
observável. Resultados futuros e picos realizados não participam da admissão.
"""
from collections import Counter
from decimal import Decimal
from heapq import heappop, heappush
import json
import re

from sqlalchemy import inspect, text

from ..composition import ultra_gradients as grids
from ..composition.gradient_options import LABELS
from ..experiments import frozen, store
from ..experiments.schema import digest, encoded
from ..presets import candidates
from ..robots import store as runs
from ..strategies import BACKTEST_REGISTRY
from . import gradient_statistics as statistics

SCHEMA = "mt5x-ultra-gradient-research/1"
MAX_MEMBERS = 32
WINDOW = 192
_TABLE = "_gradient_research"
_DDL = """CREATE TABLE IF NOT EXISTS _gradient_research (
  signature TEXT PRIMARY KEY, anchor TEXT NOT NULL, payload TEXT NOT NULL, created_at TEXT NOT NULL
)"""


def _require(ok, message="Confira as revisões e a identidade da carteira de pesquisa."):
    if not ok:
        raise ValueError(message)


def _token(s, n=64):
    return type(s) is str and re.fullmatch("[0-9a-f]{"+str(n)+"}", s)


def parse(body):
    if body.get("action") == "ultra_research_verify":
        _require(set(body) == {"action", "signature"} and _token(body["signature"]))
        return dict(body)
    _require(body.get("action") == "ultra_research" and set(body) == {"action","members","cap_bp"})
    members = body["members"]
    _require(type(members) is list and 2 <= len(members) <= MAX_MEMBERS,
             "Selecione de 2 a 32 revisões do mesmo ativo, período e fonte.")
    _require(type(body["cap_bp"]) is int and 1 <= body["cap_bp"] <= 100,
             "O teto de risco conjunto deve ser de 0,01% a 1% em centésimos de ponto percentual.")
    for item in members:
        _require(type(item) is dict and set(item) == {"run_id","subject"}
                 and _token(item["run_id"],32) and _token(item["subject"]))
    _require(len({m["run_id"] for m in members}) == len(members), "Remova a execução repetida.")
    return dict(body)


def _scope(row):
    m = row["metrics"]
    ctx = m["comparison_context"]
    return dict(symbol=row["symbol"], timeframe=row["timeframe"], manifest=m["data_manifest_id"],
                start=row["data_start"], end=row["data_end"], currency=ctx.get("currency"),
                trade_from=ctx.get("trade_from"), account={k:v for k,v in ctx["settings"].items()
                                                          if k not in ("risk_per_trade","compound")})


def _detail(row):
    data = row["metrics"]["composition"]
    grad = data["bar_policy"]["gradient"]
    # Alterar somente o lote, a unidade de risco ou o teto não cria outro sinal.
    condition = {k:v for k,v in data.items() if k not in ("sizing", "bar_policy")}
    condition["bar_policy"] = {k:v for k,v in data["bar_policy"].items() if k != "max_lots"}
    key = data["strategy"]["key"]
    return dict(run_id=row["run_id"], subject=frozen.subject(row), strategy=key,
                name=BACKTEST_REGISTRY[key].info.name if key in BACKTEST_REGISTRY else key,
                sheet=row["metrics"].get("method") or {},
                gradient=grids.LABELS[grad["mode"]], risk_pct=data["sizing"]["params"]["risk_fraction"]*100,
                revision=digest(data), condition=digest(condition), **{slot:LABELS[slot][data[slot]["mode"]] for slot in
                    ("entry","orientation","profit_exit","protection","partial_exit_plan")})


def options(db, anchor):
    """Lista curta da mesma série. Confirmação e reprodução ocorrem apenas no executor."""
    records = runs.load_run_summaries(db, run_id=anchor)
    _require(len(records)==1, "A execução da revisão precisa estar disponível na base.")
    center, = records
    if not center["metrics"].get("gradient") or not frozen.subject(center):
        return None
    scope = _scope(center)
    with db.engine.connect() as conn:
        ids = conn.execute(text("""SELECT run_id FROM _robot_runs WHERE source='backtest'
              AND symbol=:symbol AND timeframe=:timeframe AND data_start=:start AND data_end=:end
              ORDER BY created_at DESC,run_id DESC LIMIT :n"""), dict(scope,n=WINDOW+1)).scalars().all()
        recent = []
        if inspect(conn).has_table(_TABLE):
            recent = conn.execute(text("""SELECT signature FROM _gradient_research WHERE anchor=:a
                    ORDER BY created_at DESC,signature DESC LIMIT 6"""), dict(a=anchor)).scalars().all()
    first = _detail(center)
    seen = {first["condition"]}
    rows = [first]
    for item in runs.load_run_summaries(db, run_ids=ids[:WINDOW]):
        if not item["metrics"].get("gradient") or not frozen.subject(item) or _scope(item) != scope:
            continue
        detail = _detail(item)
        if detail["condition"] not in seen:
            rows.append(detail)
            seen.add(detail["condition"])
    # Datas de gravação e UUIDs não devem definir a prioridade sugerida.
    rows[1:] = sorted(rows[1:], key=lambda r: (r["strategy"], r["gradient"], r["condition"]))
    return dict(scope=scope, rows=rows, recent=recent, truncated=len(ids)>WINDOW)


def _cycles(owner, result):
    events = result.trajectory["records"]
    stats = result.trajectory["gradient_cycles"]
    entry = result.trajectory["order_policy"]
    extremes = statistics.observations(events)
    opens = [x for x in events if x["kind"] == "entry"]
    closes = [x for x in events if x["kind"] == "exit"]
    _require(len(opens) == len(closes) == len(stats) == len(result.trades))
    for seq, (a, b, row, trade) in enumerate(zip(opens, closes, stats, result.trades)):
        _require(a["cycle_seq"] == b["cycle_seq"] == seq and a["start_time"] <= b["available_at"])
        yield dict(owner=owner, seq=seq, start=a["start_time"], end=b["available_at"], net=trade.pnl,
                   risk=row["reserved_loss"], margin=row["reserved_margin"], lots=row["reserved_lots"],
                   peak=row["peak_positions"], additions=row["additions"], partials=row["partials"],
                   observed=statistics.detail(a, b, trade, row, extremes[seq], entry))


def _number(v):
    d = Decimal(str(v))
    _require(d.is_finite(), "Valor da carteira não finito.")
    return d


def project(rows, n, cash, cap_bp, check):
    """Aberturas empatadas usam a prioridade congelada e antecedem a liberação no mesmo horário."""
    initial = balance = high = _number(cash)
    _require(initial > 0)
    zero = Decimal(0)
    reserved = margin = volume = max_risk = max_volume = max_dd = zero
    known = True
    pending, log = [], []
    accepted = [[] for _ in range(n)]
    peak, blocked = 0, Counter()
    owners = [dict(cycles=0, blocked=0, wins=0, losses=0, partials=0, additions=0, peak=0,
                   net=zero) for _ in range(n)]

    def release(until=None):
        nonlocal balance, reserved, margin, volume, high, max_dd
        while pending and (until is None or pending[0][0] < until):
            when = pending[0][0]
            # Uma única marca para as liquidações simultâneas. A ordem de
            # apresentação dos Experts não altera o drawdown realizado.
            while pending and pending[0][0] == when:
                _, _, _, pnl, risk, required, lots = heappop(pending)
                reserved -= risk
                margin -= required
                volume -= lots
                balance += pnl
            high = max(high, balance)
            max_dd = max(max_dd, (high-balance)/high*100)

    for i, row in enumerate(sorted(rows, key=lambda r:(r["start"], r["owner"], r["seq"]))):
        if i % 256 == 0:
            check()
        release(row["start"])
        owner, seq = row["owner"], row["seq"]
        stats = owners[owner]
        risk, lots = _number(row["risk"]), _number(row["lots"])
        required = zero if row["margin"] is None else _number(row["margin"])
        _require(risk > 0 and required >= 0 and lots > 0)
        known &= row["margin"] is not None
        reason = None
        if balance <= 0 or reserved+risk > balance*cap_bp/10000:
            reason = "risk"
        elif margin+required+reserved+risk >= balance:
            reason = "margin"
        log.append([owner,seq,reason])
        if reason:
            stats["blocked"] += 1
            blocked[reason] += 1
            continue
        accepted[owner].append(row)
        net = _number(row["net"])
        heappush(pending, (row["end"],owner,seq,net,risk,required,lots))
        reserved += risk
        margin += required
        volume += lots
        max_risk = max(max_risk, reserved)
        max_volume = max(max_volume, volume)
        peak = max(peak, len(pending))
        stats["cycles"] += 1
        stats["net"] += net
        stats["wins"] += net > 0
        stats["losses"] += net < 0
        stats["peak"] = max(stats["peak"], row["peak"])
        for key in ("additions","partials"):
            stats[key] += row[key]
    release()
    _require(len(log)==len(rows) and owners and reserved == margin == volume == 0 and
             sum(s["net"] for s in owners)==balance-initial)
    return dict(cycles=sum(s["cycles"] for s in owners), peak_cycles=peak, reserved_peak=float(max_risk),
                lots_reserved_peak=float(max_volume), net=float(balance-initial), balance=float(balance),
                closed_drawdown_pct=float(max_dd), margin_known=bool(rows) and known,
                participants=[dict(s, net=float(s["net"]), statistics=statistics.summarize(c, initial))
                              for s, c in zip(owners, accepted)], blocked=dict(blocked),
                source_cycles=len(rows), selection=digest(log))


def _read(db, signature):
    with db.engine.connect() as conn:
        if not inspect(conn).has_table(_TABLE):
            raise ValueError("UltraPreset de pesquisa ausente.")
        item = conn.execute(text("SELECT payload FROM _gradient_research WHERE signature=:s"),
                            dict(s=signature)).scalar()
    _require(item, "UltraPreset de pesquisa ausente.")
    plan = json.loads(item)
    _require(plan.get("schema")==SCHEMA and digest(plan)==signature,
             "O conteúdo diverge da assinatura do UltraPreset de pesquisa.")
    return plan


def assemble(db, request, guard, progress):
    request = parse(request)
    saved = None
    if request["action"] == "ultra_research_verify":
        saved = _read(db, request["signature"])
        request = parse(saved["request"])
    items = request["members"]
    _require(not guard.limits.max_jobs or len(items) <= guard.limits.max_jobs,
             "O número de membros excede o limite de cálculos do lote.")
    routes, cycles, seen = [], [], set()
    scope = shared = None
    # Conferir todos os vínculos antes de criar qualquer revisão de pesquisa.
    source = runs.load_run_summaries(db, run_ids=[s["run_id"] for s in items])
    _require(len(source)==len(items), "Uma das execuções não existe nesta base.")
    expected = {s["run_id"]:s["subject"] for s in items}
    for row in source:
        _require(frozen.subject(row)==expected[row["run_id"]] and row["metrics"].get("gradient"),
                 "Confira o livro atual e selecione apenas Gradientes reproduzíveis.")
        _require(_scope(row)==_scope(source[0]), "As fontes, datas, custos ou capitais são diferentes.")
    _require(len({_detail(row)["condition"] for row in source})==len(source),
             "A mesma condição foi repetida. Alterar apenas o teto ou o risco não gera outro participante.")
    for i, selected in enumerate(items):
        guard.check()
        progress(f"Reproduzindo e conciliando Gradiente {i+1} de {len(items)}…")
        key = selected["run_id"]
        if saved is None:
            doc, trial, result = candidates.create(db, key, expected_subject=selected["subject"],
                                                  keep=True, shared=shared, check=guard.check)
        else:
            doc = candidates.get(db, run_id=key)
            _require(doc and doc["fingerprint"] == saved["routes"][i]["preset"])
            trial, result = candidates.verify(db, doc, run_id=key, keep=True, shared=shared, check=guard.check)
        _require(trial.subject == selected["subject"] and trial.adapter and
                 result.trajectory and result.trajectory.get("gradient"), "A revisão não é uma grade reproduzível.")
        here = _scope(trial.record)
        if i == 0:
            scope, shared = here, trial.snapshot
        _require(here == scope, "Use o mesmo ativo, timeframe, fonte, janela, capital, moeda e custos.")
        detail = _detail(trial.record)
        _require(detail["condition"] not in seen, "Não duplique a mesma composição por meio de outra execução.")
        seen.add(detail["condition"])
        routes.append(dict(detail, priority=i, preset=doc["fingerprint"], composition=doc["candidate"]["composition"],
                           candidate_revision=doc["candidate"]["revision"]))
        cycles.extend(_cycles(i, result))
        del trial, result
    report = project(cycles, len(items), scope["account"]["initial_equity"], request["cap_bp"], guard.check)
    plan = dict(schema=SCHEMA, scope=scope, request=request, routes=routes, report=report,
                replay="fixed_fills_full_cycle_reservation", activation_authorized=False,
                independent_test=False, economic_approval=False, research_only=True)
    signature = digest(plan)
    guard.check()
    if saved is not None:
        _require(signature == digest(saved), "A reprodução divergiu da carteira salva.")
    else:
        anchor = items[0]["run_id"]
        with store.transaction(db) as conn:
            conn.execute(text(_DDL))
            conn.execute(text("INSERT INTO _gradient_research(signature,anchor,payload,created_at) "
                              "VALUES(:s,:a,:p,:t) ON CONFLICT(signature) DO NOTHING"),
                         dict(s=signature,a=anchor,p=encoded(plan),t=store.now()))
        _require(encoded(_read(db,signature))==encoded(plan))
    from .gradient_demo import review
    return dict(signature=signature, verified=saved is not None, plan=plan, demo=review(plan))
