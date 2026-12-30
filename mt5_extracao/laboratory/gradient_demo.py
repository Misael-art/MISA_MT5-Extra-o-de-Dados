"""Vínculo explícito, reprodutível e íntegro entre revisão de pesquisa e diagnóstico isolado DEMO."""
from datetime import date
from decimal import Decimal

from sqlalchemy import text

from ..composition import base_composition, gradient_native, ultra_gradients as grids
from ..experiments import store
from ..experiments.schema import encoded, digest
from ..presets import ultra_gradient
from . import gradient_study, ultra_diagnostic
from .ultra_catalog import MARKET_NATIVE

_DDL = """CREATE TABLE IF NOT EXISTS _gradient_demo_links (
    attempt TEXT PRIMARY KEY, signature TEXT NOT NULL, receipt TEXT NOT NULL, payload TEXT NOT NULL
)"""


def parse(raw):
    fields = {"action","signature","day","acknowledge"}
    if "operational_contract" in raw:
        fields.add("operational_contract")
        if raw["operational_contract"] != gradient_native.CONTRACT:
            raise ValueError("Confira a versão dos métodos no Tester DEMO.")
    if (set(raw)!=fields or raw["action"]!="ultra_research_tester"
            or raw["acknowledge"] is not True or not gradient_study._token(raw["signature"])
            or type(raw["day"]) is not str):
        raise ValueError("Confirme a revisão completa, o dia e a sessão exclusiva no Tester DEMO.")
    try:
        day = date.fromisoformat(raw["day"])
        if day.isoformat() != raw["day"]:
            raise ValueError
    except ValueError:
        raise ValueError("Escolha uma data válida em AAAA-MM-DD para o diagnóstico.") from None
    return dict(raw)


def _risk(data):
    pct = Decimal(str(data["sizing"]["params"]["risk_fraction"])) * 10000
    if not 1 <= pct <= 50 or int(pct)!=pct:
        raise ValueError("Risco por grade deve ser múltiplo de 0,01% até 0,5% no Tester DEMO.")
    return int(pct)


def _baseline(route, scope, *, operational=False):
    data = route["composition"]
    grid = grids.validate(data["bar_policy"]["gradient"])
    if route["strategy"] not in MARKET_NATIVE:
        raise ValueError("Expert fora do catálogo do Ultra no Tester.")
    if data["bar_policy"]["max_lots"]:
        raise ValueError("Há um teto de lote adicional sem equivalente no Tester.")
    _risk(data)
    default = base_composition(route["strategy"],symbol=scope["symbol"],timeframe=scope["timeframe"],
                               risk_fraction=data["sizing"]["params"]["risk_fraction"],gradient=grid).to_dict()
    if operational:
        profile = gradient_native.extract(data)
        default.update({k:profile[k] for k in gradient_native.SLOTS})
    mismatch = [label for key,label in (
        ("strategy","parâmetros da estratégia"),("context","série"),("sizing","dimensionamento"),
        ("orientation","sentido"),("filters","filtros"),("entry","entrada"),
        ("profit_exit","saída"),("protection","proteção"),("partial_exit_plan","parcial"),
        ("conditional_policy","prazo"),("bar_policy","grade"),("execution_order","precedência"))
        if data[key]!=default[key]]
    if mismatch:
        raise ValueError("Falta correspondência nativa para " + ", ".join(mismatch) + ".")
    return grid


def review(plan, *, operational=False):
    """Triagem local. A conferência dos binários e da conta é obrigatória no passe."""
    scope, routes = plan["scope"], plan["routes"]
    issues = []
    if scope["symbol"] not in ("EURUSD","GBPUSD") or scope["timeframe"] not in ultra_diagnostic.PERIODS:
        issues.append("Série fora dos ativos e períodos do diagnóstico de ticks DEMO.")
    if plan["request"]["cap_bp"] != 100:
        issues.append("O diagnóstico nativo usa teto de 1% para toda a carteira.")
    if len({r["strategy"] for r in routes}) < 2:
        issues.append("Selecione dois ou mais Experts diferentes para o passe conjunto no Tester.")
    for row in routes:
        try:
            _baseline(row, scope, operational=operational)
        except ValueError as exc:
            issues.append(f"{row['strategy']} · {row['gradient']} · {exc}")
    return dict(issues=issues, allowed=not issues, activation_authorized=False)


def offer(plan):
    original = review(plan)
    if original["allowed"]:
        return original
    upgraded = review(plan, operational=True)
    if not upgraded["allowed"]:
        return upgraded
    return dict(upgraded, operational_contract=gradient_native.CONTRACT)


def selection(plan, owners, *, operational=False):
    """Assina cada extensão sobre o Expert instalado, com o risco e a prioridade originais."""
    baselines = {r["strategy"]:r for r in owners}
    if len(baselines)!=len(owners) or set(baselines)!={r["strategy"] for r in plan["routes"]}:
        raise ValueError("O catálogo do diagnóstico não cobre exatamente os Experts da pesquisa.")
    result = {}
    for i,route in enumerate(plan["routes"]):
        row = baselines[route["strategy"]]
        data = route["composition"]
        grid = _baseline(route, plan["scope"], operational=operational)
        simple = base_composition(route["strategy"], **data["context"], risk_fraction=.005).to_dict()
        operations = {k:v for k,v in simple.items()
                      if k not in ("composition_schema_version","strategy","context","orientation","sizing")}
        if (route["priority"]!=i or row["symbol"]!=data["context"]["symbol"]
                or row["source"]!=row["timeframe"] or row["timeframe"]!=data["context"]["timeframe"]
                or row["parameters"]!=data["strategy"]["params"] or row["orientation"]!=data["orientation"]
                or row["operations"]!=operations):
            raise ValueError("O Expert instalado diverge do sinal, da fonte ou das regras congeladas.")
        rules = gradient_native.extract(data) if operational else None
        preset = ultra_gradient.freeze(row, grid, _risk(data), revision=route["candidate_revision"], operational=rules)
        result.setdefault(row["strategy"],[]).append(dict(priority=i, preset=preset))
    return result


def link(db, plan, state, receipt, desired, cell):
    """Recibo cruzado. Uma divergência não é autorização para tentar uma grade reduzida."""
    policy = receipt["preset"]["policy"]
    if (state["receipt"]!=digest(receipt) or state["attempt"]!=receipt["attempt"]
            or receipt["status"]!=ultra_diagnostic.PURPOSE or policy["purpose"]!=receipt["status"]
            or policy["plan_sha256"] != digest({k:v for k,v in policy.items() if k!="plan_sha256"})
            or state["plan"] != policy["plan_sha256"]
            or any(obj.get(flag) is not False for obj in (receipt, policy, plan)
                   for flag in ("activation_authorized", "economic_approval"))
            or len(policy["routes"])!=len(plan["routes"]) or policy["timeframe"]!=cell["timeframe"]
            or policy["symbol"]!=cell["symbol"] or policy["start_msc"]!=cell["start"]
            or policy["end_msc"]!=cell["end"]):
        raise ValueError("A origem ou a cobertura do diagnóstico não confere com o pedido.")
    bindings = []
    expected = {v["priority"]:v["preset"] for group in desired.values() for v in group}
    for i,(route, original) in enumerate(zip(policy["routes"], plan["routes"])):
        ultra_gradient.check(route)
        if (route["priority"]!=i or route["strategy"]!=original["strategy"]
                or encoded(route.get("gradient_preset"))!=encoded(expected[i])):
            raise ValueError("Divergência no Gradiente, no risco ou na ordem das revisões no Tester.")
        bindings.append(dict(priority=i, research=original["preset"], native=expected[i]["signature"]))
    proof = dict(schema="mt5x-gradient-demo-link/1",signature=digest(plan),attempt=state["attempt"],
                 receipt=state["receipt"], participants=bindings, cell=cell, activation_authorized=False,
                 economic_approval=False, status="diagnostic_only")
    with store.transaction(db) as conn:
        conn.execute(text(_DDL))
        conn.execute(text("INSERT INTO _gradient_demo_links(attempt,signature,receipt,payload) "
                          "VALUES(:a,:s,:r,:p) ON CONFLICT(attempt) DO NOTHING"),
                     dict(a=proof["attempt"],s=proof["signature"],r=proof["receipt"],p=encoded(proof)))
        row = conn.execute(text("SELECT signature,receipt,payload FROM _gradient_demo_links WHERE attempt=:a"),
                           dict(a=proof["attempt"])).one()
        if tuple(row)!=(proof["signature"],proof["receipt"],encoded(proof)):
            raise ValueError("Tentativa já vinculada a outra revisão.")
    return proof


def execute(ctx, robots, request, guard, progress, *, only_missing=False):
    from ..robots import ultra_market_runner, ultra_attempts
    from . import ultra_history
    parse(request)
    replay = dict(action="ultra_research_verify",signature=request["signature"])
    plan = gradient_study.assemble(ctx.db,replay,guard,progress)["plan"]
    operational = "operational_contract" in request
    status = review(plan, operational=operational)
    if status["issues"]:
        raise ValueError(" ".join(status["issues"]))
    n = len(plan["routes"])
    if guard.limits.max_jobs and guard.limits.max_jobs < 2*n+2:
        raise ValueError("Orçamento insuficiente para reprodução e conferência conjunta no Tester.")
    scope = plan["scope"]
    cell, = ultra_diagnostic.matrix([scope["symbol"]],[scope["timeframe"]],[request["day"]])
    progress("Conferindo o contrato DEMO e a fita local para o dia escolhido…")
    observed = ctx.gateway.diagnostic_observation(cell["symbol"])
    window = ultra_history.local_window(ctx.db,observed,cell["symbol"],cell["start"],cell["end"],guard.check)
    owners = ultra_diagnostic._owners(robots,cell["symbol"],cell["timeframe"],window,
                                     observed["contract"]["current"]["digits"], {r["strategy"] for r in plan["routes"]})
    desired = selection(plan, owners, operational=operational)
    guard.check()
    outcome = ultra_market_runner.diagnostic(ctx,robots,window,n,acknowledge=request["acknowledge"],
              guard=guard,progress=progress,gradients=desired,selected_only=True,only_missing=only_missing,timeframe=cell["timeframe"])
    state = ultra_attempts.read(ctx.db,outcome["attempt"])
    receipt = ultra_attempts.evidence(ctx.db,ctx.config,state)
    return dict(outcome, research=link(ctx.db,plan,state,receipt,desired,cell))
