"""Pedidos sem caminhos, ajustes de parâmetros ou autorização para operar."""
import re

from mt5_extracao.composition import ultra
from mt5_extracao.robots import store as runs
from mt5_extracao.experiments import forward
from mt5_extracao.laboratory import champion_portfolio as portfolio
from . import presets
from .studies import StudyError


def _token(v, size=64):
    return isinstance(v, str) and re.fullmatch(f"[a-f0-9]{{{size}}}", v)


def parse(body, *, native=False):
    if native and body.get("action")=="ultra_research_tester":
        from ..laboratory import gradient_demo
        try:
            return gradient_demo.parse(body)
        except (ValueError, TypeError, OverflowError) as error:
            raise StudyError("parametro_invalido",str(error)) from None
    if native and body.get("action")=="ultra_gradient":
        from . import ultra_gradient
        try:
            return ultra_gradient.parse(body)
        except (TypeError,ValueError,OverflowError) as error:
            raise StudyError("parametro_invalido",str(error)) from None
    if native or body.get("action")=="ultra_recover":
        keys={"action","attempt","signature"}
        if (native and (body.get("action")!="ultra_tester" or body.get("acknowledge") is not True)
                or not _token(body.get("attempt"),32) or not _token(body.get("signature"))
                or set(body)!=(keys|{"acknowledge"} if native else keys)):
            raise StudyError("parametro_invalido", "Confirme a tentativa exata e o contexto exclusivo do Tester DEMO.")
        return dict(body)
    if body.get("action") == "ultra_reserve":
        from ..laboratory import ultra_forward
        try:
            if set(body)-{"next_end"} != {"action","plan","start","end"} or not _token(body["plan"]):
                raise ValueError
            ultra_forward.window(body["start"],body["end"])
            if "next_end" in body:
                ultra_forward.window(body["end"],body["next_end"])
        except (TypeError,ValueError):
            raise StudyError("parametro_invalido","Informe uma janela futura de 30 a 730 dias com fim exclusivo.") from None
        return dict(body)
    if body.get("action") == "ultra_assess":
        if set(body) != {"action","attempt"} or not _token(body["attempt"],32):
            raise StudyError("parametro_invalido","Confira a tentativa de validação.")
        return dict(body)
    if body.get("action") == "ultra_auto":
        cap = body.get("cap_pct")
        if type(cap) not in (int, float) or not 0 < cap <= 1:
            raise StudyError("parametro_invalido", "Confira o teto da carteira.")
        parse(dict({k:v for k,v in body.items() if k != "cap_pct"}, action="ultra_catalogue"))
        return dict(body, cap_pct=float(cap))
    if body.get("action") == "ultra_grouped":
        if (set(body) != {"action","catalogue","cap_pct"} or not _token(body.get("catalogue")) or
                type(body.get("cap_pct")) not in (int,float) or not 0 < body["cap_pct"] <= 1):
            raise StudyError("parametro_invalido", "Confira o catálogo e o teto do estudo conjunto.")
        return dict(body, cap_pct=float(body["cap_pct"]))
    if body.get("action") == "ultra_catalogue":
        if (set(body) != {"action","run_id","signature","roster"} or not _token(body["run_id"],32) or
                not _token(body["signature"]) or not _token(body["roster"])):
            raise StudyError("parametro_invalido", "Confira a assinatura da grade e das revisões disponíveis.")
        return dict(body)
    if body.get("action") in ("ultra_replay","ultra_optimize","ultra_analysis","ultra_verify","ultra_prepare"):
        if set(body) != {"action","plan"} or not _token(body["plan"]):
            raise StudyError("parametro_invalido", "Escolha o plano congelado.")
        return dict(body)
    fields = {"action", "run_id", "signature", "cap_pct", "participants"}
    if (set(body) != fields or body["action"] != "ultra_compose" or not _token(body["run_id"], 32)
            or not _token(body["signature"]) or type(body["cap_pct"]) not in (float, int)
            or not 0 < body["cap_pct"] <= 1 or not isinstance(body["participants"], list)
            or not 2 <= len(body["participants"]) <= ultra.MAX_OWNERS):
        raise StudyError("parametro_invalido", "Escolha duas ou mais revisões e um teto de risco de até 1%.")
    keys = set()
    for row in body["participants"]:
        if (not isinstance(row, dict) or set(row) != {"run","candidate","comparison","package"} or
                not _token(row["run"], 32) or row["run"] in keys or
                not all(_token(row[k]) for k in ("candidate","comparison","package"))):
            raise StudyError("parametro_invalido", "Revise as execuções e os pacotes de origem. Remova repetições.")
        keys.add(row["run"])
    return dict(body, cap_pct=float(body["cap_pct"]))


def options(db, key):
    rows = runs.load_run_summaries(db, run_id=key)
    if not rows:
        raise StudyError("ausente", "Abra o livro da hipótese de origem.", 404)
    try:
        result = portfolio.options(db, key)
        protocol = forward._scope(rows[0])
        from ..robots.saved_evidence import financial_status
        terms = financial_status(rows[0]["metrics"],rows[0]["source"])
        return dict(result, saved=portfolio.recent(db, protocol), financial=terms,
                    available=sum(1 for r in result["items"] if r["ready"]))
    except ValueError as exc:
        raise StudyError("carteira_incompativel", str(exc), 409) from exc


def document(db, ident, download):
    try:
        body = portfolio.read(db, ident, include_catalogue=True)
        return body if download else portfolio.summary(body)
    except ValueError as exc:
        raise StudyError("carteira_incompativel", str(exc), 409) from exc


def execute(ctx, request, *, guard, progress):
    robots = presets._catalog(ctx.config, ctx.db)
    if request["action"] == "ultra_research_tester":
        from ..laboratory import gradient_demo
        return gradient_demo.execute(ctx, robots, request, guard, progress)
    if request["action"] == "ultra_gradient":
        from . import ultra_gradient
        return ultra_gradient.execute(ctx,robots,request,guard,progress)
    if request["action"] == "ultra_replay":
        from ..laboratory import ultra_replay
        return ultra_replay.verify(ctx.db, ctx.config, request["plan"], guard.check)
    if request["action"] in ("ultra_reserve", "ultra_assess"):
        from ..laboratory import ultra_forward
        if request["action"] == "ultra_assess":
            return ultra_forward.assess(ctx.db, ctx.config, request["attempt"], guard.check)
        plan = portfolio.reproduce(ctx.db, robots, request["plan"], guard=guard, progress=progress)
        return ultra_forward.register(ctx.db, plan, request["start"], request["end"], next_end=request.get("next_end"))
    if request["action"] == "ultra_optimize":
        from ..laboratory import ultra_analysis
        return ultra_analysis.optimize(ctx.db, robots, request["plan"], guard, progress)
    if request["action"] == "ultra_analysis":
        from ..laboratory import ultra_analysis
        return ultra_analysis.analyze(ctx.db, robots, request["plan"], guard, progress)
    if request["action"] == "ultra_auto":
        return _automatic(ctx, robots, request, guard, progress)
    if request["action"] in ("ultra_prepare","ultra_tester","ultra_recover"):
        from ..robots import ultra_market_runner
        try:
            result=ultra_market_runner.evaluate(ctx,robots,request,guard=guard,progress=progress)
            if request["action"]!="ultra_prepare" and result.get("state")=="verified":
                from ..laboratory import ultra_screening
                progress("Conferindo repetição e reserva prospectiva da carteira…")
                return dict(result,screening=ultra_screening.automatic(ctx.db,ctx.config,result,guard.check))
            return result
        except (OSError,RuntimeError) as exc:
            from ..robots import budget
            from .validation import Cancelled
            if isinstance(exc,(budget.Interrupted,Cancelled)):
                raise
            raise StudyError("tester_indisponivel",
                             "Não foi possível concluir a sessão. Confira o histórico e os arquivos do perfil privado.",
                             409) from exc
    if request["action"] == "ultra_verify":
        plan = portfolio.reproduce(ctx.db, robots, request["plan"], guard=guard, progress=progress,
                                   include_catalogue=True)
    else:
        plan = portfolio.compose(ctx.db, robots, request, guard=guard, progress=progress)
        guard.check()
        portfolio.save(ctx.db, plan)
    return dict(portfolio.summary(plan), verified=request["action"] == "ultra_verify")


def attempts(db,key):
    from ..robots import ultra_attempts
    from ..laboratory import ultra_market
    try:
        plan=portfolio.read(db,key)
        history=ultra_attempts.recent(db,key)
        from ..laboratory import ultra_forward
        monitoring=ultra_forward.monitor(db,plan,history)
    except ValueError as exc:
        raise StudyError("carteira_incompativel",str(exc),409) from exc
    try:
        estimate=ultra_market.estimate(db,plan)
        warning=None
    except ValueError as exc:
        estimate,warning=None,str(exc)
    return dict(attempts=history,monitoring=monitoring,estimate=estimate,warning=warning,activation_authorized=False)


def download(config,db,key,kind):
    from ..robots import ultra_attempts
    from ..laboratory.ultra_market import _sha
    from ..experiments.schema import encoded
    try:
        item=ultra_attempts.read(db,key)
        if kind=="receipt":
            return encoded(ultra_attempts.evidence(db,config,item)).encode("utf-8")
        if kind!="package" or not item.get("package"):
            raise ValueError("A tentativa ainda não tem um pacote gerado.")
        path=ultra_attempts.folder(db,config,item)/"Ultra.json"
        if not path.is_file() or path.is_symlink() or path.stat().st_size>8388608 or _sha(path)!=item["package"]:
            raise ValueError("O arquivo da tentativa mudou. Preserve a revisão anterior.")
        data=path.read_bytes()
        from hashlib import sha256
        ultra_attempts.require(sha256(data).hexdigest()==item["package"])
        return data
    except OSError as exc:
        raise StudyError("arquivo_ausente","Arquivo da tentativa indisponível no perfil privado.",409) from exc
    except ValueError as exc:
        raise StudyError("carteira_incompativel",str(exc),409) from exc


def _prepare_member(ctx, robots, run, guard, progress):
    from . import candidate_view
    from ..experiments.schema import encoded
    from ..presets import candidates, STRATEGY_EXPERT

    doc = candidates.create(ctx.db, run, check=guard.check)
    if not candidates.reimport_receipt(ctx.db, doc):
        raw = encoded(doc)
        if len(raw.encode("utf-8")) > candidate_view.MAX_BYTES:
            raise ValueError("Revisão maior que o limite de reimportação.")
        candidates.reimport(ctx.db, candidate_view.read_document(raw), run_id=run, check=guard.check)
    key = STRATEGY_EXPERT.get(doc["candidate"]["family"]["robot"].removeprefix("python:"))
    found = [r for r in robots if r.key == key]
    if len(found) != 1:
        raise ValueError("Confira o Expert de origem na biblioteca.")
    package = candidates.native(doc, found[0])
    for action in ("parity", "save_qualified"):
        body = dict(action=action, run_id=run, robot=key, package=package.package_hash,
                    fingerprint=doc["fingerprint"])
        candidate_view.execute(ctx, candidate_view.parse(body), guard=guard, progress=progress, check=guard.check)


def _automatic(ctx, robots, request, guard, progress):
    """Retomável por revisão. Nenhuma chamada inicia terminal ou aprova nova janela."""
    from ..composition import ultra_groups
    from ..robots.operational import MAX_VARIANTS

    db, key = ctx.db, request["run_id"]
    state, members = portfolio._cohort(db, key)
    if state["group"]["signature"] != request["signature"] or not 2 <= len(members) <= MAX_VARIANTS:
        raise ValueError("Confira a seleção e as três etapas da grade.")
    before = portfolio.options(db, key)
    if request["roster"] != before["roster"]:
        raise ValueError("As revisões mudaram. Atualize a seleção.")
    missing = [r["run"] for r in before["items"] if not r["ready"]]
    required = 4*len(missing) + 2*len(members) + min(ultra.MAX_OWNERS, len(members)) + 1
    if guard.limits.max_jobs and required > guard.limits.max_jobs:
        raise ValueError(f"Reserve orçamento para até {required} verificações.")
    pending = []
    for index, run in enumerate(missing):
        guard.check()
        progress(f"Conferindo preset {index+1} de {len(missing)}…")
        try:
            _prepare_member(ctx, robots, run, guard, progress)
        except ValueError as exc:
            pending.append(dict(run=run, reason=str(exc)))
    guard.check()
    after = portfolio.options(db, key)
    if pending or len(portfolio._roster(after["items"])) != len(members):
        return dict(pending=pending, incomplete=True, activation_authorized=False, economic_approval=False)
    source = dict(action="ultra_catalogue", run_id=key, signature=request["signature"], roster=after["roster"])
    archive = portfolio.compose(db, robots, source, guard=guard, progress=progress)
    guard.check()
    ident = portfolio.save(db, archive)
    cap = request["cap_pct"]
    if ultra_groups.shared(archive["routes"]):
        body = dict(action="ultra_grouped", catalogue=ident, cap_pct=cap)
    else:
        body = dict(action="ultra_compose", run_id=key, signature=request["signature"],
                    participants=portfolio._roster(after["items"]), cap_pct=cap)
    plan = portfolio.compose(db, robots, parse(body), guard=guard, progress=progress)
    guard.check()
    portfolio.save(db, plan)
    return dict(portfolio.summary(plan), catalogue=ident)
