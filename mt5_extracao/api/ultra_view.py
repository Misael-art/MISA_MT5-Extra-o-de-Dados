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
    if native or body.get("action")=="ultra_recover":
        keys={"action","attempt","signature"}
        if (native and (body.get("action")!="ultra_tester" or body.get("acknowledge") is not True)
                or not _token(body.get("attempt"),32) or not _token(body.get("signature"))
                or set(body)!=(keys|{"acknowledge"} if native else keys)):
            raise StudyError("parametro_invalido", "Confirme a tentativa exata e o contexto exclusivo do Tester DEMO.")
        return dict(body)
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
    if body.get("action") in ("ultra_verify","ultra_prepare"):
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
        return dict(result, saved=portfolio.recent(db, protocol))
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
    if request["action"] in ("ultra_prepare","ultra_tester","ultra_recover"):
        from ..robots import ultra_market_runner
        try:
            return ultra_market_runner.evaluate(ctx,robots,request,guard=guard,progress=progress)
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
    except ValueError as exc:
        raise StudyError("carteira_incompativel",str(exc),409) from exc
    try:
        estimate=ultra_market.estimate(db,plan)
        warning=None
    except ValueError as exc:
        estimate,warning=None,str(exc)
    return dict(attempts=history,estimate=estimate,warning=warning,activation_authorized=False)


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
