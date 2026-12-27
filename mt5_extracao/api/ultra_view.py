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


def parse(body):
    if body.get("action") == "ultra_verify":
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
        body = portfolio.read(db, ident)
        return body if download else portfolio.summary(body)
    except ValueError as exc:
        raise StudyError("carteira_incompativel", str(exc), 409) from exc


def execute(ctx, request, *, guard, progress):
    robots = presets._catalog(ctx.config, ctx.db)
    if request["action"] == "ultra_verify":
        plan = portfolio.reproduce(ctx.db, robots, request["plan"], guard=guard, progress=progress)
    else:
        plan = portfolio.compose(ctx.db, robots, request, guard=guard, progress=progress)
        guard.check()
        portfolio.save(ctx.db, plan)
    return dict(portfolio.summary(plan), verified=request["action"] == "ultra_verify")
