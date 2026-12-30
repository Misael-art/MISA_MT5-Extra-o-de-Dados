"""Ações explícitas sobre uma referência salva, sempre pelo executor de validação existente."""
import re

from .studies import StudyError


ULTRA_ACTIONS = ("ultra_replay", "ultra_reserve", "ultra_assess", "ultra_optimize", "ultra_analysis",
                 "ultra_auto", "ultra_compose", "ultra_verify", "ultra_prepare", "ultra_recover",
                 "ultra_catalogue", "ultra_grouped")


def parse(body):
    action = body.get("action")
    if action == "forward":
        fields = {"action", "step", "run_id", "protocol_id", "acknowledge"}
        if "members" in body:
            from mt5_extracao.robots.operational import MAX_VARIANTS
            values = body["members"]
            if (body.get("step") != "select" or not isinstance(values, list) or
                    not 1 <= len(values) < MAX_VARIANTS or
                    any(not isinstance(k, str) or not re.fullmatch("[a-f0-9]{32,64}", k) for k in values) or
                    len(values) != len(set(values)) or body.get("run_id") in values):
                raise StudyError("parametro_invalido", "Escolha somente outras hipóteses da mesma procura.")
            fields.add("members")
        if "group" in body:
            if (body.get("step") not in ("confirm", "holdout") or not isinstance(body["group"], str)
                    or not re.fullmatch("[a-f0-9]{64}", body["group"])):
                raise StudyError("parametro_invalido", "Consulte a assinatura atual do grupo.")
            fields.add("group")
        if (set(body) != fields or
                body["step"] not in ("select", "confirm", "holdout") or body["acknowledge"] is not True or
                any(not isinstance(body[k], str) or not re.fullmatch(r"[a-f0-9]{32,64}", body[k])
                    for k in ("protocol_id", "run_id"))):
            raise StudyError("parametro_invalido", "Confirme a etapa e a referência do protocolo.")
        return dict(body)
    if action in ("ultra_research", "ultra_research_verify"):
        from ..laboratory import gradient_study
        try:
            return gradient_study.parse(body)
        except ValueError as error:
            raise StudyError("parametro_invalido", str(error)) from None
    if action in ULTRA_ACTIONS:
        from .ultra_view import parse as ultra_request
        return ultra_request(body)
    from .candidate_view import ACTIONS, parse as candidate_request
    if action in ACTIONS:
        return candidate_request(body)
    if action not in ("register_strategy", "diagnose"):
        raise StudyError("parametro_invalido", "Escolha uma ação de validação existente.")
    field = "individual_id" if action == "register_strategy" else "run_id"
    if set(body) != {"action", field} or not isinstance(body[field], str) or not re.fullmatch(
            r"[a-zA-Z0-9_-]{1,80}", body[field]):
        raise StudyError("parametro_invalido", "Referência de ensaio inválida.")
    return dict(body)


def execute(ctx, request, *, check, progress):
    from mt5_extracao.robots import budget
    from mt5_extracao.experiments import run_validation
    try:
        check()
        if request["action"] == "register_strategy":
            from .individual import register_strategy
            progress("Reproduzindo a execução individual para registrar no livro…")
            return register_strategy(ctx.db, ctx.config, request["individual_id"], check=check)
        guard = budget.Budget(ctx.db, ctx.config, check_cancel=check)
        guard.check()
        if request["action"] == "comparison_pending":
            from .comparison_native import execute
            return execute(ctx, request, guard=guard, progress=progress, check=check)
        if request["action"] == "forward":
            from mt5_extracao.experiments import forward
            progress("Conferindo a seleção e as janelas registradas…")
            if "group" in request or "members" in request:
                from mt5_extracao.experiments import forward_group
                return forward_group.evaluate(ctx.db, request, guard=guard, progress=progress)
            return forward.evaluate(ctx.db, ctx.config, request["run_id"], request["protocol_id"],
                                    request["step"], guard=guard)
        if request["action"] in ("ultra_research", "ultra_research_verify"):
            from ..laboratory import gradient_study
            return gradient_study.assemble(ctx.db, request, guard, progress)
        if request["action"] in (*ULTRA_ACTIONS, "ultra_tester", "ultra_gradient", "ultra_research_tester"):
            from .ultra_view import execute as compose
            return compose(ctx, request, guard=guard, progress=progress)
        if request["action"] == "diagnose":
            if guard.limits.max_jobs == 1:
                raise ValueError("A reprodução e o cenário adverso exigem orçamento para dois cálculos.")
            progress("Conferindo livro e curvas e recalculando com custos adversos…")
            return run_validation.diagnose(ctx.db, ctx.config, request["run_id"], check=guard.check)
        from . import candidate_view
        return candidate_view.execute(ctx, request, guard=guard, progress=progress, check=check)
    except budget.Interrupted as error:
        raise StudyError("orcamento_esgotado", str(error), 409) from error
