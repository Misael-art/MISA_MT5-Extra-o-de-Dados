"""Ações explícitas sobre uma referência salva, sempre pelo executor de validação existente."""
import re

from .studies import StudyError


def parse(body):
    action = body.get("action")
    if action == "forward":
        if (set(body) != {"action", "step", "run_id", "protocol_id", "acknowledge"} or
                body["step"] not in ("select", "confirm", "holdout") or body["acknowledge"] is not True or
                any(not isinstance(body[k], str) or not re.fullmatch(r"[a-f0-9]{32,64}", body[k])
                    for k in ("protocol_id", "run_id"))):
            raise StudyError("parametro_invalido", "Confirme a etapa e a referência do protocolo.")
        return dict(body)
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
        if request["action"] == "forward":
            from mt5_extracao.experiments import forward
            progress("Conferindo a seleção e as janelas registradas…")
            return forward.evaluate(ctx.db, ctx.config, request["run_id"], request["protocol_id"],
                                    request["step"], guard=guard)
        if request["action"] == "diagnose":
            if guard.limits.max_jobs == 1:
                raise ValueError("A reprodução e o cenário adverso exigem orçamento para dois cálculos.")
            progress("Conferindo livro e curvas e recalculando com custos adversos…")
            return run_validation.diagnose(ctx.db, ctx.config, request["run_id"], check=guard.check)
        from . import candidate_view
        return candidate_view.execute(ctx, request, guard=guard, progress=progress, check=check)
    except budget.Interrupted as error:
        raise StudyError("orcamento_esgotado", str(error), 409) from error
