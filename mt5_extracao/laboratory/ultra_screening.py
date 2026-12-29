"""Triagem do diagnóstico e avaliação automática de reservas reais do livro de pesquisa."""
from ..strategies.session_statistics import Protocol


def screen(report):
    """Uma atribuição diária nunca substitui a validação prospectiva conjunta."""
    if (report["economic_approval"] is not False or report["activation_authorized"] is not False
            or report["estimated"] is not True):
        raise ValueError("A triagem diária aceita apenas um diagnóstico sem aprovação.")
    policy=Protocol()
    for row in report["rows"]:
        if not row["cycles"]:
            status="sem amostra"
        elif row["net"]<=0:
            status="líquido não positivo"
        elif row["stressed"]<=0:
            status="sensível a custos"
        elif row["cycles"]<policy.min_trades:
            status="amostra curta"
        elif row["gross_win"] < -row["gross_loss"]*policy.min_pf:
            status="fator insuficiente"
        elif row["dd"]>report["deposit"]*policy.max_drawdown:
            status="queda excessiva"
        else:
            status="exige validação futura"
        row["screen"]=status
    report["screening"]=dict(min_cycles=policy.min_trades,min_pf=policy.min_pf,
                            max_drawdown=policy.max_drawdown,min_sessions=policy.min_sessions,
                            days=1,estimated=True,economic_approval=False,activation_authorized=False)
    return report


def automatic(db, config, summary, check):
    """Uma falha da avaliação posterior não altera o recibo de um passe já concluído."""
    from . import ultra_forward
    status=dict(state="pendente",economic_approval=False,activation_authorized=False)
    if summary["state"]!="verified":
        return status
    try:
        evaluation=ultra_forward.assess(db,config,summary["attempt"],check)
    except ValueError as error:
        return dict(status,reason=str(error)[:250])
    return dict(status,state="avaliada",passed=evaluation["passed"],
                adverse=evaluation["adverse"]["passed"],reservation=evaluation["reservation"])
