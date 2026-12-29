"""Janela do primeiro fill de cada ciclo. O servidor fornece o calendário."""
from ..experiments.schema import digest
from ..strategies.session_entry import SessionEntryPolicy

ALL = "all"
DAY = "weekdays_09_17"
POLICY = SessionEntryPolicy(start_minute=540, end_minute=1020, weekdays=31)


def filters(window):
    if window == ALL:
        return []
    if window != DAY:
        raise ValueError("Escolha entradas sem filtro ou das 09h às 17h do servidor em dias úteis.")
    return [dict(mode="session_v1", params=POLICY.to_dict())]


def verify(plan):
    """Confere também os presets individuais recuperados e os planos legados de 24 h."""
    window = plan.get("entry_window", ALL)
    expected = filters(window)
    if window == DAY and (plan.get("purpose") != "diagnostic_only" or
                          plan.get("shared", {}).get("rule") != "selected_only"):
        raise ValueError("O filtro de entrada exige um comparativo explícito do Ultra.")
    if plan.get("purpose") == "diagnostic_only":
        hours = list(range(9, 17) if expected else range(24))
        if (digest(plan.get("hours", list(range(24)))) != digest(hours) or
                any(digest(r.get("operations", {}).get("filters", [])) != digest(expected)
                    for r in plan["routes"])):
            raise ValueError("A janela de entrada diverge dos participantes da carteira.")
    return POLICY if expected else None
