"""Leitura conservadora das premissas registradas no próprio ensaio."""


def financial_status(metrics, source="backtest", *, planned=False):
    """Projeção para consulta, sem promover resultados nem reler o contrato atual."""
    evidence = metrics.get("financial_evidence")
    state = evidence.get("state") if isinstance(evidence, dict) else None
    if source != "backtest":
        code, label = "external", "Histórico · conferir a origem"
    elif metrics.get("spec_known") is False:
        code, label = "missing", "Não confiável · contrato ausente"
    elif state == "blocked":
        code, label = "blocked", "Não confiável · premissas bloqueadas"
    elif metrics.get("exploratory") is True or state == "exploratory":
        code, label = "exploratory", "Exploratório"
    elif (metrics.get("spec_known") is True and state == "documented"
          and metrics.get("exploratory") is False):
        code, label = ("exploratory", "Exploratório") if planned else (
            "documented", "Contrato documentado · consultar validação")
    else:
        code, label = "unknown", "Histórico · premissas não comprovadas"
    return {"code": code, "label": label, "limited": code != "documented"}


def displayed_returns(cells, latest):
    """Em empate, destaca a restrição mais forte entre os retornos exibidos."""
    from mt5_extracao.asset_table import profit_leaders
    result = {}
    order = ("missing", "blocked", "unknown", "external", "exploratory", "documented")
    for key, values in cells.items():
        _, leaders = profit_leaders(values)
        if not leaders:
            continue
        records = [latest[key][name] for name in leaders]
        statuses = [financial_status(r["metrics"], r["source"]) for r in records]
        result[key] = dict(min(statuses, key=lambda s: order.index(s["code"])),
                           runs=[dict(run_id=r["run_id"], robot=r["robot_key"]) for r in records])
    return result


def veto_count(metrics):
    values = metrics.get("entry_vetoes")
    if isinstance(values, dict) and all(type(v) is int and v >= 0 for v in values.values()):
        return sum(values.values())
    return None
