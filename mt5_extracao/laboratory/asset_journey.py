"""Jornada do ativo: dados → teste amplo → resultados → decisão, lida das fontes que já existem.

Nada aqui calcula resultado novo: o estado vem da base (séries), da matriz ou campanha de Minha base
(checkpoint) e das visões de presets do Laboratório (`campaign_presets`). Só leitura.
"""
from collections import Counter

from ..robots import campaign, campaign_matrix
from . import campaign_presets, champion_portfolio

MATRIX = "matrix:"
DONE, CURRENT, BLOCKED = "feito", "agora", "aguardando"


def _source(db, symbol):
    """A matriz mais recente com o ativo; sem matriz, a campanha mais recente dele."""
    for row in campaign_matrix.recent(db):
        manifest = campaign_matrix.load(db, row["matrix_id"])
        if symbol in manifest.get("symbols", ()):
            return dict(kind="matrix", id=row["matrix_id"], manifest=manifest)
    rows = campaign.recent(db, symbol=symbol)
    return dict(kind="campaign", id=rows[0]["batch_id"], manifest=None) if rows else None


def _coverage(db, config, source, robots):
    if source["kind"] == "matrix":
        if not campaign_matrix.batch_ids(source["manifest"]):
            planned = source["manifest"]["planned"]
            return dict(planned=planned, done=0, reused=0, failed=0, ineligible=0, pending=planned, prepared=False)
        state = campaign_matrix.status(db, config, source["id"], robots, None, offline=True)
        counts = Counter(state["counts"])
        return dict(planned=state["planned"], done=counts[campaign_matrix.COMPLETED] + counts[campaign_matrix.REUSED],
                    reused=counts[campaign_matrix.REUSED], failed=counts[campaign_matrix.FAILED],
                    ineligible=counts[campaign_matrix.INELIGIBLE],
                    pending=counts[campaign_matrix.PENDING] + counts[campaign_matrix.FAILED], prepared=True)
    return None


def _member(item):
    return dict(run_id=item["run_id"], robot=item["robot"], timeframe=item["timeframe"],
                preset=item["preset"], configuration=item["configuration"],
                full=item["full"], holdout=item["metrics"]["holdout"], validation=item["metrics"]["validation"])


def summary(db, config, symbol, series, robots=()):
    """Estado dos quatro passos para um ativo. `series` são as séries de Minha base desse ativo."""
    rows = sum(int(item.get("rows") or 0) for item in series)
    data = dict(state=DONE if rows else CURRENT, series=[dict(timeframe=item["timeframe"], rows=item.get("rows", 0))
                                                         for item in series], rows=rows)
    result = dict(symbol=symbol, data=data, test=dict(state=BLOCKED), results=dict(state=BLOCKED),
                  decision=dict(state=BLOCKED))
    if not rows:
        return result
    source = _source(db, symbol)
    if source is None:
        result["test"] = dict(state=CURRENT, source=None)
        return result
    coverage = _coverage(db, config, source, robots)
    reference = f"{MATRIX}{source['id']}" if source["kind"] == "matrix" else source["id"]
    try:
        report = (campaign_presets.build_matrix(db, config, source["id"], symbol) if source["kind"] == "matrix"
                  else campaign_presets.build(db, config, source["id"], symbol))
    except ValueError as error:
        result["test"] = dict(state=CURRENT, source=reference, kind=source["kind"], coverage=coverage, note=str(error))
        return result
    if coverage is None:
        counts = Counter(report["coverage"])
        coverage = dict(planned=report["planned"], done=counts["concluído"], reused=counts["reaproveitado"],
                        failed=counts["failed"], ineligible=counts["bloqueado"],
                        pending=report["planned"] - counts["concluído"] - counts["bloqueado"], prepared=True)
    complete = coverage["done"] + coverage["ineligible"] >= coverage["planned"]
    result["test"] = dict(state=DONE if complete else CURRENT, source=reference, kind=source["kind"], coverage=coverage)
    group = report["groups"][0] if report["groups"] else None
    if group is None:
        result["results"] = dict(state=BLOCKED, source=reference, note="Ainda não há teste concluído e conciliado.")
        return result
    options = {item["run_id"]: item for item in group["candidates"]}
    asset = group["by_asset"]
    leader = options.get(asset["leader"])
    portfolio = group.get("portfolio") or {}
    members = [_member(options[ident]) for ident in portfolio.get("members", ()) if ident in options]
    validated = bool(leader) and asset["status"] == "confirmado_na_reserva"
    result["results"] = dict(state=DONE if validated or portfolio.get("status") == "carteira_parcial" else CURRENT,
                             source=reference, partial=not complete, window=(group["start"], group["end"]),
                             asset=dict(status=asset["status"], leader=_member(leader) if leader else None),
                             portfolio=dict(status=portfolio.get("status"), members=members,
                                            full=portfolio.get("full"), measures=portfolio.get("measures"),
                                            reasons=portfolio.get("reasons", []),
                                            tester=portfolio.get("tester_confirmation")),
                             ultra=dict(status=group["ultra"]["status"]))
    # A carteira só é liberada com o teste amplo completo, a carteira confirmada no estudo e o passe nativo
    # aprovado para os mesmos membros (a identidade é conferida em `campaign_presets`).
    result["decision"] = dict(state=CURRENT if validated else BLOCKED, preset=_member(leader) if validated else None,
                              portfolio_ready=complete and portfolio.get("status") == "carteira_confirmada_no_estudo"
                              and champion_portfolio.approved(portfolio.get("tester_confirmation")),
                              portfolio_source=reference)
    return result
