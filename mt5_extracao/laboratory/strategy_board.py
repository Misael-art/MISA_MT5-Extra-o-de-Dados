"""Visões qualificadas do painel de resultados: as quatro estratégias, o pilar operacional e o melhor preset.

Lê a mesma fonte da jornada do ativo (a matriz mais recente com o ativo ou, sem matriz, a campanha mais recente) e
monta, com as funções de `campaign_comparison` e `campaign_presets`, um retrato em JSON para o navegador. As curvas
são amostradas para caber na página; os números das tabelas e cartões vêm dos livros inteiros. Só leitura.
"""
import pandas as pd

from . import asset_journey, campaign_comparison as comparison, campaign_presets, species_curation

POINTS = 90            # pontos por curva enviados ao navegador
PARTS = 7              # categorias desenhadas por participação (as demais ficam na tabela)
BEST_ROWS = 12         # testes por robô na lista de melhor preset (além da linha do escolhido)
ASSET_ROWS = 25


def symbols(db, candidates):
    """Ativos de `candidates` com matriz ou campanha salva, na ordem recebida."""
    return [symbol for symbol in candidates if asset_journey.source(db, symbol)]


def compute(db, config, symbol, *, matrix_id=None):
    """A parte cara: o relatório da campanha ou matriz do ativo e o primeiro grupo comparável."""
    origin = dict(kind="matrix", id=matrix_id) if matrix_id else asset_journey.source(db, symbol)
    if origin is None:
        return dict(symbol=symbol, state="sem_campanha",
                    note=f"{symbol} ainda não tem campanha. Prepare uma em Minha base → Preparar campanha.")
    report = (campaign_presets.build_matrix(db, config, origin["id"], symbol) if origin["kind"] == "matrix"
              else campaign_presets.build(db, config, origin["id"], symbol))
    if not report["groups"]:
        return dict(symbol=symbol, state="sem_teste", note="A campanha ainda não tem teste concluído e conciliado.")
    return dict(symbol=symbol, state="pronto", kind=origin["kind"], source=origin["id"], report=report,
                group=report["groups"][0])


def _sample(points):
    """Até POINTS pontos de [(hora, valor)], sempre com o primeiro e o último; hora em milissegundos."""
    if len(points) > POINTS:
        step = (len(points) - 1) / (POINTS - 1)
        points = [points[round(index * step)] for index in range(POINTS)]
    return [[int(pd.Timestamp(when).value // 1_000_000), round(float(value), 2)] for when, value in points]


def _measure(metrics):
    return dict(net=round(float(metrics["net"]), 2), n=int(metrics["n"]))


def _best_row(ident, view, options, name, best, chosen=()):
    item = options[ident]
    status, tag = campaign_presets.row_status(ident, view, options, best, chosen)
    return dict(robot=name(item["robot"]), timeframe=item["timeframe"], preset=item["configuration"],
                full=_measure(item["full"]), search=_measure(item["metrics"]["search"]),
                validation=_measure(item["metrics"]["validation"]), holdout=_measure(item["metrics"]["holdout"]),
                status=status, tag=tag)


def _best(group, name):
    options = {item["run_id"]: item for item in group["candidates"]}
    best = group["by_asset"]["leader"]
    robots = []
    for robot in campaign_presets.robot_order(group):
        view = group["by_robot"][robot]
        ordered = campaign_presets.ordered(view, options)
        rows = [_best_row(ident, view, options, name, best) for ident in ordered[:BEST_ROWS + 1]]
        robots.append(dict(key=robot, name=name(robot), head=rows[0] if rows else None, tests=len(ordered),
                           rows=rows[1:]))
    chosen = {view["leader"] for view in group["by_robot"].values() if view["leader"]}
    asset_view = group["by_asset"]
    asset = [_best_row(ident, asset_view, options, name, best, chosen)
             for ident in campaign_presets.ordered(asset_view, options, chosen)[:ASSET_ROWS]]
    return dict(robots=robots, asset=asset, status=campaign_presets.STATUSES[asset_view["status"]])


def board(entry, robot=None, profile_of=lambda key: None, names=None):
    """O JSON da visão para o Expert `robot` (o líder do ativo quando omitido)."""
    if entry.get("state") != "pronto":
        return {key: value for key, value in entry.items() if key in ("symbol", "state", "note")}
    names = names or {}
    name = lambda key: names.get(key, str(key).split(":", 1)[-1])
    report, group = entry["report"], entry["group"]
    data, capital = group["comparison"], group["initial_equity"]
    order = campaign_presets.robot_order(group)
    robot = robot if robot in data["robots"] else data["default_robot"] or next(iter(order), None)
    series = comparison.series_rows(data, robot, name)
    options = {item["run_id"]: item for item in group["candidates"]}
    dimensions = dict(comparison.DIMENSIONS, timeframe="Timeframe de execução")
    cards, views = [], {}
    for key, trades in series.items():
        card = comparison.card(key, data, robot, trades, capital, name)
        card["curve"] = _sample(comparison.equity(trades, capital)["equity"])
        if key in comparison.PORTFOLIOS:
            run_ids = (data.get(key) or {}).get("members", ())
        else:
            run_id = data["robots"].get(robot, {}).get(key)
            run_ids = [run_id] if run_id else []
        card["instances"] = sorted(
            (species_curation.instance(options[ident], name) for ident in run_ids),
            key=lambda item: (species_curation.timeframe_key(item["timeframe"]), item["label"]))
        cards.append(card)
        if not trades:
            continue
        for trade in trades:
            trade["timeframe"] = options[trade["run_id"]]["timeframe"]
        modes = {}
        for dimension in dimensions:
            curves = comparison.equity(trades, capital, by=dimension)
            parts = sorted(curves["parts"].items(), key=lambda item: -item[1][-1][1])[:PARTS]
            found = comparison.setups(group["candidates"], trades, profile_of) if dimension in comparison.PILLAR else None
            table = comparison.table(trades, dimension, key, data, found)
            for row in table["rows"]:
                if dimension == "robot":
                    row["label"] = name(row["label"])
            modes[dimension] = dict(total=_sample([(when, value - capital) for when, value in curves["equity"]]),
                                    parts=[dict(label=name(label) if dimension == "robot" else label,
                                                points=_sample(points)) for label, points in parts],
                                    table=table)
        views[key] = dict(modes=modes, highlights=comparison.highlights(trades))
    counts = report["coverage"]
    return dict(symbol=entry["symbol"], state="pronto", kind=entry["kind"], source=entry["source"],
                start=group["start"], end=group["end"], cut_points=group["cut_points"], currency=group["currency"],
                capital=capital, min_trades=report["min_trades_per_segment"],
                coverage=dict(done=counts.get("concluído", 0), planned=report.get("matrix_planned", report["planned"]),
                              eligible=report["eligible"]),
                robots=[dict(key=key, name=name(key)) for key in order], robot=robot,
                dimensions=dimensions, series=cards, views=views, best=_best(group, name))
