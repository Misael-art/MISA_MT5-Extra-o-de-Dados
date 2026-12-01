"""Comparativo do dashboard: Expert padrão × preset otimizado × Ultra (carteira de campeões).

Cada série guarda o livro conciliado de suas operações, já classificado por robô, método operacional (a combinação
do preset), tipo de entrada e tipo de saída. A curva de patrimônio e a participação de cada categoria são calculadas
desses livros; nada é re-simulado aqui.
"""
from collections import defaultdict
import math

from .. import profit_factor
from . import campaign_heatmap

DEFAULT_PRESET = "Padrão testado"
SERIES = ("default", "optimized", "ultra")
LABELS = {"default": "Expert padrão", "optimized": "Expert com preset otimizado",
          "ultra": "Ultra · carteira de campeões"}
DIMENSIONS = {"robot": "Robôs", "method": "Método operacional", "entry": "Tipo de entrada", "exit": "Tipo de saída"}
# Colunas de cada operação no relatório: chave, hora de saída, resultado, etapa e as quatro classificações.
COLUMNS = ("seq", "exit_time", "pnl", "segment", "robot", "method", "entry", "exit")
_EXITS = {"sl": "Stop", "tp": "Alvo", "target": "Alvo", "alvo": "Alvo", "expert": "Saída do Expert (sinal ou tempo)",
          "manual": "Manual", "so": "Stop out da conta", "trailing": "Trailing stop", "trailing_stop": "Trailing stop"}


def method(candidate):
    """A combinação operacional do preset, sem o identificador da revisão ('Matriz 1234abcd · ...')."""
    preset = candidate["preset"]
    if preset == DEFAULT_PRESET:
        return "Padrão do Expert"
    head, _, rest = preset.partition(" · ")
    return rest if head.startswith("Matriz ") and rest else preset


def entry_kind(row):
    side = "Compra" if row.direction == 1 else "Venda"
    order = getattr(row, "direct", campaign_heatmap.UNKNOWN)
    return side if order == campaign_heatmap.UNKNOWN else f"{order} · {side}"


def exit_kind(row):
    reason = str(getattr(row, "exit", "") or "").strip().casefold()
    if reason == "sl" and getattr(row, "trailing", None) == "Aplicado":
        return "Trailing stop"
    return _EXITS.get(reason, reason or campaign_heatmap.UNKNOWN)


def _book(candidate, trades, robot_name):
    ordered = trades.sort_values(["exit_time", "seq"], kind="stable")
    label = method(candidate)
    return [[int(row.seq), row.exit_time.isoformat(), round(float(row.pnl), 2), row.segment, robot_name, label,
             entry_kind(row), exit_kind(row)] for row in ordered.itertuples(index=False)]


def _rank(candidate):
    search = candidate["metrics"]["search"]
    return -search["net"], search["max_drawdown_pct"], candidate["run_id"]


def build(candidates, trades, by_robot, asset, portfolio, ultra):
    """Séries por Expert (padrão e otimizado) e a série Ultra (livro aceito da carteira de campeões)."""
    options = {item["run_id"]: item for item in candidates}
    books_by_run = {item["run_id"]: book for item, book in zip(candidates, trades, strict=True)}
    needed, robots = set(), {}
    for robot, view in by_robot.items():
        optimized = options.get(view["leader"])
        timeframe = optimized["timeframe"] if optimized else None
        defaults = [item for item in candidates if item["robot"] == robot and item["preset"] == DEFAULT_PRESET
                    and item["trades"]]
        same = [item for item in defaults if item["timeframe"] == timeframe]
        default = min(same or defaults, key=_rank, default=None)
        robots[robot] = dict(default=default and default["run_id"], optimized=optimized and optimized["run_id"],
                             reason=None if optimized else "Sem preset com amostra e lucro na procura e na validação.")
        needed.update(ident for ident in (robots[robot]["default"], robots[robot]["optimized"]) if ident)
    members = portfolio.get("members", [])
    needed.update(members)
    books = {ident: _book(options[ident], books_by_run[ident], options[ident]["robot"]) for ident in needed}
    leader = options.get(asset["leader"]) or options.get(asset.get("historical_leader"))
    return dict(columns=list(COLUMNS), robots=robots, books=books,
                default_robot=leader["robot"] if leader else next(iter(robots), None),
                ultra=dict(members=members, keys=portfolio.get("book_keys", []), status=portfolio.get("status"),
                           ultra_status=ultra["status"], tester=portfolio.get("tester_confirmation")))


def rows(comparison, series, robot):
    """Operações da série escolhida, em ordem de saída, como dicionários."""
    columns = comparison["columns"]
    if series == "ultra":
        keys = {(run_id, int(seq)) for run_id, seq in comparison["ultra"]["keys"]}
        picked = [dict(zip(columns, row), run_id=run_id) for run_id in comparison["ultra"]["members"]
                  for row in comparison["books"].get(run_id, ()) if (run_id, row[0]) in keys]
    else:
        run_id = comparison["robots"].get(robot, {}).get(series)
        picked = [dict(zip(columns, row), run_id=run_id) for row in comparison["books"].get(run_id, ())] if run_id else []
    return sorted(picked, key=lambda row: (row["exit_time"], row["run_id"], row["seq"]))


def equity(trades, capital, by=None):
    """Patrimônio após cada saída e, com `by`, o resultado acumulado de cada categoria nas mesmas datas."""
    total, points, parts, running = capital, [], defaultdict(list), defaultdict(float)
    for row in trades:
        total += row["pnl"]
        points.append((row["exit_time"], total))
        if by:
            running[row[by]] += row["pnl"]
            for label, value in running.items():
                parts[label].append((row["exit_time"], value))
    return dict(equity=points, parts=dict(parts))


def summary(trades, capital):
    """Resultado, fator de lucro, queda máxima e reserva de uma série."""
    pnl = [row["pnl"] for row in trades]
    peak = equity_now = capital
    drawdown = 0.0
    for value in pnl:
        equity_now += value
        peak = max(peak, equity_now)
        drawdown = max(drawdown, (peak - equity_now) / peak if peak else 0.0)
    holdout = [row["pnl"] for row in trades if row["segment"] == "holdout"]
    fields = profit_factor.fields(pnl) if pnl else {"profit_factor": None}
    return dict(n=len(pnl), net=round(sum(pnl), 2), profit_factor=fields["profit_factor"],
                win_rate=sum(value > 0 for value in pnl) / len(pnl) if pnl else 0.0,
                max_drawdown_pct=drawdown, holdout_net=round(sum(holdout), 2), holdout_n=len(holdout))


def breakdown(trades, by):
    """Abertura qualitativa: uma linha por categoria, com a participação no resultado total."""
    groups = defaultdict(list)
    for row in trades:
        groups[row[by]].append(row)
    total = sum(row["pnl"] for row in trades)
    gross = sum(abs(sum(row["pnl"] for row in items)) for items in groups.values()) or 1.0
    table = []
    for label, items in groups.items():
        pnl = [row["pnl"] for row in items]
        net = sum(pnl)
        fields = profit_factor.fields(pnl)
        table.append(dict(label=label, n=len(pnl), win_rate=sum(value > 0 for value in pnl) / len(pnl),
                          net=round(net, 2), profit_factor=fields["profit_factor"],
                          share=net / total if total and not math.isclose(total, 0.0) else None,
                          impact=abs(net) / gross,
                          holdout=round(sum(row["pnl"] for row in items if row["segment"] == "holdout"), 2)))
    return sorted(table, key=lambda item: (-item["net"], item["label"]))


def highlights(trades):
    """A entrada que mais contribuiu e a saída de maior impacto (positivo ou negativo) na série."""
    entries = breakdown(trades, "entry")
    exits = sorted(breakdown(trades, "exit"), key=lambda item: (-item["impact"], item["label"]))
    return dict(entry=entries[0] if entries else None, exit=exits[0] if exits else None)
