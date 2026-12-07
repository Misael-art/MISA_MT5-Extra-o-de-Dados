"""Comparativo do dashboard: Expert padrão × preset otimizado × Ultra × Ultra experimental.

- Expert padrão: a mecânica de gatilhos original do Expert, sem otimização do preset.
- Preset otimizado: o preset escolhido pela bateria da campanha (métodos de entrada e saída e parâmetros), com
  amostra mínima e lucro na procura e na validação.
- Ultra: o Expert Ultra operando ao mesmo tempo os presets otimizados de todos os Experts, numa só carteira.
- Ultra experimental: o Ultra mais o melhor preset dos Experts que ainda não têm a amostra mínima. Maior risco.

Cada série guarda o livro conciliado de suas operações, já classificado por robô, método operacional (a combinação
do preset), tipo de entrada e tipo de saída. A curva de patrimônio e a participação de cada categoria são calculadas
desses livros; nada é re-simulado aqui.
"""
from collections import defaultdict
import math

from .. import profit_factor
from ..robots import operational_methods as methods
from . import campaign_heatmap

DEFAULT_PRESET = "Padrão testado"
SERIES = ("default", "optimized", "ultra", "experimental")
PORTFOLIOS = ("ultra", "experimental")
LABELS = {"default": "Expert padrão", "optimized": "Preset otimizado", "ultra": "Ultra Preset",
          "experimental": "Ultra experimental"}
CONCEPTS = {
    "default": "Gatilhos originais, sem otimização.",
    "optimized": "Melhor preset da bateria, com amostra.",
    "ultra": "Otimizados de todos os Experts juntos.",
    "experimental": "Ultra + presets sem amostra mínima.",
}
DIMENSIONS = {"robot": "Robôs", "method": "Método operacional", "entry": "Tipo de entrada", "exit": "Tipo de saída"}
# Colunas de cada operação no relatório: chave, hora de saída, resultado, etapa, as quatro classificações e a
# evidência por operação do pilar operacional (ordem, gradiente, stop-limit, trailing e motivo da saída).
COLUMNS = ("seq", "exit_time", "pnl", "segment", "robot", "method", "entry", "exit",
           "order", "gradient", "stop_limit", "trailing", "reason")
UNKNOWN = campaign_heatmap.UNKNOWN
STOP = "Stop (inicial ou guiado)"
SIGNAL_OR_TIME = "Saída por sinal ou tempo"
TRAILING = methods.LABELS["trailing_atr"]
PENDING = "Ordem pendente (limite ou stop)"
_EXITS = {"sl": STOP, "tp": "Alvo", "target": "Alvo", "alvo": "Alvo", "expert": SIGNAL_OR_TIME,
          "manual": "Manual", "so": "Stop out da conta", "trailing": TRAILING, "trailing_stop": TRAILING}
# Categorias de saída que somam mais de um método do pilar: o motivo gravado não separa esses métodos.
COVERS = {STOP: ("initial_stop", "signal_guard", "breakeven"), SIGNAL_OR_TIME: ("signal_exit", "time_exit", "session_exit"),
          TRAILING: ("trailing_atr",), "Alvo": ("target",)}
# Campo do livro que registra, por operação, se o método aconteceu. Sem campo, não há como dizer "sem aplicação".
EVIDENCE = {"market_next_open": "order", "limit": "order", "stop": "order", "stop_limit": "order",
            "linear_gradient": "gradient", "trailing_atr": "trailing", "target": "reason", "signal_exit": "reason",
            "time_exit": "reason", "session_exit": "reason", "initial_stop": "reason"}
# Nomes curtos dos métodos que o motivo gravado junta numa só categoria de saída.
SHORT = {"initial_stop": "stop inicial", "signal_guard": "guiado", "breakeven": "break-even", "signal_exit": "sinal",
         "time_exit": "tempo", "session_exit": "fim da sessão"}
PILLAR = {"entry": tuple(key for key, _ in methods.ENTRIES), "exit": tuple(key for key, _ in methods.EXITS)}
APPLIED = "Aplicado"
STATES = dict(configured="Configurado sem aplicação", silent="Ativo no preset · sem registro por operação",
              off="Desativado no preset",
              research="Só na re-simulação do Laboratório", unavailable="Indisponível no Expert",
              unknown=UNKNOWN)


def method(candidate):
    """A combinação operacional do preset, sem o identificador da revisão ('Matriz 1234abcd · ...')."""
    preset = candidate["preset"]
    if preset == DEFAULT_PRESET:
        return "Padrão do Expert"
    head, _, rest = preset.partition(" · ")
    return rest if head.startswith("Matriz ") and rest else preset


def _entry_key(row):
    if getattr(row, "gradient", None) == APPLIED:
        return "linear_gradient"
    if getattr(row, "stop_limit", None) == "Stop-limit":
        return "stop_limit"
    order = getattr(row, "direct", UNKNOWN)
    return "market_next_open" if order == "A mercado" else "pending" if order == "Pendente" else None


def entry_kind(row):
    """O método do pilar de entrada com evidência na operação, seguido da direção."""
    side = "Compra" if row.direction == 1 else "Venda"
    key = _entry_key(row)
    label = PENDING if key == "pending" else methods.LABELS.get(key, f"Ordem {UNKNOWN.lower()}")
    return f"{label} · {side}"


def exit_kind(row):
    reason = str(getattr(row, "exit", "") or "").strip().casefold()
    if reason == "sl" and getattr(row, "trailing", None) == APPLIED:
        return TRAILING
    return _EXITS.get(reason, reason or UNKNOWN)


def setup(profile, parameters):
    """Situação de cada método do pilar num preset: (status no Expert, ligado no preset)."""
    research = {item.key for item in profile.research}
    result = {}
    for item in profile.methods:
        status = methods.RESEARCH if item.key in research else item.status
        on = status == methods.FIXED or (status == methods.AVAILABLE and not item.toggle)
        if status == methods.AVAILABLE and item.toggle:
            value = str(parameters.get(item.toggle, "")).strip()
            try:
                on = None if not value else float(value.replace(",", ".")) != float(item.off)
            except ValueError:
                on = value.casefold() not in {str(item.off).casefold(), "false"}
        result[item.key] = (status, on)
    return result


def _state(found, recorded=True):
    """Situação de um método sem operação registrada, somada sobre os presets da série.

    `recorded` diz se o livro registra o método por operação; sem registro, ligado não vira "sem aplicação".
    """
    if any(status in (methods.AVAILABLE, methods.FIXED) and on for status, on in found):
        return STATES["configured"] if recorded else STATES["silent"]
    if any(status == methods.AVAILABLE and on is False for status, on in found):
        return STATES["off"]
    if any(status == methods.RESEARCH for status, _ in found):
        return STATES["research"]
    if found and all(status == methods.UNAVAILABLE for status, _ in found):
        return STATES["unavailable"]
    return STATES["unknown"]


def _book(candidate, trades, robot_name):
    ordered = trades.sort_values(["exit_time", "seq"], kind="stable")
    label = method(candidate)
    return [[int(row.seq), row.exit_time.isoformat(), round(float(row.pnl), 2), row.segment, robot_name, label,
             entry_kind(row), exit_kind(row), getattr(row, "direct", UNKNOWN), getattr(row, "gradient", UNKNOWN),
             getattr(row, "stop_limit", UNKNOWN), getattr(row, "trailing", UNKNOWN),
             str(getattr(row, "exit", "") or UNKNOWN)] for row in ordered.itertuples(index=False)]


def _rank(candidate):
    search = candidate["metrics"]["search"]
    return -search["net"], search["max_drawdown_pct"], candidate["run_id"]


def _portfolio(data, extra=None):
    return dict(members=data.get("members", []), keys=data.get("book_keys", []), status=data.get("status"),
                reasons=data.get("reasons", []), **(extra or {}))


def build(candidates, trades, by_robot, asset, portfolio, ultra, experimental=None):
    """Séries por Expert (padrão e otimizado) e as carteiras do ativo (Ultra e Ultra experimental)."""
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
    experimental = experimental or {}
    needed.update(portfolio.get("members", []), experimental.get("members", []))
    undersampled = experimental.get("undersampled", [])
    books = {ident: _book(options[ident], books_by_run[ident], options[ident]["robot"]) for ident in needed}
    leader = options.get(asset["leader"]) or options.get(asset.get("historical_leader"))
    return dict(columns=list(COLUMNS), robots=robots, books=books,
                default_robot=leader["robot"] if leader else next(iter(robots), None),
                ultra=_portfolio(portfolio, dict(ultra_status=ultra["status"],
                                                 tester=portfolio.get("tester_confirmation"))),
                experimental=_portfolio(experimental, dict(
                    undersampled=[options[ident]["robot"] for ident in undersampled if ident in options],
                    minimum=experimental.get("minimum"), tester=experimental.get("tester_confirmation"))))


def rows(comparison, series, robot):
    """Operações da série escolhida, em ordem de saída, como dicionários."""
    columns = comparison["columns"]
    if series in PORTFOLIOS:
        book = comparison.get(series) or {"keys": [], "members": []}
        keys = {(run_id, int(seq)) for run_id, seq in book["keys"]}
        picked = [dict(zip(columns, row), run_id=run_id) for run_id in book["members"]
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
    """Resultado, fator de lucro, acerto, queda máxima e reserva de uma série."""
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


def pillar(trades, slot, setups):
    """Abertura pelo pilar operacional: os métodos com operações e, depois, os demais métodos do pilar com a
    situação deles nos presets da série. Preenche o que há de evidência; o resto fica marcado, não inventado.

    `setups` mapeia o teste à situação de cada método (`setup`). Sem perfil do Expert, a situação é "Sem registro".
    """
    by = "entry" if slot == "entry" else "exit"
    table = breakdown(trades, by)
    present = set()
    for item in table:
        head = item["label"].rsplit(" · ", 1)[0] if by == "entry" else item["label"]
        unknown = UNKNOWN.lower() in head.lower()
        item["state"] = UNKNOWN if unknown else APPLIED
        key = next((key for key, label in methods.ENTRIES if label == head), None) if by == "entry" else None
        present.update((key,) if key else COVERS.get(head, ()))
        if by == "exit" and head in COVERS and len(COVERS[head]) > 1:
            names = [SHORT[key] for key in COVERS[head]]
            item["state"] = f"Aplicado · junta {', '.join(names[:-1])} e {names[-1]}"
    runs = {row["run_id"] for row in trades}
    for key in PILLAR[by]:
        if key in present:
            continue
        active = {run for run in runs if (setups.get(run, {}).get(key) or (None, None))[1]}
        field = EVIDENCE.get(key)
        recorded = bool(field) and any(row[field] not in (UNKNOWN, None) for row in trades if row["run_id"] in active)
        found = [setups[run][key] for run in runs if key in setups.get(run, {})]
        table.append(dict(label=methods.LABELS[key], n=0, win_rate=None, net=0.0, profit_factor=None, share=None,
                          impact=0.0, holdout=0.0, state=_state(found, recorded), empty=True))
    return table


def evidence(trades):
    """Parcela das operações com registro próprio de cada item do pilar (a leitura é progressiva)."""
    total = len(trades) or 1
    known = lambda field: sum(row[field] not in (UNKNOWN, None) for row in trades) / total
    return dict(order=known("order"), gradient=known("gradient"), trailing=known("trailing"),
                reason=known("reason"), n=len(trades))


# --- montagem comum das visões (dashboard Tk e painel de resultados) -------------------------------------------------

PORTFOLIO_STATES = {"carteira_parcial": "Parcial", "carteira_confirmada_no_estudo": "Confirmada no estudo",
                    "carteira_reprovada": "Reprovada no estudo", "sem_carteira": "Sem carteira"}
_TONES = {"Confirmada no estudo": "Success", "Reprovada no estudo": "Error", "Parcial": "Info"}


def _signed(value):
    """+1.234,56 no padrão brasileiro."""
    return f"{value:+,.2f}".translate(str.maketrans(",.", ".,"))


def _tester(confirmation):
    """Linha do passe nativo no MetaTrader 5: pendente ou o resultado conciliado com a projeção."""
    if not isinstance(confirmation, dict):
        return "Tester nativo pendente."
    if confirmation.get("net") is None:
        return f"Tester nativo {confirmation.get('status')}."
    gap = confirmation.get("study_gap")
    return (f"Tester nativo {confirmation['status']}: {_signed(confirmation['net'])}"
            + ("" if gap is None else f" (diferença da projeção {_signed(gap)})"))


def series_rows(data, robot, name=lambda key: key):
    """As quatro séries do Expert escolhido; na carteira o método leva o nome do Expert (o mesmo método pode vir
    de Experts diferentes)."""
    result = {}
    for key in SERIES:
        trades = rows(data, key, robot)
        if key in PORTFOLIOS:
            for row in trades:
                row["method"] = f"{name(row['robot'])} · {row['method']}"
        result[key] = trades
    return result


def card(key, data, robot, trades, capital, name=lambda key: key):
    """Etiqueta de risco, tom, notas e medidas do cartão de uma série."""
    choice = data["robots"].get(robot, {})
    book = data.get(key) or {}
    notes = []
    if key == "default":
        tag, tone = "Referência", "Neutral"
    elif key == "optimized":
        tag, tone = ("Com amostra", "Success") if choice.get("optimized") else ("Sem preset", "Neutral")
        if choice.get("optimized") and choice.get("optimized") == choice.get("default"):
            notes.append("Igual ao padrão neste Expert.")
    elif key == "experimental":
        tag, tone = ("Maior risco", "Warning") if book.get("status") == "experimental" else ("Igual ao Ultra", "Neutral")
        names = [name(item) for item in book.get("undersampled", [])]
        notes.append(f"Sem amostra: {', '.join(names)}." if names else "Todos os Experts com preset têm amostra mínima.")
        notes.append(_tester(book.get("tester")))
    else:
        tag = PORTFOLIO_STATES.get(book.get("status"), "Sem carteira")
        tone = _TONES.get(tag, "Neutral")
        notes.append(_tester(book.get("tester")))
    empty = None if trades else ((choice.get("reason") if key == "optimized" else None) or "Sem operações conciliadas.")
    return dict(key=key, label=LABELS[key], concept=CONCEPTS[key], tag=tag, tone=tone, notes=notes, empty=empty,
                stats=summary(trades, capital) if trades else None)


def setups(candidates, trades, profile_of):
    """Situação do pilar em cada teste da série; `profile_of(robô)` devolve o perfil do Expert ou None."""
    options = {item["run_id"]: item for item in candidates}
    result = {}
    for run_id in {row["run_id"] for row in trades}:
        item = options.get(run_id)
        profile = profile_of(item["robot"]) if item else None
        if profile is not None:
            result[run_id] = setup(profile, item["parameters"])
    return result


def table(trades, dimension, series, data, setups_by_run=None):
    """Abertura qualitativa de uma série: linhas com situação e peso no resultado, e a evidência por operação."""
    found = None
    if dimension in PILLAR:
        items = pillar(trades, dimension, setups_by_run or {})
        found = evidence(trades)
    else:
        items = breakdown(trades, dimension)
    loose = set((data.get("experimental") or {}).get("undersampled", []))
    gross = sum(abs(item["net"]) for item in items) or 1.0
    for item in items:
        item.setdefault("state", APPLIED if dimension != "robot" else "")
        if dimension == "robot" and series in PORTFOLIOS:
            item["state"] = "Sem amostra mínima" if item["label"] in loose else "Com amostra mínima"
        item["weight"] = None if item.get("empty") else item["net"] / gross
    return dict(rows=items, evidence=found)
