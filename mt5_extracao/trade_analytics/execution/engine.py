"""
Motor de re-simulação (T16.6). Pega as entradas de um run (horário, direção, preço, stop inicial, alvo, volume) e
refaz a gestão da posição barra a barra, com as MESMAS regras de execução do backtester (`strategies/backtester.py`):

- ordem dentro da barra: saída por sinal na abertura → stop → parcial → alvo → no fechamento: trailing, tempo, fim do
  dia. Com stop e alvo na mesma barra, o stop vem primeiro (conservador);
- gap: stop preenchido na abertura quando ela já passou do nível;
- recuperação condicional (T16.15): com `ExitPolicy.recovery` e os sinais causais de `reversal.compute`, decide no
  fechamento da barra e executa na abertura seguinte (saída antecipada, adição perto do stop ou reentrada
  independente); cada caso sai em `SimResult.cases` com excursões e exposição;
- compra fecha no bid, venda no ask; spread por barra (`execution_spreads`), escorregamento e comissão do
  `BacktestConfig`; swap pelo `SymbolSpec`.

As saídas que não dependem do preço (sinal da estratégia, tempo, fim do dia, fim dos dados) são as do run original:
com `keep_original_exits`, a posição sai na mesma barra em que saiu de verdade, se ainda estiver aberta. Isso é o que
torna o modo base idêntico ao backtest (paridade testada) e os outros modos comparáveis a ele.

    policy = ExitPolicy.from_rules(strategy.exit_rules())     # modo base do robô Python
    result = simulate(trades, bars, spec, cfg, policy, atr)    # trades = ledger.load(...) de um run
"""
import math
from dataclasses import dataclass, field, replace
from typing import List, Optional

import numpy as np
import pandas as pd

from mt5_extracao.strategies.backtester import EXIT_REASONS, BacktestConfig, SymbolSpec, Trade, execution_spreads
from mt5_extracao.strategies.temporal import TemporalPolicy,source_age_ms
from mt5_extracao.strategies.equity import cashflow_values, floating_metrics, unitized_equity, valuation_metadata

_PRICE_EXITS = {EXIT_REASONS[k] for k in ("stop", "breakeven", "trailing", "target")}
_OPEN_EXITS = {EXIT_REASONS[k] for k in ("signal","time_absolute","time_progress","time_gain","time_loss","time_tie","time_er","time_donchian","time_atr")}                         # saem na abertura da barra
_CLOSE_EXITS = {EXIT_REASONS[k] for k in ("time", "eod", "end")}   # saem no fechamento da barra
RECOVERY_ACTIONS = ("saida", "adicao", "independente")
RECOVERY_EXITS = ("equilibrio", "entrada", "escalonada", "original")


@dataclass
class ExitPolicy:
    """Como a posição é gerida depois da entrada. None = não usa a regra."""
    target_r: Optional[float] = None          # alvo em R; None + use_original_target = o alvo do run
    use_original_target: bool = True
    partial_r: Optional[float] = None
    partial_fraction: float = 0.5
    breakeven_after_partial: bool = True
    breakeven_r: Optional[float] = None       # leva o stop para a entrada ao atingir N × R (sem parcial)
    trailing_atr: Optional[float] = None      # stop móvel a N × ATR do fechamento
    trailing_bars: Optional[int] = None       # stop móvel na mínima (compra) / máxima (venda) das últimas N barras
    max_bars: Optional[int] = None
    eod_exit: bool = False
    keep_original_exits: bool = True          # sinal, tempo, fim do dia e fim dos dados do run original
    # Gradiente (T16.8): entradas adicionais na mesma operação. "contra" = preço médio; "favor" = piramidação
    grid_levels: int = 0
    grid_direction: str = "contra"
    grid_spacing_points: Optional[float] = None    # espaçamento fixo, em pontos do ativo
    grid_spacing_atr: Optional[float] = None       # espaçamento dinâmico: k × ATR da barra anterior à entrada
    grid_lot_factor: float = 1.0                   # lote de cada nível = lote inicial × fator
    grid_max_volume: Optional[float] = None        # teto de exposição (lotes somados)
    grid_trail_stop: bool = False                  # piramidação: o stop do conjunto sobe para a entrada anterior
    # Recuperação condicional (T16.15): decisão no FECHAMENTO da barra, ordem na abertura seguinte. Exige `signals`
    recovery: Optional[str] = None                 # "saida" (H1), "adicao" (H2–H4) ou "independente" (H6)
    recovery_zone_r: float = 0.6                   # zona: perda no fechamento ≥ z × R e < 1 R
    recovery_lot_factor: float = 1.0               # lote da adição = lote inicial × fator
    recovery_max_adds: int = 1
    recovery_max_volume: Optional[float] = None    # teto de exposição (lotes somados)
    recovery_exit: str = "equilibrio"              # "equilibrio", "entrada", "escalonada" ou "original"
    recovery_invalidate: bool = False              # fechamento além do extremo da barra do sinal zera na abertura

    temporal: Optional[TemporalPolicy] = None

    @classmethod
    def from_rules(cls, rules) -> "ExitPolicy":
        """O modo base de uma estratégia Python: as regras de saída dela."""
        if getattr(rules, "move_guard_from_signal_stop", False):
            raise ValueError("Re-simulação base com Move Guard exige os níveis do sinal por barra; "
                             "este percurso ainda não os reconstrói. Use o backtest da estratégia; "
                             "o replay nativo mantém seu aceite próprio.")
        return cls(target_r=None, use_original_target=True, partial_r=rules.partial_r,
                   partial_fraction=rules.partial_fraction, breakeven_after_partial=rules.breakeven_after_partial,
                   trailing_atr=rules.trailing_atr, max_bars=rules.max_bars, eod_exit=rules.eod_exit,temporal=rules.temporal)

    def with_(self, **changes) -> "ExitPolicy":
        return replace(self, **changes)


@dataclass
class SimResult:
    trades: List[Trade]
    skipped: int                  # operações sem stop, sem entrada ou fora das barras
    approximate: int              # entradas sem barra no horário exato (resolução diferente da do run)
    adds: int = 0                 # entradas adicionais do gradiente
    capped: int = 0               # níveis não abertos por causa do teto de exposição
    max_volume: float = 0.0       # maior exposição (lotes somados) numa operação
    source_seqs: List[Optional[int]] = field(default_factory=list)  # identidade original; horário pode ser aproximado
    account_balance: pd.Series = field(default_factory=lambda: pd.Series(dtype=float))
    floating_equity: pd.Series = field(default_factory=lambda: pd.Series(dtype=float))
    performance_equity: pd.Series = field(default_factory=lambda: pd.Series(dtype=float))
    account_cashflows: pd.Series = field(default_factory=lambda: pd.Series(dtype=float))
    metrics: dict = field(default_factory=dict)
    valuation: dict = field(default_factory=dict)
    trajectory: dict = field(default_factory=dict)
    cases: List[dict] = field(default_factory=list)   # excursões e exposição por caso (mesma ordem de `trades`)


def _bar_index(times: pd.Series, when) -> Optional[int]:
    k = int(times.searchsorted(pd.Timestamp(when), side="left"))
    return k if k < len(times) else None


def simulate(trades: pd.DataFrame, bars: pd.DataFrame, spec: SymbolSpec, cfg: BacktestConfig,
             policy: ExitPolicy, atr: Optional[pd.Series] = None, cashflows=None,
             observation_timeframe=None, signals: Optional[dict] = None) -> SimResult:
    """Re-simula cada operação (independentes: o motor não abre posição nova, só gere as que o run abriu)."""
    from mt5_extracao.analytics.instruments import require_supported_spec
    require_supported_spec(spec)
    data = bars.reset_index(drop=True)
    times = pd.to_datetime(data["time"]).reset_index(drop=True)
    journal = None
    if observation_timeframe is not None:
        from mt5_extracao.trade_analytics.trajectories.observations import Journal
        journal = Journal(times, observation_timeframe, "resimulation_model")
    flows = cashflow_values(cashflows, times)
    o, h, l, c = (data[k].to_numpy(dtype=float) for k in ("open", "high", "low", "close"))
    spr, spr_open, spr_close = execution_spreads(data, spec, cfg)
    slip = cfg.slippage_points * spec.point
    ppu = spec.money_per_price_unit
    days = times.dt.normalize().to_numpy()
    last_of_day = np.append(days[1:] != days[:-1], True) if len(days) else np.array([], dtype=bool)
    atr_v = np.asarray(atr, dtype=float) if atr is not None else np.full(len(data), np.nan)
    temporal=policy.temporal;temporal_trace=[]
    from mt5_extracao.strategies.temporal_er import observation_values,decide
    er_values=observation_values(temporal,data)
    if temporal is not None:
        if not isinstance(temporal,TemporalPolicy):raise ValueError("Política temporal exige contrato tipado.")
        if temporal.enabled and (observation_timeframe is None or policy.grid_levels):
            raise ValueError("Política temporal requer timeframe explícito e ciclo sem gradiente neste recorte.")
        from mt5_extracao.trade_analytics.trajectories.clocks import bar_end_in_source
    recovery = policy.recovery
    if recovery is not None:
        if recovery not in RECOVERY_ACTIONS or policy.recovery_exit not in RECOVERY_EXITS:
            raise ValueError("Recuperação condicional com ação ou saída desconhecida; confira o modo.")
        if signals is None or any(len(signals[kind][side]) != len(data) for kind in ("reversal", "continuation")
                                  for side in (1, -1)):
            raise ValueError("Recuperação condicional exige sinais causais alinhados às barras (reversal.compute).")
        if policy.grid_levels or (temporal is not None and temporal.enabled):
            raise ValueError("Recuperação condicional não combina com gradiente nem política temporal neste "
                             "recorte; compare os modos separadamente.")
        if not (0 < policy.recovery_zone_r < 1 and policy.recovery_lot_factor > 0 and policy.recovery_max_adds >= 1):
            raise ValueError("Recuperação condicional exige zona entre 0 e 1 R, fator de lote positivo e ao menos "
                             "uma adição permitida.")
    out: List[Trade] = []
    cases: List[dict] = []
    source_seqs = []
    skipped = approximate = adds = capped = grid_excluded_by_stop = grid_without_spacing = 0
    stats_volume = [0.0]
    n = len(data)
    balances = np.zeros(n, dtype=float)
    floating = np.zeros(n, dtype=float)
    closed_changes = np.zeros(n + 1, dtype=float)

    for t in trades.sort_values("entry_time").itertuples(index=False):
        d = int(t.direction) if t.direction in (1, -1) else 0
        if not d or pd.isna(t.entry_time) or t.stop_price is None or pd.isna(t.stop_price) or not n:
            skipped += 1
            continue
        i0 = _bar_index(times, t.entry_time)
        if i0 is None:
            skipped += 1
            continue
        if times.iloc[i0] != pd.Timestamp(t.entry_time):
            approximate += 1
        entry, stop, volume = float(t.entry_price), float(t.stop_price), float(t.volume)
        risk_px = (entry - stop) * d
        if not np.isfinite(risk_px) or risk_px <= 0 or volume <= 0:
            skipped += 1
            continue
        if policy.target_r is not None:
            target = entry + d * policy.target_r * risk_px
        elif policy.use_original_target and t.target_price is not None and not pd.isna(t.target_price):
            target = float(t.target_price)
        else:
            target = None
        initial_target = target
        exit_orig = _bar_index(times, t.exit_time) if not pd.isna(t.exit_time) else None
        reason_orig = t.exit_reason
        pos = {"stop": stop, "kind": "stop", "remaining": volume, "pnl": -cfg.commission_per_lot * volume,
               "partial": False, "be": False, "lots": [[entry, volume, i0]], "next_level": 1,
               "adds": 0, "added": 0.0, "signal_bar": None, "pending_signal": None, "be_level": None,
               "intervention": None, "intervention_bar": None, "target_kind": "target",
               "linear_applied": False, "trailing_applied": False,
               "traded_lots": volume, "price_lots": abs(entry) * volume, "commission": cfg.commission_per_lot * volume,
               "swap": 0.0, "execution_events": 1}
        exc = {"mae": 0.0, "mfe": 0.0, "mae_bar": None, "mfe_bar": None, "rebound": 0.0, "rebound_ref": None,
               "float_min": pos["pnl"], "float_max": pos["pnl"]}

        def observe(i, worst_px, best_px):
            """Excursões desde a entrada original (lente de volume constante) e PnL flutuante do conjunto."""
            adverse, favorable = (entry - worst_px) * d, (best_px - entry) * d
            if adverse > exc["mae"]:
                exc.update(mae=adverse, mae_bar=i, rebound=0.0, rebound_ref=worst_px)
            elif exc["rebound_ref"] is not None:
                exc["rebound"] = max(exc["rebound"], (best_px - exc["rebound_ref"]) * d)
            if favorable > exc["mfe"]:
                exc.update(mfe=favorable, mfe_bar=i)
            for px, key, pick in ((worst_px, "float_min", min), (best_px, "float_max", max)):
                exc[key] = pick(exc[key], pos["pnl"] + sum((px - price) * d * ppu * vol
                                                           for price, vol, _opened in pos["lots"]))
        grid = policy.grid_levels > 0
        spacing = None
        if grid:
            if policy.grid_spacing_atr:
                ref = atr_v[i0 - 1] if i0 > 0 else np.nan        # ATR da barra fechada antes da entrada
                spacing = policy.grid_spacing_atr * ref if np.isfinite(ref) else None
            elif policy.grid_spacing_points:
                spacing = policy.grid_spacing_points * spec.point
            grid = bool(spacing and spacing > 0)
            grid_without_spacing += not grid
        sign = -1 if policy.grid_direction == "contra" else 1

        def fill_exit(bid_price, spread, market=True):
            price = bid_price + (spread if d < 0 else 0.0)
            return price - d * slip if market else price

        def account_fill(vol, price):
            pos["commission"] += cfg.commission_per_lot * vol
            pos["traded_lots"] += vol
            pos["price_lots"] += abs(price) * vol
            pos["execution_events"] += 1

        def close_part(vol, price, i, kind="partial", phase="intrabar"):
            # fecha `vol` lotes, do mais antigo para o mais novo (com gradiente há vários preços de entrada)
            left = vol
            for lot in pos["lots"]:
                take = min(lot[1], left)
                if take <= 0:
                    continue
                if cfg.swap:
                    swap = spec.swap_money(d, take, times.iloc[lot[2]], times.iloc[i])
                    pos["swap"] += swap
                    pos["pnl"] += swap
                pos["pnl"] += (price - lot[0]) * d * ppu * take - cfg.commission_per_lot * take
                lot[1] = round(lot[1] - take, 8)
                left = round(left - take, 8)
            pos["lots"] = [lot for lot in pos["lots"] if lot[1] > 1e-12]
            pos["remaining"] = round(pos["remaining"] - vol, 8)
            account_fill(vol, price)
            if journal is not None:
                journal.record(len(out), i, kind, phase, pos["remaining"], pos["pnl"],
                               direction=d,
                               source_seq=getattr(t, "seq", None), fill_price=price, fill_volume=vol,
                               net_pnl=pos["pnl"] if kind == "exit" else None)

        def add_levels(i, lo, hi, op):
            """Abre os níveis do gradiente tocados nesta barra (ordem limite/stop, preenchida no nível ou na abertura)."""
            nonlocal adds, capped, grid_excluded_by_stop
            while pos["next_level"] <= policy.grid_levels:
                k = pos["next_level"]
                level = entry + d * sign * k * spacing
                if (level - pos["stop"]) * d <= 0:
                    # Níveis contra são monotônicos. Se o primeiro estiver no stop ou além,
                    # os seguintes também ficam fora do alcance da posição protegida.
                    excluded = policy.grid_levels - k + 1 if sign < 0 else 1
                    grid_excluded_by_stop += excluded
                    pos["next_level"] += excluded
                    continue
                touched = ((lo <= level) if d > 0 else (hi >= level)) if sign < 0 else \
                    ((hi >= level) if d > 0 else (lo <= level))
                if not touched:
                    break
                lot = volume * policy.grid_lot_factor
                if policy.grid_max_volume and pos["remaining"] + lot > policy.grid_max_volume + 1e-12:
                    capped += policy.grid_levels - k + 1
                    pos["next_level"] = policy.grid_levels + 1
                    break
                # limite (contra) preenche no nível ou melhor; stop (a favor) no nível ou pior, se abriu além
                gapped = (op < level) if (d > 0) == (sign < 0) else (op > level)
                price = op if gapped else level
                # os níveis são medidos no lado que fecha a posição (bid na compra, ask na venda); entrar é o outro lado
                price = price + spr[i] if d > 0 else price - spr[i]
                previous = pos["lots"][-1][0]
                pos["lots"].append([price, lot, i])
                pos["remaining"] = round(pos["remaining"] + lot, 8)
                pos["pnl"] -= cfg.commission_per_lot * lot
                account_fill(lot, price)
                pos["next_level"] = k + 1
                adds += 1
                if sign < 0 and policy.grid_spacing_points is not None:
                    pos["linear_applied"] = True
                if journal is not None:
                    journal.record(len(out), i, "add", "open" if gapped or op == level else "intrabar",
                                   pos["remaining"], pos["pnl"], source_seq=getattr(t, "seq", None),
                                   fill_price=price, fill_volume=lot, direction=d)
                if sign > 0 and policy.grid_trail_stop:
                    if (previous > pos["stop"]) if d > 0 else (previous < pos["stop"]):
                        pos["stop"], pos["kind"] = previous, "trailing"
                        pos["trailing_applied"] = True
            stats_volume[0] = max(stats_volume[0], pos["remaining"])
            stats_volume_trade[0] = max(stats_volume_trade[0], pos["remaining"])

        def close_all(i, price, reason, phase=None):
            pos["peak_volume"] = max(volume, stats_volume_trade[0])
            observe(i, price, price)       # na barra de saída só o preço executado: ordem intrabarra desconhecida
            phase = phase or ("open" if reason == "signal" else "close" if reason in ("time", "eod", "end") else "intrabar")
            close_part(pos["remaining"], price, i, "exit", phase)
            out.append(Trade(direction=d, entry_time=times.iloc[i0], exit_time=times.iloc[i], entry_price=entry,
                             exit_price=float(price), volume=float(pos["peak_volume"]), pnl=float(pos["pnl"]),
                             r_multiple=float(pos["pnl"] / (risk_px * ppu * volume)), bars=i - i0 + 1,
                             exit_reason=EXIT_REASONS[reason], equity_before=float("nan"), stop_price=stop,
                             target_price=initial_target, linear_gradient_applied=pos["linear_applied"],
                             trailing_stop_applied=pos["trailing_applied"]))
            source_seqs.append(getattr(t, "seq", None))
            cases.append({
                "seq": getattr(t, "seq", None), "mae_price": float(exc["mae"]), "mfe_price": float(exc["mfe"]),
                "mae_r": float(exc["mae"] / risk_px), "mfe_r": float(exc["mfe"] / risk_px),
                "bars_to_mae": None if exc["mae_bar"] is None else int(exc["mae_bar"] - i0),
                "bars_to_mfe": None if exc["mfe_bar"] is None else int(exc["mfe_bar"] - i0),
                "rebound_after_mae_price": float(exc["rebound"]),
                "floating_min": float(exc["float_min"]), "floating_max": float(exc["float_max"]),
                "capture": float(pos["pnl"] / (exc["mfe"] * ppu * volume)) if exc["mfe"] > 0 else None,
                "peak_volume": float(pos["peak_volume"]), "added_volume": float(pos["added"]),
                "intervention": pos["intervention"],
                "intervention_bar": None if pos["intervention_bar"] is None else int(pos["intervention_bar"] - i0),
                "excursion_basis": "ohlc_bars_intrabar_order_unknown",
                "traded_lots": pos["traded_lots"], "price_lots": pos["price_lots"],
                "commission_cash": pos["commission"], "swap_cash": pos["swap"],
                "execution_events": pos["execution_events"]})
            balances[i] += pos["pnl"]
            floating[i] += pos["pnl"]
            closed_changes[i + 1] += pos["pnl"]

        closed = False
        stats_volume[0] = max(stats_volume[0], volume)
        stats_volume_trade = [volume]
        if journal is not None:
            journal.record(len(out), i0, "entry", "open", volume, pos["pnl"],
                           direction=d,
                           source_seq=getattr(t, "seq", None), fill_price=entry, fill_volume=volume)
        pending_temporal=None
        pending_recovery = None
        for i in range(i0, n):
            if pending_temporal:
                op=o[i]+(spr_open[i] if d<0 else 0)
                stop_gap=op<=pos["stop"] if d>0 else op>=pos["stop"]
                target_gap=target is not None and (op>=target if d>0 else op<=target)
                reason=pos["kind"] if stop_gap else "target" if target_gap else pending_temporal
                temporal_trace.append(dict(event="execution",cycle_seq=len(out),available_at=times.iloc[i].isoformat(),requested=pending_temporal,reason=reason))
                close_all(i,op if target_gap and not stop_gap else fill_exit(o[i],spr_open[i]),reason,"open");closed=True;break
            if policy.keep_original_exits and i == exit_orig and reason_orig in _OPEN_EXITS and i > i0:
                kind=next(k for k,v in EXIT_REASONS.items() if v==reason_orig)
                close_all(i, fill_exit(o[i], spr_open[i]), kind,"open")
                closed = True
                break
            if pending_recovery:
                action, pending_recovery = pending_recovery, None
                op_close = o[i] + (spr_open[i] if d < 0 else 0.0)        # lado que fecha a posição
                if not ((op_close <= pos["stop"]) if d > 0 else (op_close >= pos["stop"])):   # gap no stop: vale o stop
                    if action in ("saida", "invalidation"):
                        pos["intervention"] = pos["intervention"] or "saida"
                        pos["intervention_bar"] = i if pos["intervention_bar"] is None else pos["intervention_bar"]
                        close_all(i, fill_exit(o[i], spr_open[i]), "early" if action == "saida" else "invalidation",
                                  "open")
                        closed = True
                        break
                    lot = volume * policy.recovery_lot_factor
                    held = 0.0 if action == "independente" else pos["remaining"]
                    if policy.recovery_max_volume and held + lot > policy.recovery_max_volume + 1e-12:
                        capped += 1
                        pos["adds"] = policy.recovery_max_adds          # teto atingido: não tenta de novo
                    else:
                        price = o[i] + (spr_open[i] if d > 0 else 0.0) + d * slip     # compra no ask, venda no bid
                        basis = pos["lots"] + [[price, lot, i]]          # inclui o lote original mesmo se H6 o fecha
                        total = sum(vol for _price, vol, _opened in basis)
                        level = sum(p * vol for p, vol, _opened in basis) / total \
                            + d * 2 * cfg.commission_per_lot / ppu       # equilíbrio líquido no lado que fecha
                        if action == "independente":
                            close_part(pos["remaining"], fill_exit(o[i], spr_open[i]), i, "partial", "open")
                        pos["lots"].append([price, lot, i])
                        pos["remaining"] = round(pos["remaining"] + lot, 8)
                        pos["pnl"] -= cfg.commission_per_lot * lot
                        account_fill(lot, price)
                        pos["adds"] += 1
                        pos["added"] += lot
                        adds += 1
                        pos["signal_bar"], pos["intervention"] = pos["pending_signal"], action
                        pos["intervention_bar"] = i if pos["intervention_bar"] is None else pos["intervention_bar"]
                        stats_volume[0] = max(stats_volume[0], pos["remaining"])
                        stats_volume_trade[0] = max(stats_volume_trade[0], pos["remaining"])
                        if journal is not None:
                            journal.record(len(out), i, "add", "open", pos["remaining"], pos["pnl"],
                                           source_seq=getattr(t, "seq", None), fill_price=price, fill_volume=lot,
                                           direction=d)
                        if policy.recovery_exit == "equilibrio":
                            target, pos["target_kind"] = level, "recovery"
                        elif policy.recovery_exit == "entrada":
                            target, pos["target_kind"] = entry, "recovery"
                        elif policy.recovery_exit == "escalonada":
                            target, pos["target_kind"], pos["be_level"] = entry, "recovery", level
            lo, hi, op = (l[i], h[i], o[i]) if d > 0 else (l[i] + spr[i], h[i] + spr[i], o[i] + spr[i])
            if grid and sign < 0:
                add_levels(i, lo, hi, op)       # contra: assume o pior caso (o nível enche antes do stop)
            if (lo <= pos["stop"]) if d > 0 else (hi >= pos["stop"]):
                level = min(op, pos["stop"]) if d > 0 else max(op, pos["stop"])
                close_all(i, level - d * slip, pos["kind"],
                          "open" if (op <= pos["stop"] if d > 0 else op >= pos["stop"]) else "intrabar")
                closed = True
                break
            if grid and sign > 0:
                add_levels(i, lo, hi, op)       # a favor: só depois de conferir que o stop não foi atingido
            if policy.partial_r and not pos["partial"] and not grid:
                level = entry + d * policy.partial_r * risk_px
                if (hi >= level) if d > 0 else (lo <= level):
                    step = spec.volume_step or spec.volume_min
                    part = math.floor(volume * policy.partial_fraction / step + 1e-9) * step
                    if part >= spec.volume_min and pos["remaining"] - part >= spec.volume_min - 1e-12:
                        pos["partial"] = True
                        close_part(part, max(op, level) if d > 0 else min(op, level), i,
                                   phase="open" if (op >= level if d > 0 else op <= level) else "intrabar")
                        if policy.breakeven_after_partial:
                            pos["stop"] = max(pos["stop"], entry) if d > 0 else min(pos["stop"], entry)
                            pos["kind"] = "breakeven"
            if policy.breakeven_r and not pos["be"]:
                level = entry + d * policy.breakeven_r * risk_px
                if (hi >= level) if d > 0 else (lo <= level):
                    pos["be"] = True
                    if (entry > pos["stop"]) if d > 0 else (entry < pos["stop"]):
                        pos["stop"], pos["kind"] = entry, "breakeven"
            if pos["be_level"] is not None and ((hi >= pos["be_level"]) if d > 0 else (lo <= pos["be_level"])):
                if (pos["be_level"] > pos["stop"]) if d > 0 else (pos["be_level"] < pos["stop"]):
                    pos["stop"], pos["kind"] = pos["be_level"], "breakeven"     # vale a partir da barra seguinte
                pos["be_level"] = None
            if target is not None and ((hi >= target) if d > 0 else (lo <= target)):
                close_all(i, max(op, target) if d > 0 else min(op, target), pos["target_kind"],
                          "open" if (op >= target if d > 0 else op <= target) else "intrabar")
                closed = True
                break
            observe(i, lo if d > 0 else hi, hi if d > 0 else lo)
            # no fechamento
            new = None
            if policy.trailing_atr and np.isfinite(atr_v[i]):
                new = c[i] - d * policy.trailing_atr * atr_v[i]
            if policy.trailing_bars and i - policy.trailing_bars + 1 >= i0:
                window = slice(i - policy.trailing_bars + 1, i + 1)
                candidate = l[window].min() if d > 0 else h[window].max() + spr[i]
                new = candidate if new is None else (max(new, candidate) if d > 0 else min(new, candidate))
            if new is not None and ((new > pos["stop"]) if d > 0 else (new < pos["stop"])):
                pos["stop"], pos["kind"] = new, "trailing"
                pos["trailing_applied"] = True
            if policy.max_bars and i - i0 + 1 >= policy.max_bars:
                close_all(i, fill_exit(c[i], spr_close[i]), "time")
                closed = True
                break
            if policy.eod_exit and last_of_day[i]:
                close_all(i, fill_exit(c[i], spr_close[i]), "eod")
                closed = True
                break
            if policy.keep_original_exits and i == exit_orig and reason_orig in _CLOSE_EXITS:
                kind = next(k for k, v in EXIT_REASONS.items() if v == reason_orig)
                close_all(i, fill_exit(c[i], spr_close[i]), kind)
                closed = True
                break
            if recovery is not None and i < n - 1:
                mark = c[i] + (spr_close[i] if d < 0 else 0.0)
                adverse = (entry - mark) * d
                if pos["signal_bar"] is not None and policy.recovery_invalidate:
                    k = pos["signal_bar"]
                    if (mark < l[k]) if d > 0 else (mark > h[k] + spr[k]):
                        pending_recovery = "invalidation"
                elif (pos["adds"] < policy.recovery_max_adds and pos["kind"] == "stop"
                      and policy.recovery_zone_r * risk_px <= adverse < risk_px):
                    if recovery == "saida":
                        if signals["continuation"][d][i]:
                            pending_recovery = "saida"
                    elif signals["reversal"][d][i]:
                        pending_recovery, pos["pending_signal"] = recovery, i
            if temporal is not None and temporal.enabled:
                available=bar_end_in_source(times.iloc[i],observation_timeframe)
                age=source_age_ms(times.iloc[i0],available)
                mark=c[i]+(spr_close[i] if d<0 else 0)
                net=pos["pnl"]+sum((mark-price)*d*ppu*vol for price,vol,opened in pos["lots"])
                if cfg.swap:net+=sum(spec.swap_money(d,vol,times.iloc[opened],times.iloc[i]) for price,vol,opened in pos["lots"])
                decision,er_context=decide(temporal,age,float(net),er_values,i,direction=d,opened_index=i0)
                if decision not in ("hold","unavailable"):
                    pending_temporal=decision
                    temporal_trace.append(dict(event="decision",cycle_seq=len(out),available_at=available.isoformat(),opened_at=times.iloc[i0].isoformat(),age_ms=age,net_observed=float(net),reason=decision,**er_context))
            if i < n - 1:
                balances[i] += pos["pnl"]
                mark = c[i] + (spr_close[i] if d < 0 else 0)
                floating[i] += pos["pnl"]
                marked_pnl = pos["pnl"]
                for price, vol, opened in pos["lots"]:
                    marked = (mark - price) * d * ppu * vol
                    floating[i] += marked
                    marked_pnl += marked
                    if cfg.swap:
                        accrued_swap = spec.swap_money(d, vol, times.iloc[opened], times.iloc[i])
                        floating[i] += accrued_swap
                        marked_pnl += accrued_swap
                if journal is not None:
                    journal.record(len(out), i, "mark", "close", pos["remaining"], pos["pnl"],
                                   source_seq=getattr(t, "seq", None), net_pnl=marked_pnl, direction=d)
        if not closed:
            close_all(n - 1, fill_exit(c[n - 1], spr_close[n - 1]), "end")
    closed_balance = cfg.initial_equity + np.cumsum(closed_changes[:-1]) + np.cumsum(flows)
    balances += closed_balance
    floating += closed_balance
    performance = unitized_equity(floating, flows, cfg.initial_equity)
    valuation = valuation_metadata(spec, cfg)
    if policy.grid_levels > 0:
        valuation.update(grid_levels_excluded_by_stop=grid_excluded_by_stop,
                         grid_without_spacing=grid_without_spacing,
                         grid_fill_basis="ohlc_order_assumed",
                         grid_partial_policy="suppressed_when_grid_active" if policy.partial_r else "off")
    trajectory=journal.payload(valuation) if journal is not None else {}
    if temporal is not None and temporal.enabled:
        trajectory.update(temporal_decisions=temporal_trace,temporal_policy=temporal.to_dict(),temporal_time_basis="source_clock_elapsed; not qualified session time")
    return SimResult(out, skipped, approximate, adds, capped, stats_volume[0], source_seqs=source_seqs,
                     account_balance=pd.Series(balances, index=pd.DatetimeIndex(times), dtype=float),
                     floating_equity=pd.Series(floating, index=pd.DatetimeIndex(times), dtype=float),
                     performance_equity=pd.Series(performance, index=pd.DatetimeIndex(times), dtype=float),
                     account_cashflows=pd.Series(flows, index=pd.DatetimeIndex(times), dtype=float),
                     metrics={**floating_metrics(performance, cfg.initial_equity),
                              "floating_drawdown_basis": "unitized_initial_capital" if np.any(flows) else "account_equity"},
                     valuation=valuation,
                     trajectory=trajectory, cases=cases)
