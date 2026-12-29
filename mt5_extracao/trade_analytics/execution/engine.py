"""
Motor de re-simulação (T16.6). Pega as entradas de um run (horário, direção, preço, stop inicial, alvo, volume) e
refaz a gestão da posição barra a barra, com as MESMAS regras de execução do backtester (`strategies/backtester.py`):

- ordem dentro da barra: saída por sinal na abertura → stop → parcial → alvo → no fechamento: trailing, tempo, fim do
  dia. Com stop e alvo na mesma barra, o stop vem primeiro (conservador);
- gap: stop preenchido na abertura quando ela já passou do nível;
- compra fecha no bid, venda no ask; spread por barra (`execution_spreads`), escorregamento e comissão do
  `BacktestConfig`; swap pelo `SymbolSpec`.

As saídas que não dependem do preço (sinal da estratégia, tempo, fim do dia, fim dos dados) são as do run original:
com `keep_original_exits`, a posição sai na mesma barra em que saiu de verdade, se ainda estiver aberta. Isso é o que
torna o modo base idêntico ao backtest (paridade testada) e os outros modos comparáveis a ele.

    policy = ExitPolicy.from_rules(strategy.exit_rules())     # modo base do robô Python
    result = simulate(trades, bars, spec, cfg, policy, atr)    # trades = ledger.load(...) de um run
"""
from dataclasses import dataclass, field, replace
from typing import List, Optional

import numpy as np
import pandas as pd

from mt5_extracao.strategies.backtester import EXIT_REASONS, BacktestConfig, SymbolSpec, Trade, execution_spreads
from mt5_extracao.strategies.settlement import PositionPnl, partial_volume
from mt5_extracao.strategies.temporal import TemporalPolicy,source_age_ms
from mt5_extracao.strategies.equity import cashflow_values, floating_metrics, unitized_equity, valuation_metadata

_PRICE_EXITS = {EXIT_REASONS[k] for k in ("stop", "breakeven", "trailing", "target")}
_OPEN_EXITS = {EXIT_REASONS[k] for k in ("signal","time_absolute","time_progress","time_gain","time_loss","time_tie","time_er","time_donchian","time_atr")}                         # saem na abertura da barra
_CLOSE_EXITS = {EXIT_REASONS[k] for k in ("time", "eod", "end")}   # saem no fechamento da barra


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

    gradient: Optional[dict] = None
    partial_plan: Optional[dict] = None
    source_grid: bool = False  # a raiz persistida já foi dimensionada para a grade
    grid_target: bool = True
    protection: Optional[dict] = None
    order_policy: Optional[dict] = None
    stepped_trailing: Optional[object] = None
    guard_offset: Optional[float] = None
    temporal: Optional[TemporalPolicy] = None

    @classmethod
    def from_rules(cls, rules, *, signal_context=False) -> "ExitPolicy":
        """O modo base de uma estratégia Python: as regras de saída dela."""
        if getattr(rules, "move_guard_from_signal_stop", False) and not signal_context:
            raise ValueError("Re-simulação base com Move Guard exige os níveis do sinal por barra; "
                             "este percurso ainda não os reconstrói. Use o backtest da estratégia; "
                             "o replay nativo mantém seu aceite próprio.")
        return cls(target_r=None, use_original_target=True, partial_r=rules.partial_r,
                   partial_fraction=rules.partial_fraction, breakeven_after_partial=rules.breakeven_after_partial,
                   trailing_atr=rules.trailing_atr, max_bars=rules.max_bars, eod_exit=rules.eod_exit, temporal=rules.temporal,
                   stepped_trailing=rules.stepped_trailing,
                   guard_offset=rules.signal_stop_offset_points if rules.move_guard_from_signal_stop else None)

    def gradient_plan(self):
        if self.gradient is not None:
            from mt5_extracao.composition.ultra_gradients import validate
            return validate(self.gradient)
        if not self.grid_levels:
            return None
        from .modes import gradient
        if (bool(self.grid_spacing_atr) == bool(self.grid_spacing_points) or
                self.grid_direction not in ("favor", "contra") or
                self.grid_spacing_atr and self.grid_direction == "favor"):
            raise ValueError("Confira a direção e a distância do gradiente.")
        mode = ("gradiente_dinamico" if self.grid_spacing_atr else
                "gradiente_direcional" if self.grid_direction == "favor" else "gradiente_fixo")
        return gradient(mode, dict(niveis=self.grid_levels, k_atr=self.grid_spacing_atr,
                                   espacamento_pontos=self.grid_spacing_points, fator_lote=self.grid_lot_factor,
                                   teto_lotes=self.grid_max_volume or 0))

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


def _bar_index(times: pd.Series, when) -> Optional[int]:
    k = int(times.searchsorted(pd.Timestamp(when), side="left"))
    return k if k < len(times) else None


def simulate(trades: pd.DataFrame, bars: pd.DataFrame, spec: SymbolSpec, cfg: BacktestConfig,
             policy: ExitPolicy, atr: Optional[pd.Series] = None, cashflows=None,
             observation_timeframe=None, *, execution_timeframe=None, signals=None) -> SimResult:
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
    from mt5_extracao import timeframes
    from mt5_extracao.strategies.backtester import _signal_price, execution_quotes
    clock = timeframes.parse(execution_timeframe) if execution_timeframe else None
    if execution_timeframe and clock is None:
        raise ValueError("Tempo de execução inválido para comparar.")
    bar_minutes = clock.minutes if clock else None
    min_change = max(spec.execution_profile.get("stops_level") or 0,
                     spec.execution_profile.get("freeze_level") or 0) * spec.point

    def price_level(value):
        return _signal_price(value, spec.tick) if spec.execution_profile else value

    def level_ok(distance):
        return distance > 0 and distance + spec.tick * 1e-9 >= min_change

    spr, spr_open, spr_close = execution_spreads(data, spec, cfg, bar_minutes=bar_minutes)
    o, h, l, c, ask_open, ask_high, ask_low, ask_close = execution_quotes(data, spec, spr, spr_open, spr_close)
    slip = cfg.slippage_points * spec.point
    ppu = spec.money_per_price_unit
    days = times.dt.normalize().to_numpy()
    if bar_minutes:
        last_of_day = (times + pd.Timedelta(minutes=bar_minutes)).dt.normalize().to_numpy() != days
    else:
        last_of_day = np.append(days[1:] != days[:-1], True) if len(days) else np.array([], dtype=bool)
    atr_v = np.asarray(atr, dtype=float) if atr is not None else np.full(len(data), np.nan)
    from mt5_extracao.strategies import gradient as ladder, grid_orders
    plan = policy.gradient_plan()
    cycles = []
    if plan:
        stages, breakeven, require_add = ladder.schedule(plan, policy, policy.partial_plan)
    if policy.guard_offset is not None and signals is None:
        raise ValueError("O Move Guard exige os níveis do sinal por barra.")
    temporal=policy.temporal;temporal_trace=[]
    from mt5_extracao.strategies.temporal_er import observation_values,decide
    er_values=observation_values(temporal,data)
    if temporal is not None:
        if not isinstance(temporal,TemporalPolicy):raise ValueError("Política temporal exige contrato tipado.")
        if temporal.enabled and observation_timeframe is None:
            raise ValueError("Política temporal requer timeframe explícito.")
        from mt5_extracao.trade_analytics.trajectories.clocks import bar_end_in_source
    out: List[Trade] = []
    source_seqs = []
    skipped = approximate = adds = capped = 0
    stats_volume = [0.0]
    n = len(data)
    balances = np.zeros(n, dtype=float)
    floating = np.zeros(n, dtype=float)
    closed_changes = np.zeros(n + 1, dtype=float)

    for t in trades.sort_values("entry_time").itertuples(index=False):
        d = int(t.direction) if t.direction in (1, -1) else 0
        if (not d or pd.isna(t.entry_time) or not n or
                any(pd.isna(v) or not np.isfinite(float(v)) for v in (t.entry_price,t.stop_price,t.volume))):
            skipped += 1
            continue
        i0 = _bar_index(times, t.entry_time)
        if i0 is None:
            skipped += 1
            continue
        entry, stop, volume = float(t.entry_price), float(t.stop_price), float(getattr(t, "initial_lots", t.volume))
        risk_px = (entry - stop) * d
        if not np.isfinite(risk_px) or risk_px <= 0 or volume <= 0:
            skipped += 1
            continue
        if times.iloc[i0] != pd.Timestamp(t.entry_time):
            approximate += 1
        if policy.target_r is not None:
            target = price_level(entry + d * policy.target_r * risk_px)
        elif policy.use_original_target and t.target_price is not None and not pd.isna(t.target_price):
            target = float(t.target_price)
        else:
            target = None
        exit_orig = _bar_index(times, t.exit_time) if not pd.isna(t.exit_time) else None
        reason_orig = t.exit_reason
        result = PositionPnl(spec, cfg, d, volume, times)
        if plan and policy.grid_target and plan["target_milli_r"]:
            target = _signal_price(entry + d * risk_px * plan["target_milli_r"] / 1000, spec.tick)
        pos = {"dir": d, "stop": stop, "stop_kind": "stop", "remaining": volume, "volume": volume, "i": i0,
               "entry": entry, "target": target, "risk_px": risk_px, "result": result,
               "partial": False, "be": False, "lots": [[entry, volume, i0]]}
        grid = None
        entry_phase = getattr(t, "entry_phase", "open")
        if entry_phase == "intrabar" and (not plan or not policy.order_policy or
                policy.order_policy["mode"] not in ("limit", "stop", "stop_limit")):
            raise ValueError("Falta a ordem de origem da entrada intrabar.")
        pos["entry_phase"] = entry_phase
        if plan:
            grid = ladder.Gradient(plan, spec, cfg, d, entry, stop, target, atr_v[i0 - 1] if i0 else np.nan,
                                   cap=policy.grid_max_volume)
            if policy.source_grid or policy.order_policy:
                funds = float(t.equity_before)
                budget = grid.bind_reference(funds, cfg.risk_per_trade, cfg.compound)
            if policy.source_grid:
                grid.reserve(entry, target, budget, funds, fixed=volume,
                             spread=spr[i0] if entry_phase == "intrabar" else spr_open[i0])
            pos["grid"] = grid
            grid.start(pos)

        def fill_exit(bid, ask):
            return (ask if d < 0 else bid) - d * slip

        def close_part(vol, price, i, kind="partial", phase="intrabar"):
            # Fecha os lotes do mais antigo para o mais novo, inclusive no gradiente.
            price = price_level(price)
            if not np.isfinite(price):
                raise ValueError("Preço de saída fora da grade do contrato.")
            left = vol
            for lot in pos["lots"]:
                take = min(lot[1], left)
                if take <= 0:
                    continue
                result.close(lot[0], price, take, lot[2], i)
                lot[1] = round(lot[1] - take, 8)
                left = round(left - take, 8)
            pos["lots"] = [lot for lot in pos["lots"] if lot[1] > 1e-12]
            pos["remaining"] = round(pos["remaining"] - vol, 8)
            if journal is not None:
                journal.record(len(out), i, kind, phase, pos["remaining"], result.realized,
                               direction=d,
                               source_seq=getattr(t, "seq", None), fill_price=price, fill_volume=vol,
                               net_pnl=result.realized if kind == "exit" else None)
            return price

        def record(i, kind, phase, price, qty):
            if journal is not None:
                journal.record(len(out), i, kind, phase, pos["remaining"], result.realized,
                               direction=d, source_seq=getattr(t, "seq", None), fill_price=price, fill_volume=qty)

        def close_all(i, price, reason, phase=None):
            pos["peak_volume"] = grid.peak if grid else volume
            risk_money = grid.aggregate if policy.source_grid else risk_px * ppu * volume
            phase = phase or ("open" if reason == "signal" else "close" if reason in ("time", "eod", "end") else "intrabar")
            price = close_part(pos["remaining"], price, i, "exit", phase)
            out.append(Trade(direction=d, entry_time=times.iloc[i0], exit_time=times.iloc[i], entry_price=entry,
                             exit_price=float(price), volume=float(pos["peak_volume"]), pnl=result.realized,
                             r_multiple=float(result.realized / risk_money), bars=i - i0 + 1,
                             exit_reason=EXIT_REASONS[reason], equity_before=float("nan"), stop_price=stop,
                             target_price=target))
            source_seqs.append(getattr(t, "seq", None))
            balances[i] += result.realized
            floating[i] += result.realized
            closed_changes[i + 1] += result.realized

        closed = False
        stats_volume[0] = max(stats_volume[0], volume)
        if journal is not None:
            journal.record(len(out), i0, "entry", entry_phase, volume, result.realized,
                           direction=d,
                           source_seq=getattr(t, "seq", None), fill_price=entry, fill_volume=volume)
        pending_temporal=None
        replay_signals = (signals is not None and policy.keep_original_exits and plan is not None
                          and "exit_long" in signals and "exit_short" in signals)
        exit_flags = signals["exit_long" if d>0 else "exit_short"].to_numpy() if replay_signals else None
        for i in range(i0, n):
            if policy.eod_exit and i > i0 and days[i] != days[i - 1]:
                op = ask_open[i] if d < 0 else o[i]
                crossed = (op - pos["stop"]) * d <= 0
                reached = target is not None and (op - target) * d >= 0
                kind = pos["stop_kind"] if crossed else "target" if reached else "eod_gap"
                close_all(i, op if reached and not crossed else fill_exit(o[i], ask_open[i]), kind, "open")
                closed = True
                break
            if pending_temporal:
                op=ask_open[i] if d < 0 else o[i]
                stop_gap=op<=pos["stop"] if d>0 else op>=pos["stop"]
                target_gap=target is not None and (op>=target if d>0 else op<=target)
                reason=pos["stop_kind"] if stop_gap else "target" if target_gap else pending_temporal
                temporal_trace.append(dict(event="execution",cycle_seq=len(out),available_at=times.iloc[i].isoformat(),requested=pending_temporal,reason=reason))
                close_all(i,op if target_gap and not stop_gap else fill_exit(o[i],ask_open[i]),reason,"open");closed=True;break
            # O resultado de outro método pode mudar o prazo por lucro/perda.
            # Reavaliar as condições usando só os fechamentos disponíveis.
            prior_exit = (policy.keep_original_exits and i == exit_orig and reason_orig in _OPEN_EXITS and
                          not replay_signals and (not temporal or not temporal.enabled or
                                                  reason_orig == EXIT_REASONS["signal"]))
            if i > i0 and (prior_exit or (replay_signals and exit_flags[i-1])):
                kind = "signal" if replay_signals else next(k for k,v in EXIT_REASONS.items() if v==reason_orig)
                close_all(i, fill_exit(o[i], ask_open[i]), kind,"open")
                closed = True
                break
            lo, hi, op = (l[i], h[i], o[i]) if d > 0 else (ask_low[i], ask_high[i], ask_open[i])
            lo, hi = min(lo, op), max(hi, op)
            if grid:
                quotes = (o[i], h[i], l[i], c[i], ask_open[i], ask_high[i], ask_low[i], ask_close[i])
                exit_at = grid.manage(pos, i, quotes, spr[i], record, stages, breakeven, require_add=require_add)
                target = pos["target"]
                if exit_at:
                    close_all(i, *exit_at)
                    closed = True
                    break
            elif (lo <= pos["stop"]) if d > 0 else (hi >= pos["stop"]):
                level = min(op, pos["stop"]) if d > 0 else max(op, pos["stop"])
                close_all(i, level - d * slip, pos["stop_kind"],
                          "open" if (op <= pos["stop"] if d > 0 else op >= pos["stop"]) else "intrabar")
                closed = True
                break
            if policy.partial_r and not pos["partial"] and not grid:
                level = price_level(entry + d * policy.partial_r * risk_px)
                before_target = target is None or (target - level) * d > 0
                if before_target and (level-entry)*d > 0 and (hi >= level if d > 0 else lo <= level):
                    step = spec.volume_step or spec.volume_min
                    part = partial_volume(volume, policy.partial_fraction, step)
                    if part >= spec.volume_min and pos["remaining"] - part >= spec.volume_min - 1e-12:
                        pos["partial"] = True
                        close_part(part, max(op, level) if d > 0 else min(op, level), i,
                                   phase="open" if (op >= level if d > 0 else op <= level) else "intrabar")
                        if policy.breakeven_after_partial and level_ok((level - entry) * d):
                            pos["stop"] = max(pos["stop"], entry) if d > 0 else min(pos["stop"], entry)
                            pos["stop_kind"] = "breakeven"
            if grid and policy.breakeven_r and not pos["be"]:
                mean = grid.price(grid.mean(pos))
                mark = ask_close[i] if d < 0 else c[i]
                if (mark-mean)*d >= policy.breakeven_r*risk_px:
                    pos["be"] = grid.improve(pos, mean, mark, "breakeven")
            elif not grid and policy.breakeven_r and not pos["be"]:
                level = price_level(entry + d * policy.breakeven_r * risk_px)
                before_target = target is None or (target - level) * d > 0
                if before_target and level_ok((level-entry)*d) and (hi >= level if d > 0 else lo <= level):
                    pos["be"] = True
                    if (entry > pos["stop"]) if d > 0 else (entry < pos["stop"]):
                        pos["stop"], pos["stop_kind"] = entry, "breakeven"
            if not grid and target is not None and ((hi >= target) if d > 0 else (lo <= target)):
                close_all(i, max(op, target) if d > 0 else min(op, target), "target",
                          "open" if (op >= target if d > 0 else op <= target) else "intrabar")
                closed = True
                break
            # no fechamento
            new = None
            if policy.trailing_atr and np.isfinite(atr_v[i]):
                new = c[i] - d * policy.trailing_atr * atr_v[i]
            if policy.trailing_bars and i - policy.trailing_bars + 1 >= i0:
                window = slice(i - policy.trailing_bars + 1, i + 1)
                candidate = l[window].min() if d > 0 else h[window].max() + spr[i]
                new = candidate if new is None else (max(new, candidate) if d > 0 else min(new, candidate))
            if new is not None:
                new = price_level(new)
                mark = ask_close[i] if d < 0 else c[i]
                if (new - pos["stop"]) * d > 0 and level_ok((mark - new) * d):
                    pos["stop"], pos["stop_kind"] = new, "trailing"
            mark = ask_close[i] if d < 0 else c[i]
            if policy.stepped_trailing:
                s = policy.stepped_trailing
                trigger, distance, step = [round(x * spec.point / spec.tick)
                                           for x in (s.trigger_points, s.distance_points, s.step_points)]
                favor = (mark - entry) * d / spec.tick
                if min(trigger, distance, step) < 1:
                    raise ValueError("Degraus do trailing menores que o tick.")
                if favor + 1.e-9 >= trigger:
                    advance = (int(favor + 1.e-9) - trigger) // step * step
                    new = _signal_price(entry + d * (trigger + advance - distance) * spec.tick, spec.tick)
                    if (new - pos["stop"]) * d > 0 and level_ok((mark - new) * d):
                        pos["stop"], pos["stop_kind"] = new, "trailing"
            if policy.guard_offset is not None:
                from mt5_extracao.strategies.backtester import _signal_stop_price
                raw = signals["stop_long" if d > 0 else "stop_short"].iloc[i]
                guard = _signal_stop_price(raw, d, policy.guard_offset * spec.point, spec.tick)
                if (np.isfinite(guard) and 0 < guard < np.finfo(float).max and
                        level_ok((mark - guard) * d) and (guard - pos["stop"]) * d > 0):
                    pos["stop"], pos["stop_kind"] = guard, "trailing"
            if grid and policy.protection:
                grid_orders.protection_at_close(pos, i, policy.protection, spec, quotes, l, h, atr_v, spr[i])
            if policy.max_bars and i - i0 + 1 >= policy.max_bars:
                close_all(i, fill_exit(c[i], ask_close[i]), "time")
                closed = True
                break
            if policy.eod_exit and last_of_day[i]:
                close_all(i, fill_exit(c[i], ask_close[i]), "eod")
                closed = True
                break
            if policy.keep_original_exits and i == exit_orig and reason_orig in _CLOSE_EXITS:
                kind = next(k for k, v in EXIT_REASONS.items() if v == reason_orig)
                close_all(i, fill_exit(c[i], ask_close[i]), kind)
                closed = True
                break
            mark = ask_close[i] if d < 0 else c[i]
            net = result.mark(mark, pos["lots"], i)
            if temporal is not None and temporal.enabled and not (replay_signals and exit_flags[i]):
                available=bar_end_in_source(times.iloc[i],observation_timeframe)
                opened_at = times.iloc[i0]
                if entry_phase == "intrabar":
                    opened_at = bar_end_in_source(opened_at, observation_timeframe)
                age=source_age_ms(opened_at,available)
                decision,er_context=decide(temporal,age,float(net),er_values,i,direction=d,opened_index=i0)
                if decision not in ("hold","unavailable"):
                    pending_temporal=decision
                    temporal_trace.append(dict(event="decision",cycle_seq=len(out),available_at=available.isoformat(),opened_at=opened_at.isoformat(),age_ms=age,net_observed=float(net),reason=decision,**er_context))
            if i < n - 1:
                balances[i] += result.realized
                floating[i] += net
                if journal is not None:
                    journal.record(len(out), i, "mark", "close", pos["remaining"], result.realized,
                                   source_seq=getattr(t, "seq", None), net_pnl=net, direction=d)
        if not closed:
            close_all(n - 1, fill_exit(c[n - 1], ask_close[n - 1]), "end")
        if grid:
            cycles.append(grid.stats())
            stats_volume[0] = max(stats_volume[0], grid.peak)
            adds += len(grid.fills) - 1
            capped += grid.capped
    closed_balance = cfg.initial_equity + np.cumsum(closed_changes[:-1]) + np.cumsum(flows)
    balances += closed_balance
    floating += closed_balance
    performance = unitized_equity(floating, flows, cfg.initial_equity)
    trajectory=journal.payload(valuation_metadata(spec,cfg)) if journal is not None else {}
    if temporal is not None and temporal.enabled:
        trajectory.update(temporal_decisions=temporal_trace,temporal_policy=temporal.to_dict(),temporal_time_basis="source_clock_elapsed; not qualified session time")
    if plan and journal is not None:
        trajectory.update(gradient=plan, gradient_cycles=cycles, order_policy=policy.order_policy)
    return SimResult(out, skipped, approximate, adds, capped, stats_volume[0], source_seqs=source_seqs,
                     account_balance=pd.Series(balances, index=pd.DatetimeIndex(times), dtype=float),
                     floating_equity=pd.Series(floating, index=pd.DatetimeIndex(times), dtype=float),
                     performance_equity=pd.Series(performance, index=pd.DatetimeIndex(times), dtype=float),
                     account_cashflows=pd.Series(flows, index=pd.DatetimeIndex(times), dtype=float),
                     metrics={**floating_metrics(performance, cfg.initial_equity),
                              **({"gradient": ladder.summary(plan, cycles)} if plan else {}),
                              "floating_drawdown_basis": "unitized_initial_capital" if np.any(flows) else "account_equity"},
                     valuation=valuation_metadata(spec, cfg),
                     trajectory=trajectory)
