"""
Backtester barra a barra com custos reais e dimensionamento por risco.

    resultado = run_backtest(df, get_strategy("donchian"), spec, BacktestConfig(risk_per_trade=0.01))
    resultado.metrics["profit_factor"]

Premissas (conservadoras; ver docs/estrategias.md):
1. Barras do MT5 são BID. Compra entra no ASK e sai no BID; venda entra no BID e sai no ASK.
   ASK = bid + spread × point.
   O spread vem da coluna `spread` de cada barra (pontos) ou de spec.spread_points. Essa coluna é o MENOR
   spread do período da barra; com o spread medido nos ticks (spec.spread_by_hour, de `mt5x specs --calibrate`),
   cada execução paga o maior dos dois: o da barra ou o típico daquela hora (na abertura de uma barra que
   começa na hora cheia, o do primeiro tick da hora, que na virada do dia é bem maior).
2. Sinal no fechamento da barra i -> execução na abertura da barra i+1 (+ slippage).
3. Stop e alvo tocados na mesma barra: conta o STOP. Gap além do stop executa na abertura.
4. Lote = capital × risco / perda por lote no stop, arredondado para baixo no volume_step.
   Abaixo do lote mínimo, a operação é pulada (skipped_min_lot).
5. Drawdown medido na curva de capital das operações fechadas.
6. Swap: a posição que atravessa a virada do dia paga (ou recebe) o swap do símbolo, em pontos por lote por
   noite, triplo no dia da semana informado pela corretora. Só o modo "em pontos" é calculado.
"""
import math
from dataclasses import asdict, dataclass, field
from decimal import Decimal, ROUND_FLOOR, ROUND_HALF_UP
from typing import Dict, List, Optional

import numpy as np
import pandas as pd

from .base import ExitRules, Strategy
from .settlement import PositionPnl, partial_volume
from .equity import cashflow_values, floating_metrics, unitized_equity, valuation_metadata

EXIT_REASONS = {
    "stop": "stop", "breakeven": "stop no zero a zero", "trailing": "stop móvel", "target": "alvo",
    "time_absolute":"prazo absoluto", "time_progress":"prazo sem lucro mínimo",
    "time_gain":"prazo de ganho", "time_loss":"prazo de perda", "time_tie":"prazo de empate", "time_er":"eficiência baixa após idade mínima", "time_donchian":"retorno ao canal sem renovação", "time_atr":"horizonte ATR limitado",
    "signal": "sinal de saída", "time": "tempo máximo", "eod": "fim do dia", "end": "fim dos dados",
    "eod_gap": "fim do dia sem cotação · abertura seguinte",
}


@dataclass
class SymbolSpec:
    symbol: str = ""
    point: float = 0.01
    digits: int = 2
    tick_size: float = 0.0        # 0 = igual ao point
    tick_value: float = 1.0       # valor de 1 tick para 1 lote, na moeda da conta
    volume_min: float = 1.0
    volume_step: float = 1.0
    volume_max: float = 1e6
    contract_size: float = 1.0
    currency_profit: str = ""
    spread_points: float = 0.0    # usado quando os dados não têm a coluna spread
    swap_long: float = 0.0        # swap de uma noite comprado, por lote (em pontos, se swap_mode == 1)
    swap_short: float = 0.0       # swap de uma noite vendido
    swap_mode: int = 0            # SYMBOL_SWAP_MODE do MT5: 1 = em pontos (o único calculado aqui)
    swap_triple_day: int = 3      # dia do swap triplo, como no MT5 (0 = domingo ... 3 = quarta)
    spread_by_hour: Optional[tuple] = None   # spread real por hora do dia, em pontos (mt5x specs --calibrate)
    spread_at_open: Optional[tuple] = None   # spread no primeiro tick de cada hora (o que a abertura da barra paga)
    known: bool = True            # False = especificação genérica (rode `mt5x specs`)
    provenance: dict = field(default_factory=dict)  # Vigência/conhecimento separados da disponibilidade atual.

    execution_profile: dict = field(default_factory=dict)  # Referências nativas, sem credenciais ou login.

    def swap_nights(self, entry_time, exit_time) -> int:
        """Viradas de dia entre a entrada e a saída, contando três na noite do swap triplo; fim de semana não conta."""
        day, last = pd.Timestamp(entry_time).normalize(), pd.Timestamp(exit_time).normalize()
        nights = 0
        while day < last:
            if day.weekday() < 5:                                   # segunda a sexta
                nights += 3 if (day.weekday() + 1) % 7 == self.swap_triple_day else 1
            day += pd.Timedelta(days=1)
        return nights

    def swap_money(self, direction: int, volume: float, entry_time, exit_time) -> float:
        """Swap da posição na moeda da conta (negativo = custo). Zero se o modo do símbolo não é em pontos."""
        rate = self.swap_long if direction > 0 else self.swap_short
        if self.swap_mode != 1 or not rate:
            return 0.0
        return rate * self.point * self.money_per_price_unit * volume * self.swap_nights(entry_time, exit_time)

    @property
    def tick(self) -> float:
        return self.tick_size if self.tick_size and self.tick_size > 0 else self.point

    @property
    def money_per_price_unit(self) -> float:
        """Valor (moeda da conta) de 1,0 de variação de preço para 1 lote."""
        return self.tick_value / self.tick

    def lots_for_risk(self, risk_money: float, stop_distance: float) -> float:
        """Maior lote (múltiplo de volume_step) cuja perda no stop não passa de risk_money; 0 se < mínimo."""
        if not all(math.isfinite(v) for v in (risk_money, stop_distance)):
            raise ValueError("Risco e distância do stop devem ser finitos; confira os dados da operação.")
        if stop_distance <= 0 or risk_money <= 0:
            return 0.0
        values = (self.tick, self.tick_value, self.volume_min, self.volume_step, self.volume_max)
        if not all(math.isfinite(v) and v > 0 for v in values) or self.volume_max < self.volume_min:
            raise ValueError("Especificação de tick/lote inválida; atualize o contrato do símbolo com mt5x specs.")
        tick, tick_value, minimum, step, maximum = (Decimal(str(v)) for v in values)
        raw = Decimal(str(risk_money)) * tick / (Decimal(str(stop_distance)) * tick_value)
        # Aplicar o teto ANTES de quantizar preserva o passo mesmo se o teto não for múltiplo.
        # Decimal evita promover um volume acima do orçamento com um epsilon absoluto.
        vol = (min(raw, maximum) / step).to_integral_value(rounding=ROUND_FLOOR) * step
        return float(vol) if vol >= minimum else 0.0


@dataclass
class BacktestConfig:
    initial_equity: float = 100_000.0
    risk_per_trade: float = 0.01       # 1% do capital por operação
    slippage_points: float = 0.0       # por execução a mercado
    commission_per_lot: float = 0.0    # por lote e por lado, na moeda da conta
    compound: bool = True              # risco sobre o capital atual (False = capital inicial)
    swap: bool = True                  # cobra o swap das posições que viram o dia
    real_spread: bool = True           # usa o spread medido nos ticks, quando a especificação tem (senão, o da barra)


@dataclass
class Trade:
    direction: int
    entry_time: pd.Timestamp
    exit_time: pd.Timestamp
    entry_price: float
    exit_price: float
    volume: float
    pnl: float
    r_multiple: Optional[float]
    bars: int
    exit_reason: str
    equity_before: float
    stop_price: Optional[float] = None     # stop inicial (o Laboratório re-simula a partir dele; T16.6)
    target_price: Optional[float] = None   # alvo inicial, quando houve

    @property
    def return_pct(self) -> float:
        return self.pnl / self.equity_before if self.equity_before else 0.0


@dataclass
class BacktestResult:
    strategy: str
    trades: List[Trade]
    equity: pd.Series
    metrics: Dict[str, float]
    skipped_min_lot: int = 0
    skipped_gap: int = 0
    config: BacktestConfig = field(default_factory=BacktestConfig)
    account_balance: pd.Series = field(default_factory=lambda: pd.Series(dtype=float))
    floating_equity: pd.Series = field(default_factory=lambda: pd.Series(dtype=float))
    performance_equity: pd.Series = field(default_factory=lambda: pd.Series(dtype=float))
    account_cashflows: pd.Series = field(default_factory=lambda: pd.Series(dtype=float))
    valuation: dict = field(default_factory=dict)
    trajectory: dict = field(default_factory=dict)
    signal_signature: str = ""

    def trades_frame(self) -> pd.DataFrame:
        rows = [asdict(t) for t in self.trades]
        cols = list(Trade.__dataclass_fields__)
        return pd.DataFrame(rows, columns=cols)


def compute_metrics(trades: List[Trade], initial_equity: float) -> Dict[str, float]:
    from mt5_extracao import profit_factor
    pf = profit_factor.fields(t.pnl for t in trades)
    if pf["profit_factor_status"] == "invalid_pnl":
        raise ValueError("PnL ausente ou inválido; confira as operações antes de calcular métricas.")
    pnl = np.array([t.pnl for t in trades], dtype=float)
    r = np.array([t.r_multiple for t in trades if t.r_multiple is not None], dtype=float)
    wins, losses = pnl[pnl > 0], pnl[pnl < 0]
    initial = Decimal(str(initial_equity))
    net = Decimal(0)
    equity = np.empty(len(trades) + 1, dtype=float)
    equity[0] = initial_equity
    reasons: Dict[str, int] = {}
    for i, t in enumerate(trades, 1):
        net += Decimal(str(t.pnl))
        equity[i] = float(initial + net)
        reasons[t.exit_reason] = reasons.get(t.exit_reason, 0) + 1
    peak = np.maximum.accumulate(equity)
    dd = np.divide(peak - equity, peak, out=np.zeros_like(peak), where=peak > 0)
    return {
        "trades": int(len(trades)),
        "win_rate": float(len(wins) / len(trades)) if trades else 0.0,
        **pf,
        "payoff": float(wins.mean() / -losses.mean()) if len(wins) and len(losses) else 0.0,
        "expectancy_r": float(r.mean()) if len(r) else (None if trades else 0.0),
        "total_r": float(r.sum()) if len(r) or not trades else None,
        "net_profit": float(net),
        "return_pct": float(net / initial) if initial_equity else 0.0,
        "max_drawdown_pct": float(dd.max()),
        "avg_bars": float(np.mean([t.bars for t in trades])) if trades else 0.0,
        "exit_reasons": reasons,
    }


def execution_spreads(data: pd.DataFrame, spec: "SymbolSpec", cfg: "BacktestConfig", *, bar_minutes=None):
    """
    Spread (em preço) de cada barra dentro dela, na abertura e no fechamento, como o backtest usa nas execuções.
    Separado de run_backtest para a re-simulação do Laboratório (T16.6) usar exatamente as mesmas regras.
    """
    n = len(data)
    times = pd.to_datetime(data["time"])
    if "spread" in data.columns:
        spread_pts = data["spread"].fillna(spec.spread_points).to_numpy(dtype=float)
    else:
        spread_pts = np.full(n, float(spec.spread_points))
    spr = spread_pts * spec.point
    # Spread de cada execução: na abertura (spr_open), no fechamento (spr_close) e dentro da barra (spr).
    spr_open = spr_close = spr
    if cfg.real_spread and spec.spread_by_hour and n:
        profile = np.array([np.nan if v is None else float(v) for v in spec.spread_by_hour]) * spec.point
        step = (pd.Timedelta(minutes=bar_minutes) if bar_minutes else
                times.diff().median() if n > 1 else pd.Timedelta(hours=1))
        hours = max(1, int(round(step / pd.Timedelta(hours=1)))) if step >= pd.Timedelta(hours=1) else 1
        open_hour = times.dt.hour.to_numpy()
        close_hour = (times + step - pd.Timedelta(minutes=1)).dt.hour.to_numpy()
        at_open = profile
        if spec.spread_at_open:
            at_open = np.array([np.nan if v is None else float(v) for v in spec.spread_at_open]) * spec.point
        on_the_hour = (times.dt.minute == 0).to_numpy()            # a barra abre na hora cheia?
        spr_open = np.fmax(spr, np.where(on_the_hour, at_open[open_hour], profile[open_hour]))
        spr_close = np.fmax(spr, profile[close_hour])
        # dentro da barra o spread foi, no mínimo, o menor das horas que ela cobre
        spanned = np.stack([profile[(open_hour + k) % 24] for k in range(min(hours, 24))])
        floor = np.where(np.isnan(spanned), np.inf, spanned).min(axis=0)
        spr = np.fmax(spr, np.where(np.isfinite(floor), floor, np.nan))
    return spr, spr_open, spr_close


def execution_quotes(data, spec, spr, spr_open, spr_close):
    """BID e ASK por barra no mesmo valor decimal dos níveis negociáveis.

    Só corrige ruído de representação junto de um tick. Não arredonda
    uma fração real do spread calibrado nem muda as barras dos sinais.
    """
    o, h, l, c = (data[k].to_numpy(dtype=float) for k in ("open", "high", "low", "close"))
    quotes = (o, h, l, c, o + spr_open, h + spr, l + spr, c + spr_close)
    if not spec.execution_profile:
        return quotes

    tick = spec.tick
    # Dividir os inteiros da fração decimal evita que multiplicar pelo
    # próprio tick binário recrie o resíduo que estamos retirando.
    numerator, denominator = Decimal(str(tick)).as_integer_ratio()

    def canonical(price):
        nearest = np.rint(price / tick) * numerator / denominator
        # Até quatro espaçamentos do float na escala da cotação.
        # O teto mantém a tolerância bem abaixo de um tick negociável.
        tolerance = np.minimum(4 * np.abs(np.spacing(nearest)), tick / 16)
        return np.where(np.abs(price - nearest) <= tolerance, nearest, price)

    return tuple(canonical(p) for p in quotes)


def _fixed_point_distance(points, spec, *, label):
    """Conversão de unidade de preço; o lote/PnL continuam no serviço existente."""
    if points is None:
        return None
    if (not spec.known or not spec.symbol or not math.isfinite(spec.point) or spec.point <= 0
            or not math.isfinite(spec.tick_size) or spec.tick_size < 0):
        raise ValueError(f"{label} fixo requer especificação conhecida de point/tick; atualize o ativo com mt5x specs.")
    distance = float(points) * spec.point
    ratio = distance / spec.tick
    if (not math.isfinite(distance) or distance <= 0 or not math.isfinite(ratio)
            or not math.isclose(ratio, round(ratio), rel_tol=0, abs_tol=1e-6)):
        raise ValueError(f"{label} em pontos não é múltiplo do tick do ativo; escolha uma distância válida.")
    return distance


def _signal_point_distance(points, spec):
    """Pontos do sinal → preço; o nível absoluto será normalizado no tick.

    Não exige distância múltipla de tick: uma EMA já pode estar entre ticks.
    Não infere stops/freeze do broker, ausentes do SymbolSpec.
    """
    if (not spec.known or not spec.symbol or not math.isfinite(spec.point) or spec.point <= 0
            or not math.isfinite(spec.tick_size) or spec.tick_size < 0):
        raise ValueError("Níveis do sinal requerem especificação conhecida de point/tick; atualize com mt5x specs.")
    distance = float(points) * spec.point
    if not math.isfinite(distance):
        raise ValueError("Distância do sinal excedeu o preço finito; confira pontos e especificação.")
    return distance


def _signal_price(level, tick):
    """Nível de sinal válido e positivo, no tick mais próximo (empate para cima)."""
    if not math.isfinite(level) or level == np.finfo(float).max or level <= 0:
        return np.nan
    value = float((Decimal(str(level)) / Decimal(str(tick))).to_integral_value(rounding=ROUND_HALF_UP)
                  * Decimal(str(tick)))
    return value if math.isfinite(value) and 0 < value < np.finfo(float).max else np.nan


def _signal_stop_price(raw, direction, offset, tick):
    if not math.isfinite(raw) or raw == np.finfo(float).max:
        return np.nan
    return _signal_price(raw - direction * offset, tick)


def _signal_signature(sig):
    """Sinais e níveis antes do fill. Mesmo contrato em todos os ambientes de pesquisa."""
    import hashlib
    h = hashlib.sha256()
    for name in ("entry_long", "entry_short", "exit_long", "exit_short",
                 "stop_long", "stop_short", "target_long", "target_short", "atr"):
        values = sig[name].to_numpy(dtype="<f8", copy=True)
        values[np.isnan(values)] = np.nan
        h.update(name.encode())
        h.update(values.tobytes())
    return h.hexdigest()


def run_backtest(df: pd.DataFrame, strategy: Strategy, spec: Optional[SymbolSpec] = None,
                 config: Optional[BacktestConfig] = None, start_index: int = 0,
                 signals: Optional[pd.DataFrame] = None, cashflows=None, check=None,
                 observation_timeframe=None, exit_rules_override: Optional[ExitRules] = None,
                 entry_policy=None, entry_time_basis=None, cooldown=None, decision_timeframe=None,
                 operation=None) -> BacktestResult:
    """
    start_index: só abre operações a partir desta barra (as anteriores servem de aquecimento
    dos indicadores; usado no walk-forward).
    """
    if check is not None:
        check()
    spec = spec or SymbolSpec(known=False)
    from mt5_extracao.analytics.instruments import require_supported_spec
    require_supported_spec(spec)
    cfg = config or BacktestConfig()
    from .contract import margin_required, profile, validate_terms, verify_reference
    if (not all(math.isfinite(v) for v in (cfg.initial_equity, cfg.risk_per_trade, cfg.slippage_points,
                                           cfg.commission_per_lot))
            or not 0 < cfg.risk_per_trade <= 1 or min(cfg.slippage_points, cfg.commission_per_lot) < 0):
        raise ValueError("Confira o capital positivo, o risco entre 0 e 100% e os custos não negativos.")
    if spec.execution_profile:
        validate_terms(spec)
        profile(spec.execution_profile)
        verify_reference(spec)
    min_stop = (spec.execution_profile.get("stops_level") or 0) * spec.point
    min_change = max(min_stop, (spec.execution_profile.get("freeze_level") or 0) * spec.point)
    data = df.reset_index(drop=True)
    from mt5_extracao import timeframes
    clock = timeframes.parse(decision_timeframe or observation_timeframe or "")
    bar_minutes = clock.minutes if clock is not None else None
    if bar_minutes:
        data.attrs["bar_minutes"] = bar_minutes
    if exit_rules_override is not None and not isinstance(exit_rules_override, ExitRules):
        raise ValueError("Política de saída inválida; use as regras tipadas do motor existente.")
    if signals is None and exit_rules_override is not None and (exit_rules_override.stop_points is not None
                                                               or exit_rules_override.signal_only_lots is not None):
        signals = strategy.gerar_sinais(data, exit_rules_override=exit_rules_override)
    sig = (signals if signals is not None else strategy.gerar_sinais(data)).reset_index(drop=True)
    if check is not None:
        check()
    rules = exit_rules_override if exit_rules_override is not None else strategy.exit_rules()
    plan = None
    cycles = []
    if operation is not None:
        from . import gradient as ladder, grid_orders
        from ..composition.schema import Composition
        operation = Composition(operation).to_dict()
        plan = operation["bar_policy"]["gradient"]
        if (not spec.known or rules.signal_only_lots or operation["strategy"]["key"] != strategy.key or
                operation["context"]["symbol"] != spec.symbol):
            raise ValueError("Gradiente exige contrato conhecido, estratégia correspondente e proteção por preço.")
        stages, breakeven, require_add = ladder.schedule(plan, rules, operation["partial_exit_plan"])
        cap = operation["bar_policy"]["max_lots"] or None
        fixed_grid = operation["sizing"]["params"].get("volume")
    signal_only = rules.signal_only_lots is not None
    if signal_only:
        if not spec.known:
            raise ValueError(f"Atualize a especificação de {spec.symbol or 'contrato'} no MT5 para simular o lote fixo.")
        fixed_volume = float(rules.signal_only_lots)
        minimum, step, maximum = spec.volume_min, spec.volume_step, spec.volume_max
        if not all(math.isfinite(v) and v > 0 for v in (minimum, step, maximum, spec.tick, spec.tick_value)):
            raise ValueError("Especificação de lote/tick inválida; confira mt5x specs.")
        if not minimum <= fixed_volume <= maximum or Decimal(str(fixed_volume)) % Decimal(str(step)):
            raise ValueError(f"Lote fixo {fixed_volume:g} incompatível com {minimum:g}–{maximum:g} (passo {step:g}).")
    fixed_target = _fixed_point_distance(getattr(rules, "target_points", None), spec, label="Alvo")
    fixed_stop = _fixed_point_distance(getattr(rules, "stop_points", None), spec, label="Stop")
    stepped, trailing_changes = None, []
    if rules.stepped_trailing is not None:
        trailing = rules.stepped_trailing
        stepped = tuple(round(_fixed_point_distance(value, spec, label=label) / spec.tick)
                        for label, value in (("Gatilho do trailing", trailing.trigger_points),
                                             ("Distância do trailing", trailing.distance_points),
                                             ("Passo do trailing", trailing.step_points)))
        if min(stepped) < 1:
            raise ValueError("Gatilho, distância e passo do trailing devem atingir ao menos um tick.")
    signal_stop_levels = rules.move_guard_from_signal_stop or rules.signal_stop_offset_points > 0
    stop_offset = _signal_point_distance(rules.signal_stop_offset_points, spec) if signal_stop_levels else 0.0
    # Overrides explícitos T19.18 continuam ancorados no fill e substituem o padrão S10.
    signal_target_distance = (_signal_point_distance(rules.signal_target_points, spec)
                              if rules.signal_target_points is not None
                              and fixed_target is None and rules.target_r is None else None)
    absolute_target = rules.absolute_signal_target and fixed_target is None and rules.target_r is None
    reference_distance = (_signal_point_distance(rules.signal_reference_distance_points, spec)
                          if rules.signal_reference_distance_points is not None else None)
    if reference_distance is not None and reference_distance <= 0:
        raise ValueError("Distância da referência deve produzir preço positivo; confira pontos e especificação.")
    if absolute_target and not signal_stop_levels:
        _signal_point_distance(0, spec)  # também exige tick/point conhecidos para o alvo absoluto
    n = len(data)

    times = pd.to_datetime(data["time"])
    session_trace, session_counts = [], {}
    cooldown_trace, last_close_msc = [], 0
    if cooldown is not None:
        from .cooldown import CooldownPolicy
        if not isinstance(cooldown,CooldownPolicy) or observation_timeframe is None:
            raise ValueError("Cooldown exige contrato tipado e timeframe explícito para o fechamento conhecido.")
        from mt5_extracao.trade_analytics.trajectories.clocks import bar_end_in_source
    if entry_policy is not None or cooldown is not None:
        from .session_entry import SessionEntryPolicy, source_seconds
        if entry_policy is not None and not isinstance(entry_policy, SessionEntryPolicy):
            raise ValueError("Filtro de sessão exige contrato tipado.")
        if entry_time_basis != "broker":
            raise ValueError("Filtro de sessão exige entry_time_basis='broker' declarado; não inferir fuso/UTC da série.")
        source_times = [source_seconds(t) for t in times]
        if any(b <= a for a, b in zip(source_times, source_times[1:])):
            raise ValueError("Relógio de sessão repetido/regrediu; confira a fonte, sem presumir DST.")
    journal = None
    if observation_timeframe is not None:
        from mt5_extracao.trade_analytics.trajectories.observations import Journal
        journal = Journal(times, observation_timeframe, "python_model")
    temporal=rules.temporal
    temporal_trace=[]
    from mt5_extracao.strategies.temporal_er import observation_values,decide
    er_values=observation_values(temporal,data)
    if temporal is not None and temporal.enabled and observation_timeframe is None:
        raise ValueError("Política temporal requer timeframe explícito para a disponibilidade do fechamento.")
    if temporal is not None and temporal.enabled:
        from .temporal import source_age_ms
        from mt5_extracao.trade_analytics.trajectories.clocks import bar_end_in_source
    flows = cashflow_values(cashflows, times)
    capital_flows = Decimal(0)
    spr, spr_open, spr_close = execution_spreads(data, spec, cfg, bar_minutes=bar_minutes)
    if any(not np.isfinite(x).all() or (x < 0).any() for x in (spr, spr_open, spr_close)):
        raise ValueError("Spread inválido. Revise pontos, barras e calibração antes de testar.")
    o, h, l, c, ask_open, ask_high, ask_low, ask_close = execution_quotes(data, spec, spr, spr_open, spr_close)
    slip = cfg.slippage_points * spec.point
    ppu = spec.money_per_price_unit
    days = times.dt.normalize().to_numpy()
    # Na pesquisa, o fim nominal vem do relógio declarado. Uma lacuna futura
    # não pode antecipar a saída no último preço conhecido.
    last_of_day = np.zeros(n, dtype=bool)
    if rules.eod_exit:
        if bar_minutes:
            last_of_day = (times + pd.Timedelta(minutes=bar_minutes)).dt.normalize().to_numpy() != days
        elif getattr(strategy, "key", None) == "orb":
            elapsed = times.diff().where(times.dt.normalize() == times.shift().dt.normalize())
            last_of_day = (times + elapsed.cummin().fillna(pd.Timedelta(0))).dt.normalize().to_numpy() != days
        else:
            # Compatibilidade dos ensaios avulsos legados sem grade declarada.
            last_of_day = np.append(days[1:] != days[:-1], True)
    delayed_days = 0

    entry_long, entry_short = sig["entry_long"].to_numpy(), sig["entry_short"].to_numpy()
    exit_long, exit_short = sig["exit_long"].to_numpy(), sig["exit_short"].to_numpy()
    stop_long, stop_short = sig["stop_long"].to_numpy(dtype=float), sig["stop_short"].to_numpy(dtype=float)
    tgt_long, tgt_short = sig["target_long"].to_numpy(dtype=float), sig["target_short"].to_numpy(dtype=float)
    atr = sig["atr"].to_numpy(dtype=float)

    from mt5_extracao.backtest_progress import current
    observer = current()
    stride = max(1, n // 200)
    if observer is not None:
        observer.begin(cfg.initial_equity, n)
    # Não reconstrua o próximo orçamento a partir dos pontos em float da curva.
    initial = settled = Decimal(str(cfg.initial_equity))
    risk_rate = Decimal(str(cfg.risk_per_trade))
    eq_vals = [cfg.initial_equity] if n else []
    equity = cfg.initial_equity
    trades: List[Trade] = []
    skipped_min_lot = skipped_gap = 0
    refusals, refusal_trace = {}, []
    signals_seen = 0
    margin_peak = 0.0

    def veto(kind, index, direction, **context):
        refusals[kind] = refusals.get(kind, 0) + 1
        if journal is not None or len(refusal_trace) < 64:
            refusal_trace.append(dict(reason=kind, direction=direction, at=times.iloc[index].isoformat(),
                                      **{key: float(v) for key, v in context.items()
                                         if v is not None and math.isfinite(v)}))

    def level_ok(distance, minimum):
        return distance > 0 and distance + spec.tick * 1e-9 >= minimum
    pos: Optional[dict] = None
    pending_entry = 0
    waiting_order = None
    pending_exit = False
    balances = np.full(n, cfg.initial_equity, dtype=float)
    floating = np.full(n, cfg.initial_equity, dtype=float)

    def fill_exit(d, bid, ask):
        return (ask if d < 0 else bid) - d * slip

    def close_part(volume, price, i, kind="partial", phase="intrabar"):
        if spec.execution_profile:
            price = _signal_price(price, spec.tick)
            if not np.isfinite(price):
                raise ValueError("Preço de saída fora da grade do contrato.")
        if plan:
            ladder.settle(pos, price, i)
        else:
            pos["result"].close(pos["entry"], price, volume, pos["i"], i)
        pos["remaining"] = round(pos["remaining"] - volume, 8)
        if journal is not None:
            journal.record(len(trades), i, kind, phase, pos["remaining"], pos["result"].realized,
                           direction=pos["dir"],
                           net_pnl=pos["result"].realized if kind == "exit" else None,
                           fill_price=price, fill_volume=volume)
        return price

    def record_fill(i, kind, phase, price, qty):
        if observer is not None and kind == "add":
            observer.opened(pos["remaining"])
        if journal is not None:
            journal.record(len(trades), i, kind, phase, pos["remaining"], pos["result"].realized,
                           direction=pos["dir"], fill_price=price, fill_volume=qty)

    def close_all(i, price, reason, phase=None):
        nonlocal equity, settled, pos, last_close_msc
        phase = phase or ("open" if reason == "signal" else "close" if reason in ("time", "eod", "end") else "intrabar")
        price = close_part(pos["remaining"], price, i, "exit", phase)
        if cooldown is not None:
            known = times.iloc[i] if phase == "open" else bar_end_in_source(times.iloc[i],observation_timeframe)
            last_close_msc = source_seconds(known)*1000
        if plan:
            cycles.append(pos["grid"].stats())
        settled += pos["result"].net_decimal
        eq_vals.append(float(settled))
        equity = float(settled + capital_flows)
        trades.append(Trade(direction=pos["dir"], entry_time=times.iloc[pos["i"]], exit_time=times.iloc[i],
                            entry_price=pos["entry"], exit_price=float(price),
                            volume=pos["grid"].peak if plan else pos["volume"],
                            pnl=pos["result"].realized,
                            r_multiple=None if signal_only else float(pos["result"].realized / pos["risk_money"]),
                            bars=i - pos["i"] + 1, exit_reason=EXIT_REASONS[reason],
                            equity_before=pos["equity_before"], stop_price=None if signal_only else float(pos["initial_stop"]),
                            target_price=None if pos["initial_target"] is None else float(pos["initial_target"])))
        if observer is not None:
            observer.closed(trades[-1])
        pos = None

    for i in range(n):
        if observer is not None and i % stride == 0:
            observer.advance(i)
        if check is not None and i % 256 == 0:
            check()
        if rules.eod_exit and i and days[i] != days[i - 1]:
            if pending_entry:
                signals_seen += 1
                veto("expired_day", i, pending_entry)
                waiting_order = None
                pending_entry = 0
            if pos is not None:
                d = pos["dir"]
                op = ask_open[i] if d < 0 else o[i]
                crossed = pos["stop"] is not None and (op-pos["stop"])*d <= 0
                reached = pos["target"] is not None and (op-pos["target"])*d >= 0
                reason = pos["stop_kind"] if crossed else "target" if reached else "eod_gap"
                delayed_days += 1
                close_all(i, op if reached and not crossed else fill_exit(d, o[i], ask_open[i]), reason, "open")
            pending_exit = False
        # Nova decisão do fechamento anterior só atua na próxima abertura.
        # SL/TP já atravessados no gap precedem a ordem temporal; high/low futuros não entram.
        if pos is not None and pos.get("pending_temporal"):
            d=pos["dir"];op=ask_open[i] if d < 0 else o[i]
            stop_gap=op<=pos["stop"] if d>0 else op>=pos["stop"]
            target_gap=pos["target"] is not None and (op>=pos["target"] if d>0 else op<=pos["target"])
            reason=pos["stop_kind"] if stop_gap else "target" if target_gap else pos["pending_temporal"]
            temporal_trace.append(dict(event="execution",cycle_seq=len(trades),available_at=times.iloc[i].isoformat(),requested=pos["pending_temporal"],reason=reason))
            close_all(i,op if target_gap and not stop_gap else fill_exit(d,o[i],ask_open[i]),reason,"open")
        # 1) saída por sinal pendente, na abertura
        if pos is not None and pending_exit:
            close_all(i, fill_exit(pos["dir"], o[i], ask_open[i]), "signal")
        pending_exit = False

        # 2) entrada pendente, na abertura
        session_decision = None
        if pos is None and pending_entry:
            if waiting_order is None:
                signals_seen += 1
            if equity <= 0:
                veto("capital_exhausted", i, pending_entry, available=equity)
                pending_entry = 0
        if pos is None and pending_entry and entry_policy is not None:
            at = source_times[i]
            session = entry_policy.session_start(at)
            session_decision = entry_policy.decide(at, session_counts.get(session, 0))
            session_trace.append(dict(event="check", at=at, direction=pending_entry, **session_decision))
            if not session_decision["allowed"]:
                veto("session", i, pending_entry)
                pending_entry = 0
        if pos is None and pending_entry and cooldown is not None:
            decision = cooldown.decide(source_times[i]*1000,last_close_msc)
            cooldown_trace.append(dict(direction=pending_entry,**decision))
            if not decision["allowed"]:
                veto("cooldown", i, pending_entry)
                pending_entry = 0
        order, waiting_order = waiting_order, None
        pending_fill = None
        s = order.signal if order else i - 1
        if pos is None and pending_entry and plan and operation["entry"]["mode"] != "market_next_open":
            # O gatilho nasce no fechamento confirmado, no lado de entrada.
            d = pending_entry
            if order is None:
                try:
                    order = grid_orders.Pending.arm(operation["entry"], spec, d, s, ask_close[s] if d > 0 else c[s])
                except ValueError:
                    veto("invalid_pending", i, d)
                    pending_entry = 0
            if order is not None:
                quotes = (o[i], h[i], l[i], c[i], ask_open[i], ask_high[i], ask_low[i], ask_close[i])
                observed = order.observe(quotes, spr[i], slip, spec.tick)
                if isinstance(observed, grid_orders.Pending):
                    if i == n - 1 or rules.eod_exit and last_of_day[i]:
                        veto("pending_expired", i, d)
                    else:
                        waiting_order = observed
                    pending_entry = 0
                elif observed is None:
                    veto("pending_expired", i, d)
                    pending_entry = 0
                else:
                    pending_fill = observed
        if pos is None and pending_entry:
            d = pending_entry
            entry = pending_fill.price if pending_fill else (ask_open[i] + slip if d > 0 else o[i] - slip)
            entry_phase = pending_fill.phase if pending_fill else "open"
            if spec.execution_profile or plan:
                entry = _signal_price(entry, spec.tick)
                if not math.isfinite(entry):
                    raise ValueError("Preço de entrada fora da grade do contrato.")
            stop = (entry - d * fixed_stop) if fixed_stop is not None else (stop_long[s] if d > 0 else stop_short[s])
            if fixed_stop is None and signal_stop_levels:
                stop = _signal_stop_price(stop, d, stop_offset, spec.tick)
            signal_target = (None if signal_target_distance is None else
                             _signal_price(c[s] + d * signal_target_distance, spec.tick))
            if absolute_target:
                signal_target = _signal_price(tgt_long[s] if d > 0 else tgt_short[s], spec.tick)
            invalid_reference = False
            if reference_distance is not None:
                reference = tgt_long[s] if d > 0 else tgt_short[s]
                invalid_reference = (not np.isfinite(reference) or not 0 < reference < np.finfo(float).max
                                     or not np.isfinite(c[s]) or not 0 < c[s] < np.finfo(float).max
                                     or abs(c[s]-reference) > reference_distance)
                if (fixed_target is None and rules.target_r is None and
                        (not plan or operation["profit_exit"]["mode"] == "strategy_default")):
                    signal_target = _signal_price(reference + d * reference_distance, spec.tick)
            stop_side = pending_fill.mark if pending_fill else (ask_open[i] if d < 0 else o[i])
            entry_spread = spr[i] if entry_phase == "intrabar" else spr_open[i]
            if plan:
                fill = pending_fill or grid_orders.Fill(entry, stop_side, "open", ask_open[i] if d > 0 else o[i])
                stop, _ = grid_orders.dynamic_levels(operation, d, fill, stop, None, atr[i-1], spec.tick)
            # A recompra de uma venda é no ASK e a liquidação de uma compra é no BID,
            # qualquer que seja a origem do SL (inclusive ATR ou distância do fill).
            if (spec.execution_profile or plan) and not signal_only:
                stop = _signal_price(stop, spec.tick)
            invalid_signal_stop = not signal_only and (
                not np.isfinite(stop) or not level_ok((stop_side-stop)*d, min_stop)
                or (signal_stop_levels and (not 0 < stop < np.finfo(float).max or
                    (fixed_stop is None and (not np.isfinite(c[s]) or c[s]==np.finfo(float).max
                                             or (c[s]-stop)*d <= 0)))))
            invalid_signal_target = signal_target is not None and (
                not np.isfinite(signal_target) or (signal_target-entry)*d <= 0)
            risk_px = (entry - stop) * d if not signal_only else None
            target = (np.nan if signal_only else signal_target if signal_target is not None else
                      (entry + d * fixed_target) if fixed_target is not None else
                      (entry + d * rules.target_r * risk_px) if (rules.absolute_signal_target or reference_distance is not None) and rules.target_r is not None else
                      (tgt_long[s] if d > 0 else tgt_short[s]))
            if not np.isfinite(target) and rules.target_r and not signal_only:
                target = entry + d * rules.target_r * risk_px
            if plan:
                _, target = grid_orders.dynamic_levels(operation, d, fill, stop, target, atr[i-1], spec.tick)
                if operation["profit_exit"]["mode"] == "dynamic_atr_v1" and not np.isfinite(target):
                    invalid_signal_target = True
            # O reprodutor legado sem contrato mantém o alvo bruto descritivo.
            if np.isfinite(target) and spec.known:
                if spec.execution_profile or plan:
                    target = _signal_price(target, spec.tick)
                invalid_signal_target |= (not np.isfinite(target) or (target-entry)*d <= 0
                                          or not level_ok((target-stop_side)*d, min_stop))
            if not signal_only and (not np.isfinite(risk_px) or risk_px <= 0
                                    or invalid_signal_stop or invalid_signal_target or invalid_reference):
                skipped_gap += 1
                veto("invalid_reference" if invalid_reference else
                     "invalid_stop" if invalid_signal_stop or risk_px <= 0 else "invalid_target",
                     i, d, entry=entry, close_side=stop_side, stop=stop, target=target)
            else:
                available = equity
                budget = (settled + capital_flows if cfg.compound else initial) * risk_rate
                # O perfil novo inclui o custo planejado de fechar no SL no orçamento do lote.
                sizing_distance = risk_px
                if not signal_only and spec.execution_profile:
                    # Preços em grade decimal. A subtração binária pode tirar um passo inteiro do lote.
                    sizing_distance = (abs(Decimal(str(entry)) - Decimal(str(stop))) +
                                       Decimal(str(cfg.slippage_points)) * Decimal(str(spec.point)) +
                                       2 * Decimal(str(cfg.commission_per_lot)) * Decimal(str(spec.tick)) /
                                       Decimal(str(spec.tick_value)))
                error = None
                if plan:
                    grid = ladder.Gradient(plan, spec, cfg, d, entry, stop,
                                           target if np.isfinite(target) else None, atr[i-1], cap=cap)
                    try:
                        volume = grid.reserve(entry, target if np.isfinite(target) else None, budget, available,
                                              fixed=fixed_grid, spread=entry_spread)
                    except ladder.GridVeto as exc:
                        error, volume = str(exc), 0.
                    margin = grid.margin
                else:
                    volume = fixed_volume if signal_only else spec.lots_for_risk(budget, sizing_distance)
                    margin = margin_required(spec, d, entry, volume) if volume > 0 else None
                opening_cost = ((entry_spread + slip) * ppu + cfg.commission_per_lot) * volume
                if error:
                    veto(error, i, d, budget=budget, entry=entry, stop=stop, target=target)
                elif volume <= 0:
                    skipped_min_lot += 1
                    veto("minimum_volume", i, d, budget=budget)
                elif opening_cost >= available or (margin is not None and margin + opening_cost > available):
                    veto("insufficient_margin", i, d, margin=margin, cost=opening_cost, available=available, volume=volume)
                else:
                    margin_peak = max(margin_peak, margin or 0.0)
                    pos = {"dir": d, "entry": entry, "stop": None if signal_only else stop, "stop_kind": "stop", "initial_stop": stop,
                           "target": target if np.isfinite(target) else None, "volume": volume,
                           "remaining": volume, "risk_px": risk_px, "risk_money": None if signal_only else risk_px * ppu * volume,
                           "result": PositionPnl(spec, cfg, d, volume, times), "i": i, "partial_done": False,
                           "equity_before": available}
                    pos["initial_target"] = pos["target"]
                    pos["entry_phase"] = entry_phase
                    if plan:
                        pos["grid"] = grid
                        pos["risk_money"] = grid.aggregate
                        grid.start(pos)
                    if observer is not None:
                        observer.opened(volume)
                    if entry_policy is not None:
                        session = session_decision["session_start"]
                        session_counts[session] = session_counts.get(session, 0) + 1
                        session_trace.append(dict(event="fill", at=source_times[i], direction=d,
                                                  session_start=session, cycles=session_counts[session]))
                    if journal is not None:
                        journal.record(len(trades), i, "entry", entry_phase, volume, pos["result"].realized,
                                       direction=d,
                                       fill_price=entry, fill_volume=volume)
        pending_entry = waiting_order.side if waiting_order else 0

        # 3) stop, parcial e alvo dentro da barra
        if pos is not None and plan:
            grid = pos["grid"]
            quotes = (o[i], h[i], l[i], c[i], ask_open[i], ask_high[i], ask_low[i], ask_close[i])
            exit_at = grid.manage(pos, i, quotes, spr[i], record_fill, stages, breakeven, require_add=require_add)
            margin_peak = max(margin_peak, grid.margin)
            if exit_at:
                close_all(i, *exit_at)
        elif pos is not None:
            d = pos["dir"]
            # preços do lado que fecha a posição: compra fecha no bid, venda no ask
            lo, hi, op = (l[i], h[i], o[i]) if d > 0 else (ask_low[i], ask_high[i], ask_open[i])
            # A primeira cotação do período também pertence aos extremos executáveis.
            lo, hi = min(lo, op), max(hi, op)
            stop_hit = pos["stop"] is not None and (lo <= pos["stop"] if d > 0 else hi >= pos["stop"])
            if stop_hit:
                level = min(op, pos["stop"]) if d > 0 else max(op, pos["stop"])
                close_all(i, level - d * slip, pos["stop_kind"],
                          "open" if (op <= pos["stop"] if d > 0 else op >= pos["stop"]) else "intrabar")
            else:
                if rules.partial_r and not pos["partial_done"]:
                    level = pos["entry"] + d * rules.partial_r * pos["risk_px"]
                    if spec.execution_profile:
                        level = _signal_price(level, spec.tick)
                    # Uma parcial posterior ao TP (inclusive após a normalização)
                    # é inalcançável, ainda que a máxima da barra cruze os dois.
                    before_target = pos["target"] is None or (pos["target"] - level) * d > 0
                    if before_target and (level - pos["entry"]) * d > 0 and (hi >= level if d > 0 else lo <= level):
                        step = spec.volume_step or spec.volume_min
                        part = partial_volume(pos["volume"], rules.partial_fraction, step)
                        if part >= spec.volume_min and pos["remaining"] - part >= spec.volume_min - 1e-12:
                            close_part(part, max(op, level) if d > 0 else min(op, level), i,
                                       phase="open" if (op >= level if d > 0 else op <= level) else "intrabar")
                            # Só o preenchimento válido confirma a parcial e autoriza proteger o saldo.
                            pos["partial_done"] = True
                            if rules.breakeven_after_partial and level_ok((level - pos["entry"]) * d, min_change):
                                pos["stop"] = max(pos["stop"], pos["entry"]) if d > 0 else min(pos["stop"], pos["entry"])
                                pos["stop_kind"] = "breakeven"
                tgt = pos["target"]
                if tgt is not None and ((hi >= tgt) if d > 0 else (lo <= tgt)):
                    close_all(i, max(op, tgt) if d > 0 else min(op, tgt), "target",
                              "open" if (op >= tgt if d > 0 else op <= tgt) else "intrabar")

        # 4) no fechamento: trailing, tempo, fim do dia, sinal
        if pos is not None:
            d = pos["dir"]
            if rules.trailing_atr and np.isfinite(atr[i]):
                new = c[i] - d * rules.trailing_atr * atr[i]
                if spec.execution_profile:
                    new = _signal_price(new, spec.tick)
                mark = ask_close[i] if d < 0 else c[i]
                if (new-pos["stop"])*d > 0 and level_ok((mark-new)*d, min_change):
                    pos["stop"], pos["stop_kind"] = new, "trailing"
            if stepped is not None:
                mark = ask_close[i] if d < 0 else c[i]
                favorable = (mark - pos["entry"]) * d / spec.tick
                trigger, distance, step = stepped
                if math.isfinite(favorable) and favorable + 1e-9 >= trigger:
                    advance = (math.floor(favorable + 1e-9) - trigger) // step * step
                    new = _signal_price(pos["entry"] + d * (trigger + advance - distance) * spec.tick, spec.tick)
                    old = pos["stop"]
                    if (new - old) * d > 0 and level_ok((mark - new) * d, min_change):
                        pos["stop"], pos["stop_kind"] = new, "trailing"
                        if journal is not None:
                            trailing_changes.append({"cycle_seq": len(trades), "available_at": journal.ends[i].isoformat(),
                                                     "previous_stop": float(old), "stop": new})
            if rules.move_guard_from_signal_stop:
                raw = stop_long[i] if d > 0 else stop_short[i]
                guard = _signal_stop_price(raw, d, stop_offset, spec.tick)
                current, mark = pos["stop"], ask_close[i] if d < 0 else c[i]
                # Avaliado APÓS ATR/BE e os toques intrabar. Só protege barras seguintes.
                # Recusa local mantém SL/TP/volume; não simula aceite do executor/broker.
                if (np.isfinite(guard) and np.isfinite(current) and 0 < current < np.finfo(float).max
                        and np.isfinite(mark) and mark != np.finfo(float).max
                        and level_ok((mark-guard)*d, min_change) and (guard-current)*d > 0):
                    pos["stop"], pos["stop_kind"] = guard, "trailing"
            if plan:
                grid_orders.protection_at_close(pos, i, operation["protection"], spec, quotes, l, h, atr, spr[i])
            if rules.max_bars and i - pos["i"] + 1 >= rules.max_bars:
                close_all(i, fill_exit(d, c[i], ask_close[i]), "time")
            elif rules.eod_exit and last_of_day[i]:
                close_all(i, fill_exit(d, c[i], ask_close[i]), "eod")
            elif (exit_long[i] if d > 0 else exit_short[i]):
                pending_exit = True
            if pos is not None:
                mark = ask_close[i] if d < 0 else c[i]
                lots = pos["lots"] if plan else [(pos["entry"], pos["remaining"], pos["i"])]
                net = pos["result"].mark(mark, lots, i)
            if pos is not None and not pending_exit and temporal is not None and temporal.enabled:
                available=bar_end_in_source(times.iloc[i],observation_timeframe)
                opened_at = times.iloc[pos["i"]]
                if pos["entry_phase"] == "intrabar":
                    opened_at = bar_end_in_source(opened_at, observation_timeframe)
                age=source_age_ms(opened_at,available)
                decision,er_context=decide(temporal,age,float(net),er_values,i,direction=d,opened_index=pos["i"])
                if decision not in ("hold","unavailable"):
                    pos["pending_temporal"]=decision
                    temporal_trace.append(dict(event="decision",cycle_seq=len(trades),available_at=available.isoformat(),opened_at=opened_at.isoformat(),age_ms=age,net_observed=float(net),reason=decision,**er_context))

        # 5) novos sinais de entrada (executados na próxima abertura)
        if i + 1 >= start_index and i < n - 1 and waiting_order is None and (pos is None or pending_exit):
            if not (rules.eod_exit and last_of_day[i]):
                want = 1 if entry_long[i] else (-1 if entry_short[i] else 0)
                if want and (pos is None or want != pos["dir"]):
                    pending_entry = want

        # Marcação no fechamento: saldo inclui parciais/custos realizados; patrimônio inclui a posição aberta.
        if flows[i]:
            capital_flows += Decimal(str(flows[i]))
            equity = float(settled + capital_flows)
        balances[i] = equity
        floating[i] = equity
        if pos is not None:
            balances[i] += pos["result"].realized
            floating[i] = equity + net
            if journal is not None:
                journal.record(len(trades), i, "mark", "close", pos["remaining"], pos["result"].realized,
                               net_pnl=net, direction=pos["dir"])

    if pos is not None:
        close_all(n - 1, fill_exit(pos["dir"], c[n - 1], ask_close[n - 1]), "end")
        balances[-1] = floating[-1] = equity

    eq_times = [times.iloc[0]] + [t.exit_time for t in trades] if n else []
    if observer is not None:
        observer.advance(n)
    performance = unitized_equity(floating, flows, cfg.initial_equity)
    trajectory=journal.payload(valuation_metadata(spec,cfg)) if journal is not None else {}
    if journal is not None:
        trajectory["entry_vetoes"] = refusal_trace
        if plan:
            trajectory.update(gradient=plan, gradient_cycles=cycles, order_policy=operation["entry"])
    if journal is not None and stepped is not None:
        trajectory.update(stepped_trailing=asdict(rules.stepped_trailing), trailing_changes=trailing_changes)
    if entry_policy is not None:
        trajectory.update(session_events=session_trace, session_entry_policy=entry_policy.to_dict(),
                          session_time_basis="broker_source_clock; fixed anchored day; no inferred UTC/DST")
    if cooldown is not None:
        trajectory.update(cooldown_events=cooldown_trace,cooldown_policy={"seconds":cooldown.seconds},cooldown_time_basis="broker_source_clock; final known-at; intrabar bar-end")
    if temporal is not None and temporal.enabled:
        trajectory.update(temporal_decisions=temporal_trace,temporal_policy=temporal.to_dict(),temporal_time_basis="source_clock_elapsed; not qualified session time")
    return BacktestResult(strategy=strategy.describe(), trades=trades,
                          equity=pd.Series(eq_vals, index=pd.DatetimeIndex(eq_times), dtype=float),
                          metrics={**compute_metrics(trades, cfg.initial_equity),
                                   "entry_signals": int(np.count_nonzero(entry_long) + np.count_nonzero(entry_short)),
                                   "entry_signals_long": int(np.count_nonzero(entry_long)),
                                   "entry_signals_short": int(np.count_nonzero(entry_short)),
                                   "delayed_day_exits": delayed_days,
                                   "entry_attempts": signals_seen, "entry_vetoes": refusals,
                                   "entry_veto_examples": refusal_trace[:64], "skipped_gap": skipped_gap,
                                   "skipped_min_lot": skipped_min_lot,
                                   "peak_margin": margin_peak if spec.execution_profile.get("reference") else None,
                                   "risk_includes_exit_costs": bool((spec.execution_profile or plan) and not signal_only),
                                   **({"gradient": ladder.summary(plan, cycles),
                                       "position_sizing": "cycle_budget"} if plan else {}),
                                   **({"position_sizing": "fixed_lots", "fixed_lots": fixed_volume,
                                       "expectancy_r": None, "total_r": None} if signal_only else {}),
                                   **floating_metrics(performance, cfg.initial_equity),
                                   "floating_drawdown_basis": "unitized_initial_capital" if np.any(flows) else "account_equity"},
                          skipped_min_lot=skipped_min_lot, skipped_gap=skipped_gap, config=cfg,
                          account_balance=pd.Series(balances, index=pd.DatetimeIndex(times), dtype=float),
                          floating_equity=pd.Series(floating, index=pd.DatetimeIndex(times), dtype=float),
                          performance_equity=pd.Series(performance, index=pd.DatetimeIndex(times), dtype=float),
                          account_cashflows=pd.Series(flows, index=pd.DatetimeIndex(times), dtype=float),
                          valuation=valuation_metadata(spec, cfg),
                          trajectory=trajectory, signal_signature=_signal_signature(sig) if journal else "")
