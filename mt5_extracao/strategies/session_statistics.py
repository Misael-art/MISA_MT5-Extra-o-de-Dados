"""Amostra por pregão, incluindo dias sem operação. Nenhuma busca de parâmetros."""
from dataclasses import asdict, dataclass
from math import isfinite

import numpy as np
import pandas as pd

from mt5_extracao import profit_factor


@dataclass(frozen=True)
class Protocol:
    min_trades: int = 100
    min_by_side: int = 20
    min_sessions: int = 30
    min_active_sessions: int = 10
    block_length: int = 5
    draws: int = 2000
    seed: int = 42
    min_pf: float = 1.3
    max_drawdown: float = .20
    alpha: float = .05
    family: int = 1
    adverse_cost_factor: float = 1.5
    extra_slippage_ticks: int = 1

    def __post_init__(self):
        limits = dict(min_trades=(1, 10000000), min_by_side=(1, 5000000), min_sessions=(4, 50000),
                      min_active_sessions=(1, 50000), block_length=(2, 250), draws=(500, 100000),
                      seed=(0, 2147483647), family=(1, 1000000), extra_slippage_ticks=(1, 100))
        for name, (low, high) in limits.items():
            value = getattr(self, name)
            if type(value) is not int or not low <= value <= high:
                raise ValueError(f"{name} exige inteiro de {low} a {high}.")
        if any(type(v) not in (int, float) or not isfinite(v) for v in (
                self.min_pf, self.max_drawdown, self.alpha, self.adverse_cost_factor)):
            raise ValueError("Limites de risco e significância devem ser números finitos.")
        if not (1 <= self.min_pf < 100 and 0 < self.max_drawdown < 1 and 0 < self.alpha <= .1
                and 1 < self.adverse_cost_factor <= 10 and self.min_sessions >= self.block_length * 2
                and self.min_active_sessions <= self.min_sessions):
            raise ValueError("Critérios incompatíveis. Confira a amostra, os blocos e os limites.")

    @classmethod
    def for_config(cls, config, family=1):
        from .research import criteria
        c = criteria(config)
        # Mesma resolução antes de observar o resultado, na procura e no diagnóstico histórico.
        minimum = min(100000, int(2 * family / cls.alpha))
        return cls(min_trades=c.min_trades, min_pf=c.min_profit_factor, max_drawdown=c.max_drawdown,
                   draws=max(2000, c.mc_runs, minimum), seed=c.seed, family=family)


def bootstrap(values, policy, *, check=None):
    """Blocos móveis não circulares. Mesma amostra cronológica para todos os cenários."""
    r = np.asarray(values, dtype=np.float64)
    if r.ndim != 1 or not np.isfinite(r).all():
        raise ValueError("Série de retornos inválida para reamostragem.")
    n, span, draws = len(r), policy.block_length, policy.draws
    proof = dict(sessions=n, runs=0, block_length=span, seed=policy.seed, method="moving_blocks_v1",
                 mean=None, ci=None, confidence=1-policy.alpha, p_one_sided=None, p_adjusted=None,
                 family=policy.family, dd_p95=None, correction="bonferroni")
    if n < max(span * 2, policy.min_sessions) or np.any(r <= -1):
        return proof
    # Em vez de somar taxas, compor os retornos entre saldos consecutivos.
    # Só o pico ao fim de cada sessão entra no DD reamostrado. O gate verifica
    # também a maior queda flutuante da série de barras completa.
    rng = np.random.default_rng(policy.seed)
    means, drawdowns = np.empty(draws), np.empty(draws)
    count = (n + span - 1) // span
    batch = max(1, min(64, 100000 // n))
    for first in range(0, draws, batch):
        if check:
            check()
        size = min(draws-first, batch)
        starts = rng.integers(0, n-span+1, (size, count))
        indexes = (starts[:, :, None] + np.arange(span)).reshape(size, -1)[:, :n]
        samples = r[indexes]
        means[first:first+size] = samples.mean(axis=1)
        levels = np.log1p(samples).cumsum(axis=1)
        peaks = np.maximum(0, np.maximum.accumulate(levels, axis=1))
        drawdowns[first:first+size] = (-np.expm1(levels-peaks)).max(axis=1)
    mean = float(r.mean())
    # Centralização pela média dos blocos reamostrados. A cauda superior
    # testa H0 de média zero, mantendo o erro de Monte Carlo visível.
    p = float((1 + np.count_nonzero(means-means.mean() >= mean)) / (draws + 1))
    return dict(proof, runs=draws, mean=mean, ci=np.quantile(means, [policy.alpha/2, 1-policy.alpha/2]).tolist(),
                p_one_sided=p, p_adjusted=min(1., p * policy.family),
                min_adjusted_p=min(1., policy.family/(draws+1)), dd_p95=float(np.quantile(drawdowns, .95)))


def daily_returns(result):
    curve = result.floating_equity
    daily = curve.groupby(curve.index.normalize(), sort=False).last()
    levels = np.r_[result.config.initial_equity, daily.to_numpy(dtype=float)]
    return levels[1:]/levels[:-1]-1 if np.all(levels > 0) else np.empty(0)


def summary(result, policy, *, start_index=0, check=None):
    equity = result.floating_equity.iloc[start_index:]
    # Dia civil no relógio do servidor. Feriados ausentes não são preenchidos.
    if equity.empty or equity.index.has_duplicates or not equity.index.is_monotonic_increasing:
        raise ValueError("Sem grade de observações utilizável.")
    daily = equity.groupby(equity.index.normalize(), sort=False).last()
    initial = result.config.initial_equity
    level = np.r_[initial, daily.to_numpy(dtype=float)]
    valid = bool(np.all(level > 0))
    block = bootstrap(level[1:]/level[:-1]-1 if valid else [], policy, check=check)
    sides = {key: sum(1 for t in result.trades if t.direction == direction)
             for key, direction in (("long", 1), ("short", -1))}
    active = len({pd.Timestamp(t.entry_time).normalize() for t in result.trades})
    m = result.metrics
    dd = m.get("max_floating_drawdown_pct")
    checks = {
        "positive_equity": valid and bool((equity > 0).all()),
        "minimum_trades": m["trades"] >= policy.min_trades,
        "minimum_long": sides["long"] >= policy.min_by_side,
        "minimum_short": sides["short"] >= policy.min_by_side,
        "active_sessions": active >= policy.min_active_sessions,
        "observed_sessions": len(daily) >= policy.min_sessions,
        "profit_factor": profit_factor.passes(m["profit_factor"], policy.min_pf),
        "positive_net": m["net_profit"] > 0,
        "drawdown": dd is not None and dd <= policy.max_drawdown,
        "block_drawdown": block["dd_p95"] is not None and block["dd_p95"] <= policy.max_drawdown,
        "confidence": block["ci"] is not None and block["ci"][0] > 0,
        "family_error": block["p_adjusted"] is not None and block["p_adjusted"] <= policy.alpha,
        "daily_exit": not m.get("delayed_day_exits"),
    }
    return dict(unit="broker_observed_day", sessions=len(daily), active_sessions=active,
                first=equity.index[0].isoformat(), last=equity.index[-1].isoformat(),
                by_side=sides, block=block, criteria=asdict(policy), checks=checks, passed=all(checks.values()),
                metrics={k: m.get(k) for k in ("trades", "profit_factor", "profit_factor_status", "net_profit",
                         "max_floating_drawdown_pct", "return_pct", "entry_vetoes", "entry_attempts")})
