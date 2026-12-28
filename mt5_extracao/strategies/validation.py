"""
Validação de estratégia × ativo × timeframe (Filtro C).

    veredito = validate(df, "donchian", spec, BacktestConfig(), Criteria())
    veredito["approved"], veredito["checks"]

Etapas:
1. Walk-forward: os dados são divididos em n_windows + is_parts partes iguais. Em cada janela,
   os parâmetros são escolhidos (grade da estratégia, objetivo = soma de R) nas is_parts partes
   anteriores e testados na parte seguinte, que a otimização nunca viu (fora da amostra).
2. Robustez: cada parâmetro numérico × 0,8 e × 1,2; robusto se todas as variantes têm PF > 1.
3. Monte Carlo: reamostra (com reposição) os retornos das operações fora da amostra e mede o
   drawdown máximo no percentil 95.
"""
import itertools
import json
import logging
import math
from dataclasses import asdict, dataclass
from datetime import datetime
from typing import Dict, List, Optional

import numpy as np
import pandas as pd

from . import get_strategy
from mt5_extracao import profit_factor
from .backtester import BacktestConfig, SymbolSpec, Trade, compute_metrics, run_backtest

log = logging.getLogger(__name__)


def plan_pattern_folds(observations: pd.DataFrame, roles: dict, *, embargo_seconds: int) -> dict:
    """Planeja cortes UTC globais de eventos sem consultar valores de desfecho.

    O retorno contém índices do quadro original. Barras usadas como warmup podem
    ser lidas pelo consumidor, mas somente ``scored`` pode entrar na inferência.
    """
    from mt5_extracao.analytics.associations import _utc_timestamp, _utc_series

    if not isinstance(observations, pd.DataFrame):
        raise ValueError("Observações precisam ser um DataFrame.")
    required = {"source_namespace", "symbol", "timeframe", "session_id", "decision_at_utc",
                "feature_available_at_utc", "label_end_utc", "label_available_at_utc"}
    if required - set(observations):
        raise ValueError("Observações sem identidade ou relógios: " + ", ".join(sorted(required - set(observations))))
    if not observations.index.is_unique:
        raise ValueError("Índices de observação precisam ser únicos para auditar os folds.")
    if type(embargo_seconds) is not int or embargo_seconds < 0:
        raise ValueError("Embargo precisa ser duração não negativa em segundos reais.")
    if not isinstance(roles, dict) or set(roles) != {"train", "validation", "holdout"}:
        raise ValueError("Cortes globais train/validation/holdout obrigatórios.")
    intervals = {}
    previous_end = None
    for role in ("train", "validation", "holdout"):
        window = roles[role]
        if not isinstance(window, dict) or set(window) != {"start_utc", "end_utc"}:
            raise ValueError("Janela global exige início e fim UTC explícitos.")
        start, end = (_utc_timestamp(window[key], key) for key in ("start_utc", "end_utc"))
        if start >= end or (previous_end is not None and start < previous_end):
            raise ValueError("Janelas globais não podem se sobrepor ou inverter.")
        intervals[role] = (start, end)
        previous_end = end
    work = observations.copy()
    if work[list(required - {"decision_at_utc", "feature_available_at_utc", "label_end_utc", "label_available_at_utc"})].isna().any().any():
        raise ValueError("Identidade e sessão de cada observação são obrigatórias.")
    for field in ("decision_at_utc", "feature_available_at_utc"):
        work[field] = _utc_series(work[field], field)
    if "signal_bar_start_utc" in work:
        work["signal_bar_start_utc"] = _utc_series(work["signal_bar_start_utc"], "signal_bar_start_utc")
        if (work["signal_bar_start_utc"] > work["decision_at_utc"]).any():
            raise ValueError("Barra de sinal não pode começar depois da decisão.")
    for field in ("label_end_utc", "label_available_at_utc"):
        work[field] = _utc_series(work[field], field, allow_missing=True)
    if (work["feature_available_at_utc"] > work["decision_at_utc"]).any():
        raise ValueError("Vazamento futuro: característica disponível após a decisão.")
    known_label = work["label_end_utc"].notna() & work["label_available_at_utc"].notna()
    if ((work.loc[known_label, "label_end_utc"] <= work.loc[known_label, "decision_at_utc"]) |
            (work.loc[known_label, "label_available_at_utc"] < work.loc[known_label, "label_end_utc"])).any():
        raise ValueError("Relógios do desfecho contradizem a decisão ou a recepção.")
    result = {"embargo_seconds": embargo_seconds, "roles": {}}
    for role in ("train", "validation", "holdout"):
        start, end = intervals[role]
        selected = (work["decision_at_utc"] >= start) & (work["decision_at_utc"] < end)
        if "signal_bar_start_utc" in work:
            selected &= work["signal_bar_start_utc"] >= start
        next_start = intervals[{"train": "validation", "validation": "holdout"}[role]][0] if role != "holdout" else None
        safe_end = min(end, next_start - pd.Timedelta(seconds=embargo_seconds)) if next_start is not None else end
        embargoed = selected & (work["decision_at_utc"] >= safe_end)
        complete = work["label_end_utc"].notna() & work["label_available_at_utc"].notna()
        crossed = selected & ~embargoed & work["label_end_utc"].notna() & (work["label_end_utc"] >= safe_end)
        received = selected & complete & (work["label_available_at_utc"] <= end)
        scored = selected & ~embargoed & ~crossed & received & (work["label_end_utc"] < end)
        censored = selected & ~embargoed & ~crossed & ~received
        result["roles"][role] = {
            "window": {"start_utc": start.isoformat(), "end_utc": end.isoformat()},
            "safe_end_utc": safe_end.isoformat(),
            "selected": work.index[selected].tolist(), "scored": work.index[scored].tolist(),
            "purged": work.index[crossed].tolist(), "embargoed": work.index[embargoed].tolist(),
            "censored": work.index[censored].tolist(),
        }
    return result

@dataclass
class Criteria:
    min_profit_factor: float = 1.3
    min_trades: int = 100
    min_positive_windows: float = 0.5   # fração de janelas fora da amostra com lucro (estritamente maior)
    max_drawdown: float = 0.20          # limite do usuário para o DD p95 do Monte Carlo
    robustness_min_pf: float = 1.0
    n_windows: int = 5
    is_parts: int = 2
    mc_runs: int = 1000
    mc_percentile: float = 95.0
    seed: int = 42


def _grid(key: str) -> List[dict]:
    grid = get_strategy(key).param_grid
    if not grid:
        return [{}]
    names = list(grid)
    return [dict(zip(names, values)) for values in itertools.product(*(grid[n] for n in names))]


class _SignalCache:
    """Sinais calculados uma vez por combinação de parâmetros (eles não olham o futuro)."""

    def __init__(self, df, key, base_params, observation_timeframe):
        self.clock = observation_timeframe
        self.df, self.key, self.base = df, key, dict(base_params or {})
        self._cache = {}

    def get(self, params):
        full = {**self.base, **params}
        k = tuple(sorted(full.items()))
        if k not in self._cache:
            strategy = get_strategy(self.key, **full)
            self._cache[k] = (strategy, strategy.gerar_sinais(self.df))
        return self._cache[k]


def _run_slice(cache, params, spec, config, start, end, warmup):
    strategy, signals = cache.get(params)
    first = max(0, start - warmup)
    return run_backtest(cache.df.iloc[first:end], strategy, spec, config, start_index=start - first,
                        signals=signals.iloc[first:end], decision_timeframe=cache.clock)


def walk_forward(df: pd.DataFrame, key: str, spec: Optional[SymbolSpec] = None,
                 config: Optional[BacktestConfig] = None, criteria: Optional[Criteria] = None,
                 base_params: Optional[dict] = None, *, observation_timeframe=None) -> dict:
    criteria = criteria or Criteria()
    config = config or BacktestConfig()
    df = df.reset_index(drop=True)
    n = len(df)
    parts = criteria.n_windows + criteria.is_parts
    size = n // parts
    warmup = get_strategy(key).min_bars
    if size < 50:
        raise ValueError(f"Poucos dados para o walk-forward: {n} barras (mínimo {parts * 50}). "
                         "Extraia um período maior ou use um timeframe menor.")
    cache = _SignalCache(df, key, base_params, observation_timeframe)
    windows, oos_trades = [], []
    for w in range(criteria.n_windows):
        is_start, is_end = w * size, (w + criteria.is_parts) * size
        oos_end = n if w == criteria.n_windows - 1 else is_end + size
        best = None
        for params in _grid(key):
            r = _run_slice(cache, params, spec, config, is_start, is_end, warmup)
            score = r.metrics["total_r"]
            if best is None or score > best[0]:
                best = (score, params, r.metrics)
        oos = _run_slice(cache, best[1], spec, config, is_end, oos_end, warmup)
        oos_trades.extend(oos.trades)
        windows.append({
            "window": w + 1,
            "oos_start": str(df["time"].iloc[is_end]), "oos_end": str(df["time"].iloc[oos_end - 1]),
            "params": best[1],
            "is_profit_factor": best[2]["profit_factor"], "is_trades": best[2]["trades"],
            "is_profit_factor_status": best[2]["profit_factor_status"],
            "oos_profit_factor": oos.metrics["profit_factor"], "oos_trades": oos.metrics["trades"],
            "oos_profit_factor_status": oos.metrics["profit_factor_status"],
            "oos_net_profit": oos.metrics["net_profit"],
        })
    positive = sum(1 for w in windows if w["oos_net_profit"] > 0)
    return {"windows": windows, "oos_trades": oos_trades,
            "oos_metrics": compute_metrics(oos_trades, config.initial_equity),
            "positive_windows": positive / len(windows)}


def robustness(df: pd.DataFrame, key: str, spec: Optional[SymbolSpec] = None,
               config: Optional[BacktestConfig] = None, params: Optional[dict] = None,
               min_pf: float = 1.0, *, observation_timeframe=None) -> dict:
    base = {**get_strategy(key).default_params, **(params or {})}
    variants, omitted = [], []
    from mt5_extracao import timeframes

    def evaluate(name, new, factor):
        try:
            alternative = get_strategy(key, **{**base, name: new})
            r = run_backtest(df, alternative, spec, config, decision_timeframe=observation_timeframe)
        except ValueError as exc:
            omitted.append(dict(param=name, value=new, reason=str(exc)))
            return
        variants.append({"param": name, "value": new, "factor": factor,
                         "profit_factor": r.metrics["profit_factor"], "trades": r.metrics["trades"],
                         "profit_factor_status": r.metrics["profit_factor_status"]})

    if key == "super_atr_cross":
        for mode in ("immediate", "persistent", "exit_only"):
            if mode != base.get("confirmation", "immediate"):
                evaluate("confirmation", mode, None)
    else:
        for name, value in base.items():
            if (not isinstance(value, (int, float)) or isinstance(value, bool) or value == 0
                    or name in ("volume_source", "warmup_bars", "entry_mode")):
                continue
            for factor in (0.8, 1.2):
                if isinstance(value, int):
                    step = 1
                    if name == "range_minutes" and observation_timeframe:
                        step = timeframes.parse(observation_timeframe).minutes
                    new = int(round(value * factor / step)) * step
                    if new == value:
                        new = value + (step if factor > 1 else -step)
                    new = max(step, new)
                    if key == "madrid" and name == "trail_line":
                        new = min(10, new)
                    if new == value:
                        continue
                else:
                    new = value * factor
                evaluate(name, new, factor)
    ok = [v for v in variants if profit_factor.passes(v["profit_factor"], min_pf)]
    return {"variants": variants, "omitted": omitted, "share_ok": len(ok) / len(variants) if variants else 0.0,
            "robust": bool(variants) and not omitted and len(ok) == len(variants)}


def monte_carlo(trades: List[Trade], runs: int = 1000, percentile: float = 95.0, seed: int = 42) -> dict:
    returns = np.array([t.return_pct for t in trades], dtype=float)
    if len(returns) == 0:
        return {"dd_percentile": 0.0, "dd_median": 0.0, "ruin_probability": 0.0, "runs": 0}
    rng = np.random.default_rng(seed)
    sample = rng.choice(returns, size=(runs, len(returns)), replace=True)
    equity = np.cumprod(1.0 + sample, axis=1)
    equity = np.concatenate([np.ones((runs, 1)), equity], axis=1)
    peak = np.maximum.accumulate(equity, axis=1)
    dd = ((peak - equity) / peak).max(axis=1)
    return {"dd_percentile": float(np.percentile(dd, percentile)), "dd_median": float(np.median(dd)),
            "ruin_probability": float((dd >= 0.5).mean()), "runs": int(runs)}


def _pct(x: float) -> str:
    return f"{x * 100:.1f}%".replace(".", ",")


def _num(x: float, digits: int = 2) -> str:
    if x is None or not math.isfinite(x):
        return "indefinido"
    return f"{x:.{digits}f}".replace(".", ",")


def validate(df: pd.DataFrame, key: str, spec: Optional[SymbolSpec] = None,
             config: Optional[BacktestConfig] = None, criteria: Optional[Criteria] = None,
             params: Optional[dict] = None, *, observation_timeframe=None) -> dict:
    """Veredito do Filtro C com cada critério explicado em português."""
    criteria = criteria or Criteria()
    config = config or BacktestConfig()
    df = df.reset_index(drop=True)
    clock = {} if observation_timeframe is None else {"observation_timeframe": observation_timeframe}
    decision = {} if observation_timeframe is None else {"decision_timeframe": observation_timeframe}
    wf = walk_forward(df, key, spec, config, criteria, params, **clock)
    full = run_backtest(df, get_strategy(key, **(params or {})), spec, config, **decision)
    rob = robustness(df, key, spec, config, params, criteria.robustness_min_pf, **clock)
    mc = monte_carlo(wf["oos_trades"], criteria.mc_runs, criteria.mc_percentile, criteria.seed)
    oos = wf["oos_metrics"]
    pf_oos = oos["profit_factor"]

    checks = [
        {"name": "Profit factor fora da amostra", "value": pf_oos, "threshold": criteria.min_profit_factor,
         "passed": profit_factor.passes(pf_oos, criteria.min_profit_factor),
         "text": f"PF fora da amostra {_num(pf_oos)}"
                 + (f" — {profit_factor.reason(oos)}" if pf_oos is None else "")
                 + f" (mínimo > {_num(criteria.min_profit_factor)})"},
        {"name": "Operações fora da amostra", "value": oos["trades"], "threshold": criteria.min_trades,
         "passed": oos["trades"] >= criteria.min_trades,
         "text": f"{oos['trades']} operações fora da amostra (mínimo {criteria.min_trades})"},
        {"name": "Janelas walk-forward positivas", "value": wf["positive_windows"],
         "threshold": criteria.min_positive_windows, "passed": wf["positive_windows"] > criteria.min_positive_windows,
         "text": f"{_pct(wf['positive_windows'])} das janelas com lucro (mínimo > {_pct(criteria.min_positive_windows)})"},
        {"name": "Robustez (confirmação)" if key == "super_atr_cross" else "Robustez (parâmetros ±20%)",
         "value": rob["share_ok"], "threshold": 1.0, "passed": rob["robust"],
         "text": f"{_pct(rob['share_ok'])} das variações de parâmetro com PF > {_num(criteria.robustness_min_pf)}"},
        {"name": f"Drawdown Monte Carlo (p{criteria.mc_percentile:g})", "value": mc["dd_percentile"],
         "threshold": criteria.max_drawdown,
         "passed": mc["runs"] > 0 and mc["dd_percentile"] <= criteria.max_drawdown,
         "text": f"DD p{criteria.mc_percentile:g} de {_pct(mc['dd_percentile'])} (limite {_pct(criteria.max_drawdown)})"},
    ]
    approved = all(c["passed"] for c in checks)
    failed = [c["text"] for c in checks if not c["passed"]]
    return {
        "strategy": key, "params": {**get_strategy(key).default_params, **(params or {})},
        "approved": approved,
        "status": "✅ aprovada" if approved else "❌ reprovada: " + "; ".join(failed),
        "checks": checks,
        "oos_metrics": {k: v for k, v in oos.items() if k != "exit_reasons"},
        "full_metrics": {k: v for k, v in full.metrics.items() if k != "exit_reasons"},
        "windows": wf["windows"], "robustness": rob, "monte_carlo": mc,
        "skipped_min_lot": full.skipped_min_lot,
        "data_start": str(df["time"].iloc[0]), "data_end": str(df["time"].iloc[-1]), "bars": int(len(df)),
        "criteria": asdict(criteria),
    }


# --- persistência (_strategy_validation, tabela interna e aditiva) ---

_CREATE = (
    "CREATE TABLE IF NOT EXISTS _strategy_validation ("
    " symbol TEXT NOT NULL, timeframe TEXT NOT NULL, strategy TEXT NOT NULL,"
    " approved INTEGER NOT NULL, status TEXT, profit_factor_oos REAL, trades_oos INTEGER,"
    " positive_windows REAL, robust INTEGER, mc_dd REAL, params_json TEXT, result_json TEXT,"
    " data_start TEXT, data_end TEXT, created_at TEXT NOT NULL,"
    " PRIMARY KEY (symbol, timeframe, strategy))")


def _json_default(obj):
    if isinstance(obj, (np.integer,)):
        return int(obj)
    if isinstance(obj, (np.floating,)):
        return float(obj)
    return str(obj)


def save_validation(db, symbol: str, timeframe: str, verdict: dict) -> None:
    from sqlalchemy import text
    from mt5_extracao.experiments.store import transaction
    from .verdicts import snapshot_index
    with transaction(db) as conn:
        conn.execute(text(_CREATE))
        snapshot_index(conn, symbol, timeframe, verdict["strategy"])
        conn.execute(text(
            "INSERT INTO _strategy_validation (symbol, timeframe, strategy, approved, status, profit_factor_oos, "
            "trades_oos, positive_windows, robust, mc_dd, params_json, result_json, data_start, data_end, created_at) "
            "VALUES (:s, :tf, :k, :a, :st, :pf, :n, :pw, :rb, :dd, :p, :r, :ds, :de, :c) "
            "ON CONFLICT(symbol, timeframe, strategy) DO UPDATE SET approved = excluded.approved, "
            "status = excluded.status, profit_factor_oos = excluded.profit_factor_oos, "
            "trades_oos = excluded.trades_oos, positive_windows = excluded.positive_windows, "
            "robust = excluded.robust, mc_dd = excluded.mc_dd, params_json = excluded.params_json, "
            "result_json = excluded.result_json, data_start = excluded.data_start, data_end = excluded.data_end, "
            "created_at = excluded.created_at"),
            {"s": symbol, "tf": timeframe, "k": verdict["strategy"], "a": int(verdict["approved"]),
             "st": verdict["status"], "pf": verdict["oos_metrics"]["profit_factor"],
             "n": int(verdict["oos_metrics"]["trades"]),
             "pw": float(next(c["value"] for c in verdict["checks"] if c["name"].startswith("Janelas"))),
             "rb": int(verdict["robustness"]["robust"]), "dd": float(verdict["monte_carlo"]["dd_percentile"]),
             "p": json.dumps(verdict["params"], default=_json_default),
             "r": json.dumps(verdict, default=_json_default, ensure_ascii=False, allow_nan=False),
             "ds": verdict["data_start"], "de": verdict["data_end"],
             "c": datetime.now().strftime("%Y-%m-%d %H:%M:%S")})
        snapshot_index(conn, symbol, timeframe, verdict["strategy"])


def load_validations(db, symbols: Optional[List[str]] = None, timeframe: Optional[str] = None,
                     include_result: bool = False) -> pd.DataFrame:
    """Vereditos gravados (vazio se a tabela ainda não existir).

    include_result=True acrescenta `result` (veredito gravado já decodificado, ou None se ilegível)
    para leitores que precisam das janelas walk-forward sem reler a tabela.
    """
    from sqlalchemy import inspect, text
    cols = ["symbol", "timeframe", "strategy", "approved", "status", "profit_factor_oos", "trades_oos",
            "positive_windows", "robust", "mc_dd", "params_json", "data_start", "data_end", "created_at"]
    if not inspect(db.engine).has_table("_strategy_validation"):
        return pd.DataFrame(columns=cols + (["result"] if include_result else []))
    with db.engine.connect() as conn:
        df = pd.read_sql(text(f"SELECT {', '.join(cols)}, result_json FROM _strategy_validation"), conn)
    df["profit_factor_oos"] = df["profit_factor_oos"].astype(object)
    if include_result:
        df["result"] = None
        df["result"] = df["result"].astype(object)
    for index, row in df.iterrows():
        try:
            payload = json.loads(row["result_json"] or "{}")
            saved = payload.get("oos_metrics", {}) if isinstance(payload, dict) else {}
            if not isinstance(saved, dict):
                saved = {}
        except (TypeError, ValueError):
            payload, saved = None, {}
        if include_result:
            df.at[index, "result"] = payload if isinstance(payload, dict) else None
        recorded = row["profit_factor_oos"]
        projected = profit_factor.read_fields({**saved, "profit_factor": recorded})
        df.at[index, "profit_factor_oos"] = projected["profit_factor"]
        df.at[index, "profit_factor_status"] = projected["profit_factor_status"]
        df.at[index, "profit_factor_recorded"] = recorded
        df.at[index, "approved_recorded"] = bool(row["approved"])
        if projected["profit_factor"] is None:
            df.at[index, "approved"] = 0
            df.at[index, "status"] = str(row["status"] or "") + "; " + profit_factor.reason(projected)
    df = df.drop(columns="result_json")
    if symbols:
        df = df[df["symbol"].isin(symbols)]
    if timeframe:
        df = df[df["timeframe"] == timeframe]
    return df.reset_index(drop=True)
