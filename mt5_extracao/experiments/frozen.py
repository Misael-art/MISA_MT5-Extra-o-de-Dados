"""Reprodução exata pelo motor Python existente. Sem publicar outra operação."""
from dataclasses import dataclass, replace

import numpy as np
import pandas as pd

from mt5_extracao import timeframes
from mt5_extracao.analytics import datasets
from mt5_extracao.composition import BaseAdapter
from mt5_extracao.robots import backtest, eligibility, store as runs
from mt5_extracao.strategies import get_strategy
from mt5_extracao.strategies.backtester import BacktestConfig, run_backtest
from mt5_extracao.strategies.super_atr_cross import resolve_backtest
from mt5_extracao.trade_analytics.trajectories import store as trajectories

from .schema import digest


def subject(run):
    """A identidade do resultado inclui conteúdo e dimensões, não apenas o nome do robô."""
    metrics = run["metrics"]
    provenance = metrics.get("execution_identity", {})
    receipt = metrics.get("execution_receipt", {})
    if (run["source"] != "backtest" or not run["robot_key"].startswith("python:") or
            provenance.get("cache_eligible") is not True or not provenance.get("digest") or
            not receipt.get("signals") or not metrics.get("data_manifest_id")):
        return None
    return digest(dict(run_id=run["run_id"], robot=run["robot_key"], symbol=run["symbol"],
                       target=run["timeframe"], manifest=metrics["data_manifest_id"], identity=provenance,
                       start=run["data_start"], end=run["data_end"], params=run["params"],
                       composition=metrics.get("composition"), variant=metrics.get("method_variant"), receipt=receipt,
                       comparison=metrics.get("comparison_context"), finance=metrics.get("financial_evidence"),
                       report={k: metrics.get(k) for k in ("net_profit", "profit_factor", "trades",
                               "entry_vetoes", "max_floating_drawdown_pct", "max_drawdown_pct", "exploratory")}))


@dataclass(frozen=True)
class Frozen:
    record: dict
    subject: str
    snapshot: object
    settings: BacktestConfig
    strategy: object
    target: object
    source: object
    adapter: object
    start_index: int
    evidence: dict

    def run(self, *, settings=None, start_index=None, stop=None, snapshot=None, check=None):
        snap = self.snapshot if snapshot is None else snapshot
        frame = snap.bars
        if stop is not None:
            frame = frame.iloc[:stop]
        index = self.start_index if start_index is None else start_index
        if not 0 <= index < len(frame):
            raise ValueError("A janela precisa de ao menos uma barra após o aquecimento.")
        common = dict(start_index=index, observation_timeframe=self.source.name, check=check)
        if self.adapter:
            return self.adapter.run(frame, snap.spec, settings or self.settings,
                                    timeframe=self.target.name, time_basis=snap.manifest["time"]["consumer_basis"],
                                    **common)
        return run_backtest(frame, self.strategy, snap.spec, settings or self.settings, **common)

    def adverse(self, policy, spec=None):
        s = spec or self.snapshot.spec
        if not s.known or not (s.point > 0 and s.tick > 0):
            raise ValueError("Falta unidade de preço para o cenário adverso.")
        return replace(self.settings,
                       commission_per_lot=self.settings.commission_per_lot * policy.adverse_cost_factor,
                       slippage_points=self.settings.slippage_points * policy.adverse_cost_factor +
                                       policy.extra_slippage_ticks * s.tick / s.point)

    def reproduce(self, db, *, check=None):
        result = self.run(check=check)
        record, m = self.record, self.record["metrics"]
        actual, expected = backtest.receipt(result), m["execution_receipt"]
        if actual != expected:
            fields = [k for k in actual if actual[k] != expected.get(k)]
            raise ValueError("Resultado diferente da referência congelada em " + ", ".join(fields) + ".")
        if record["trades"] != [[str(t.exit_time), float(t.pnl), float(t.volume)] for t in result.trades]:
            raise ValueError("Operações gravadas divergem das reproduzidas.")
        from mt5_extracao.trade_analytics import importers, ledger
        rows = ledger.load(db, run_id=record["run_id"]).sort_values("seq").to_dict("records")
        base = dict(run_id=record["run_id"], robot_key=record["robot_key"], symbol=record["symbol"],
                    source=importers.PYTHON, timeframe=importers._execution_timeframe(record),
                    params_hash=importers.params_hash(record["params"]))
        if len(rows) != len(result.trades):
            raise ValueError("O livro não contém todas as operações.")
        postgres_real = set()
        if db.engine.dialect.name == "postgresql":
            from sqlalchemy import inspect
            postgres_real = {c["name"] for c in inspect(db.engine).get_columns(ledger.TABLE)
                             if str(c["type"]).upper() == "REAL"}
        for seq, trade in enumerate(result.trades):
            expected = ledger._row(trade, seq, base)
            for field, value in expected.items():
                item = rows[seq][field]
                if field in postgres_real and pd.notna(item) and pd.notna(value):
                    # O schema legado grava REAL de quatro bytes no PostgreSQL.
                    if np.float32(item) == np.float32(value):
                        continue
                if not ((pd.isna(item) and pd.isna(value)) or item == value):
                    raise ValueError(f"Livro com divergência em {field} da operação {seq + 1}.")
        if record["account_cashflows"] != []:
            raise ValueError("Aportes não são aceitos na reprodução.")
        for name in ("account_balance", "floating_equity", "performance_equity"):
            stored = record[name]
            curve = getattr(result, name)
            if (not stored or len(stored) != len(curve) or
                    not np.array_equal([v[1] for v in stored], curve.to_numpy()) or
                    not np.array_equal(pd.DatetimeIndex([v[0] for v in stored]).to_numpy(), curve.index.to_numpy())):
                raise ValueError("Curva divergente da execução em " + name + ".")
        for k in ("trades", "net_profit", "profit_factor", "return_pct", "max_drawdown_pct",
                  "max_floating_drawdown_pct", "entry_attempts", "entry_vetoes"):
            if m.get(k) != result.metrics.get(k):
                raise ValueError("Métrica gravada divergente em " + k + ".")
        journal = trajectories.load(db, record["run_id"])
        if not journal or journal["producer_identity"] != m["execution_identity"]:
            raise ValueError("Trajetória e livro não conciliados. Preserve o anterior e refaça o teste.")
        if trajectories._json(result.trajectory) != trajectories._json(journal["observations"]):
            raise ValueError("Observações intrabar ou vetos divergentes do livro.")
        return result


def financial_context(context):
    """Premissas imutáveis do ensaio. A redeclaração da moeda fica restrita à pesquisa."""
    import configparser
    config = configparser.ConfigParser(interpolation=None)
    config["STRATEGY"] = {"account_currency": context.get("currency") or ""}
    return config


def load(db, run_id, *, expected_subject=None, shared=None):
    records = runs.load_runs(db, run_id=run_id)
    if not records or not subject(records[0]):
        raise ValueError("O ensaio precisa de série e recibo Python congelados. Refaça o backtest local.")
    record = records[0]
    signature = subject(record)
    if expected_subject is not None and signature != expected_subject:
        raise ValueError("O ensaio diverge da evidência original.")
    metrics = record["metrics"]
    ctx = metrics.get("comparison_context", {})
    if ctx.get("external_cashflows") is not False or ctx.get("engine") != "python_ohlcv_stop_first":
        raise ValueError("Este tipo de execução ainda não possui reprodução qualificada.")
    settings = BacktestConfig(**ctx["settings"])
    target = timeframes.parse(record["timeframe"])
    key = record["robot_key"].split(":", 1)[1]
    strategy, source = resolve_backtest(get_strategy(key, **record["params"]), target)
    adapter = BaseAdapter(metrics["composition"]) if metrics.get("composition") else None
    if adapter and (adapter.strategy().params != strategy.params or adapter.strategy().key != key or
                    adapter.backtest_config(settings) != settings):
        raise ValueError("A composição não corresponde aos parâmetros ou risco da execução.")
    snap = datasets.load(db, record["data_manifest_id"]) if shared is None else shared
    if snap.manifest_id != record["data_manifest_id"]:
        raise ValueError("O manifesto da hipótese é diferente da série compartilhada.")
    data = snap.bars
    if (record["symbol"] != snap.manifest["symbol"] or source.name != snap.manifest["timeframe"]
            or len(data) != record["bars"] or str(data.time.iloc[0]) != record["data_start"]
            or str(data.time.iloc[-1]) != record["data_end"]):
        raise ValueError("Ativo, resolução ou período diferentes do manifesto.")
    identity = backtest._python_execution_identity(
        snap, strategy, settings, trade_from=ctx["trade_from"], currency=ctx.get("currency") or "",
        real_spread=settings.real_spread, composition=adapter.composition if adapter else None,
        reviewed_content=metrics["execution_identity"].get("reviewed_content"))
    if identity != metrics["execution_identity"]:
        raise ValueError("Código, ambiente, série ou ajustes diferentes da execução original.")
    index = int((data.time < pd.Timestamp(ctx["trade_from"])).sum()) if ctx["trade_from"] else 0
    verdict = eligibility.check(financial_context(ctx), eligibility.frozen(snap), strategy, target, settings=settings,
                                rules=adapter.rules() if adapter else None, composition=metrics.get("composition"))
    eligibility.require(verdict)
    if metrics["data_quality"].get("quote_check") != verdict["quote_check"]:
        raise ValueError("A conferência da grade de cotações difere da execução.")
    if metrics.get("financial_evidence") != verdict["financial"] or metrics.get("method") != verdict["method"]:
        raise ValueError("Ficha ou evidência financeira diverge da referência original.")
    return Frozen(record, signature, snap, settings, strategy, target, source, adapter, index, verdict)
