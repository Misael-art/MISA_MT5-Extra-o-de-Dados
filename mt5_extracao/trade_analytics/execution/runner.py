"""
Re-simular um run do livro (T16.6): junta o que o motor precisa a partir da base.

    result = resimulate(db, config, run_id, policy, mode="ponto_fixo")   # SimResult
    resimulate(..., save=True)   # grava no livro como source "resim:<modo>" (run_id "<run>#<modo>")

Barras: as do timeframe do run (as mesmas do backtest). Especificação e custos: os do backtester
(`specs.load_spec`, `research.backtest_config`). ATR do trailing: o da própria estratégia, quando o robô é Python;
senão o ATR(14) das barras.
"""
from typing import Optional

from mt5_extracao import timeframes
from mt5_extracao.trade_analytics import ledger
from mt5_extracao.trade_analytics.execution import engine

RESIM_PREFIX = "resim:"


def _source_record(db, run_id, source):
    from mt5_extracao.robots import store
    current = run_id
    while True:
        rows = store.load_runs(db, run_id=current)
        if rows:
            return rows[0]
        if not str(source).startswith(RESIM_PREFIX) or "#" not in current:
            return None
        current = current.rsplit("#", 1)[0]


def _cashflows(record, bars):
    import math
    import pandas as pd
    if record is None or record.get("account_cashflows") is None:
        return None
    flows = pd.Series(0.0, index=pd.DatetimeIndex(bars["time"]))
    try:
        for when, amount in record["account_cashflows"]:
            when = pd.Timestamp(when)
            if when not in flows.index or isinstance(amount, bool) or not math.isfinite(float(amount)):
                raise ValueError("fluxo fora da grade ou inválido")
            flows.loc[when] += float(amount)
    except (TypeError, ValueError, OverflowError) as error:
        raise ValueError("Fluxos externos do run não conciliam com as barras; recupere a origem antes de re-simular.") from error
    return flows


def base_policy(robot_key: str, params: Optional[dict] = None) -> engine.ExitPolicy:
    """Modo base: as regras de saída da estratégia Python; para os demais robôs, só stop, alvo e saídas originais."""
    if str(robot_key).startswith("python:"):
        from mt5_extracao.strategies import get_strategy
        return engine.ExitPolicy.from_rules(get_strategy(robot_key.split(":", 1)[1], **(params or {})).exit_rules())
    return engine.ExitPolicy()


def comparison_options(db, run_id, available, *, robot_key=None):
    """Usada pela consulta e pelo cálculo da API/CLI. O catálogo não autoriza substituir regras."""
    from mt5_extracao.robots import store
    rows = store.load_run_summaries(db, run_id=run_id)
    if str(robot_key).startswith("python:") and (not rows or rows[0]["source"] != "backtest"
                                                 or rows[0]["robot_key"] != robot_key):
        reason = "Sem ensaio Python de origem. Use o livro do backtest para comparar."
        return [], reason, {k: reason for k in available}
    if not rows or rows[0]["source"] != "backtest" or not rows[0]["robot_key"].startswith("python:"):
        return list(available), "Diagnóstico das entradas registradas.", {}
    metrics = rows[0]["metrics"]
    rules = metrics.get("rules") or {}
    reason = ""
    if not metrics.get("spec_known") or (metrics.get("financial_evidence") or {}).get("state") == "blocked":
        reason = "Sem contrato utilizável neste ensaio. Atualize o ativo e repita o backtest."
    elif not metrics.get("execution_receipt") or not metrics.get("comparison_context"):
        reason = "Execução sem recibo das regras e custos. Refaça o backtest para comparar modos."
    elif (metrics.get("comparison_context") or {}).get("external_cashflows") is not False:
        reason = "Fluxos externos exigem o ensaio completo. A comparação usa entradas sem aportes."
    elif rules.get("signal_only_lots") or metrics.get("source_timeframe") and not metrics.get("gradient"):
        reason = "Saída só por sinal ou outra resolução exige o motor da estratégia. Compare as variantes no lote."
    blocked = {}
    if reason:
        return [], reason, {k:reason for k in available}
    return ([k for k in available if k not in blocked],
            "O cálculo exige reprodução do ensaio e da referência sobre as mesmas entradas.", blocked)


def _frozen_inputs(db, record, run_id):
    if (not record or record.get("run_id") != run_id or record["source"] != "backtest"
            or not record["metrics"].get("spec_known")):
        return None
    metrics = record["metrics"]
    if not metrics.get("execution_receipt") or (metrics.get("comparison_context") or {}).get("external_cashflows"):
        return None
    from mt5_extracao.experiments import frozen
    trial = frozen.load(db, run_id, expected_subject=frozen.subject(record))
    if trial.target != trial.source and not metrics.get("gradient"):
        raise ValueError("O relógio da estratégia exige o ensaio completo. Use o lote.")
    return trial


def _reference(data, result):
    """A comparação conserva as entradas. Falha da base retira as variantes da comparação."""
    if result.skipped or result.approximate or len(data["trades"]) != len(result.trades):
        raise ValueError("A referência não reproduziu todas as entradas, horários e preços do livro.")
    import math
    import numpy as np
    import pandas as pd
    source = data["trades"].sort_values("entry_time")
    for i,(expected, observed) in enumerate(zip(source.itertuples(index=False),result.trades),1):
        if (expected.direction != observed.direction or expected.exit_reason != observed.exit_reason or
                pd.Timestamp(expected.entry_time) != observed.entry_time or
                pd.Timestamp(expected.exit_time) != observed.exit_time or any(
                    not math.isclose(getattr(expected,k),getattr(observed,k),rel_tol=0,abs_tol=tolerance)
                    for k,tolerance in (("entry_price",1e-10),("exit_price",1e-10),("volume",1e-9),("pnl",.005)))):
            raise ValueError(f"A referência diverge do livro na operação {i}. Use o backtest completo.")
    if abs(sum(t.pnl for t in result.trades) - data["expected_net"]) > .005:
        raise ValueError("A soma das operações difere do resultado de origem. Use o backtest completo.")
    for name, values in data.get("expected_curves", {}).items():
        played = getattr(result, name)
        if (not np.array_equal(values.index.to_numpy(), played.index.to_numpy()) or
                not np.allclose(values.to_numpy(), played.to_numpy(), rtol=0, atol=.005)):
            raise ValueError(f"A referência diverge na curva {name}. Use o backtest completo.")


def inputs(db, config, run_id: str, *, freeze_current: bool = False) -> dict:
    """{"trades", "bars", "spec", "cfg", "atr", "robot_key", "symbol", "timeframe"} de um run do livro."""
    from mt5_extracao.strategies import indicators, research, specs
    trades = ledger.load(db, run_id=run_id)
    if trades.empty:
        raise ValueError(f"Run {run_id} não está no livro de operações.")
    if trades["entry_time"].isna().all():
        raise ValueError(f"Nenhuma das {len(trades)} operações tem horário de entrada. Este run antigo só permite "
                         "análise pela saída. Escolha um run completo ou refaça o backtest com exportação completa.")
    first = trades.iloc[0]
    tf = timeframes.parse(first["timeframe"]) if first["timeframe"] else None
    if tf is None:
        raise ValueError(f"Run {run_id} sem timeframe conhecido.")
    from mt5_extracao.analytics import datasets
    from mt5_extracao.robots import store
    summaries = store.load_run_summaries(db, run_id=run_id)
    trial = _frozen_inputs(db, summaries[0] if summaries else None, run_id)
    record = trial.record if trial else _source_record(db, run_id, first.get("source"))
    snapshot = trial.snapshot if trial else datasets.for_run(db, run_id)
    if snapshot is None and record is not None and record.get("data_manifest_id"):
        snapshot = datasets.for_run(db, record["run_id"])
    captured_current = snapshot is None and freeze_current
    if captured_current:
        # Esta revisão pertence à nova re-simulação, não ao backtest antigo.
        snapshot = datasets.capture(db, first["symbol"], tf)
    bars = snapshot.view().load_ohlcv(first["symbol"], tf.label) if snapshot is not None else db.load_ohlcv(
        first["symbol"], tf.label)
    if bars.empty:
        raise ValueError(f"Sem barras de {first['symbol']} {tf.label} na base: extraia o histórico antes de re-simular.")
    bars = bars.sort_values("time").reset_index(drop=True)
    atr = None
    policy = binding = None
    cfg = trial.settings if trial else research.backtest_config(config)
    if trial:
        import pandas as pd
        from dataclasses import asdict
        bound = trial.reproduce(db)
        # Depois de conferir cada campo persistido, usar a precisão integral da reprodução.
        # A tabela de negócios do PostgreSQL legado pode usar REAL de quatro bytes.
        trades = pd.DataFrame([dict(asdict(t), seq=i) for i,t in enumerate(bound.trades)])
        if trades.empty:
            raise ValueError("Sem negociações reproduzidas para comparar.")
        rules = trial.adapter.rules() if trial.adapter else trial.strategy.exit_rules()
        if rules.signal_only_lots:
            raise ValueError("Este método de saída exige o backtest completo da estratégia.")
        policy = engine.ExitPolicy.from_rules(rules, signal_context=True)
        composition = record["metrics"].get("composition") or {}
        bar = composition.get("bar_policy", {})
        if "gradient" in bar:
            # O ledger guarda a exposição máxima. Só o fill confirmado fornece
            # o lote inicial para substituir a grade sem multiplicá-lo de novo.
            entries = [r for r in bound.trajectory["records"] if r["kind"] == "entry"]
            if len(entries) != len(trades) or any(r["cycle_seq"] != i for i, r in enumerate(entries)):
                raise ValueError("A trajetória não comprova as raízes da grade do livro.")
            trades["initial_lots"] = [r["fill_volume"] for r in entries]
            trades["entry_phase"] = [r["phase"] for r in entries]
            policy = policy.with_(gradient=bar["gradient"], source_grid=True, grid_target=False,
                                  partial_plan=composition["partial_exit_plan"], order_policy=composition["entry"],
                                  protection=composition["protection"],
                                  grid_max_volume=bar["max_lots"] or None)
        bars.attrs["bar_minutes"] = trial.source.minutes
        signals = trial.adapter.signals(bars) if trial.adapter else trial.strategy.gerar_sinais(bars)
        atr = signals["atr"]
        binding = dict(subject=trial.subject, settings=asdict(cfg), parameters=trial.strategy.params,
                       method=record["metrics"].get("method_variant") or {"id": "reference"}, manifest=trial.snapshot.manifest_id,
                       currency=trial.evidence["financial"]["currency"], proof="frozen_ledger")
    elif str(first["robot_key"]).startswith("python:"):
        from mt5_extracao.strategies import get_strategy
        try:
            atr = get_strategy(first["robot_key"].split(":", 1)[1]).gerar_sinais(bars)["atr"]
        except Exception:
            atr = None
    if atr is None:
        atr = indicators.atr(bars, 14)
    flows = _cashflows(record, bars)
    from mt5_extracao.analytics import data_eligibility
    quality = snapshot.quality if snapshot is not None else None
    if quality is not None:
        quality["eligibility"] = data_eligibility.evaluate(quality, ("ohlcv",))
        quality["data_manifest_id"] = snapshot.manifest_id
    return {"trades": trades, "bars": bars, "spec": snapshot.spec if snapshot is not None else specs.load_spec(db, first["symbol"]),
            "data_manifest_id": snapshot.manifest_id if snapshot is not None else None,
            "data_provenance_status": "current_data_captured_for_resimulation" if captured_current else
                                      "frozen_reference" if snapshot is not None else "legacy_current_data",
            "data_quality": quality,
            "cfg": cfg, "base_policy":policy, "binding":binding, "atr": atr, "signals":signals if trial else None,
            "expected_net":record["metrics"]["net_profit"] if trial else None,
            "expected_curves":{key:getattr(bound, key) for key in
                               ("account_balance", "floating_equity", "performance_equity")} if trial else {}, "robot_key": first["robot_key"],
            "symbol": first["symbol"], "timeframe": first["timeframe"], "cashflows": flows,
            "source_run_id": record["run_id"] if record else None,
            "cashflow_source": "recorded_run" if flows is not None else "legacy_unknown"}


def resimulate(db, config, run_id: str, policy: Optional[engine.ExitPolicy] = None, mode: str = "ponto_fixo",
               save: bool = False, data: Optional[dict] = None) -> engine.SimResult:
    data = data or inputs(db, config, run_id, freeze_current=save)
    policy = policy or data.get("base_policy") or base_policy(data["robot_key"])
    quality = data.get("data_quality")
    if quality is not None and not quality["eligibility"]["eligible"]:
        raise ValueError("Dados incompatíveis com a re-simulação: " + " ".join(quality["eligibility"]["reasons"]))
    result = engine.simulate(data["trades"], data["bars"], data["spec"], data["cfg"], policy, data["atr"],
                             cashflows=data.get("cashflows"), signals=data.get("signals"),
                             observation_timeframe=data["timeframe"] if save or (policy.temporal and policy.temporal.enabled) else None,
                             execution_timeframe=data["timeframe"] if data.get("binding") else None)
    result.valuation["cashflow_source"] = data.get("cashflow_source", "unspecified")
    result.valuation["data_quality"] = quality
    if result.valuation["cashflow_source"] in ("legacy_unknown", "unspecified"):
        result.valuation["status"] = "limited"
    if save:
        if data.get("binding"):
            if result.skipped or result.approximate or len(result.trades) != len(data["trades"]):
                raise ValueError("Re-simulação incompleta. Verifique as entradas e a cobertura das barras.")
            if mode == "ponto_fixo" and policy == data["base_policy"]:
                _reference(data, result)
        if data.get("data_manifest_id") is not None:
            from mt5_extracao.analytics import datasets
            datasets.bind(db, f"{run_id}#{mode}", data["data_manifest_id"])
        ledger.save_trades(db, f"{run_id}#{mode}", result.trades, robot_key=data["robot_key"], symbol=data["symbol"],
                           timeframe=data["timeframe"], source=RESIM_PREFIX + mode)
        from dataclasses import asdict
        from mt5_extracao.robots.backtest import _execution_code_digest
        from mt5_extracao.trade_analytics.trajectories import store as trajectory_store
        from mt5_extracao.trade_analytics.trajectories.clocks import Clock
        result.trajectory["valuation"] = dict(result.valuation)
        trajectory_store.save(db, f"{run_id}#{mode}", result.trajectory, source=RESIM_PREFIX + mode,
                              clock=Clock("broker", db.broker_utc_offset) if data.get("data_manifest_id") is None else None,
                              producer_identity={"source_run_id": run_id, "code": _execution_code_digest(),
                                                 "data_provenance_status": data.get("data_provenance_status"),
                                                 "policy": asdict(policy), "settings": asdict(data["cfg"])})
    return result


def _frame(result):
    """Uma linha por saída, identificada pelo seq do livro (nunca pelo horário arredondado)."""
    import pandas as pd
    if not result.trades:
        raise ValueError(f"Nenhuma operação pôde ser re-simulada ({result.skipped} excluídas). Confira entrada, "
                         "direção, preço, stop, volume e cobertura das barras; refaça o backtest se faltarem dados.")
    return pd.DataFrame([dict(vars(trade), seq=seq) for trade, seq in zip(result.trades, result.source_seqs)])


def compare(db, config, run_id: str, modes_wanted=None, params: Optional[dict] = None, save: bool = False,
            robot=None, preset: Optional[str] = None) -> dict:
    """
    O mesmo run em vários modos, sobre as MESMAS entradas: {modo: {"result", "name", "metrics", ...}}.
    `params` = {modo: {parâmetro: valor}}. As barras e custos são lidos uma vez só. Martingale e anti-martingale só
    entram com `robot` que os suporte (as travas vêm dele); pedidos sem suporte são recusados com ValueError.
    """
    from mt5_extracao.trade_analytics import stats
    from mt5_extracao.trade_analytics.execution import modes as registry, sizing
    data = inputs(db, config, run_id, freeze_current=save)
    base = data.get("base_policy") or base_policy(data["robot_key"])
    initial = data["cfg"].initial_equity
    allowed = registry.available(robot, preset)
    wanted = list(modes_wanted or registry.exit_modes())      # sem lista: os modos de saída (como na T16.7)
    refused = [k for k in wanted if k not in allowed]
    if refused:
        raise ValueError(f"Modo(s) {', '.join(refused)} indisponível(is) para {data['robot_key']}: o robô não tem "
                         "parâmetro de martingale, ou o preset bloqueia preço médio.")
    if data.get("binding"):
        options, reason, blocked = comparison_options(db, run_id, allowed)
        for k in wanted:
            if k not in options:
                raise ValueError(blocked.get(k) or reason)
    out = {}
    base_result = None
    if data.get("binding"):
        base_result = resimulate(db, config, run_id, base, "ponto_fixo", data=data)
        _reference(data, base_result)
    for key in wanted:
        mode = registry.MODES[key]
        values = dict(mode.params, **(params or {}).get(key, {}))
        if key in registry.SEQUENCE:
            base_result = base_result or resimulate(db, config, run_id, base, "ponto_fixo", data=data)
            frame = _frame(base_result)
            support = sizing.martingale_support(robot, preset)
            safety = sizing.robot_safety(robot, preset, config, data["spec"])
            safety.max_levels = int(values.get("niveis", safety.max_levels))
            seq = sizing.apply(frame, initial, support["multiplier"], safety, anti=registry.SEQUENCE[key])
            rows = seq["trades"][~seq["trades"]["skipped"]]
            base_volume = rows["seq"].map(frame.set_index("seq")["volume"])
            out[key] = {"result": None, "name": mode.name, "study_only": True, "sequence": seq,
                        "account_balance": None, "floating_equity": None,
                        "performance_equity": None, "account_cashflows": None,
                        "valuation": {"status": "unavailable", "closed_curve_basis": "closed_trades",
                                      "reason": "Estudo sequencial sem trajetória das posições abertas."},
                        "safety_notes": safety.notes, "frame": rows[["seq", "pnl", "entry_time", "exit_time"]].assign(run_id=run_id),
                        "metrics": stats.metrics(rows["pnl"], initial,
                                                 rows["r_multiple"] * rows["volume"] / base_volume)}
            if save:
                if data.get("data_manifest_id") is not None:
                    from mt5_extracao.analytics import datasets
                    datasets.bind(db, f"{run_id}#{key}", data["data_manifest_id"])
                ledger.save_trades(db, f"{run_id}#{key}", rows.to_dict("records"), robot_key=data["robot_key"],
                                   symbol=data["symbol"], timeframe=data["timeframe"], source=RESIM_PREFIX + key)
            continue
        policy = mode.policy(base, values)
        if key != "ponto_fixo" and policy.source_grid:
            policy = policy.with_(source_grid=False)
        result = (base_result if key == "ponto_fixo" and base_result is not None and not save
                  else resimulate(db, config, run_id, policy, key, save=save, data=data))
        if data.get("binding") and (result.skipped or result.approximate or len(result.trades) != len(data["trades"])):
            raise ValueError(f"{mode.name} não preservou todas as entradas. Use o lote para comparar.")
        if key == "ponto_fixo":
            base_result = result
        frame = _frame(result)
        pnl = [t.pnl for t in result.trades]
        out[key] = {"result": result, "name": mode.name, "study_only": mode.study_only,
                    "metrics": {**stats.metrics(pnl, initial, [t.r_multiple for t in result.trades]),
                                **result.metrics},
                    "account_balance": result.account_balance, "floating_equity": result.floating_equity,
                    "performance_equity": result.performance_equity, "account_cashflows": result.account_cashflows,
                    "valuation": result.valuation,
                    "adds": result.adds, "capped": result.capped, "max_volume": result.max_volume,
                    "frame": frame[["seq", "pnl", "entry_time", "exit_time"]].assign(run_id=run_id)}
    if data.get("binding"):
        for row in out.values():
            row["binding"] = data["binding"]
    return out
