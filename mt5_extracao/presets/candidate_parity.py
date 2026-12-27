"""Comparação ao lado do livro do Tester, com custos e tolerâncias fixados no candidato."""
from collections import defaultdict
from dataclasses import asdict
from math import isfinite

from mt5_extracao.robots import parity, tester_history
from mt5_extracao.strategies import verdicts
from mt5_extracao.experiments import forward
from mt5_extracao.experiments.schema import digest
from . import candidates, execution


def _fills(result, spec):
    by_cycle = defaultdict(list)
    for item in result.trajectory["records"]:
        if item.get("fill_volume") is not None:
            by_cycle[item["cycle_seq"]].append(item)
    data = []
    for i, t in enumerate(result.trades):
        fills = by_cycle[i]
        if (len(fills) < 2 or fills[0]["kind"] != "entry" or fills[-1]["kind"] != "exit" or
                abs(sum(f["fill_volume"] for f in fills[1:])-t.volume) > 1e-9):
            raise ValueError("Trajetória sem todos os preenchimentos que explicam a posição.")
        cost = dict(fee=0., commission=-2*t.volume*result.config.commission_per_lot, swap=0.)
        if result.config.swap:
            cost["swap"] = sum(spec.swap_money(t.direction, f["fill_volume"], t.entry_time, f["bar_time"])
                               for f in fills[1:])
        weighted = sum(f["fill_volume"] * f["fill_price"] for f in fills[1:]) / t.volume
        for index, fill in enumerate(fills):
            gross = 0. if not index else ((fill["fill_price"]-t.entry_price) * t.direction
                                           * spec.money_per_price_unit * fill["fill_volume"])
            fills[index] = dict(fill, gross=gross)
        data.append(dict(asdict(t), exit_price=weighted, target_price=t.target_price if t.target_price is not None else 0.,
                         costs=cost, observations=fills, sequence=i))
    return data


def _native(proof):
    costs, positions = proof.get("position_costs", []), proof["ledger"]
    if len(costs) != len(positions):
        raise ValueError("Falta a atribuição nativa de comissão, swap e taxas por posição.")
    if any(not isinstance(t[k], (float, int)) or not isfinite(t[k]) for t in costs
           for k in ("commission", "swap", "fee")):
        raise ValueError("Custo nativo ausente ou não finito.")
    return [dict(direction="buy" if r["direction"] == 1 else "sell", entry_time=r["entry_time"],
                 time=r["exit_time"], entry_price=r["entry_price"], exit_price=r["exit_price"],
                 volume=r["volume"], result=r["pnl"], sl=r["stop_price"], tp=r["target_price"],
                 exit_reason=r["exit_reason"], **c) for r, c in zip(positions, costs)]


def _in_window(deal, fill):
    # Só o primeiro tick comprovado serve de abertura. Um fill posterior no mesmo segundo não serve.
    stamp = deal["at_msc"]
    a, b = (tester_history.epoch(fill[k])*1000 for k in ("start_time", "end_time"))
    if fill["phase"] == "open":
        return bool(stamp and deal.get("bar_at") == a // 1000 and deal.get("first_msc") == stamp and stamp >= a)
    return a <= stamp < b if a != b else stamp == a


def _bind_openings(native, groups, times):
    """Religa só o primeiro tick comprovado à abertura. Conservar no relatório os instantes reais."""
    from bisect import bisect_right
    from datetime import datetime, timezone
    for row in native:
        fills = groups.get(row["position_id"])
        if not fills:
            continue
        fills.sort(key=lambda d:(d["at_msc"], d["deal"]))
        for field, deal in (("entry_time", fills[0]), ("time", fills[-1])):
            if "bar_at" not in deal or not deal.get("first_msc"):
                continue
            at = deal["at_msc"] // 1000
            i = bisect_right(times, at)-1
            if (i < 0 or times[i] != deal["bar_at"] or deal["at_msc"] != deal["first_msc"]
                    or at != tester_history.epoch(row[field])):
                continue
            row[field+"_opening"] = datetime.fromtimestamp(times[i], timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def _compare_fills(native, trades, groups, policy):
    diffs = []
    by_key = {(tester_history.epoch(t["entry_time"]), t["direction"]):t for t in trades}
    for item in native:
        k = (tester_history.epoch(item.get("entry_time_opening", item["entry_time"])), 1 if item["direction"] == "buy" else -1)
        position = item["position_id"]
        expected = by_key.get(k, {}).get("observations", [])
        actual = sorted(groups.get(position, []), key=lambda r: (int(r["at_msc"]), int(r["deal"])))
        if not actual or not expected or len(actual) != len(expected):
            diffs.append(dict(position=position, field="fill_count", python=len(expected), tester=len(actual)))
            continue
        if (actual[0]["at_msc"]//1000 != tester_history.epoch(item["entry_time"]) or
                actual[-1]["at_msc"]//1000 != tester_history.epoch(item["time"])):
            diffs.append(dict(position=position, field="ledger_time"))
        if (str(actual[0]["deal"]) != item["entry_deal"] or str(actual[-1]["deal"]) != item["exit_deal"]
                or str(actual[0]["order"]) != item["entry_order"]):
            diffs.append(dict(position=position, field="deal_id"))
        for key in ("commission", "swap", "fee"):
            if abs(sum(d[key] for d in actual)-item[key]) > policy["money"]:
                diffs.append(dict(position=position, field=key))
        cash = sum(d["profit"]+d["commission"]+d["swap"]+d["fee"] for d in actual)
        if not isfinite(cash) or abs(cash-item["result"]) > policy["money"]:
            diffs.append(dict(position=position, field="cash", tester=cash, ledger=item["result"]))
        for index, (p,n) in enumerate(zip(expected, actual)):
            flags = []
            if not _in_window(n, p):
                flags.append("time")
            if n["entry"] != int(index > 0) or n["type"] != int(p["direction"] == (-1 if index == 0 else 1)):
                flags.append("side")
            if abs(p["gross"]-n["profit"]) > policy["money"]:
                flags.append("profit")
            if abs(p["fill_price"]-n["price"]) > policy["price"]:
                flags.append("price")
            if abs(p["fill_volume"]-n["volume"]) > policy["volume"]:
                flags.append("volume")
            if flags:
                detail = dict(price=p["fill_price"], volume=p["fill_volume"], profit=p["gross"],
                              from_time=p["start_time"], to_time=p["end_time"])
                diffs.append(dict(position=position, index=index, field="fill", flags=flags, python=detail, tester=n))
    return diffs


def _proposal_differences(trial, data, context, times):
    """Não atribuir a uma ordem ausente o sinal correto. Comparar também sugestões sem envio."""
    from mt5_extracao.composition import BaseAdapter
    if not context or context.get("schema") != "shared_hdk_signals_v1":
        raise ValueError("A comparação deste Expert exige o diário de sinais do motor compartilhado.")
    spec = trial.snapshot.spec
    if context["terms"] != dict(point=spec.point, tick=spec.tick):
        raise ValueError("Unidades de preço diferentes no diário de sinais.")
    observed = {at:confirmed for at,confirmed in context["events"]}
    if len(observed) != len(context["events"]):
        raise ValueError("Decisão duplicada para a mesma barra do Tester.")
    expected = dict(zip(times,times[1:]))
    missing = []
    for i, (at,confirmed) in enumerate(expected.items()):
        if observed.get(at) != confirmed and (i >= 299 or at in observed):
            missing.append(dict(at=at, field="decision_window", python=confirmed, tester=observed.get(at)))
    for at in sorted(set(observed)-set(expected)):
        # O Tester pode observar a última barra anterior na primeira abertura.
        if observed[at] != times[0] or at >= times[0]:
            missing.append(dict(at=at, field="extra_decision_window"))
    proposed = {(at,d):(confirmed, stop, target) for at,confirmed,d,stop,target in context["proposals"]}
    if len(proposed) != len(context["proposals"]):
        raise ValueError("Proposta de entrada duplicada no diário do Expert.")
    signals = BaseAdapter(data["composition"]).signals(trial.snapshot.bars)
    reference = {}
    for side, direction in (("long",1), ("short",-1)):
        for index in signals["entry_"+side].to_numpy().nonzero()[0]:
            if index >= len(times)-1:
                continue
            row = signals.iloc[index]
            stop, target = row["stop_"+side], row["target_"+side]
            reference[times[index],direction] = (times[index+1],float(stop),float(target) if isfinite(target) else 0.)
    for k in sorted(set(reference)|set(proposed)):
        py, native = reference.get(k), proposed.get(k)
        if (py is None or native is None or py[0]!=native[0] or
                any(abs(a-b)>data["parity_policy"]["price"] for a,b in zip(py[1:],native[1:]))):
            missing.append(dict(at=k[0], side=k[1], field="proposal", python=py, tester=native))
    return missing


def compare(trial, result, doc, proof):
    data = doc["candidate"]
    policy = data["parity_policy"]
    if proof.get("history_revision") != data["history"] or not data["history"]:
        raise ValueError("Barras, volume, spread ou horário do Tester diferentes da revisão congelada.")
    if proof.get("currency") != data["currency"] or not data["currency"]:
        raise ValueError("Moeda da referência nativa não comprovada.")
    if proof.get("tester_terms") != tester_history.terms(trial.snapshot.spec):
        raise ValueError("As condições do ativo ou da conta de teste divergem do contrato na base.")
    trades = _fills(result, trial.snapshot.spec)
    native = _native(proof)
    groups = defaultdict(list)
    for deal in proof.get("tester_fills", []):
        groups[str(deal["position"])].append(deal)
    native_signals = proof["signals"]
    linked = {(r["entry_order"], r["entry_deal"]):r for r in native}
    if (len(linked) != len(native) or len({r["position_id"] for r in native}) != len(native)
            or len({d["deal"] for d in proof.get("tester_fills", [])}) != len(proof.get("tester_fills", []))):
        raise ValueError("Identificadores de ordem, posição ou negócio repetidos no passe.")

    decisions, signals, mismatches = [], [], []
    times = [tester_history.epoch(t) for t in trial.snapshot.bars.time]
    _bind_openings(native, groups, times)
    from mt5_extracao.composition.shared_native import PROFILES
    if trial.strategy.key in {row[0] for row in PROFILES.values()}:
        mismatches.extend(_proposal_differences(trial, data, proof.get("strategy_reference"), times))
    preceding = {b:a for a,b in zip(times, times[1:])}
    intents = {(tester_history.epoch(t.entry_time), t.direction):True for t in result.trades}
    vetoes = {}
    for row in result.trajectory.get("entry_vetoes", []):
        key = tester_history.epoch(row["at"]), row["direction"]
        vetoes[key] = row["reason"]
        intents[key] = False
    represented = set()
    for sig in native_signals:
        key = (sig["confirmed_at"], sig["direction"])
        represented.add(key)
        opened = sig["opened"]
        if (key not in intents or intents.get(key) != opened or preceding.get(key[0]) != sig["event_at"]
                or sig["available_at"] < key[0]):
            mismatches.append(dict(at=key[0], side=key[1], field="intent", python=intents.get(key), tester=opened))
            continue
        if not opened:
            # Uma recusa sem o mesmo motivo não pode virar prova por coincidência de horário.
            if vetoes.get(key) != sig["reason"] or sig["available_at"] != key[0]:
                mismatches.append(dict(at=key[0], field="veto_reason", tester=sig["reason"]))
            continue
        row = linked.get((str(sig["order_ticket"]), str(sig["deal_ticket"])))
        if (not row or tester_history.epoch(row["entry_time"]) != sig["available_at"] or
                tester_history.epoch(row.get("entry_time_opening", row["entry_time"])) != key[0] or
                row["direction"] != ("buy" if key[1] == 1 else "sell") or
                abs(float(sig["filled_volume"])-row["volume"]) > policy["volume"]):
            mismatches.append(dict(at=key[0], field="order_deal"))
            continue
        decisions.append(dict(decision=row.get("entry_time_opening", row["entry_time"]),
                              actual_entry=row["entry_time"], side=str(key[1]), eligible="1",
                              confirmed_bar=sig["event_at"]))
        signals.append(dict(event_at=str(sig["event_at"]), direction=str(key[1]), opened="1",
                            order=str(sig["order_ticket"]), linked_position=row["position_id"]))
    for k in sorted(set(intents)-represented):
        mismatches.append(dict(at=k[0], side=k[1], field="missing_native_signal"))
    report = parity.reconcile_trades(trades, native, events=dict(decision=decisions, signal=signals),
                                     tolerances={k:policy[k] for k in parity.TOLERANCES},
                                     observed_phases=True)
    fills = _compare_fills(native, trades, groups, policy)
    if set(groups) != {r["position_id"] for r in native}:
        mismatches.append(dict(field="positions_deals"))
    total = result.metrics["net_profit"] - proof["net_profit"]
    summary = report["summary"]
    passed = bool(trades and not mismatches and not fills and
                  len(trades) == len(native) == summary["identical"] and not summary["collisions"] and
                  len(native_signals) == len(intents) == result.metrics["entry_attempts"] and
                  abs(total) <= policy["money"])
    return dict(summary=summary, positions=report["rows"], only_python=report["only_python"],
                only_tester=report["only_native"], fills=fills, intent_differences=mismatches,
                net_difference=total, tolerances=policy, passed=passed)


def _proof(db, package, proof, robot, mode):
    from mt5_extracao.robots import store as runs
    manifest = package.manifest
    context, window = manifest["composition"]["context"], manifest["test_context"]
    native = manifest["native"]
    tester = proof.get("tester_capture") or {}
    if (not proof.get("tester_terms") or
            tester.get("terms") != {k:proof["tester_terms"][k] for k in ("currency", "leverage")} or
            proof.get("mode") != mode or proof.get("status") != "reconciled_"+mode or
            proof.get("resources_released") is not True or proof.get("functional_native_activity") is not True or
            proof.get("actual_mode") != dict(tester=True, demo=True, visual=mode=="replay") or
            proof.get("source") != native["robot"] or proof.get("test_context") != window or
            proof.get("context") != context or proof.get("package_hash") != package.package_hash or
            proof.get("config_hash") != manifest["config_hash"] or proof.get("preset") != manifest["identity"] or
            proof.get("execution_hash") != package.execution_hash or proof.get("allows_live") is not False or
            proof.get("set_sha256") != manifest["parameters_sha256"] or
            tester.get("parameters_sha256") != manifest["parameters_sha256"] or
            tester.get("matches_exported_set") is not True or not tester.get("ini_sha256")):
        raise ValueError("O ciclo nativo não comprova pacote, versão, .set e liberação da instância de teste.")
    from mt5_extracao.robots import budget, native_inputs
    import re
    artifacts = tester.get("artifacts") or {}
    if (artifacts.get("session") != proof["session"] or artifacts.get("package") != package.package_hash or
            artifacts.get("templates") != tester_history.templates() or
            artifacts.get("source_sha256") != native_inputs.project_sources_hash(native_inputs.project_sources(robot))
            or any(not re.fullmatch("[a-f0-9]{64}", artifacts.get(k) or "")
                   for k in ("wrapper_sha256","binary_sha256"))):
        raise ValueError("Falta o vínculo da sessão nativa com o binário, fontes e pacote.")
    source = proof.get("app_source") or {}
    files = source.get("files") or {}
    if (source.get("changed_during_run") is not False or source.get("digest") != execution.source_digest(files)
            or not all("mt5_extracao/"+name in files for name in (
                "presets/execution.py", "presets/compiler.py", "robots/sessions.py", "robots/tester_history.py"))):
        raise ValueError("O código mudou durante o teste ou o recibo não identifica o motor.")
    from pathlib import Path
    root = Path(__file__).resolve().parents[1]
    for path, sha in files.items():
        file = (root.parent / path).resolve()
        if (not file.is_relative_to(root) or file.suffix != ".py" or not file.is_file() or
                execution.content_sha256(file.read_bytes()) != sha):
            raise ValueError("A versão de código da sessão nativa difere desta instalação.")
    binding = proof.get("resource_budget") or {}
    checkpoint = budget.checkpoint(db, binding.get("batch_id"))
    if (not checkpoint or checkpoint["status"] != "completed" or checkpoint["owner"] or
            binding.get("job_run_id") != proof["run_id"] or
            not any(j["run_id"] == proof["run_id"] and j["job_key"] == binding.get("job_key") and
                    j["status"] == "completed" for j in checkpoint["jobs"]) or
            not any(it.get("key") == binding.get("job_key") and it.get("execution", {}).get("package_hash")
                    == package.package_hash and it["execution"].get("session_mode") == mode
                    for it in checkpoint["plan"]["jobs"])):
        raise ValueError("A sessão não foi concluída e liberada pelo orçamento desse pacote.")
    records = runs.load_runs(db, run_id=proof["run_id"])
    if len(records) != 1:
        raise ValueError("A evidência não aponta para uma única execução no Tester.")
    run = records[0]
    metrics, inputs = run["metrics"], run.get("native_inputs") or {}
    if (run["robot_key"] != robot.key or run["symbol"] != context["symbol"] or
            run["timeframe"] != context["timeframe"] or run["data_start"] != window["start"]+" 00:00:00" or
            run["data_end"] != window["end"]+" 00:00:00" or inputs != proof.get("inputs") or
            inputs.get("symbol") != context["symbol"] or inputs.get("timeframe") != context["timeframe"] or
            inputs.get("session") != proof["session"] or inputs.get("values") != native["expected_native_inputs"] or
            not all(inputs.get(k) is True for k in ("tester", "demo", "preset_verified", "complete", "compared")) or
            metrics.get("tester_model_code") != window["model"] or metrics.get("visual") is not (mode == "replay") or
            metrics.get("native_profile_isolated") is not True or metrics.get("cash_reconciled") is not True or
            metrics.get("entries") != len(proof["ledger"]) or not proof["ledger"] or
            abs(metrics["native_cash_result"] - metrics["net_profit"]) > .005 or
            abs(sum(r["pnl"] for r in proof["ledger"]) - metrics["net_profit"]) > .005 or
            metrics.get("native_detail_capture") != "observer" or metrics.get("entries_without_stop") != 0 or
            metrics.get("source_fingerprint") != native["robot"]["fingerprint"] or
            any(proof.get(k) != metrics.get(k) for k in ("currency", "data_quality", "tester_model", "trades",
                                                           "net_profit", "native_cash_result"))):
        raise ValueError("Recibo da instância, mercado, entradas ou fechamento financeiro não conferem.")
    link = inputs.get("runtime_binding") or {}
    if native.get("runtime_binding_required") and (
            link.get("native_verified") is not True or link.get("preset_hash") != package.package_hash or
            link.get("source_hash") != native["project_source_sha256"] or
            link.get("revision") != manifest["identity"]["revision"] or link.get("session_id") != proof["session"]):
        raise ValueError("O recibo não vincula os artefatos e a sessão à revisão candidata.")
    if execution._ledger_rows(db, run, proof["signals"], target_required=False) != proof["ledger"]:
        raise ValueError("O livro do Tester não coincide com a evidência preservada.")
    quality = metrics.get("data_quality") or {}
    return (quality.get("evidence_basis") == "native_report_not_requested_model" and
            len(quality.get("report_sha256") or "") == 64 and quality.get("requested_model") == "4" and quality.get("origin") == "observed" and
            quality.get("real_tick_fraction_reported") == 1 and quality.get("real_tick_coverage_status") == "reported")


def _pair(db, package, robot):
    records = execution.load_evidence(db, execution_hash=package.execution_hash, package_hash=package.package_hash, limit=2)
    if len(records) < 2 or records[0].get("mode") != "replay" or records[1].get("mode") != "backtest":
        raise ValueError("É preciso executar o teste e em seguida o replay deste pacote no Tester DEMO.")
    replay, first = records[:2]
    if (replay.get("reference_backtest_run_id") != first["run_id"] or
            replay["session"] == first["session"] or replay["run_id"] == first["run_id"] or
            replay.get("functional_cycle") is not True or replay.get("reference_match") is not True or
            replay.get("first_difference") is not None or replay.get("strategy_reference") != first.get("strategy_reference")):
        raise ValueError("O replay mais recente não confirma a mesma execução de referência.")
    difference = execution.first_difference(first, replay["ledger"], replay["signals"], *(
        replay.get(k) for k in ("sizing", "partials", "deals", "temporal_events", "channel_observations",
                                "atr_observations", "session_events", "cooldown_events", "protection_events")))
    difference = difference or execution.cash_difference(first, replay)
    if difference:
        raise ValueError("Há divergência entre teste e replay em " + difference["section"] + ".")
    verified = [_proof(db, package, row, robot, mode)
                for row, mode in ((first, "backtest"), (replay, "replay"))]
    return first, replay, all(verified)


def exploratory(trial):
    return bool(trial.record["metrics"]["exploratory"] or trial.evidence["exploratory"]
                or trial.evidence["financial"]["state"] != "documented")


def _diagnose(trial, result, doc, proof):
    data = doc["candidate"]
    discrepancies = []
    for k, expected in (("history_revision",data["history"]),("currency",data["currency"]),
                        ("tester_terms",tester_history.terms(trial.snapshot.spec))):
        if proof.get(k) != expected or not expected:
            discrepancies.append(dict(field=k,python=expected,tester=proof.get(k)))
    if proof.get("first_bar_difference"):
        discrepancies.insert(0,proof["first_bar_difference"])
    if not discrepancies:
        return compare(trial,result,doc,proof)
    return dict(summary=dict(identical=0,only_python=None,only_native=None),
                positions=[],only_python=[],only_tester=[],fills=[],intent_differences=discrepancies,
                net_difference=None,tolerances=data["parity_policy"],passed=False)


def audit(db, doc, robot, *, check=None, qualifications=None):
    run_id = doc["candidate"]["run_id"]
    trial, result = candidates.verify(db, doc, run_id=run_id, check=check, keep=True)
    receipt = candidates.reimport_receipt(db, doc)
    package = candidates.native(doc, robot)
    first, replay, quality = _pair(db, package, robot)
    if check:
        check()
    matched = _diagnose(trial, result, doc, first)
    visual = _diagnose(trial, result, doc, replay)
    if qualifications is not None:
        from ..experiments.forward_group import Qualifications
        if type(qualifications) is not Qualifications:
            raise ValueError("Conferência da reserva de origem inválida.")
        statistical = qualifications.holdout(db, trial.record)
    else:
        statistical = forward.qualified(db, trial.record)
    issues = []
    if exploratory(trial):
        issues.append("Ensaio exploratório. A conferência serve apenas para diagnóstico.")
    if not receipt:
        issues.append("Falta reimportar e reproduzir a revisão exportada.")
    if not quality:
        issues.append("O relatório não comprovou cobertura integral de ticks reais nos dois passes.")
    if not matched["passed"] or not visual["passed"]:
        issues.append("Há divergências entre o livro Python e o Tester.")
    if not statistical:
        issues.append("Falta confirmação estatística com reserva inédita e protocolo concluído.")
    payload = dict(version=1, candidate=doc["fingerprint"], package=package.package_hash, robot=robot.key,
                   reimport=receipt, holdout=statistical, native_runs=[r["run_id"] for r in (first, replay)],
                   proofs=[digest(r) for r in (first, replay)], backtest=matched, replay=visual,
                   complete_real_ticks=quality, issues=issues, portfolio_eligible=not issues,
                   activation_authorized=False, approved=False)
    if check:
        check()
    return verdicts.get(db, verdicts.record(db, trial, "parity", payload))


def qualification(db, doc, robot, *, check=None, qualifications=None):
    """Reconfere o conteúdo, inclusive uma divergência posterior. Só o ensaio de carteira pode usá-lo."""
    stored = verdicts.latest(db, run_id=doc["candidate"]["run_id"], kind="parity", limit=1)
    if not stored or not stored[0]["payload"].get("portfolio_eligible"):
        raise ValueError("Revisão sem parecer compatível para ensaio de carteira.")
    current = audit(db, doc, robot, check=check, qualifications=qualifications)
    if current["id"] != stored[0]["id"] or not current["payload"]["portfolio_eligible"]:
        raise ValueError("As provas mudaram. Confira novamente a revisão e a comparação por negócio.")
    return current
