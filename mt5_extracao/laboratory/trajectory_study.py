"""Referências de trajetória na fita de treino e comparação de dois recibos nativos."""
from collections import defaultdict, deque
from decimal import Decimal
import json
import math
from pathlib import Path
from statistics import mean, median

from .. import profit_factor
from ..experiments.schema import digest
from ..robots import mt5_tools
from ..robots.ultra_market_portfolio import compatibility, market_contract
from . import champion_portfolio, portfolio_context, ultra_market, ultra_market_portfolio_audit, ultra_market_preset, ultra_market_ultra7


SCHEMA = "mt5x-estudo-trajetoria-carteira/1"
METRICS = ("duration_min", "net_cents", "mfe_r", "mae_r", "mfe_min", "mae_min", "entry_crosses")
MONEY_FIELDS = ("profit", "commission", "fee", "swap")
# Modos em que preço × tamanho de contrato × lotes expressa valor na moeda da cotação.
LINEAR_NOTIONAL_MODES = frozenset({0, 2, 3, 4, 5, 32})


def _json(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def _net(deals):
    return sum(deal[key] for deal in deals for key in MONEY_FIELDS)


def _pass_location(source):
    path = Path(source).resolve()
    return (path, path / "carteira-nativa.json") if path.is_dir() else (path.parent, path)


def _read_pass(folder, expected, manifest):
    """Usa só os recibos conciliados e refaz a extração dos negócios do journal vinculado."""
    folder, result_path = _pass_location(folder)
    plan = champion_portfolio.frozen(folder / "carteira-plano.json")
    champion_portfolio.check_window(plan, manifest)
    if plan != expected:
        raise ValueError("O passe não pertence ao braço congelado deste estudo.")
    result = _json(result_path)
    path = Path(result["receipt_path"]).resolve()
    if not path.is_relative_to(folder / "tester"):
        raise ValueError("O recibo precisa pertencer à pasta Tester do passe.")
    receipt = _json(path)
    metadata = receipt.get("ultra7", {})
    context_hash = digest(plan["context_policy"]) if "context_policy" in plan else None
    if (receipt.get("status") not in ultra_market_ultra7.ACCEPTED
            or result.get("receipt_status") != receipt["status"]
            or result.get("plan_sha256") != plan["plan_sha256"]
            or result.get("snapshot_sha256") != manifest["manifest_hash"]
            or receipt.get("manifest_hash") != manifest["manifest_hash"]
            or receipt.get("mode") != "portfolio" or receipt.get("tester_model") != "4"
            or metadata.get("filter_hours") is not False
            or metadata.get("plan_sha256") != digest(plan)
            or metadata.get("deposit_cents") != plan["deposit_cents"]
            or metadata.get("context_policy_sha256") != context_hash
            or Path(receipt["receipt_path"]).resolve() != path):
        raise ValueError("Recibo nativo não conciliado ou divergente da fita e da política congeladas.")
    journal = (path.parent / receipt["journal"]).resolve()
    if not journal.is_relative_to(path.parent) or ultra_market._sha(journal) != receipt["journal_sha256"]:
        raise ValueError("O journal do Tester diverge do recibo.")
    current = manifest["contract"]["current"]
    tick, step = (Decimal(str(current[key])) for key in ("trade_tick_size", "volume_step"))
    records = ultra_market_portfolio_audit._records(mt5_tools.read_log_text(journal))
    if records["ULTRA7_CONTEXT"] != ([[context_hash]] if context_hash else []):
        raise ValueError("A política de contexto do journal diverge do plano congelado.")
    deals = list(ultra_market_portfolio_audit._deals(records["DEAL"], tick, step))
    comparison = receipt["comparison"]
    final = comparison["final"]
    if (deals != comparison["deals"] or comparison["issues"] or not final["audit_confirmed"]
            or not final["settled"] or final["open_positions"] or final["pending_orders"]
            or _net(deals) != final["cash"] - plan["deposit_cents"]):
        raise ValueError("O livro final, a posição zerada ou o caixa divergem da conciliação.")
    measured = ultra_market_ultra7.measurements(receipt)
    return receipt, deals, measured, ultra_market._sha(path)


def _positions(deals):
    book = defaultdict(list)
    for deal in deals:
        book[deal["position"]].append(deal)
    positions = []
    for rows in book.values():
        entries = [row for row in rows if row["entry"] == "DEAL_ENTRY_IN"]
        exits = [row for row in rows if row["entry"] == "DEAL_ENTRY_OUT"]
        if not entries or not exits or len(entries) + len(exits) != len(rows):
            raise ValueError("O estudo requer ciclos encerrados e sem reversão no mesmo negócio.")
        first, last = min(entries, key=lambda row: row["msc"]), max(exits, key=lambda row: row["msc"])
        direction = 1 if first["type"] == "DEAL_TYPE_BUY" else -1
        risk = direction * (first["price"] - first["sl"])
        path = first["sl"] != 0 and risk > 0 and len(entries) == 1
        positions.append(dict(opened=first["msc"], closed=last["msc"], owner=first["owner"],
                              direction=direction, entry=first["price"], risk=risk if path else None,
                              duration_min=(last["msc"] - first["msc"]) / 60000, net_cents=_net(rows)))
    return positions


def _paths(positions, quotes, tick):
    """Uma passagem pela fita. Ticks no mesmo ms dos fills ficam fora dos extremos observados."""
    pending = deque(sorted((item for item in positions if item["risk"] is not None), key=lambda item: item["opened"]))
    active = []
    for item in positions:
        item.update(mfe_r=None, mae_r=None, mfe_min=None, mae_min=None, entry_crosses=None)
    last_msc = None
    for msc, bid, ask, *_ in quotes:
        if last_msc is not None and msc < last_msc:
            raise ValueError("A fita perdeu a ordem observada das cotações.")
        last_msc = msc
        while pending and pending[0]["opened"] < msc:
            active.append((pending.popleft(), 0))
        if not pending and not active:
            break
        valid = math.isfinite(bid) and math.isfinite(ask) and 0 < bid <= ask
        kept = []
        for item, previous in active:
            if msc >= item["closed"]:
                continue
            if not valid:
                kept.append((item, 0))
                continue
            side = item["direction"]
            mark = (bid if side > 0 else ask) / tick
            movement = side * (round(mark) - item["entry"])
            value = movement / item["risk"]
            age = (msc - item["opened"]) / 60000
            if item["mfe_r"] is None:
                item.update(mfe_r=0.0, mae_r=0.0, entry_crosses=0)
            if value > item["mfe_r"]:
                item.update(mfe_r=value, mfe_min=age)
            if value < item["mae_r"]:
                item.update(mae_r=value, mae_min=age)
            sign = (movement > 0) - (movement < 0)
            item["entry_crosses"] += int(sign * previous < 0)
            kept.append((item, sign or previous))
        active = kept


def _summarize(cycles):
    result = {}
    for label in ("all", "gain", "loss"):
        rows = [row for row in cycles if label == "all" or (row["net_cents"] > 0 if label == "gain" else row["net_cents"] < 0)]
        values = {key: [row[key] for row in rows if row[key] is not None] for key in METRICS}
        result[label] = {key: dict(n=len(items), mean=mean(items) if items else None,
                                   median=median(items) if items else None) for key, items in values.items()}
    return result


def _manifest_header(snapshot):
    manifest = _json(Path(snapshot) / "manifest.json")
    body = {key: value for key, value in manifest.items() if key != "manifest_hash"}
    if manifest.get("schema") != ultra_market.SCHEMA or manifest.get("manifest_hash") != digest(body):
        raise ValueError("O cabeçalho da fita de avaliação diverge da identidade congelada.")
    return manifest


def _seal(body, field):
    body = {key: value for key, value in body.items() if key != field}
    return dict(body, **{field: digest(body)})


def prepare(training_pass, training, evaluation, output, *, rule, minimum, scale_bps, giveback_bps=None):
    """Treina uma política isolada, com uma referência própria por rota e avaliação cronológica posterior."""
    if rule not in ("giveback", "duration") or (rule == "giveback") != (giveback_bps is not None):
        raise ValueError("Escolha duração ou devolução com a fração de devolução explícita.")
    portfolio_context._integer(minimum, 2, 1_000_000, "min-trades")
    portfolio_context._integer(scale_bps, 1, 100_000, "scale-bps")
    if giveback_bps is not None:
        portfolio_context._integer(giveback_bps, 1, 10_000, "giveback-bps")
    training_folder, _ = _pass_location(training_pass)
    plan = champion_portfolio.frozen(training_folder / "carteira-plano.json")
    context = plan.get("context_policy", {})
    field, variable = ("giveback", "mfe_r") if rule == "giveback" else ("max_minutes", "duration_min")
    if field in context or "trajectory" in context:
        raise ValueError("Use um controle sem a regra investigada e sem calibração de trajetória ativa.")
    target = _manifest_header(evaluation)
    if target["time"]["start_msc"] < plan["end_msc"]:
        raise ValueError("A avaliação precisa começar depois da janela usada para calibração.")
    source = ultra_market.verify(training)
    if compatibility(market_contract(source, champion=True)) != compatibility(market_contract(target, champion=True)):
        raise ValueError("O ativo, a fonte, a conta ou a especificação mudou entre treino e avaliação.")
    receipt, deals, _, receipt_sha = _read_pass(training_pass, plan, source)
    positions = _positions(deals)
    tick = source["contract"]["current"]["trade_tick_size"]
    _paths(positions, ultra_market._csv_rows(Path(training), source), float(tick))
    reference, rules = {}, {}
    for route in plan["routes"]:
        rows = [item for item in positions if item["owner"] == route["magic"]]
        stats = _summarize(rows)
        measure = stats["all"][variable]
        candidate = None
        if measure["n"] >= minimum and measure["mean"] > 0:
            scaled = math.ceil(measure["mean"] * scale_bps / (10000 if rule == "duration" else 1))
            candidate = ({"max_minutes": scaled} if rule == "duration" else
                         {"giveback": {"trigger_r_bps": scaled, "fraction_bps": giveback_bps}})
            rules[route["run_id"]] = candidate
        reference[route["run_id"]] = dict(strategy=route["strategy"], timeframe=route["timeframe"],
                                         metrics=stats, rule=candidate)
    calibration = dict(rule=rule, min_trades=minimum, scale_bps=scale_bps, giveback_bps=giveback_bps,
                       training_manifest_sha256=source["manifest_hash"], training_receipt_sha256=receipt_sha,
                       training_window=source["time"], references=reference,
                       path_basis="observed_bid_ask_inside_fill_window", duration_basis="broker_elapsed_time",
                       currency=plan.get("account_currency", "USD"))
    experiment = dict(calibration_sha256=digest(calibration), training_end_msc=plan["end_msc"],
                      evaluation_manifest_sha256=target["manifest_hash"])
    common = dict(plan, study=dict(status="trajetoria_pareada", full=dict(net=None, n=0)),
                  trajectory_experiment=experiment, **{key: target["time"][key] for key in ("start_msc", "end_msc")})
    control = _seal(dict(common, identity=digest([plan["identity"], target["manifest_hash"], "controle"])), "plan_sha256")
    candidate = None
    if rules:
        fitted = dict(context, trajectory=dict(experiment, routes=rules))
        fitted = portfolio_context.normalize(fitted)
        candidate = _seal(dict(common, identity=digest([control["identity"], fitted]), context_policy=fitted), "plan_sha256")
        champion_portfolio.check_window(candidate, target)
    champion_portfolio.check_window(control, target)
    study = _seal(dict(schema=SCHEMA, status="prepared" if rules else "insufficient_sample", activation_authorized=False,
                      canonical_files=receipt["canonical_files"], calibration=calibration,
                      evaluation_manifest_sha256=target["manifest_hash"], control=control, candidate=candidate), "study_sha256")
    root = Path(output)
    root.mkdir(parents=True, exist_ok=False, mode=0o700)
    ultra_market_preset.write(root / "estudo.json", study)
    ultra_market_preset.write(root / "controle.json", control)
    if candidate is not None:
        ultra_market_preset.write(root / "candidato.json", candidate)
    return study


def _economics(deals, measured, manifest):
    current = manifest["contract"]["current"]
    volume = Decimal(str(current["volume_step"]))
    positions = _positions(deals)
    factor = profit_factor.fields(item["net_cents"] for item in positions)
    notional = None
    currency = current.get("currency_profit")
    size = current.get("trade_contract_size")
    if current["trade_calc_mode"] in LINEAR_NOTIONAL_MODES and currency and size and size > 0:
        unit = volume * Decimal(str(size)) * Decimal(str(current["trade_tick_size"]))
        notional = float(sum(abs(deal["price"]) * deal["steps"] for deal in deals) * unit)
    return dict(net_cents=measured["net_cents"], profit_factor=factor["profit_factor"],
                profit_factor_status=factor["profit_factor_status"], gross_profit_cents=int(factor["gross_profit"]),
                gross_loss_cents=int(factor["gross_loss"]), costs_cents=sum(deal[k] for deal in deals for k in MONEY_FIELDS[1:]),
                equity_drawdown_pct=measured["equity_drawdown_pct"], entries=measured["filled_entries"],
                blocked_entries=measured["blocked_entries"], peak_margin_cents=measured["peak_margin_cents"],
                positions=len(positions), losing_positions=factor["losses"], executed_deals=len(deals),
                traded_lots=float(sum(deal["steps"] for deal in deals) * volume),
                turnover_quote=notional, turnover_currency=currency if notional is not None else None)


def compare(study_path, evaluation, control_pass, candidate_pass, output):
    """Compara a avaliação congelada. Apenas mede e conserva o sinal de cada diferença."""
    study = _json(study_path)
    if study.get("schema") != SCHEMA or study != _seal(study, "study_sha256") or study.get("status") != "prepared":
        raise ValueError("O estudo não confere com a assinatura ou não tem candidato de avaliação.")
    manifest = ultra_market.verify(evaluation)
    if manifest["manifest_hash"] != study["evaluation_manifest_sha256"]:
        raise ValueError("A fita avaliada diverge do estudo congelado.")
    arms, evidence, paths = {}, {}, {}
    for name, folder in (("control", control_pass), ("candidate", candidate_pass)):
        receipt, deals, measured, receipt_sha = _read_pass(folder, study[name], manifest)
        if receipt["canonical_files"] != study["canonical_files"]:
            raise ValueError("As fontes do Expert mudaram desde a calibração.")
        arms[name] = _economics(deals, measured, manifest)
        evidence[name] = receipt_sha
        paths[name] = _positions(deals)
    if evidence["candidate"] == evidence["control"]:
        raise ValueError("Use dois passes independentes para a comparação.")
    control, candidate = arms["control"], arms["candidate"]
    delta = {key: value - control[key] if value is not None and control[key] is not None else None
             for key, value in candidate.items() if key not in ("profit_factor_status", "turnover_currency")}
    tick = float(manifest["contract"]["current"]["trade_tick_size"])
    _paths([item for path in paths.values() for item in path], ultra_market._csv_rows(Path(evaluation), manifest), tick)
    trajectory_metrics = {name: {route["run_id"]: _summarize([p for p in positions if p["owner"] == route["magic"]])
                                 for route in study[name]["routes"]} for name, positions in paths.items()}
    result = dict(schema=SCHEMA, status="compared", activation_authorized=False,
                  study_sha256=study["study_sha256"], evaluation_manifest_sha256=manifest["manifest_hash"],
                  currency=manifest["account"]["currency"], arms=arms, delta_candidate_minus_control=delta,
                  receipt_sha256=evidence, trajectory_metrics=trajectory_metrics)
    ultra_market_preset.write(output, result)
    return result
