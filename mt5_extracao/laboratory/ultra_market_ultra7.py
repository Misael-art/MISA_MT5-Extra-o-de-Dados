"""Comparação pareada do perfil Ultra 7 no Strategy Tester."""
from collections import Counter
from decimal import Decimal, InvalidOperation
from pathlib import Path

from ..experiments.schema import digest
from ..robots import mt5_tools, store
from . import ultra_market, ultra_market_paired, ultra_market_preset
from .ultra_catalog import MARKET_NATIVE


SCHEMA = "mt5x-ultra7-reserva/1"
ROUTES = (
    ("M1", "bb_rsi"), ("M12", "squeeze"), ("M12", "pullback"),
    ("M15", "donchian"), ("M15", "ema_atr"), ("M15", "pullback"), ("M15", "squeeze"),
    ("M20", "squeeze"), ("M20", "ema_atr"), ("M20", "pullback"),
    ("M30", "donchian"), ("M30", "squeeze"), ("H2", "orb"), ("H6", "orb"),
)
MAGIC_BASE = 9700701
RISK_PCT, CAP_PCT = "0.20", "0.80"
ARMS = (("sem_filtro", False), ("com_filtro", True))
ACCEPTED = {"portfolio_matches", "portfolio_without_overlap"}


def _robot(strategy):
    return f"mql5:hdk_{MARKET_NATIVE[strategy].lower()}"


def _settings(hours, max_spread_points):
    if (not 0 < len(hours) < 24 or any(type(h) is not int or not 0 <= h <= 23 for h in hours)
            or len(set(hours)) != len(hours)):
        raise ValueError("Escolha de 1 a 23 horas distintas no relógio da corretora, antes de abrir a reserva.")
    if type(max_spread_points) is not int or not 1 <= max_spread_points <= 10000:
        raise ValueError("Declare um teto de spread entre 1 e 10000 pontos do EURUSD.")


def freeze(db, candidate, *, hours, max_spread_points):
    _settings(hours, max_spread_points)
    if (not isinstance(candidate, dict) or candidate.get("schema") != "mt5x-ultra-perfil-candidato/1"
            or candidate.get("symbol") != "EURUSD"):
        raise ValueError("Exporte o perfil candidato do EURUSD no painel de resultados.")
    try:
        cells = [cell for profile in candidate["profiles"] for cell in profile["cells"]]
        routes = {(cell["timeframe"], cell["robot"]): cell["run_id"] for cell in cells}
    except (TypeError, KeyError) as exc:
        raise ValueError("O JSON do painel não tem o identificador dos testes por robô e tempo gráfico.") from exc
    expected = {(tf, _robot(strategy)) for tf, strategy in ROUTES}
    if (len(cells) != len(expected) or routes.keys() != expected
            or any(not isinstance(run_id, str) or not run_id for run_id in routes.values())
            or len(set(routes.values())) != len(expected)):
        raise ValueError("O perfil deve conter uma execução para cada um dos 14 gatilhos originais do Ultra 7.")
    evidence = {row["run_id"]: row for row in store.load_runs(db, run_ids=routes.values(), summary=True)}
    frozen = []
    for index, (tf, strategy) in enumerate(ROUTES):
        robot = _robot(strategy)
        run_id = routes[tf, robot]
        row = evidence.get(run_id) or {}
        metrics = row.get("metrics", {})
        inputs = (metrics.get("tester_configuration") or {}).get("inputs")
        if ((row.get("source"), row.get("robot_key"), row.get("symbol"), row.get("timeframe"))
                != ("strategy tester", robot, "EURUSD", tf) or not isinstance(inputs, dict) or not inputs
                or not row.get("data_start") or not row.get("data_end")
                or not ((metrics.get("trades") or 0) >= 30 and (metrics.get("return_pct") or 0) > 0)):
            raise ValueError(f"{robot}/{tf}: falta execução nativa promissora com inputs e fim de janela registrados.")
        start_msc = ultra_market._axis(row["data_start"]) * 1000
        end_msc = ultra_market._axis(row["data_end"]) * 1000
        if not 0 < start_msc < end_msc:
            raise ValueError(f"{robot}/{tf}: período da execução inválido.")
        frozen.append(dict(strategy=strategy, timeframe=tf, run_id=run_id, start_msc=start_msc, end_msc=end_msc,
                           magic=MAGIC_BASE + index, risk_pct=RISK_PCT, inputs=inputs))
    return dict(schema=SCHEMA, symbol="EURUSD", clock="mt5_raw_clock", routes=frozen, hours=sorted(hours),
                max_spread_points=max_spread_points, risk_pct=RISK_PCT, cap_pct=CAP_PCT,
                selection_end_msc=max(route["end_msc"] for route in frozen))


def check_reserve(plan, manifest):
    if plan["schema"] != SCHEMA or plan["symbol"] != manifest["symbol"] or plan["clock"] != manifest["time"]["basis"]:
        raise ValueError("A reserva deve usar EURUSD e o relógio bruto do servidor MT5.")
    _settings(plan["hours"], plan["max_spread_points"])
    routes = plan["routes"]
    if ([(route["timeframe"], route["strategy"]) for route in routes] != list(ROUTES)
            or [route["magic"] for route in routes] != list(range(MAGIC_BASE, MAGIC_BASE + len(ROUTES)))
            or plan["risk_pct"] != RISK_PCT or plan["cap_pct"] != CAP_PCT
            or any(route["risk_pct"] != RISK_PCT for route in routes)
            or plan["selection_end_msc"] != max(route["end_msc"] for route in routes)):
        raise ValueError("Mudança de gatilho, prioridade, intervalo de seleção ou risco no Ultra 7.")
    if manifest["time"]["start_msc"] < plan["selection_end_msc"]:
        raise ValueError("A janela de reserva se sobrepõe à janela de seleção dos gatilhos.")
    if manifest["coverage"]["off_grid"]:
        raise ValueError("A reserva contém preços fora da grade congelada do símbolo.")


def spread_stop_limit(value):
    if type(value) is not int or not 1 <= value <= 10_000:
        raise ValueError("Declare spread/stop em pontos-base inteiros entre 1 e 10.000.")
    return value


def native_policy(plan):
    from . import portfolio_context

    context_code, context_trace = portfolio_context.native_policy(plan)
    hour_mask = sum(1 << h for h in plan["hours"])
    # Sem teto declarado (carteira de campeões), a admissão confere só a cotação; o Tester não veta spread.
    spread = ('   if(MathRound((tick.ask-tick.bid)/_Point)>Ultra7MaxSpread) return "ultra7:spread";'
              if plan["max_spread_points"] else "")
    cost_rule, cost_trace = "", ""
    if "spread_stop_max_bps" in plan:
        limit = spread_stop_limit(plan["spread_stop_max_bps"])
        cost_rule = f'''
const int Ultra7SpreadStopMaxBps={limit};

string Ultra7EntryCost(const MqlTick &tick,const bool buy,const double price,const double sent_stop)
{{
   if(!MathIsValidNumber(tick.bid) || !MathIsValidNumber(tick.ask) ||
      tick.ask<tick.bid || tick.time_msc!=ultra_msc) return "ultra7:cotacao";
   double stop_distance=buy ? price-sent_stop : sent_stop-price;
   if(!MathIsValidNumber(stop_distance) || stop_distance<=0) return "ultra7:stop_sem_distancia";
   double spread_ratio=(tick.ask-tick.bid)/stop_distance;
   double ceiling=(double)Ultra7SpreadStopMaxBps/10000.0;
   if(!MathIsValidNumber(spread_ratio) || spread_ratio>ceiling+1e-12) return "ultra7:spread_stop";
   return "";
}}
'''
        cost_trace = '\n   PrintFormat("%sULTRA7_COST|%d",UltraPrefix,Ultra7SpreadStopMaxBps);'
    return f'''input bool Ultra7FilterHours=false;
const uint Ultra7HourMask={hour_mask};
const int Ultra7MaxSpread={plan["max_spread_points"]};
double ultra7_max_margin=0.0, ultra7_free_margin=DBL_MAX;

string Ultra7Admission(const MqlTick &tick)
{{
   if(tick.bid<=0 || tick.ask<tick.bid || tick.time_msc!=ultra_msc) return "ultra7:cotacao";
{spread}
   if(Ultra7FilterHours)
   {{
      MqlDateTime wall;
      if(!TimeToStruct((datetime)(ultra_msc/1000),wall)) return "ultra7:relogio";
      if((Ultra7HourMask & ((uint)1 << wall.hour))==0) return "ultra7:horario";
   }}
   return "";
}}
{cost_rule}{context_code}
void Ultra7SampleMargin()
{{
   ultra7_max_margin=MathMax(ultra7_max_margin,AccountInfoDouble(ACCOUNT_MARGIN));
   ultra7_free_margin=MathMin(ultra7_free_margin,AccountInfoDouble(ACCOUNT_MARGIN_FREE));
}}

void Ultra7PrintPolicy()
{{
   PrintFormat("%sULTRA7_POLICY|%d|%u|%d|%I64d",UltraPrefix,(int)Ultra7FilterHours,Ultra7HourMask,
               Ultra7MaxSpread,AccountInfoInteger(ACCOUNT_LEVERAGE));{cost_trace}{context_trace}
}}

void Ultra7PrintMargin()
{{
   PrintFormat("%sULTRA7_MARGIN|%.2f|%.2f|%I64d",UltraPrefix,ultra7_max_margin,ultra7_free_margin,ultra_ticks);
}}
'''


def audit(bundle, rows, deals):
    policy = bundle["ultra7"]
    enabled = policy["filter_hours"]
    mask = sum(1 << h for h in policy["hours"])
    errors = []
    expected = [int(enabled), mask, policy["max_spread_points"], policy["leverage"]]
    if rows["ULTRA7_POLICY"] != [list(map(str, expected))]:
        errors.append("ultra7_policy")
    spread_stop_max_bps = policy.get("spread_stop_max_bps")
    cost_trace = [[str(spread_stop_max_bps)]] if spread_stop_max_bps is not None else []
    if rows.get("ULTRA7_COST", []) != cost_trace:
        errors.append("ultra7_spread_stop_policy")
    context = policy.get("context_policy_sha256")
    if rows.get("ULTRA7_CONTEXT", []) != ([[context]] if context else []):
        errors.append("ultra7_context_policy")
    entries = [deal for deal in deals if deal["entry"] == "DEAL_ENTRY_IN"]
    if enabled and any(deal["msc"] // 3600000 % 24 not in policy["hours"] for deal in entries):
        errors.append("ultra7_entry_hours")
    vetoes = Counter(row[-1] for row in rows["ENTRY"] if row[-1].startswith("ultra7:"))
    if spread_stop_max_bps is None and (vetoes["ultra7:spread_stop"] or vetoes["ultra7:stop_sem_distancia"]):
        errors.append("ultra7_spread_stop_policy")
    if vetoes["ultra7:relogio"] or vetoes["ultra7:cotacao"] or (not enabled and vetoes["ultra7:horario"]):
        errors.append("ultra7_entry_clock_or_quote")
    peak, free = None, None
    try:
        [(margin, free_margin, count)] = rows["ULTRA7_MARGIN"]
        high, low = Decimal(margin), Decimal(free_margin)
        if (not high.is_finite() or not low.is_finite() or high < 0 or int(count) != bundle["window"]["ticks"]):
            raise ValueError
        peak, free = int(high * 100), int(low * 100)
    except (ValueError, InvalidOperation):
        errors.append("ultra7_margin")
    return dict(peak_margin_cents=peak, lowest_free_margin_cents=free, vetoes=dict(vetoes)), errors


def measurements(receipt):
    report = Path(receipt["receipt_path"]).parent / "report.htm"
    if ultra_market._sha(report) != receipt["report_sha256"]:
        raise ValueError("O hash do relatório do Tester diverge do recibo.")
    comparison = receipt["comparison"]
    deposit = receipt["ultra7"]["deposit_cents"]
    net = comparison["final"]["cash"] - deposit
    owners = [{key: owner[key] for key in ("key", "magic", "evaluated_bars", "signal_bars", "entries", "refused")}
              for owner in comparison["owners"]]
    return dict(net_cents=net, return_pct=100 * net / deposit,
                equity_drawdown_pct=ultra_market_paired.drawdown(mt5_tools.read_log_text(report)),
                peak_simultaneous_positions=comparison["peak"]["chronological"],
                signals=sum(owner["signal_bars"] for owner in owners),
                filled_entries=sum(owner["entries"] for owner in owners),
                blocked_entries=sum(sum(owner["refused"].values()) for owner in owners),
                owners=owners, **comparison["ultra7"])


def run(config, db, snapshot, candidate, output, *, hours, max_spread_points, timeout=300):
    from ..robots.ultra_market_runner import run as run_native

    plan = freeze(db, candidate, hours=hours, max_spread_points=max_spread_points)
    manifest = ultra_market.verify(snapshot)
    check_reserve(plan, manifest)
    output = Path(output).resolve()
    output.mkdir(parents=True, exist_ok=False, mode=0o700)
    ultra_market_preset.write(output / "ultra7-policy.json", plan)
    target = output / "comparativo.json"
    result = dict(status="running", policy_sha256=digest(plan), snapshot_sha256=manifest["manifest_hash"],
                  reserve=manifest["time"], hours=plan["hours"], arms={}, economic_approval=False,
                  comparison_path=str(target))

    def save(status):
        result["status"] = status
        stage = target.with_suffix(".tmp")
        ultra_market_preset.write(stage, result)
        stage.replace(target)
        return result

    save("running")
    signatures = []
    control = None
    for name, enabled in ARMS:
        receipt = run_native(config, snapshot, output / name, mode="portfolio", timeout=timeout,
                             ultra7=plan, filter_hours=enabled, control=control)
        arm = result["arms"][name] = dict(status=receipt["status"], receipt=receipt["receipt_path"])
        if receipt["status"] not in ACCEPTED:
            arm["reason"] = receipt.get("reason") or receipt.get("comparison", {}).get("issues")
            return save("incomplete")
        policy = receipt["ultra7"]
        if (receipt["manifest_hash"] != result["snapshot_sha256"] or policy["plan_sha256"] != result["policy_sha256"]
                or policy["filter_hours"] is not enabled):
            return save("diverged")
        signatures.append([receipt[key] for key in ("preset_sha256", "source_sha256", "source_closure_sha256",
                                                   "window", "binary_sha256")]
                          + [policy["deposit_cents"], policy["leverage"]])
        try:
            arm.update(measurements(receipt))
        except (OSError, ValueError) as exc:
            arm["reason"] = str(exc)
            return save("incomplete")
        if not enabled:
            control = receipt
        save("running")
    if signatures[0] != signatures[1]:
        return save("diverged")
    control, filtered = (result["arms"][name] for name, _ in ARMS)
    result["delta_com_menos_sem"] = {
        key: filtered[key] - control[key] for key in ("net_cents", "return_pct", "equity_drawdown_pct",
            "peak_simultaneous_positions", "peak_margin_cents", "lowest_free_margin_cents", "filled_entries",
            "blocked_entries")
    }
    return save("compared")
