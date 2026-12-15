"""Triagem de relatórios preservados. Não executa pesquisa nem emite ordens ou presets."""
import math
import re

from ..experiments.schema import digest


def _check(condition):
    if not condition:
        raise ValueError("Relatório, parâmetros ou vínculo de execução incompatíveis.")


def _finite(n):
    return type(n) in (int, float) and math.isfinite(n)


def _measure(m):
    n, pf, net = m["n"], m["profit_factor"], m["net"]
    _check(type(n) is int and n >= 0 and _finite(net))
    _check(_finite(m["win_rate"]) and 0 <= m["win_rate"] <= 1 and
           _finite(m["max_drawdown_pct"]) and m["max_drawdown_pct"] >= 0)
    if m["profit_factor_status"] == "defined":
        _check(n and _finite(pf) and pf >= 0 and (net <= 0 or pf >= 1) and (net >= 0 or pf <= 1))
    else:
        _check(pf is None and net >= 0 and m["profit_factor_status"] == ("no_losses" if n else "no_trades"))
        _check(n or not net)
    return {key: m[key] for key in ("n", "win_rate", "max_drawdown_pct", "profit_factor",
                                   "profit_factor_status", "net")}


def _positive(m, minimum):
    return (m["n"] >= minimum and m["net"] > 0 and
            (m["profit_factor_status"] == "no_losses" or m["profit_factor"] > 1))


def _counts(item):
    reasons = item["blocked_by_account_limits"]
    for value in (item["accepted"], item["blocked_by_cap"], item["max_open_positions"],
                  item["opened_together"], *reasons.values()):
        _check(type(value) is int and value >= 0)
    _check(item["opened_together"] <= item["accepted"] and item["max_open_positions"] <= item["accepted"])
    _check(_finite(item["cap_pct"]) and item["cap_pct"] > 0)
    return dict(accepted=item["accepted"], peak=item["max_open_positions"], cap=item["cap_pct"],
                simultaneous=item["opened_together"], blocked=item["blocked_by_cap"], limits=sum(reasons.values()),
                reasons=reasons)


def _portfolios(group):
    # Os livros da campanha são projeções por custo fechado. Reutilizar apenas as chaves admitidas.
    comparison = group.get("comparison") or {}
    fields = comparison.get("columns", [])
    _check(len(fields) == len(set(fields)))
    output = []
    for name in ("portfolio", "experimental"):
        plan = group[name]
        if not plan["members"] or "full" not in plan:
            continue
        _check(plan["activation_authorized"] is False)
        full = _measure(plan["full"])
        stats = _counts(plan)
        _check(full["n"] == stats["accepted"])
        item = dict(stats, name=name, members=len(plan["members"]), full=full, verified=False,
                    warnings=plan.get("reasons", []), observed={}, unknown_gradient=None)
        output.append(item)
        if "book_keys" not in plan or not comparison.get("books"):
            continue
        books, keys = comparison["books"], plan["book_keys"]
        _check(len(keys) == stats["accepted"] and len({tuple(key) for key in keys}) == len(keys))
        _check("seq" in fields and "pnl" in fields)
        index = {}
        for run in plan["members"]:
            for row in books[run]:
                _check(len(row) == len(fields))
                trade = dict(zip(fields, row))
                key = run, trade["seq"]
                _check(key not in index and _finite(trade["pnl"]))
                index[key] = trade
        _check(all(tuple(key) in index for key in keys))
        trades = [index[tuple(key)] for key in keys]
        _check(abs(math.fsum(t["pnl"] for t in trades) - full["net"]) < .010001)
        def count(field, *values):
            return sum(t.get(field) in values for t in trades)
        observed = dict(market=count("order", "A mercado"), pending=count("order", "Pendente"),
                        gradient=count("gradient", "Aplicado"), stop_limit=count("stop_limit", "Stop-limit"),
                        trailing=count("trailing", "Aplicado"), target=count("reason", "tp", "target", "alvo"),
                        stop=count("reason", "sl"), expert=count("reason", "expert"))
        item.update(verified=True, observed=observed, unknown_gradient=count("gradient", None, "Sem registro"))
    return output


def _comparisons(report, group, rows, extra):
    if extra is None:
        return []
    _check(extra["schema"] == "comparacao-livros/1" and extra["source"] == report["sha256"])
    _check(extra["sha256"] == digest({k: v for k, v in extra.items() if k != "sha256"}))
    _check(extra["activation_authorized"] is False and extra["reserve_evaluated"] is False)
    _check(len(report["groups"]) == 1 and len(group["cut_points"]) == 2 and extra["cut"] == group["cut_points"][1])
    reference = group["portfolio"]
    core = set(reference["members"])
    candidates = {r["id"]: r for r in rows if r["status"] in ("membro", "alternativa")}
    seen, result = set(), []
    _check(extra["runs"] and core)
    for case in extra["runs"]:
        ids = frozenset(case["members"])
        _check(ids not in seen and len(ids) == len(case["members"]) and core <= ids <= candidates.keys())
        _check(ids == set(case["risk_pct"]) and case["cap_pct"] == reference["cap_pct"])
        for key in ids:
            risk = case["risk_pct"][key]
            _check(_finite(risk) and risk > 0 and risk == float(candidates[key]["parameters"]["InpRiskPct"]))
            if key in core and "risk_pct" in reference:
                _check(risk == reference["risk_pct"][key])
        _check(re.fullmatch("[a-f0-9]{64}", case["book_sha256"]))
        _check(set(case["measures"]) == {"search", "validation"})
        stages = {k: _measure(v) for k, v in case["measures"].items()}
        _check(case["accepted"] >= sum(s["n"] for s in stages.values()))
        if not seen:
            _check(ids == core and all(m == _measure(reference["measures"][k]) for k, m in stages.items()))
        added = [candidates[k]["robot"] + " · " + candidates[k]["timeframe"] for k in case["members"] if k not in core]
        result.append(dict(_counts(case), **stages, added=added, members=case["members"], book_sha=case["book_sha256"]))
        seen.add(ids)
    return result


def audit(report):
    extra = None
    if set(report) == {"campaign", "comparison"}:
        extra, report = report["comparison"], report["campaign"]
        _check(isinstance(extra, dict) and len(report["groups"]) == 1)
    _check(report["schema"] == "mt5x-campaign-presets/1" and report["activation_authorized"] is False)
    _check(report["sha256"] == digest({k: v for k, v in report.items() if k != "sha256"}))
    minimum = report["min_trades_per_segment"]
    _check(type(minimum) is int and minimum > 0)
    groups, seen = [], set()
    for group in report["groups"]:
        rows, observed, pending = [], set(), set()
        members = group["portfolio"]["members"]
        experimental = group["experimental"]["members"]
        local = set()
        for c in group["candidates"]:
            key = c["run_id"]
            _check(isinstance(key, str) and key and key not in seen)
            local.add(key)
            seen.add(key)
            _check(c["configuration_id"] == digest(dict(preset=c["preset"], parameters=c["parameters"])))
            full = _measure(c["full"])
            search, valid, reserve = [_measure(c["metrics"][name]) for name in ("search", "validation", "holdout")]
            _check(type(c["embargoed"]) is int and c["embargoed"] >= 0 and
                   full["n"] == c["trades"] == search["n"] + valid["n"] + reserve["n"] + c["embargoed"])
            proof = c.get("operational_proof")
            if proof:
                _check(proof["report_sha256"] == c["report_sha256"] and proof["expert_revision"] == c["code_sha256"]
                       and proof["activation_authorized"] is False)
                _check(all(type(n) is int and 0 <= n <= full["n"] for n in proof["observed"].values()))
                observed.update(k for k, n in proof["observed"].items() if n > 0)
                pending.update(proof["pending"])
            # A reserva só descreve o desfecho. Nunca é parte da composição ou da ordenação.
            eligible = all(_positive(m, minimum) for m in (search, valid))
            positive = all(_positive(m, 1) for m in (search, valid))
            status = ("membro" if key in members else "alternativa") if eligible else (
                "amostra curta" if positive else "sem confirmação")
            rows.append(dict(id=key, robot=c["robot"], timeframe=c["timeframe"], config=c["configuration_id"],
                             status=status, experimental=key in experimental, member=key in members,
                             holdout_ok=_positive(reserve, minimum), full=full, search=search, validation=valid,
                             holdout=reserve, report_sha256=c.get("report_sha256"), methods={k: n for k, n in proof["observed"].items() if n > 0} if proof else {},
                             parameters=c["parameters"], pending=proof["pending"] if proof else []))
        for selection in (members, experimental):
            _check(len(selection) == len(set(selection)) and set(selection) <= local)
        retained = [r for r in rows if r["status"] in ("membro", "alternativa")]
        groups.append(dict(engine=group["engine"], model=group["model"], currency=group["currency"],
                           capital=group["initial_equity"], start=group["start"], end=group["end"],
                           rows=rows, retained=len(retained), alternatives=sum(not r["member"] for r in retained),
                           observed=sorted(observed), pending=sorted(pending),
                           portfolios=_portfolios(group), comparisons=_comparisons(report, group, rows, extra)))
    return dict(groups=groups, sha=report["sha256"], asset=report["asset"], minimum=minimum,
                source=report.get("matrix_id") or report["batch_id"], coverage=report["coverage"],
                planned=report["planned"], excluded=report["excluded"], activation_authorized=False)


def check_slot(route, slot, index):
    if not any(k in slot or k in route for k in ("inputs", "inputs_sha256", "preset_sha256", "report_sha256")):
        return False  # Recibo histórico reduzido, apenas visualização.
    _check(slot["timeframe"] == route["timeframe"] and type(slot["priority"]) is int and slot["priority"] == index)
    policy = {k: slot[k] for k in ("inputs", "pattern", "owner_rules", "timeframe", "run_id") if k in slot}
    _check(slot["inputs_sha256"] == digest(policy) and slot["preset_sha256"] == digest([slot["key"], policy]))
    _check(slot.get("owner_rules") == route.get("owner_rules") and "pattern" not in slot)
    expected = dict(route["inputs"], InpMagicNumber=str(route["magic"]), InpRiskPct=route["risk_pct"],
                    InpExportTrades="false")
    _check(expected == slot["inputs"])
    return bool(re.fullmatch("[a-f0-9]{64}", route.get("report_sha256") or ""))
