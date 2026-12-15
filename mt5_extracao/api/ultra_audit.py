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


def audit(report):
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
                observed.update(k for k, n in proof["observed"].items() if type(n) is int and n > 0)
                pending.update(proof["pending"])
            # A reserva só descreve o desfecho. Nunca é parte da composição ou da ordenação.
            eligible = all(_positive(m, minimum) for m in (search, valid))
            positive = all(_positive(m, 1) for m in (search, valid))
            status = ("membro" if key in members else "alternativa") if eligible else (
                "amostra curta" if positive else "sem confirmação")
            rows.append(dict(id=key, robot=c["robot"], timeframe=c["timeframe"], config=c["configuration_id"],
                             status=status, experimental=key in experimental, member=key in members,
                             holdout_ok=_positive(reserve, minimum), full=full, search=search, validation=valid,
                             holdout=reserve, report_sha256=c.get("report_sha256"), methods=proof and proof["observed"],
                             parameters=c["parameters"], pending=proof["pending"] if proof else []))
        for selection in (members, experimental):
            _check(len(selection) == len(set(selection)) and set(selection) <= local)
        retained = [r for r in rows if r["status"] in ("membro", "alternativa")]
        groups.append(dict(engine=group["engine"], model=group["model"], currency=group["currency"],
                           capital=group["initial_equity"], start=group["start"], end=group["end"],
                           rows=rows, retained=len(retained), alternatives=sum(not r["member"] for r in retained),
                           observed=sorted(observed), pending=sorted(pending)))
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
