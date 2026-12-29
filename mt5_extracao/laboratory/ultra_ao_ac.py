"""Candidato de pesquisa do Ultra. Sem credenciais de estratégia campeã ou de ativação."""
from hashlib import sha256
from pathlib import Path

from ..composition import base_composition, ultra_gradients
from ..experiments.schema import digest
from . import ultra_session

KEY = "ao_ac_slope"
SOURCE = Path(__file__).parents[1] / "robots" / "templates" / "UltraAoAc.mq5.tmpl"
REFERENCE = "Experts/MT5X/UltraAoAc.mq5"
DURATION_MS = 900_000


def dynamic():
    return ultra_gradients.plan("gradiente_dinamico", 2, 250)


def validate(symbol, timeframe, method, risk_bp):
    if (symbol != "EURUSD" or timeframe != "M1" or risk_bp != 5 or
            digest(method) not in (digest(dynamic()), digest(ultra_gradients.control()))):
        raise ValueError("AO/AC no Ultra exige EURUSD M1, entrada única ou Dinâmico 2 × 0,25 ATR, pesos iguais, "
                         "risco de 0,05%, sem alvo nem parcial.")


def composition(window=ultra_session.DAY):
    from ..robots.operational import _policy
    data = base_composition(KEY, symbol="EURUSD", timeframe="M1",
                            params=dict(entry_mode=2, stop_atr=2.0), risk_fraction=.005).to_dict()
    data["conditional_policy"] = _policy("temporal_v1", dict(horizon=15), 60)
    data["filters"] = ultra_session.filters(window)
    return data


def signals(adapter, bars):
    """A virada seguinte do AO só arma uma nova confirmação."""
    result = adapter.signals(bars)
    result[["exit_long", "exit_short"]] = False
    return result


def owner(digits, window):
    data = composition(window)
    fingerprint = sha256(SOURCE.read_bytes()).hexdigest()
    inputs = dict(InpMagicNumber="20261229", InpRiskPct="0.5", InpDailyLossPct="2.0",
                  InpWeeklyLossPct="4.0", InpMaxDrawdownPct="10.0", InpDeviationPoints="20",
                  InpExportTrades="false")
    policy = dict(max_age_ms=DURATION_MS, exit_on_reversal=False, start="first_fill")
    package = digest([data, inputs, policy, fingerprint])
    identity = digest(["diagnostic_only", package])
    return dict(strategy=KEY, symbol="EURUSD", source="M1", timeframe="M1",
                parameters=data["strategy"]["params"], cycle_exit=policy,
                operations={k:v for k,v in data.items() if k not in
                            {"context","orientation","strategy","sizing","composition_schema_version"}},
                orientation=data["orientation"], inputs=inputs, units=digits, revision=1,
                run_id=identity[32:], origin=identity[:32], package=package, candidate=identity,
                risk_pct=inputs["InpRiskPct"], source_fingerprint=fingerprint, robot="python:"+KEY)


def verify(plan, row):
    validate(plan["symbol"], plan["timeframe"], row.get("gradient"), row.get("gradient_preset", {}).get("risk_bp"))
    expected = owner(plan["basis"]["history"]["digits"], plan.get("entry_window", ultra_session.ALL))
    base = {k:v for k,v in row.items() if k not in ("priority","magic","gradient","gradient_preset")}
    if (plan.get("purpose") != "diagnostic_only" or plan.get("shared", {}).get("rule") != "selected_only"
            or "study" in plan or digest(base) != digest(expected)):
        raise ValueError("AO/AC exige o perfil fechado do comparativo DEMO.")
