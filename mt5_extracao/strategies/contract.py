"""Contrato monetário. Uma leitura de hoje nunca cria uma vigência passada."""
import json
import math
import re
from decimal import Decimal

_FIELDS = {"currency", "server", "observed_at", "leverage", "stops_level", "freeze_level",
           "swap_known", "calc_mode", "currency_margin", "reference", "source"}
_SIDES = ("buy", "sell")


def _positive(value):
    return type(value) in (int, float) and math.isfinite(value) and value > 0


def validate_terms(spec):
    """Sem arredondamento implícito de preços, escala monetária ou lotes faltantes."""
    if not spec.known:
        raise ValueError("Contrato ausente. Atualize a especificação do ativo em Dados.")
    for key in ("point", "tick_size", "tick_value", "volume_min", "volume_step", "volume_max", "contract_size"):
        if not _positive(getattr(spec, key)):
            raise ValueError(f"Contrato sem {key} positivo. Atualize a especificação em Dados.")
    if (spec.volume_max < spec.volume_min or
            Decimal(str(spec.volume_min)) % Decimal(str(spec.volume_step))):
        raise ValueError("Mínimo, máximo e passo de lote incompatíveis. Confira o contrato.")
    if (not 0 <= spec.digits <= 12 or not math.isfinite(spec.spread_points) or spec.spread_points < 0 or
            not math.isfinite(spec.swap_long) or not math.isfinite(spec.swap_short) or
            not 0 <= spec.swap_triple_day <= 6):
        raise ValueError("Propriedades de preço, spread ou swap inválidas. Confira o contrato.")
    for curve in (spec.spread_by_hour, spec.spread_at_open):
        if curve and (len(curve) != 24 or any(v is not None and
                (type(v) not in (float, int) or not math.isfinite(v) or v < 0) for v in curve)):
            raise ValueError("Calibração de spread inválida. Confira os ticks da série.")


def profile(raw):
    """Valida também fatos históricos e importados. Não guarda login nem dados da conta."""
    if raw is None:
        return {}
    if isinstance(raw, str):
        raw = json.loads(raw)
    if not isinstance(raw, dict) or set(raw) != _FIELDS:
        raise ValueError("Perfil de execução incompleto. Atualize o contrato.")
    from mt5_extracao.analytics.instruments import utc
    utc(raw["observed_at"])
    if (not re.fullmatch("[A-Z]{3,12}", str(raw["currency"])) or
            not isinstance(raw["server"], str) or not raw["server"].strip() or len(raw["server"]) > 128 or
            raw["source"] not in ("mt5", "documented") or type(raw["swap_known"]) is not bool or
            not isinstance(raw["currency_margin"], str) or not _positive(raw["leverage"]) or any(
                v is not None and (type(v) is not int or v < 0)
                for v in (raw["stops_level"], raw["freeze_level"], raw["calc_mode"]))):
        raise ValueError("Confira moeda, servidor, alavancagem e níveis do contrato.")
    refs = raw["reference"]
    if not isinstance(refs, dict) or (refs and set(refs) != set(_SIDES)):
        raise ValueError("As referências financeiras exigem compra e venda.")
    for case in refs.values():
        if (not isinstance(case, dict) or set(case) != {"price", "volume", "distance", "gain", "loss", "margin"}
                or not all(_positive(case[k]) for k in case)):
            raise ValueError("Referência de lucro, perda ou margem inválida.")
    return raw


def verify_reference(spec):
    """Dois sentidos de variação para cada lado. Limite monetário de um centésimo."""
    refs = spec.execution_profile.get("reference")
    if not refs:
        return False
    for case in refs.values():
        expected = case["volume"] * case["distance"] * spec.money_per_price_unit
        if (not spec.volume_min <= case["volume"] <= spec.volume_max or
                Decimal(str(case["volume"])) % Decimal(str(spec.volume_step)) or
                any(not math.isclose(case[k], expected, rel_tol=1e-8, abs_tol=0.01000001)
                    for k in ("gain", "loss"))):
            raise ValueError("O lucro ou a perda de referência do MT5 diverge do valor por tick. "
                             "Confira a moeda e a conversão antes de simular.")
    return True


def margin_required(spec, direction, price, volume):
    """Referência nativa por lado. Fora de Forex direto é só uma estimativa, sempre identificada."""
    facts = spec.execution_profile
    ref = facts.get("reference", {}).get("buy" if direction > 0 else "sell")
    if not ref:
        return None
    amount = ref["margin"] * volume / ref["volume"]
    if (facts["calc_mode"] in (0, 5) and facts["currency_margin"] != facts["currency"]
            and spec.currency_profit == facts["currency"]):
        amount *= float(price) / ref["price"]
    if not _positive(amount):
        raise ValueError("Margem não finita ou não positiva. Confira a referência do contrato.")
    return amount


def assessment(spec, settings, *, currency="", server="", clock_known=False):
    """Restrições documentadas para o ensaio. Não constitui autorização de promoção."""
    facts = spec.execution_profile
    current = bool(facts) and spec.provenance.get("specification_status") != "known"
    issues, blockers = [], []
    if (not _positive(settings.initial_equity) or not _positive(settings.risk_per_trade) or
            settings.risk_per_trade > 1 or any(not math.isfinite(v) or v < 0 for v in
                                              (settings.commission_per_lot, settings.slippage_points))):
        blockers.append("Confira capital inicial, risco, comissão e slippage da simulação.")
    try:
        validate_terms(spec)
        if facts:
            profile(facts)
            verify_reference(spec)
    except (ValueError, TypeError, ArithmeticError) as error:
        blockers.append(str(error))
    if facts and currency and facts["currency"] != currency:
        blockers.append("Moeda do contrato diferente da moeda configurada para a simulação.")
    if facts and server and facts["server"] != server:
        blockers.append("Servidor do contrato diferente da origem declarada da base.")
    if spec.provenance.get("specification_status") != "known":
        issues.append("Vigência histórica do contrato não comprovada.")
    if not server:
        issues.append("Servidor de origem não declarado na base.")
    if not currency:
        issues.append("Moeda da simulação sem confirmação.")
    if not clock_known:
        issues.append("Relógio da série sem deslocamento confirmado.")
    if not facts.get("reference"):
        issues.append("Sem conferência nativa de lucro, perda e margem nos dois sentidos.")
    elif (current or facts["calc_mode"] not in (0, 5) or
          spec.currency_profit != facts["currency"] or not facts["currency_margin"]):
        issues.append("Margem estimada pela referência, sem comprovação histórica da conversão.")
    if facts.get("stops_level") is None or facts.get("freeze_level") is None:
        issues.append("Distância de stop ou congelamento do contrato desconhecida.")
    if not settings.real_spread or not spec.spread_by_hour or not all(
            x is not None for curve in (spec.spread_by_hour, spec.spread_at_open or (None,)) for x in curve):
        issues.append("Spread sem calibração completa por ticks.")
    if not settings.swap or not facts.get("swap_known") or spec.swap_mode not in (0, 1):
        issues.append("Swap sem cobertura comprovada pelo motor.")
    if not settings.commission_per_lot or not settings.slippage_points:
        issues.append("Comissão ou slippage zero sem comprovação.")
    return {"state": "blocked" if blockers else "exploratory" if issues else "documented",
            "blockers": blockers, "limitations": issues, "currency": currency or None,
            "reference_currency": facts.get("currency"), "server": facts.get("server"),
            "observed_at": facts.get("observed_at") or spec.provenance.get("observed_at"),
            "historical": spec.provenance.get("specification_status") == "known",
            "source": facts.get("source") or spec.provenance.get("source") if spec.known else None,
            "margin_model": "native_reference" if facts.get("reference") else "unavailable"}
