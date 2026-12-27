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
    if isinstance(spec.execution_profile, dict) and "charges" in spec.execution_profile:
        _documented_charges(spec.execution_profile, spec.execution_profile["charges"], spec)
    for curve in (spec.spread_by_hour, spec.spread_at_open):
        if curve and (len(curve) != 24 or any(v is not None and
                (type(v) not in (float, int) or not math.isfinite(v) or v < 0) for v in curve)):
            raise ValueError("Calibração de spread inválida. Confira os ticks da série.")


def _documented_charges(raw, sample, spec=None):
    """Modelo fixo por lote e lado. Quatro linhas de um extrato anterior, sem identificadores da conta."""
    from mt5_extracao.analytics.instruments import utc
    import pandas as pd

    def amount(v):
        return type(v) in (int, float) and math.isfinite(v) and 0 <= v <= 1_000_000

    legs = {"buy_entry": 1, "buy_exit": -1, "sell_entry": -1, "sell_exit": 1}
    if (raw.get("source") != "documented" or not isinstance(sample, dict)
            or set(sample) != {"report_sha256", "commission_per_lot", "slippage_points", "deals"}
            or not isinstance(sample["report_sha256"], str) or not re.fullmatch("[a-f0-9]{64}", sample["report_sha256"])
            or not (amount(sample["commission_per_lot"]) and amount(sample["slippage_points"]))
            or not isinstance(sample["deals"], dict) or set(sample["deals"]) != set(legs)):
        raise ValueError("Custos exigem referência ao extrato e entrada e saída em compra e venda.")
    seen, stamp, size = set(), {}, {}
    doc = pd.Timestamp(utc(raw["observed_at"]))
    def dec(n):
        return Decimal(str(n))

    for leg, sign in legs.items():
        item = sample["deals"][leg]
        if (not isinstance(item, dict) or set(item) != {"line", "at", "quote", "price", "volume", "commission", "fee"}
                or type(item["line"]) is not int or not 1 <= item["line"] <= 1_000_000_000 or item["line"] in seen
                or not isinstance(item["at"], str) or len(item["at"]) > 40
                or not re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-]\d{2}:\d{2})",item["at"])
                or not all(_positive(item[k]) for k in ("quote", "price", "volume"))
                or type(item["commission"]) not in (int, float) or not math.isfinite(item["commission"])
                or item["commission"] > 0 or type(item["fee"]) not in (int,float) or item["fee"] != 0):
            raise ValueError("Confira linhas de custos, horários, lotes e taxas. Tarifa extra exige outro modelo.")
        stamp[leg] = pd.Timestamp(utc(item["at"]))
        seen.add(item["line"])
        size[leg] = lots = dec(item["volume"])
        if (stamp[leg] > doc or -dec(item["commission"]) != dec(sample["commission_per_lot"])*lots):
            raise ValueError("A comissão ou a data do negócio diverge da referência de custos.")
        if spec is not None:
            quote, price = dec(item["quote"]), dec(item["price"])
            if (not dec(spec.volume_min) <= lots <= dec(spec.volume_max) or lots % dec(spec.volume_step) or
                    quote % dec(spec.tick_size) or price % dec(spec.tick_size) or
                    sign*(price-quote) != dec(sample["slippage_points"])*dec(spec.point)):
                raise ValueError("Volume, grade de preço ou deslizamento incompatível com a referência.")
    for direction in _SIDES:
        a, b = direction+"_entry", direction+"_exit"
        if stamp[a] > stamp[b] or size[a] != size[b]:
            raise ValueError("Cada operação do extrato exige entrada e saída na ordem e no mesmo volume.")


def profile(raw):
    """Valida também fatos históricos e importados. Não guarda login nem dados da conta."""
    if raw is None:
        return {}
    if isinstance(raw, str):
        raw = json.loads(raw)
    if not isinstance(raw, dict) or not _FIELDS <= set(raw) <= _FIELDS | {'charges', 'margin_rates', 'quote_schedule'}:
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
    if "margin_rates" in raw:
        rates = raw["margin_rates"]
        if (raw["source"] != "documented" or not isinstance(rates,dict)
                or set(rates) != {"base", "fixed", "buy", "sell"}
                or not isinstance(rates["base"],str) or not re.fullmatch("[A-Z]{3,12}", rates["base"])
                or type(rates["fixed"]) is not bool
                or (rates["fixed"] and not all(_positive(rates[k]) for k in _SIDES))
                or (not rates["fixed"] and any(rates[k] is not None for k in _SIDES))):
            raise ValueError("Informe a moeda base e as duas taxas de margem fixa, ou indique margem variável.")
    if "quote_schedule" in raw:
        from mt5_extracao.analytics.quote_sessions import validate
        if raw["source"] != "documented":
            raise ValueError("A grade de cotação precisa do boletim histórico.")
        validate(raw["quote_schedule"])
    if "charges" in raw:
        _documented_charges(raw, raw["charges"])
    refs = raw["reference"]
    if not isinstance(refs, dict) or (refs and set(refs) != set(_SIDES)):
        raise ValueError("As referências financeiras exigem compra e venda.")
    for case in refs.values():
        if (not isinstance(case, dict) or set(case) != {"price", "volume", "distance", "gain", "loss", "margin"}
                or not all(_positive(case[k]) for k in case)):
            raise ValueError("Referência de lucro, perda ou margem inválida.")
    return raw


def _margin_evidence(spec):
    """Confere o modelo fixo de Forex direto e as duas referências de uma posição isolada."""
    terms = spec.execution_profile
    rates = terms.get("margin_rates")
    if not rates:
        return False
    def dec(value):
        return Decimal(str(value))
    tick = dec(spec.tick_size)
    if (not 0 <= spec.digits <= 12 or dec(spec.point) != Decimal(1).scaleb(-spec.digits)
            or tick % dec(spec.point) or dec(spec.volume_max) % dec(spec.volume_step)):
        raise ValueError("Ponto, precisão, tick ou máximo de lotes incompatíveis com a grade declarada.")
    if (not rates["fixed"] or terms["calc_mode"] not in (0, 5) or
            spec.currency_profit != terms["currency"] or rates["base"] != terms["currency_margin"] or
            rates["base"] == spec.currency_profit):
        return False
    if not math.isclose(spec.money_per_price_unit, spec.contract_size, rel_tol=1e-9):
        raise ValueError("O valor por tick diverge do tamanho de contrato em Forex direto.")
    for side, row in terms["reference"].items():
        price, distance = dec(row["price"]), dec(row["distance"])
        if price <= distance or price % tick or distance % tick:
            raise ValueError("A cotação e a variação da referência precisam respeitar a grade do ativo.")
        leverage = dec(terms["leverage"]) if terms["calc_mode"] == 0 else Decimal(1)
        expected = dec(spec.contract_size) * dec(row["volume"]) / leverage * price * dec(rates[side])
        if abs(expected-dec(row["margin"])) > Decimal("0.01"):
            raise ValueError("A margem diverge da conversão e da taxa fixa informadas para " +
                             ("compra." if side == "buy" else "venda."))
    return bool(terms["reference"])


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
    _margin_evidence(spec)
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
    margin_confirmed = False
    if (not _positive(settings.initial_equity) or not _positive(settings.risk_per_trade) or
            settings.risk_per_trade > 1 or any(not math.isfinite(v) or v < 0 for v in
                                              (settings.commission_per_lot, settings.slippage_points))):
        blockers.append("Confira capital inicial, risco, comissão e slippage da simulação.")
    try:
        validate_terms(spec)
        if facts:
            profile(facts)
            verify_reference(spec)
            margin_confirmed = _margin_evidence(spec)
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
    elif current or not margin_confirmed:
        issues.append("Margem estimada pela referência, sem comprovação histórica da conversão.")
    if facts.get("stops_level") is None or facts.get("freeze_level") is None:
        issues.append("Distância de stop ou congelamento do contrato desconhecida.")
    if not settings.real_spread or not spec.spread_by_hour or not all(
            x is not None for curve in (spec.spread_by_hour, spec.spread_at_open or (None,)) for x in curve):
        issues.append("Spread sem calibração completa por ticks.")
    if not settings.swap or not facts.get("swap_known") or spec.swap_mode not in (0, 1):
        issues.append("Swap sem cobertura comprovada pelo motor.")
    charges = facts.get("charges")
    if isinstance(charges, dict) and not current:
        if any(charges.get(k) != getattr(settings, k) for k in ("commission_per_lot", "slippage_points")):
            issues.append("Comissão ou slippage diferente do extrato documentado para o contrato.")
    elif not settings.commission_per_lot or not settings.slippage_points:
        issues.append("Comissão ou slippage zero sem comprovação.")
    return {"state": "blocked" if blockers else "exploratory" if issues else "documented",
            "blockers": blockers, "limitations": issues, "currency": currency or None,
            "reference_currency": facts.get("currency"), "server": facts.get("server"),
            "observed_at": facts.get("observed_at") or spec.provenance.get("observed_at"),
            "historical": spec.provenance.get("specification_status") == "known",
            "source": facts.get("source") or spec.provenance.get("source") if spec.known else None,
            "margin_model": "native_reference" if facts.get("reference") else "unavailable"}
