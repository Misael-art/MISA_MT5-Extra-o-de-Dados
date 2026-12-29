"""Premissas públicas para simulação intradiária de EURUSD, sem alterar o extrato."""
from decimal import Decimal, ROUND_HALF_UP

from ..experiments.schema import digest

# USD por lote padrão, por lado. Links e critérios em INTEGRIDADE_BACKTESTS_PLUS.md.
QUOTES = {"Pepperstone Razor":350, "IC Raw":350, "FP Markets Raw":300, "Tickmill Raw":300}


def profile(symbol, terms):
    if (symbol != "EURUSD" or terms["currency"] != "USD" or terms["contract_size"] != 100000
            or terms["point"] != .00001 or terms["tick_size"] != .00001 or terms["tick_value"] != 1):
        raise ValueError("Não há amostra de custos compatível com este contrato.")
    value = sum(QUOTES.values()) / len(QUOTES) / 100
    data = dict(version="raw_usd_20261228", commission_per_lot=value, slippage_points=1.,
                sample_cents=QUOTES.copy(), spread="observed_bid_ask", financing="tester_intraday",
                estimation=True, historical_evidence=False, economic_approval=False, activation_authorized=False)
    return dict(data,signature=digest(data))


def diagnostic_profile(symbol,terms,tariff="average"):
    if tariff=="raw_3" and symbol=="EURUSD":
        data=profile(symbol,terms)
        data.pop("signature")
        data.update(version="raw_3_usd_v1",commission_per_lot=3.,
                    sample_cents={"FP Markets Raw":QUOTES["FP Markets Raw"]})
        return dict(data,signature=digest(data))
    if tariff!="average":
        raise ValueError("O cenário Raw de US$ 3 por lado está disponível apenas em EURUSD.")

    # Hipótese de custo explicitamente identificada para o segundo par cotado em USD.
    if symbol!="GBPUSD":
        return profile(symbol,terms)
    data=profile("EURUSD",terms)
    data.pop("signature")
    data.update(version="gbpusd_demo_proxy_v1",proxy="EURUSD",symbol=symbol)
    return dict(data,signature=digest(data))


def scenario(plan, deals, closing):
    """Comissão por posição sem débito informado. Uma cobrança na entrada pode cobrir a saída."""
    terms = plan["basis"]["terms"]
    model = diagnostic_profile(plan["symbol"], terms, plan.get("tariff","average"))
    if (plan.get("purpose") != "diagnostic_only" or plan.get("demo_costs") != model or
            plan["end_msc"]-plan["start_msc"]!=86400000 or plan["start_msc"]%86400000):
        raise ValueError("Cenário restrito ao diagnóstico identificado de um dia.")
    charged = {r["position"] for r in deals if r["commission"] or r["fee"]}
    volume_step = Decimal(str(terms["volume_step"]))
    def debit(rate, steps):
        return int((Decimal(str(rate))*100*volume_step*steps).quantize(Decimal(1),rounding=ROUND_HALF_UP))
    fees = slippage = observed = 0
    for row in deals:
        if not plan["start_msc"] <= row["msc"] < plan["end_msc"] or row["steps"] <= 0:
            raise ValueError("Negócio fora da janela ou volume não positivo.")
        observed += sum(row[k] for k in ("profit","commission","fee","swap"))
        if row["position"] not in charged:
            fees += debit(model["commission_per_lot"],row["steps"])
        slippage += debit(terms["tick_value"]*model["slippage_points"],row["steps"])
    if plan["deposit_cents"] + observed != closing:
        raise ValueError("O saldo observado não confere com os lançamentos do Tester.")
    return dict(model=model["signature"],native_cents=observed, additional_commission_cents=fees,
                estimated_cents=observed-fees, adverse_tick_cents=slippage,
                stressed_cents=observed-fees-slippage, economic_approval=False, activation_authorized=False)
