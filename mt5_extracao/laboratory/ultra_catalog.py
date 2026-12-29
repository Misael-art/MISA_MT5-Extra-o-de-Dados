"""Perfis que compartilham o contrato completo de HDK_StrategyRobot na composição do Tester."""
MARKET_NATIVE = {
    "donchian": "Donchian", "ema_atr": "EmaAtr", "bb_rsi": "BbRsi", "orb": "Orb", "squeeze": "Squeeze",
    "stoch_ema9": "StochEma9", "vwap_bands": "VwapBands", "madrid": "Madrid", "ha_hilo": "HaHiLo",
}


def composition(route):
    """Reconstitui a composição vinculada ao Expert."""
    from ..composition import base_composition

    key = route["strategy"]
    from .ultra_ao_ac import KEY
    if key not in (*MARKET_NATIVE, KEY) or "execution_order" not in route["operations"]:
        return None
    data = base_composition(key, symbol=route["symbol"], timeframe=route["timeframe"],
                            params=route["parameters"], risk_fraction=float(route["risk_pct"])/100,
                            compound=True).to_dict()
    data.update(route["operations"])
    data["orientation"] = route["orientation"]
    return data


def method(route):
    from ..composition import BaseAdapter
    from ..robots import method_sheet

    data = composition(route)
    if data is None:
        return None
    adapter = BaseAdapter(data)
    return method_sheet.describe(adapter.strategy(), adapter.rules(), adapter.backtest_config(), data)
