"""Presets versionados; compilar/importar não instala Expert nem inicia execução."""

# Mesma disponibilidade na UI e no workflow sem tela. O compilador continua
# validando versão/pin/inputs/closure, não basta estar nesta lista.
STRATEGY_EXPERT = {
    "s09_reference": "mql5:hdk_s09_referencia",
    "pullback": "mql5:hdk_pullback_nativo",
    "ema_atr": "mql5:hdk_emaatr",
    "donchian": "mql5:hdk_donchian",
    "bb_rsi": "mql5:hdk_bbrsi",
    "orb": "mql5:hdk_orb",
    "squeeze": "mql5:hdk_squeeze",
    "stoch_ema9": "mql5:hdk_stochema9",
    "vwap_bands": "mql5:hdk_vwapbands",
    "madrid": "mql5:hdk_madrid",
    "ha_hilo": "mql5:hdk_hahilo",
}
NATIVE_PRESET_KEYS = frozenset(STRATEGY_EXPERT.values())
