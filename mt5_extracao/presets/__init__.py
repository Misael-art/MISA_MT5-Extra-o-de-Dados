"""Presets versionados; compilar/importar não instala Expert nem inicia execução."""

# Mesma disponibilidade na UI e no workflow sem tela. O compilador continua
# validando versão/pin/inputs/closure, não basta estar nesta lista.
NATIVE_PRESET_KEYS = frozenset(("mql5:hdk_s09_referencia", "mql5:hdk_pullback_nativo",
    "mql5:hdk_stochema9", "mql5:hdk_vwapbands", "mql5:hdk_madrid", "mql5:hdk_hahilo", "mql5:hdk_superatrtriplo"))


def preset_catalog_keys(robots=()):
    """Os sete Experts instalados, mais quem declara perfil e tem adaptador presente."""
    from mt5_extracao.robots import agent_profile
    keys = set(NATIVE_PRESET_KEYS)
    for robot in robots:
        if agent_profile.ready(robot):
            keys.add(robot.key)
    return frozenset(keys)
