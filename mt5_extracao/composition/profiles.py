"""Perfil nativo aprovado de cada Expert com preset (fingerprint, inputs, nível, revisão HADOUKEN).

Fonte única usada pelo percurso de presets do Tk e pela API do MT5 Plus; recusa com a mensagem do perfil.
"""


def native_adapter_profile(robot):
    from . import shared_native
    if robot.key in shared_native.PROFILES:
        return shared_native.require_robot(robot)
    if robot.key=="mql5:hdk_pullback_nativo":
        from mt5_extracao.composition.pullback_native import require_robot
        return require_robot(robot)
    if robot.key=="mql5:hdk_hahilo":
        from mt5_extracao.composition.ha_hilo_native import require_robot
        return require_robot(robot)
    if robot.key=="mql5:hdk_madrid":
        from mt5_extracao.composition.madrid_native import require_robot
        return require_robot(robot)
    if robot.key=="mql5:hdk_vwapbands":
        from mt5_extracao.composition.vwap_native import require_robot
        return require_robot(robot)
    if robot.key=="mql5:hdk_stochema9":
        from mt5_extracao.composition.stoch_native import require_robot
        return require_robot(robot)
    from mt5_extracao.composition import native
    return native._require_robot(robot)
