"""Gera somente instruções tipadas para a cópia privada do Tester."""
from pathlib import Path

from ..composition.ultra_gradients import MODES, validate

NATIVE = dict(zip(MODES, ("UG_FIXED","UG_ATR","UG_PYRAMID","UG_VECTOR","UG_ANCHOR","UG_REPLACE")))
TEMPLATE = Path(__file__).with_name("templates")/"UltraGradient.mqh.tmpl"


def configure(index, magic, spec):
    validate(spec)
    if type(index) is not int or not 0<=index<32 or type(magic) is not int or not 0<magic<2**53:
        raise ValueError("Participante inválido para o Gradiente.")
    weights = ",".join(map(str,spec["weights"]))
    return (f'   if(!UGConfigure(ug[{index}],{magic},{NATIVE[spec["mode"]]},'
            f'{spec["levels"]},{spec["distance"]},{spec["target_milli_r"]},"{weights}")) '
            'return INIT_PARAMETERS_INCORRECT;')
MANAGER = TEMPLATE.with_name("UltraGradientManage.mqh.tmpl")
