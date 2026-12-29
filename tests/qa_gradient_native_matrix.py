"""python -m tests.qa_gradient_native_matrix. Verifica contratos, sem executar ou simular o terminal."""
from collections import Counter
from itertools import product
import json

from mt5_extracao.composition import base_composition, gradient_native, gradient_options, ultra, ultra_gradients
from mt5_extracao.presets import ultra_gradient
from mt5_extracao.robots import ultra_gradient_rules
from tests.test_plus_gradient_demo import reference


def verify():
    counts = Counter()
    cases = set()
    base = reference("ha_hilo")
    slots = gradient_native.SLOTS
    for slot, names in slots.items():
        assert set(names)==set(gradient_options.LABELS[slot])
    for mode in ultra_gradients.MODES:
        method = ultra_gradients.plan(mode,2,250 if mode in ultra_gradients.ATR else 6,target_milli_r=1500)
        data = base_composition("ha_hilo",symbol="EURUSD",timeframe="M5",gradient=method,
                                risk_fraction=.0005).to_dict()
        group = []
        for choices in product(*slots.values()):
            for key,name in zip(slots,choices):
                data[key] = dict(mode=name,params=gradient_options.defaults(key,name))
            frozen = gradient_native.extract(data)
            packet = ultra_gradient.freeze(base,method,5,operational=frozen)
            assert packet["signature"] not in cases and not packet["activation_authorized"]
            cases.add(packet["signature"])
            rebuilt = ultra_gradient.apply(base,json.loads(json.dumps(packet)))
            assert rebuilt["gradient_preset"]["operational"]==frozen
            priority = len(group)
            group.append(dict(rebuilt,priority=priority,magic=901+priority))
            profile = ultra_gradient_rules.configure(priority,frozen)
            for field,key in (("e_mode","entry"),("x_mode","profit_exit"),("p_mode","protection")):
                value = slots[key].index(data[key]["mode"])
                assert f"uop[{priority}].{field}={value};" in profile
            assert "UOPContract(" in profile
            counts[mode]+=1
            if len(group)==30:
                index = ultra.index(group,"EURUSD","M5")
                assert index["conditions"]==30 and len(index["groups"])==1
                group.clear()
        if group:
            assert ultra.index(group,"EURUSD","M5")["conditions"]==len(group)
    return dict(presets=len(cases),by_gradient=counts,activation_authorized=False)


if __name__=="__main__":
    print(json.dumps(verify(),sort_keys=True))
