from math import ceil
from decimal import Decimal
import pytest
from mt5_extracao.composition import ultra_gradients as grid
from mt5_extracao.composition.ultra_grid_budget import size


@pytest.mark.parametrize("mode",grid.MODES)
def test_cycle_sized_as_one_including_replacements(mode):
    spec=grid.plan(mode,2,6,weights=[1,1,2],target_milli_r=1000)
    costs=[Decimal("7.12")]*spec["position_limit"]
    result=size(spec,costs,ceiling=500,min_steps=1,max_steps=200)
    levels=result["steps"]
    assert sum(result["loss"])<=500 and levels==[levels[0]*w for w in spec["weights"]]
    assert result["loss"]==[ceil(c*n) for c,n in zip(costs,levels)]
    assert sum(ceil(costs[i]*(n+spec["weights"][i])) for i,n in enumerate(levels))>500
    with pytest.raises(ValueError):
        size(spec,costs,ceiling=10,min_steps=1,max_steps=200)
    with pytest.raises(ValueError):
        size(spec,costs[:-1],ceiling=500,min_steps=1,max_steps=200)
