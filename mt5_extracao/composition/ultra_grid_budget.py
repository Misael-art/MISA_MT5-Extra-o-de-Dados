"""Limites de perda e margem do ciclo, em centavos inteiros."""
from decimal import Decimal, ROUND_CEILING

from .ultra_gradients import validate, require


def size(spec, costs, *, ceiling, min_steps, max_steps):
    """Um único fator para todo o vetor. Custo monetário por passo de cada nível."""
    weights = validate(spec)["weights"]
    require(len(costs)==len(weights) and all(type(n) is int and n>0 for n in (ceiling,min_steps,max_steps)))
    costs = [Decimal(str(n)) for n in costs]
    require(all(n.is_finite() and n>0 for n in costs))
    upper = min(max_steps//max(weights),int(ceiling/sum(c*w for c,w in zip(costs,weights))))
    def bill(n):
        return [int((cost*w*n).to_integral_value(rounding=ROUND_CEILING)) for cost,w in zip(costs,weights)]
    lo,hi = 0,upper
    while lo<hi:
        mid=(lo+hi+1)//2
        if sum(bill(mid))<=ceiling:
            lo=mid
        else:
            hi=mid-1
    require(lo*min(weights)>=min_steps,"O ciclo completo não cabe no orçamento.")
    return dict(steps=[lo*w for w in weights],loss=bill(lo))
