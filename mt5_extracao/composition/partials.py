"""Agenda parcial tipada; prévia Decimal, sem envio nem confirmação presumida."""
from decimal import Decimal,ROUND_CEILING,ROUND_FLOOR


def stages(plan):
    mode,p=plan['mode'],plan['params']
    if mode in ('strategy_default', 'disabled'):return []
    if mode=='fixed_r':
        return [dict(trigger_r=p['trigger_r'],quantity=p['fraction'],mode=0,base=0)]
    out=[dict(trigger_r=p[f'trigger{i}_r'],quantity=p[f'quantity{i}'],
              mode=1 if mode=='staged_lots' else 0,base=p[f'base{i}']) for i in range(1,p['count']+1)]
    if any(s['mode']==0 and s['quantity']>=1 for s in out):
        raise ValueError('Fração parcial deve estar entre 0 e 100%, sem zerar a posição.')
    if any(right['trigger_r']<=left['trigger_r'] for left,right in zip(out,out[1:])):
        raise ValueError('Gatilhos das parciais devem ser estritamente crescentes.')
    if mode=='staged_fraction' and all(s['base']==0 for s in out) and sum(Decimal(str(s['quantity'])) for s in out)>=1:
        raise ValueError('Soma das parciais sobre volume inicial deve preservar saldo positivo.')
    return out


def reduction(initial,remaining,stage,minimum,maximum,step):
    initial,remaining,minimum,maximum,step=map(lambda x:Decimal(str(x)),(initial,remaining,minimum,maximum,step))
    quantity=Decimal(str(stage['quantity']))
    if (not all(v.is_finite() and v>0 for v in (initial,remaining,minimum,maximum,step,quantity))
            or remaining>initial or maximum<minimum):
        raise ValueError('Especificação ou volume parcial inválido; nenhuma redução foi confirmada.')
    requested=quantity if stage['mode']==1 else quantity*(initial if stage['base']==0 else remaining)
    part=(min(requested,maximum)/step).to_integral_value(rounding=ROUND_FLOOR)*step
    if part<minimum or part>=remaining or remaining-part<minimum:
        raise ValueError('Etapa parcial inviável pelo mínimo/passo/saldo; não autoriza break-even.')
    return float(part)


def preview_plan(plan,*,volume,minimum,maximum,step):
    remaining=volume;out=[]
    for stage in stages(plan):
        part=reduction(volume,remaining,stage,minimum,maximum,step)
        remaining=float(Decimal(str(remaining))-Decimal(str(part)))
        out.append(dict(**stage,reduction=part,remaining=remaining))
    return out


def basket_lots(volumes, quantity, minimum, step):
    """Parcial exata em lotes. Preferir as entradas mais antigas, preservando cada saldo."""
    unit = Decimal(str(step))
    if not unit.is_finite() or unit <= 0:
        raise ValueError("Passo de volume inválido.")
    requested = Decimal(str(quantity)) / unit
    lower = Decimal(str(minimum)) / unit
    if requested != int(requested) or lower <= 0:
        raise ValueError("A quantidade da cesta deve respeitar o passo do contrato.")
    floor = int(lower.to_integral_value(rounding=ROUND_CEILING))
    available = [Decimal(str(q)) / unit for q in volumes]
    if any(n != int(n) or n < floor for n in available):
        raise ValueError("Posição fora do passo ou do mínimo de lotes.")
    capacities = [int(n) - floor for n in available]
    left = int(requested)
    if left < floor or left > sum(capacities):
        raise ValueError("Saldo insuficiente para a parcial da cesta.")
    result = []
    for i, cap in enumerate(capacities):
        take = min(left, cap)
        if floor > 1 and take >= floor and take < left:
            # Para k pernas posteriores o conjunto de somas admissíveis é
            # [k*mínimo, soma das k maiores capacidades]. Usar o menor
            # restante viável mantém a preferência FIFO sem deixar sobras.
            upper = take
            take = total = 0
            for count, other in enumerate(sorted(capacities[i+1:], reverse=True), 1):
                if other < floor:
                    break
                total += other
                rest = max(left - upper, count * floor)
                if rest <= total and left - rest >= floor:
                    take = left - rest
                    break
        if take < floor:
            take = 0
        result.append(float(unit * take))
        left -= take
    if left:
        raise ValueError("A quantidade não pode ser distribuída sem violar o mínimo por posição.")
    return result
