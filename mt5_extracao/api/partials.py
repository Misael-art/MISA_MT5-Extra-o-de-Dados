"""Distribuição de saídas do §6.5.6. Quantidades em passos inteiros, sem arredondar para cima."""
from decimal import Decimal, InvalidOperation
from fractions import Fraction


def _positive(value):
    try:
        amount = Decimal(str(value))
    except (InvalidOperation, ValueError):
        raise ValueError("Quantidade inválida.") from None
    if not amount.is_finite() or amount <= 0:
        raise ValueError("Quantidade inválida.")
    return amount


def _parts(count, percentages):
    first = [count * p // 100 for p in percentages[:-1]]
    return [*first, count - sum(first)]


def _bounds(percentages, minimum, maximum):
    # A cada 100 passos a mais, todas as pernas crescem exatamente seu percentual em passos.
    # Dentro de cada bloco, o saldo final não é necessariamente monotônico.
    lower, upper = None, None
    for residue in range(100):
        base = _parts(residue, percentages)
        low = max(0, max((minimum - n + pct - 1) // pct for n, pct in zip(base, percentages)))
        high = (maximum - residue) // 100
        if low <= high:
            first, last = residue + 100 * low, residue + 100 * high
            lower = first if lower is None else min(lower, first)
            upper = last if upper is None else max(upper, last)
    return lower, upper


def allocation(volume, percentages, *, step, minimum, maximum):
    if (not isinstance(percentages, list) or not 1 <= len(percentages) <= 5
            or any(type(p) is not int or p < 1 for p in percentages) or sum(percentages) != 100):
        raise ValueError("Escolha até cinco percentuais inteiros positivos com soma 100.")
    step = _positive(step)
    lot = Fraction(step)
    required = -(-Fraction(_positive(minimum)) // lot)
    capacity = Fraction(_positive(maximum)) // lot
    units = Fraction(_positive(volume)) / lot
    counts = _parts(int(units), percentages)
    if units.denominator != 1 or units > capacity or min(counts) < required:
        low, high = _bounds(percentages, required, capacity)
        if low is None:
            raise ValueError("Nenhum volume compatível com os percentuais e limites deste contrato.")
        raise ValueError(f"Volume incompatível. Para este plano, mínimo {low * step:f} e máximo {high * step:f}.")
    return [n * step for n in counts]
