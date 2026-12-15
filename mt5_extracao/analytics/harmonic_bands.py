"""F19-PESQ-16. Fronteiras inteiras de analytics.harmonic_cash (306f7a0).

A prévia de geometria admite preços observados em ticks. O orçamento e a
negociação de estoque à vista continuam condicionados ao contrato da B3.
"""


def _floor_root(value, degree, lower, upper):
    while lower < upper:
        probe = (lower + upper + 1) // 2
        if probe**degree <= value:
            lower = probe
        else:
            upper = probe - 1
    return lower


def _boundaries(low, high, count):
    ticks = [high]
    radicand = high**count
    for _ in range(count):
        radicand = radicand // high * low
        level = _floor_root(radicand, count, low, ticks[-1])
        if level == ticks[-1]:
            raise ValueError("Fronteiras coincidem no passo de preço. Reduza os intervalos ou amplie a faixa.")
        ticks.append(level)
    return ticks


def preview(prices, intervals):
    """Fronteiras e razão ideal. Nenhuma suposição de lote, caixa ou execução."""
    if (type(intervals) is not int or not 1 <= intervals <= 12 or not prices or
            any(type(n) is not int or not 1 <= n <= 10**12 for n in prices)):
        raise ValueError("Confira a faixa de preços e a quantidade de intervalos.")
    low, high = min(prices), max(prices)
    if high - low < intervals:
        raise ValueError("Faixa insuficiente para os intervalos na precisão observada.")
    return dict(levels=_boundaries(low, high, intervals), ratio=(low / high)**(1 / intervals))
