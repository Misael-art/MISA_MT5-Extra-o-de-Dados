"""Resultado por posição no backtest e na reavaliação do Laboratório."""
from decimal import Decimal, ROUND_FLOOR


def partial_volume(volume, fraction, step):
    """Não cria ou destrói frações de passo pela multiplicação binária."""
    unit = Decimal(str(step))
    steps = Decimal(str(volume)) * Decimal(str(fraction)) / unit
    return float(steps.to_integral_value(rounding=ROUND_FLOOR) * unit)


class PositionPnl:
    """Soma preços, swap e comissões na mesma escala antes de voltar a float.

    O acumulador guarda dinheiro multiplicado pelo tamanho do tick. Assim a
    divisão por um tick como 0,03 só acontece ao consultar o valor. Não há
    arredondamento a centavos nem tolerância para zerar pequenos resultados.
    """

    def __init__(self, spec, cfg, direction, volume, times):
        self._times = times
        self._nights = spec.swap_nights
        self._tick = Decimal(str(spec.tick))
        value = Decimal(str(spec.tick_value))
        self._change = direction * value
        self._fee = Decimal(str(cfg.commission_per_lot)) * self._tick
        rate = spec.swap_long if direction > 0 else spec.swap_short
        self._night = (Decimal(str(rate)) * Decimal(str(spec.point)) * value
                       if cfg.swap and spec.swap_mode == 1 and rate else Decimal(0))
        self._booked = Decimal(0)
        self.add(volume)

    @property
    def net_decimal(self):
        return self._booked / self._tick

    @property
    def realized(self):
        return float(self.net_decimal)

    def add(self, volume):
        self._booked -= self._fee * Decimal(str(volume))

    def _per_lot(self, entry, price, opened, at):
        move = (price - Decimal(str(entry))) * self._change
        if self._night and opened != at:
            move += self._night * self._nights(self._times.iloc[opened], self._times.iloc[at])
        return move

    def close(self, entry, price, volume, opened, at):
        move = self._per_lot(entry, Decimal(str(price)), opened, at)
        self._booked += (move - self._fee) * Decimal(str(volume))

    def mark(self, price, lots, at):
        """Só cobra a comissão de saída quando houver preenchimento."""
        current = Decimal(str(price))
        net = self._booked
        for entry, volume, opened in lots:
            net += self._per_lot(entry, current, opened, at) * Decimal(str(volume))
        return float(net / self._tick)
