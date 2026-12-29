"""Livro de um único ciclo de Gradiente, compartilhado pelos dois percursos OHLC.

O backtest reserva o vetor inteiro antes da raiz. Em comparações isoladas a
raiz vem do livro e não pode ser redimensionada ou omitida. A posição é uma
cesta de fills distintos, com PnL, comissão e noites por fill.
"""
from decimal import Decimal, ROUND_CEILING, ROUND_HALF_UP
import math

from ..composition import ultra_gradients as grids
from ..composition.partials import basket_lots, reduction
from ..composition.ultra_grid_budget import size
from .contract import margin_required


def _decimal(n):
    return Decimal(str(n))


def _ticks(price, tick):
    return int((_decimal(price) / tick).to_integral_value(rounding=ROUND_HALF_UP))


class GridVeto(ValueError):
    """Recusa de um sinal ou adição sem alterar a posição existente."""


class Gradient:
    def __init__(self, plan, spec, cfg, side, entry, stop, target, atr, *, cap=None):
        self.legs = grids.legs(plan)
        self.plan = plan
        self.mode = plan["mode"]
        self.levels = plan["levels"]
        self.forward = self.mode in grids.FORWARD
        self.weights = plan["weights"]
        self.spec, self.cfg, self.d = spec, cfg, side
        self.tick, self.unit = _decimal(spec.tick), _decimal(spec.volume_step)
        self.min_change = max(spec.execution_profile.get("stops_level") or 0,
                              spec.execution_profile.get("freeze_level") or 0) * spec.point
        self.origin = self.anchor = _ticks(entry, self.tick)
        self.initial_stop = stop
        self.risk = (entry - stop) * side
        self.offset = _ticks(target - entry, self.tick) if target is not None else None
        self.cap = cap
        self.slip = cfg.slippage_points * spec.point
        self.fills = {}
        self.initial = []
        self.retired = False
        self.stage = 0
        self.capped = 0
        self.reason = None
        self.peak = self.margin = 0.
        self.budget = self.available = None
        self.moves = 0
        self.partial_vetoes = set()
        self.aggregate = self.reserved_lots = self.reserved_margin = None
        self.stride = 0
        try:
            self.stride = grids.stride(self.mode, plan["distance"], atr=atr, point=spec.point, tick=spec.tick)
        except (ValueError, ArithmeticError):
            self.retire("gradient_atr" if self.mode in grids.ATR else "gradient_stride")

    def price(self, n):
        return float(self.tick * n)

    def level(self, k):
        return self.price(self.anchor + self.d * self.legs[k][1] * self.stride)

    def inside(self, price, stop, target):
        if not math.isfinite(price) or price <= 0:
            return False
        return self.valid((price - stop) * self.d) and (
            target is None or self.valid((target - price) * self.d))

    def valid(self, distance):
        return distance > 0 and distance + self.spec.tick * 1.e-9 >= self.min_change

    def loss(self, price, stop):
        distance = max(Decimal(0), (_decimal(price) - _decimal(stop)) * self.d) + _decimal(self.slip)
        return distance / self.tick * _decimal(self.spec.tick_value) + 2 * _decimal(self.cfg.commission_per_lot)

    def reserve(self, entry, target, budget, available, *, fixed=None, spread=0.):
        """Perda em centavos por perna, arredondada para cima. Nunca usar lucro futuro."""
        if self.retired:
            raise GridVeto(self.reason)
        prices = [entry] + [self.level(k) for k in range(1, len(self.legs))]
        if not all(self.inside(p, self.initial_stop, target) for p in prices):
            raise GridVeto("gradient_level")
        self.budget, self.available = _decimal(budget), available
        costs = [self.loss(p + (self.d * self.slip if k else 0), self.initial_stop) * self.unit * 100
                 for k, p in enumerate(prices)]
        try:
            amounts = size(self.plan, costs, ceiling=int(self.budget * 100),
                           min_steps=int((_decimal(self.spec.volume_min) / self.unit).to_integral_value(rounding=ROUND_CEILING)),
                           max_steps=int(_decimal(self.spec.volume_max) / self.unit))
        except ValueError:
            raise GridVeto("gradient_budget") from None
        steps = amounts["steps"][0] // self.weights[0]
        if self.cap:
            steps = min(steps, int(_decimal(self.cap) / self.unit / sum(self.weights)))
            if steps * self.unit * min(self.weights) < _decimal(self.spec.volume_min):
                raise GridVeto("gradient_cap")
        if fixed is not None:
            required = _decimal(fixed) / self.unit / self.weights[0]
            if required != int(required) or int(required) > steps or required * self.unit * min(self.weights) < _decimal(self.spec.volume_min):
                raise GridVeto("gradient_fixed_volume")
            steps = int(required)
        volumes = [float(steps * self.unit * w) for w in self.weights]
        if self.cap and sum(volumes) > self.cap + 1.e-10:
            raise GridVeto("gradient_cap")
        margins = [margin_required(self.spec, self.d, p, v) for p, v in zip(prices, volumes)]
        self.margin = sum(m or 0. for m in margins)
        # A reserva inicial é conhecida antes do primeiro fill. Um pico
        # efetivo posterior não pode decidir a admissão de outro ciclo.
        self.reserved_margin = self.margin if None not in margins else None
        self.reserved_lots = round(sum(volumes), 8)
        self.aggregate = float(sum((cost * steps * w).to_integral_value(rounding=ROUND_CEILING)
                                   for cost, w in zip(costs, self.weights)) / 100)
        opening = ((spread + self.slip) * self.spec.money_per_price_unit + self.cfg.commission_per_lot) * sum(volumes)
        if self.margin + max(opening, self.aggregate) >= available:
            raise GridVeto("gradient_margin")
        return volumes[0]

    def bind_reference(self, funds, risk_fraction, compound):
        """Comparação de outra geometria com a mesma raiz e o capital da execução original."""
        self.available = funds
        self.budget = _decimal(funds if compound else self.cfg.initial_equity) * _decimal(risk_fraction)
        return self.budget

    def start(self, pos):
        self.fills[0] = pos["i"]
        self.initial.append(pos["volume"])
        self.peak = pos["volume"]
        self.base = _decimal(pos["volume"]) / self.weights[0]
        pos["lots"] = [[pos["entry"], pos["volume"], pos["i"]]]

    def retire(self, reason):
        self.retired = True
        self.reason = reason
        self.capped = len(self.legs) - max(1, len(self.fills))

    def mean(self, pos):
        units = [int(round(q / self.spec.volume_step)) for _, q, _ in pos["lots"]]
        total = sum(units)
        if not total:
            raise ValueError("Volume da cesta incompatível com o passo do contrato.")
        value = sum(_ticks(p, self.tick) * n for (p, _, _), n in zip(pos["lots"], units))
        return grids.average(self.d, value, total)

    def improve(self, pos, new, mark, kind="trailing"):
        new = self.price(_ticks(new, self.tick))
        if new > 0 and (new - pos["stop"]) * self.d > 0 and self.valid((mark - new) * self.d):
            pos["stop"], pos["stop_kind"] = new, kind
            return True
        return False

    def protect(self, pos, mark):
        if self.retired:
            return
        if self.mode == grids.MODES[4] and len(self.fills) == 1:
            shift = grids.shift(self.d, _ticks(mark, self.tick), self.anchor, self.stride)
            if shift and self.improve(pos, pos["stop"] + self.price(shift), mark):
                self.anchor += shift
                self.moves += 1
        if self.mode == grids.MODES[2]:
            for price, _, _ in reversed(pos["lots"][:-1]):
                if self.improve(pos, price, mark):
                    break

    def _admit(self, pos, price, mark, volume, i):
        if (not self.inside(price, pos["stop"], pos["target"]) or
                not self.valid((mark - pos["stop"]) * self.d)):
            return "gradient_level"
        if self.cap and pos["remaining"] + volume > self.cap + 1.e-10:
            return "gradient_cap"
        if (not self.spec.volume_min <= volume <= self.spec.volume_max or
                abs(volume / self.spec.volume_step - round(volume / self.spec.volume_step)) > 1.e-8):
            return "gradient_volume"
        if self.budget is not None:
            lots = [*pos["lots"], [price, volume, i]]
            if sum(self.loss(p, pos["stop"]) * _decimal(v) for p, v, _ in lots) > self.budget:
                return "gradient_budget"
            margin = sum(margin_required(self.spec, self.d, p, v) or 0. for p, v, _ in lots)
            free = self.available + pos["result"].mark(mark, lots, i) - self.cfg.commission_per_lot * volume
            if margin >= free:
                return "gradient_margin"
            self.margin = max(self.margin, margin)
        return None

    def touch(self, pos, i, *, forward, opening, op, mark_open, extreme, spread, record,
              stages=(), breakeven=False, require_add=False):
        """Teste no Ask para comprar e no Bid para vender. Sem segundo caminho intrabar.

        Um retorno de Reposição só pode usar uma stop já confirmada numa
        barra anterior. Não inferimos máxima seguida de mínima (nem o inverso).
        """
        if self.retired or not self.inside(mark_open, pos["stop"], pos["target"]):
            return
        sign = self.d if forward else -self.d
        # No retorno cruza-se primeiro o nível mais próximo do extremo.
        # Os números dos filhos seguem as respectivas raízes, não a ordem do toque.
        legs = self.legs[1:]
        if self.forward and not forward:
            legs = reversed(legs)
        for k, _, prior, weight in legs:
            if k in self.fills or prior not in self.fills or forward != (self.forward and k <= self.levels):
                continue
            if k > self.levels and self.fills[prior] >= i:
                continue
            level = self.level(k)
            gap = (op - level) * sign >= 0
            if gap != opening or (not gap and (extreme - level) * sign < 0):
                continue
            price = self.price(_ticks((op if gap else level) + self.d * self.slip, self.tick))
            mark = mark_open if gap else level - self.d * spread
            if forward and stages:
                self.reduce(pos, i, stages, breakeven, mark_open if opening else None, mark, record,
                            require_add=require_add)
                if self.retired:
                    return
            volume = float(self.base * weight)
            reason = self._admit(pos, price, mark, volume, i)
            if reason:
                self.retire(reason)
                return
            pos["lots"].append([price, volume, i])
            self.initial.append(volume)
            pos["remaining"] = round(pos["remaining"] + volume, 8)
            self.peak = max(self.peak, pos["remaining"])
            pos["result"].add(volume)
            self.fills[k] = i
            if self.mode == grids.MODES[3] and self.offset is not None:
                pos["target"] = self.price(self.mean(pos) + self.offset)
            record(i, "add", "open" if gap else "intrabar", price, volume)

    def manage(self, pos, i, quotes, spread, record, stages, breakeven, *, require_add=False):
        """Liquidação coletiva. Retorna preço, motivo, fase ou None.

        Na barra ambígua entram primeiro as adições adversas. Um stop
        atravessado na abertura antecede qualquer nova exposição. A pirâmide
        não recebe crédito por uma subida se o stop foi alcançado.
        """
        bid, high, low, close, ask, ask_high, ask_low, ask_close = quotes
        d = self.d
        op, mark = (bid, close) if d > 0 else (ask, ask_close)
        favorable, adverse = (high, low) if d > 0 else (ask_low, ask_high)
        entry, up, down = (ask, ask_high, ask_low) if d > 0 else (bid, low, high)
        if i == pos["i"] and pos.get("entry_phase") == "intrabar":
            # A barra não situa as extremas antes/depois de uma pendente.
            # Admite-se o toque adverso. O favorável precisa de confirmação
            # pelo fechamento e a grade só acumula a partir da próxima barra.
            if (adverse - pos["stop"]) * d <= 0:
                return pos["stop"] - d * self.slip, pos["stop_kind"], "intrabar"
            self.reduce(pos, i, stages, breakeven, None, mark, record, require_add=require_add)
            if pos["target"] is not None and (mark - pos["target"]) * d >= 0:
                return pos["target"], "target", "intrabar"
            self.protect(pos, mark)
            return None
        if (op - pos["stop"]) * d <= 0:
            return op - d * self.slip, pos["stop_kind"], "open"
        if pos["target"] is not None and (op - pos["target"]) * d >= 0:
            return op, "target", "open"
        self.reduce(pos, i, stages, breakeven, op, op, record, require_add=require_add)
        # Resolver todos os fills da abertura antes de consultar a máxima ou
        # a mínima. Uma Reposição pode ter stops e retornos ativos simultâneos.
        self.touch(pos, i, forward=False, opening=True, op=entry, mark_open=op, extreme=entry,
                   spread=spread, record=record)
        if self.forward:
            self.touch(pos, i, forward=True, opening=True, op=entry, mark_open=op, extreme=entry,
                       spread=spread, record=record, stages=stages, breakeven=breakeven,
                       require_add=require_add)
        self.reduce(pos, i, stages, breakeven, op, op, record, require_add=require_add)
        prior = len(self.fills)
        self.touch(pos, i, forward=False, opening=False, op=entry, mark_open=op, extreme=down,
                   spread=spread, record=record)
        if (adverse - pos["stop"]) * d <= 0:
            return pos["stop"] - d * self.slip, pos["stop_kind"], "intrabar"
        # Um extremo favorável pode preceder o retorno. Não projetar um
        # lucro da cesta nova até lá sem confirmação do fechamento.
        if len(self.fills) > prior:
            favorable, up = mark, ask_close if d > 0 else close
            op = self.price(self.mean(pos))
        if self.forward:
            self.touch(pos, i, forward=True, opening=False, op=entry, mark_open=op, extreme=up,
                       spread=spread, record=record, stages=stages, breakeven=breakeven,
                       require_add=require_add)
        self.reduce(pos, i, stages, breakeven, None, favorable, record, require_add=require_add)
        if pos["target"] is not None and (favorable - pos["target"]) * d >= 0:
            return pos["target"], "target", "intrabar"
        self.protect(pos, mark)
        return None

    def reduce(self, pos, i, stages, breakeven, op, favorable, record, *, require_add=False):
        """Confirmar todas as parcelas antes do primeiro débito e só então proteger."""
        if self.stage >= len(stages) or (require_add and len(self.fills) < 2):
            return
        mean = self.price(self.mean(pos))
        while self.stage < len(stages):
            stage = stages[self.stage]
            if require_add:
                # O Expert exige avanço >= gatilho em ticks inteiros. Não arredondar para menos.
                ticks = _ticks(pos["entry"], self.tick) - _ticks(self.initial_stop, self.tick)
                threshold = (abs(ticks)*self.plan["partial"]["trigger_milli_r"] + 999) // 1000
                level = self.price(self.mean(pos) + self.d*threshold)
            else:
                initial = abs(self.origin - _ticks(self.initial_stop, self.tick))
                exact = _decimal(mean) + self.d * self.tick * initial * _decimal(stage["trigger_r"])
                level = self.price(_ticks(exact, self.tick))
            if (pos["target"] is not None and (pos["target"] - level) * self.d <= 0 or
                    (level - mean) * self.d <= 0 or (favorable - level) * self.d < 0):
                return
            try:
                parts = self._parts(pos, stage)
            except ValueError:
                self.partial_vetoes.add(self.stage)
                return
            gap = op is not None and (op - level) * self.d >= 0
            price = op if gap else level
            for lot, part in zip(pos["lots"], parts):
                if part:
                    pos["result"].close(lot[0], price, part, lot[2], i)
                    lot[1] = round(lot[1] - part, 8)
            volume = round(sum(parts), 8)
            pos["remaining"] = round(pos["remaining"] - volume, 8)
            self.retired = True
            self.stage += 1
            record(i, "partial", "open" if gap else "intrabar", price, volume)
            if breakeven:
                self.improve(pos, mean, price, "breakeven")

    def _parts(self, pos, stage):
        spec = self.spec
        if stage["mode"] == 0:
            return [reduction(start, lot[1], stage, spec.volume_min, spec.volume_max, spec.volume_step)
                    for start, lot in zip(self.initial, pos["lots"])]
        # Agenda em lotes: o pedido é da cesta inteira, uma única vez, em FIFO.
        return basket_lots((lot[1] for lot in pos["lots"]), stage["quantity"],
                           spec.volume_min, spec.volume_step)

    def stats(self):
        return dict(additions=len(self.fills) - 1, peak_positions=len(self.fills), peak_lots=self.peak,
                    initial_lots=self.initial[0], reserved_lots=self.reserved_lots,
                    reserved_margin=self.reserved_margin,
                    capped=self.capped, veto=self.reason, anchor_moves=self.moves,
                    partials=self.stage, partial_vetoes=len(self.partial_vetoes), reserved_loss=self.aggregate)


def settle(pos, price, i):
    """O encerramento final respeita o preço e a data de cada uma das entradas."""
    for entry, volume, opened in pos["lots"]:
        pos["result"].close(entry, price, volume, opened, i)
    pos["lots"].clear()


def schedule(plan, policy, custom=None):
    from ..composition.partials import stages
    if plan.get("partial"):
        item = plan["partial"]
        return [dict(trigger_r=item["trigger_milli_r"] / 1000, quantity=item["fraction_bp"] / 10000,
                     mode=0, base=0)], False, True
    if custom and custom["mode"] == "disabled":
        return [], False, False
    if custom and custom["mode"] != "strategy_default":
        return stages(custom), custom["params"]["breakeven_after_confirmation"], False
    if policy.partial_r:
        return [dict(trigger_r=policy.partial_r, quantity=policy.partial_fraction,
                     mode=0, base=0)], policy.breakeven_after_partial, False
    return [], False, False


def summary(plan, cycles):
    from collections import Counter
    return dict(mode=plan["mode"], cycles=len(cycles),
                **{k: sum(c[k] for c in cycles) for k in ("additions", "partials", "partial_vetoes", "anchor_moves", "capped")},
                **{k: max((c[k] for c in cycles), default=0) for k in ("peak_positions", "peak_lots")},
                vetoes=dict(Counter(c["veto"] for c in cycles if c["veto"])))
