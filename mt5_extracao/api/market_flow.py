"""Leituras temporárias da mesa. O diário SIM nunca recebe preços deste canal."""
from __future__ import annotations

import math
import time
from collections import defaultdict

from mt5_extracao.timeframes import Timeframe
from . import market_simulation as market
from .simulation import SimulationError, _digest

# Limites por janela. Apenas a série ativa usa o intervalo curto.
LIMITS = {"quote": 1, "depth": 1, "tape": 1, "watch": 8, "chart": 6}
WINDOW_SECONDS = 60
TAPE_WINDOWS = (5, 15, 30, WINDOW_SECONDS)
MAX_TRADES = 4096
MAX_LEVELS = 20


def feed_id(owner):
    """Chave comum à cotação, lista e exposição confirmadas, sem publicar login na fita."""
    return _digest(["feed", owner])


def valid(name, params):
    symbol = params["symbol"]
    if name == "tape":
        seconds = params.get("window_seconds", WINDOW_SECONDS)
        if type(seconds) is not int or seconds not in TAPE_WINDOWS:
            return False
    return (params["instance"] == "principal" and 0 < len(symbol) <= 64
            and symbol.isprintable() and symbol == symbol.strip()
            and (name == "watch" or params["timeframe"] in Timeframe.__members__))


def _size(real, whole):
    n = float(real or whole)
    if not math.isfinite(n) or not 0 < n <= 10**12:
        raise ValueError("Volume inválido.")
    return n


def _candle(row):
    bar = market._bar(*(row[k] for k in ("time", "open", "high", "low", "close")))
    try:
        ticks = row["tick_volume"]
    except (KeyError, IndexError, ValueError):
        return bar
    return market._with_tick_volume(bar, ticks)


def depth(rows, step):
    """Somente ofertas limitadas. Agrega duplicatas sem criar níveis no spread."""
    if rows is None:
        raise SimulationError("O terminal não disponibilizou o livro de ofertas.")
    levels = {1: defaultdict(float), 2: defaultdict(float)}
    for row in rows:
        if row.type in levels:
            price = market._ticks(row.price, step)
            levels[row.type][price] += _size(getattr(row, "volume_dbl", None), row.volume)
    bids = sorted(levels[2], reverse=True)[:MAX_LEVELS]
    asks = sorted(levels[1])[:MAX_LEVELS]
    if bids and asks and bids[0] >= asks[0]:
        raise SimulationError("Livro cruzado ou em leilão. Aguarde ofertas consistentes.")
    def column(prices, side):
        total = 0.
        rows = []
        for rank, p in enumerate(prices, start=1):
            total += levels[side][p]
            rows.append(dict(price=p, bid=levels[2].get(p), ask=levels[1].get(p), rank=rank, cumulative=total))
        return rows

    buy, sell = column(bids, 2), column(asks, 1)
    totals = {}
    for count in (1, 5, 10, MAX_LEVELS):
        bid = buy[min(count, len(buy))-1]["cumulative"] if buy else None
        ask = sell[min(count, len(sell))-1]["cumulative"] if sell else None
        share = math.floor(100 * bid / (bid + ask) + .5) if bid and ask else None
        totals[str(count)] = dict(bid=bid, ask=ask, bid_pct=share, ask_pct=None if share is None else 100-share)
    return sell[::-1] + buy, totals


def _trade(row, step):
    # LAST, VOLUME, BUY ou SELL. Uma mudança só no bid/ask pode repetir o
    # último negócio e o seu volume. Não deduzir agressor pelo preço.
    flags = int(row["flags"])
    if not flags & (8 | 16 | 32 | 64):
        return None
    stamp = int(row["time_msc"])
    price = market._ticks(row["last"], step)
    volume = _size(row["volume_real"], row["volume"])
    side = {32: "buy", 64: "sell"}.get(flags & (32 | 64), "unknown")
    return stamp, price, volume, side


def _profile(rows, start, end):
    levels = {}
    counted = {"buy": 0., "sell": 0., "unknown": 0.}
    trades = []
    for stamp, price, volume, side in rows:
        item = levels.setdefault(price, dict(price=price, volume=0., buy=0., sell=0., unknown=0.))
        item[side] += volume
        item["volume"] += volume
        counted[side] += volume
        delta = counted["buy"] - counted["sell"] if counted["buy"] or counted["sell"] else None
        trades.append(dict(stamp=stamp, price=price, size=volume, side=side, cumulative=delta))
    for item in levels.values():
        item["delta"] = item["buy"] - item["sell"] if item["buy"] or item["sell"] else None
    return dict(rows=trades[-120:][::-1], count=len(trades), start=start, end=end,
                levels=sorted(levels.values(), key=lambda r: -r["volume"])[:40],
                level_count=len(levels), speed=round(len(rows) * 1000 / (end - start), 2),
                delta=trades[-1]["cumulative"] if trades else None, **counted)


class Tape:
    """Corte por segundo do servidor. Releitura inclusiva do segundo de borda.

    Substitui a borda inteira para preservar negócios idênticos no mesmo
    milissegundo. Não acumula lotes repetidos nem usa a cotação como negócio.
    """
    def __init__(self, seconds=WINDOW_SECONDS):
        if type(seconds) is not int or seconds not in TAPE_WINDOWS:
            raise ValueError("Janela da fita inválida.")
        self.seconds = seconds
        self.rows = []
        self.end = None
        self.book = None

    def read(self, mt5, symbol, book, end, step, *, captured=NotImplemented):
        start = end - 1000 * self.seconds
        if self.book != book or self.end is None or self.end < start or end < self.end:
            self.rows = []
            self.end = None
        since = (self.end if self.end is not None else start) // 1000
        rows = (mt5.copy_ticks_from(symbol, since, MAX_TRADES + 1, mt5.COPY_TICKS_TRADE)
                if captured is NotImplemented else captured)
        if rows is None:
            raise SimulationError("Fita indisponível. Confira se o provedor oferece negócios.")
        if len(rows) > MAX_TRADES:
            raise SimulationError("Mais de 4.096 registros. Totais suspensos. Se possível, reduza a janela.")
        kept = [r for r in self.rows if start < r[0] < since * 1000]
        last = since * 1000
        for row in rows:
            stamp = int(row["time_msc"])
            if stamp < last:
                raise SimulationError("Fita fora de ordem. Totais suspensos.")
            last = stamp
            if start < stamp <= end:
                trade = _trade(row, step)
                if trade:
                    kept.append(trade)
        if len(kept) > MAX_TRADES:
            raise SimulationError("Fita acima do limite. Totais suspensos. Se possível, reduza a janela.")
        self.rows, self.end, self.book = kept, end, book
        return _profile(kept, start, end)


class MarketStream:
    """Uma assinatura de leitura no WebSocket da janela. Sem tarefa em segundo plano."""
    def __init__(self, ctx, name, params):
        self.ctx, self.name = ctx, name
        self.symbol = params["symbol"]
        self.tf = Timeframe[params.get("timeframe", "M1")]
        self.tape = Tape(params.get("window_seconds", WINDOW_SECONDS)) if name == "tape" else None
        self.subscription = None
        self.opening = None

    def close(self):
        self.opening = None
        if self.name == "quote" and hasattr(self.ctx, "release_market_journal"):
            self.ctx.release_market_journal()
        if self.subscription is not None:
            gateway, backend, _ = self.subscription
            self.subscription = None
            gateway.release_depth(backend, self.symbol)

    def _sample(self, mt5, owner, info):
        tick = mt5.symbol_info_tick(self.symbol)
        if tick is None:
            return None
        return self._build(owner, tick, info.trade_tick_size, (), mt5)

    def _grouped(self, mt5):
        # Primeiro registro, reabertura e mudança de fonte usam o caminho
        # completo. Só o livro já assinado e a fita incremental são agrupados.
        if self.tape is not None:
            if self.tape.end is None:
                return NotImplemented
            since = self.tape.end // 1000
            previous = self.tape.book
        elif self.subscription is not None and self.subscription[1] is mt5:
            since = None
            previous = self.subscription[2]
        else:
            return NotImplemented
        batch = mt5.flow_sample(self.symbol, self.name, since)
        if batch is None or batch is NotImplemented:
            return batch
        owner, tick, step, rows = batch
        if previous != market._live_book(owner, self.symbol, self.tf, step):
            return NotImplemented
        if self.tape and not 0 <= int(tick.time_msc) - self.tape.end <= self.tape.seconds * 1000:
            return NotImplemented
        return self._build(owner, tick, step, (), mt5, captured=rows)

    def _build(self, owner, tick, step, bars, mt5=None, *, captured=NotImplemented):
        bid, ask, stamp, offset = market._live_quote(self.ctx, owner, tick, step)
        book = market._live_book(owner, self.symbol, self.tf, step)
        result = dict(available=True, symbol=self.symbol, book=book, account=feed_id(owner), step=step, bid=bid,
                      ask=ask, spread=ask-bid, stamp=stamp, server_stamp=stamp+offset)
        if self.name in ("quote", "chart"):
            bar = _candle(bars[-1])
            market._in_bar(bar["time"], stamp+offset, self.tf)
            result.update(bar=bar, timeframe=self.tf.name, duration=market._duration(self.tf, bar["time"]))
        elif self.name == "depth":
            if self.subscription and (self.subscription[1] is not mt5 or self.subscription[2] != book):
                self.close()
            if not self.subscription:
                if not mt5.market_book_add(self.symbol):
                    raise SimulationError("Sem profundidade para este ativo ou provedor.")
                self.subscription = (self.ctx.gateway, mt5, book)
            levels = mt5.market_book_get(self.symbol) if captured is NotImplemented else captured
            result["levels"], result["totals"] = depth(levels, step)
            if not result["levels"]:
                # Uma assinatura pode ser aceita antes da primeira publicação.
                # Manter a inscrição sem apresentar preços ou volumes antigos.
                result.update(available=False, reason="Sem ofertas limitadas nesta amostra.")
                return result
            result["sampled_at"] = time.time_ns() // 1_000_000
        elif self.name == "tape":
            result["tape"] = self.tape.read(mt5, self.symbol, book, stamp+offset, step, captured=captured)
        return result

    def _chart(self):
        # A grade recebe a janela completa na entrada e em cada virada.
        # Fechamentos entre duas amostras podem ter mudado ou ter lacunas.
        observe = self.ctx.gateway.chart_observation
        if self.opening is not None:
            short = observe(self.symbol, self.tf.mt5, count=1)
            if not short:
                return None
            update = self._build(*short)
            if (update["book"], update["bar"]["time"]) == self.opening:
                return update
        full = observe(self.symbol, self.tf.mt5, count=180)
        if not full:
            return None
        update = self._build(*full)
        rows = [_candle(row) for row in full[3]]
        if any(a["time"] >= b["time"] for a, b in zip(rows, rows[1:])):
            raise SimulationError("Barras fora de ordem. Confira o histórico no MT5.")
        for row in rows:
            row["until"] = row["time"] + market._duration(self.tf, row["time"])
        update["bars"] = rows
        self.opening = (update["book"], update["bar"]["time"])
        return update

    def quote_with_depth(self, ladder):
        """Coletar os dois estados vencidos juntos, sem alterar a prioridade nem a assinatura."""
        if (self.name != "quote" or ladder.name != "depth" or self.ctx is not ladder.ctx
                or self.symbol != ladder.symbol or self.tf != ladder.tf or not ladder.subscription):
            return self.read(), None
        gateway, registered, previous = ladder.subscription
        if gateway is not self.ctx.gateway:
            return self.read(), None

        def grouped(mt5):
            if mt5 is not registered:
                return NotImplemented
            batch = mt5.quote_depth(self.symbol, self.tf.mt5)
            if batch is None or batch is NotImplemented:
                return batch
            owner, tick, step, (rates, levels) = batch
            quote = self._read((owner, tick, step, rates))
            if not quote["available"] or quote["book"] != previous:
                ladder.close()
                return quote, dict(available=False, symbol=self.symbol,
                                   reason="Livro invalidado. Confira a origem da cotação.")
            book = ladder._read((owner, tick, step, (), mt5), captured=levels)
            return quote, book

        pair = gateway.read_market(self.symbol, None, grouped=grouped)
        if pair is NotImplemented:
            return self.read(), None
        if pair is None:
            # Falha de identidade ou da conexão. Nunca reaproveitar o último estado.
            self.close()
            ladder.close()
            invalid = dict(available=False, symbol=self.symbol,
                           reason="Cotação e livro indisponíveis. Confira a conexão e a conta.")
            return invalid, invalid.copy()
        return pair

    def read(self):
        return self._read()

    def _read(self, observed=None, *, captured=NotImplemented):
        reason = "Cotação indisponível. Confira o símbolo, a conexão e a conta."
        details = {}
        try:
            if observed is not None:
                result = self._build(*observed, captured=captured)
            elif self.name == "chart":
                result = self._chart()
            elif self.name in ("quote", "watch"):
                observed = self.ctx.gateway.chart_observation(self.symbol, self.tf.mt5,
                                                              count=1 if self.name == "quote" else 0)
                result = self._build(*observed) if observed else None
            else:
                result = self.ctx.gateway.read_market(self.symbol, self._sample, grouped=self._grouped)
            if result is not None:
                market._fresh(result["stamp"])
                return result
        except SimulationError as exc:
            reason = str(exc)
            if isinstance(exc, market.ClockMismatch) and self.name == "quote" and observed:
                details["clock"] = dict(feed=feed_id(observed[0]), server_stamp=exc.server_stamp,
                                        offset=exc.offset_hours)
        except (ArithmeticError, ValueError, TypeError, IndexError, KeyError, AttributeError):
            reason = "Dados de mercado incompletos ou inconsistentes."
        self.close()
        if self.tape:
            self.tape = Tape(self.tape.seconds)
        return dict(available=False, symbol=self.symbol, reason=reason, **details)


def _budget_volume(native, spec, distance, ticks, budget):
    """Usa a régua do contrato com uma perda de referência na moeda desta conta."""
    from decimal import Decimal

    # Referência de até um lote quando permitido. Em contratos de lote
    # cheio, usar o mínimo. O MT5 confere a perda calculada novamente no
    # volume final, inclusive quando a referência tiver arredondamento.
    step = Decimal(str(spec.volume_step))
    minimum, maximum = Decimal(str(spec.volume_min)), Decimal(str(spec.volume_max))
    ref = max(minimum, min(Decimal(1), maximum) // step * step)
    if ref % step:
        raise SimulationError("Confira o passo e o lote mínimo do instrumento.")
    risk = native(float(ref))
    if risk is None or risk <= 0:
        raise SimulationError("Sem perda de referência válida no MT5 para dimensionar o lote.")
    spec.tick_value = Decimal(str(risk)) / ref / ticks
    volume = spec.lots_for_risk(budget, distance)
    if not volume:
        raise SimulationError(f"O limite informado não comporta o volume mínimo de {minimum:g} neste stop.")
    return volume


def estimate(ctx, body):
    """Calculadora pontual em moeda da conta. Não persiste contrato nem decisão."""
    from decimal import Decimal

    from mt5_extracao.robots.portfolio import _number, _risk
    from mt5_extracao.strategies.specs import checked_spec, to_symbol_spec

    series = {"symbol", "timeframe", "book"}
    fields = {"side", "stop_ticks", "target_ticks"}
    sizing = ("volume", "risk_money", "risk_pct")
    if (not isinstance(body, dict) or (set(body) != series and
            not any(set(body) == series | fields | {key} for key in sizing))
            or not all(isinstance(body[k], str) for k in series)
            or not valid("quote", dict(body, instance="principal"))):
        raise SimulationError("Confira a série e os campos da estimativa.")
    symbol, tf = body["symbol"], Timeframe[body["timeframe"]]
    mode = next((key for key in sizing if key in body), None)
    if mode:
        ceiling = 100 if mode == "risk_pct" else 10**12
        if (body["side"] not in ("compra", "venda") or type(body[mode]) not in (int, float)
                or not 0 < body[mode] <= ceiling or
                not all(type(body[k]) is int and 0 < body[k] <= 10**6 for k in ("stop_ticks", "target_ticks"))):
            raise SimulationError("Confira lado, tamanho ou orçamento e distâncias positivas em ticks.")

    def read(mt5, owner, info):
        account = mt5.account_info()
        if (not account or (account.login, account.server) != owner or not getattr(account, "currency", None)
                or type(getattr(account, "trade_mode", None)) is not int or account.trade_mode not in (0, 1, 2)):
            raise SimulationError("Confira a identidade e a moeda da conta.")
        try:
            spec = checked_spec(symbol, info)
        except ValueError as error:
            raise SimulationError(str(error)) from None
        step = spec["tick_size"]
        tick = mt5.symbol_info_tick(symbol)
        if tick is None or market._live_book(owner, symbol, tf, info.trade_tick_size) != body["book"]:
            raise SimulationError("A cotação, a conta ou o contrato mudou. Reabra a série.")
        bid, ask, stamp, _ = market._live_quote(ctx, owner, tick, step)
        stops = getattr(info, "trade_stops_level", None)
        if type(stops) is not int or not 0 <= stops <= 10**9:
            raise SimulationError("Distância mínima de stops indisponível.")
        grid = Decimal(str(step))
        minimum = math.ceil(stops * Decimal(str(spec["point"])) / grid)
        result = {k: spec[k] for k in ("digits", "tick_size", "volume_min", "volume_step", "volume_max", "contract_size")}
        result.update(stamp=stamp, currency=account.currency,
                      account_mode={0: "DEMO", 1: "Concurso", 2: "REAL"}[account.trade_mode],
                      stop_min=max(1, minimum)+ask-bid, target_min=max(1, minimum-(ask-bid)))
        if not mode:
            return result
        if body["stop_ticks"] < result["stop_min"] or body["target_ticks"] < result["target_min"]:
            raise SimulationError(f"Com este spread use pelo menos {result['stop_min']} ticks de stop e "
                                  f"{result['target_min']} de alvo para o cálculo.")
        buy = body["side"] == "compra"
        direction = 1 if buy else -1
        action, entry = (0, ask) if buy else (1, bid)
        level = float(entry * grid)
        stop = float((entry - direction*body["stop_ticks"]) * grid)
        target = float((entry + direction*body["target_ticks"]) * grid)
        if min(stop, target) <= 0:
            raise SimulationError("Confira os níveis em relação ao preço do contrato.")
        def native_loss(qty):
            return _risk(mt5, symbol, buy, qty, level, stop, specs=info)

        balance = _number(getattr(account, "balance", None))
        budget = None
        if mode == "volume":
            volume = body[mode]
        else:
            budget = Decimal(str(body[mode]))
            if mode == "risk_pct":
                if balance is None or balance <= 0:
                    raise SimulationError("Saldo positivo indisponível para dimensionar por percentual.")
                budget = Decimal(str(balance)) * budget / 100
            if not 0 < float(budget) <= 10**12:
                raise SimulationError("Limite de perda fora da faixa de cálculo.")
            volume = _budget_volume(native_loss, to_symbol_spec(symbol, spec),
                                    grid * body["stop_ticks"], body["stop_ticks"], budget)
            result.update(risk_budget=float(budget))
        if (not spec["volume_min"] <= volume <= spec["volume_max"]
                or Decimal(str(volume)) % Decimal(str(spec["volume_step"]))):
            raise SimulationError("O volume precisa respeitar mínimo, máximo e passo do contrato.")
        loss = native_loss(volume)
        if budget is not None and loss is not None and Decimal(str(loss)) > budget:
            raise SimulationError("A perda calculada pelo MT5 ultrapassa o limite informado. Reveja o stop e o volume.")
        gain = _number(mt5.order_calc_profit(action, symbol, float(volume), level, target))
        margin = _number(mt5.order_calc_margin(action, symbol, float(volume), level))
        if loss is None or loss <= 0 or gain is None or gain <= 0 or margin is None or margin < 0:
            raise SimulationError("O MT5 não confirmou o resultado e a margem. Não foi feita aproximação local.")
        # Mesma base de robots.portfolio.snapshot para a perda na saída.
        # Não tratar saldo ausente ou negativo como percentual de risco zero.
        free = _number(getattr(account, "margin_free", None))
        loss_pct = _number(loss / balance * 100) if balance is not None and balance > 0 else None
        result.update(side=body["side"], volume=volume, entry=level, stop=stop, target=target,
                      loss=loss, gain=gain, margin=margin, margin_free=free,
                      loss_pct_balance=loss_pct, gain_loss_ratio=_number(gain / loss))
        return result

    result = ctx.gateway.read_market(symbol, read)
    if not result:
        raise SimulationError("O MT5 não confirmou a conta ou a estimativa do contrato.")
    market._fresh(result["stamp"])
    return result
