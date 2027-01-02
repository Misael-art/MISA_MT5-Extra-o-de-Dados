"""Observações de mercado para o diário fictício do Plus. Sem transporte de ordens."""
from __future__ import annotations

import json
import math
import re
import sqlite3
import threading
import time
import uuid
import weakref
from collections import deque
from contextlib import closing, contextmanager
from copy import deepcopy
from decimal import Decimal
from pathlib import Path

from mt5_extracao import timeframes
from mt5_extracao.composition import ultra_gradients as gradients
from mt5_extracao.strategies import indicators
from . import b3_training, chart_orders, simulation as sim

check = chart_orders._check
ALLOWED = {"chart.place", "chart.move", "chart.resize", "chart.close", "cancel", *sim.MARKET_GROUP}
MAX_AGE_MS = 10_000


class PrecisionUnavailable(sim.SimulationError):
    """Apenas o prefixo examinado. O diagnóstico não pode revelar o futuro do replay."""

    def __init__(self, symbol, tf, values, times):
        super().__init__("Precisão dos preços indisponível.")
        possible = set(range(11))
        for index, price in enumerate(values):
            price = float(price)
            possible = {n for n in possible if math.isfinite(price)
                        and abs(price - round(price, n)) <= 2 * math.ulp(price)}
            if not possible:
                bar, field = divmod(index, 4)
                self.diagnostic = dict(code="precision", source="base", symbol=symbol, timeframe=tf.name,
                                       field=("open", "high", "low", "close")[field],
                                       observed=repr(price), at=times[bar], last_compatible=times[bar-1] if bar else None)
                break


def _ticks(value, step):
    n = Decimal(str(value)) / Decimal(str(step))
    check(n.is_finite() and 0 < n <= 10**12 and abs(n - round(n)) < Decimal("0.00001"),
          "Preço incompatível com o incremento de preço da fonte.")
    return int(round(n))


def _offset_ms(ctx, owner):
    declared = getattr(ctx, "sim_clock", None)
    if declared and declared[0] == owner:
        return declared[1]
    raw = ctx.config.get("APP", "broker_utc_offset", fallback="").strip()
    hours = Decimal(raw or "0")
    check(hours.is_finite() and -14 <= hours <= 14 and hours * 60 == int(hours * 60),
          "Confira o fuso declarado para o servidor.")
    return int(hours * 3600000)


def _fresh(stamp):
    check(-1000 <= time.time_ns() // 1_000_000 - stamp <= MAX_AGE_MS,
          "Cotação vencida ou relógio divergente. Confira o fuso do servidor e a conexão.")


def _duration(tf, opening):
    if tf.name != "MN1":
        return tf.minutes * 60
    from datetime import datetime, timezone
    # Eixo nominal do servidor, antes da conversão do tick para UTC.
    start = datetime.fromtimestamp(opening, timezone.utc)
    end = datetime(start.year + (start.month == 12), start.month % 12 + 1, 1, tzinfo=timezone.utc)
    return int(end.timestamp()) - opening


def _bar(t, o, h, low, c):
    o, h, low, c = map(float, (o, h, low, c))
    check(all(math.isfinite(p) for p in (o, h, low, c)) and 0 < low <= min(o, c) <= max(o, c) <= h,
          "Barra sem preços consistentes.")
    return dict(time=int(t), open=o, high=h, low=low, close=c)


def _with_tick_volume(bar, ticks):
    # Dado de exibição, sem mudar a identidade da série, a cotação do
    # diário ou a interpretação de negócio/volume real na fita.
    try:
        n = int(ticks)
        if n == ticks and 0 <= n < 2**53:
            return dict(bar, volume=n)
    except (ValueError, TypeError, OverflowError):
        pass
    return bar


def _display_bars(bars, frame):
    if "tick_volume" not in frame:
        return bars
    return [_with_tick_volume(bar, ticks) for bar, ticks in zip(bars, frame["tick_volume"])]


class ClockMismatch(sim.SimulationError):
    """Diagnóstico do carimbo, sem publicar preços vencidos."""
    def __init__(self, message, stamp, offset):
        super().__init__(message)
        self.server_stamp = stamp + offset
        self.offset_hours = offset / 3600000


def _live_quote(ctx, owner, tick, step):
    check(type(step) in (int, float) and math.isfinite(step) and step > 0 and
          Decimal(str(step)).normalize().as_tuple().exponent >= -12, "Tick do contrato indisponível.")
    offset = _offset_ms(ctx, owner)
    stamp = int(tick.time_msc) - offset
    try:
        _fresh(stamp)
    except sim.SimulationError as error:
        # Um mercado fechado também produz ticks antigos. Mostrar os dois
        # dados verificáveis sem inferir um fuso pelo atraso.
        try:
            raw = time.strftime("%d/%m/%Y %H:%M:%S", time.gmtime((stamp + offset) / 1000))
        except (OverflowError, ValueError, OSError):
            raise error from None
        raise ClockMismatch(f"{error} Último carimbo MT5 {raw} · fuso aplicado UTC{offset/3600000:+g} h.",
                            stamp, offset) from None
    bid, ask = _ticks(tick.bid, step), _ticks(tick.ask, step)
    check(bid <= ask, "Bid e ask divergentes.")
    return bid, ask, stamp, offset


def _live_book(owner, symbol, tf, step):
    return sim._digest([symbol, tf.name, "terminal", step, sim._digest(owner)])


def _in_bar(opening, server_stamp, tf):
    check(opening * 1000 <= server_stamp < (opening + _duration(tf, opening)) * 1000,
          "Cotação fora da barra do terminal. Recarregue a fonte.")


def _source(ctx, symbol, tf, source, *, compact=False, history_count=None):
    import pandas as pd

    offset, trade = 0, None
    if source == "terminal":
        size = 1 if compact else history_count
        observed = (ctx.gateway.chart_observation(symbol, tf.mt5, count=size)
                    if size else ctx.gateway.chart_observation(symbol, tf.mt5))
        check(observed, "Cotação indisponível. Confira o terminal e a identidade da fonte.")
        owner, tick, step, raw = observed
        bid, ask, stamp, offset = _live_quote(ctx, owner, tick, step)
        server_stamp = stamp + offset
        key = _live_book(owner, symbol, tf, step)
        if re.fullmatch("[A-Z]{4}[3456]", symbol) and hasattr(ctx.gateway, "cash_contract"):
            if ctx.gateway.cash_contract(symbol, owner):
                # LAST e negócio efetivo. Mudança de bid/ask não reaproveita volume anterior.
                if (int(getattr(tick, "flags", 0)) & 8 and getattr(tick, "last", 0) > 0
                        and 0 < getattr(tick, "volume_real", 0) <= 10**9):
                    trade = dict(price=_ticks(tick.last, .01), size=int(tick.volume_real), stamp=server_stamp)
                else:
                    trade = {}
        if compact:
            current = _bar(*(raw[-1][k] for k in ("time", "open", "high", "low", "close")))
            _in_bar(current["time"], server_stamp, tf)
            return key, [current], None, step, bid, ask, stamp, offset, trade
        frame = pd.DataFrame(raw)
        times = [int(t) for t in frame.time]
        check(times, "Histórico insuficiente.")
        _in_bar(times[-1], server_stamp, tf)
    elif source == "treino":
        check(b3_training.scenario(symbol) and tf.name == "M1", "Cenário inválido para treino B3.")
        frame, step = b3_training.series(symbol, tf.name)
        times = [int(t.value // 10**9) for t in frame.time]
        bid = ask = stamp = None
    else:
        frame, _ = ctx.bars(symbol, tf.name, 180, "base")
        times = [int(t.value // 10**9) for t in frame.time]
        # A precisão dos preços não certifica tick, lote ou moeda da corretora.
        # O SQLite pode devolver 1.0883099999999999 em vez de 1.08831. Descartar
        # apenas ruído de até duas unidades do último bit, sem olhar os preços futuros.
        past = frame.iloc[:max(16, len(frame) - 30)][["open", "high", "low", "close"]].to_numpy().ravel()
        decimals = next((n for n in range(11) if all(
            abs(float(p) - round(float(p), n)) <= 2 * math.ulp(float(p)) for p in past)), None)
        if decimals is None:
            raise PrecisionUnavailable(symbol, tf, past, times)
        step = 10.0 ** -decimals
        bid = ask = stamp = None
    check(len(times) >= min(18, history_count or 18) and all(b > a for a, b in zip(times, times[1:])),
          "Histórico insuficiente ou fora de ordem.")
    bars = [_bar(t, r.open, r.high, r.low, r.close) for t, r in zip(times, frame.itertuples())]
    if source in ("base", "treino"):
        key = sim._digest([symbol, tf.name, source, step, sim._digest(bars)])
    return key, bars, frame, step, bid, ask, stamp, offset, trade


def _plan(command, grid, quote):
    """Plano congelado antes do primeiro fill. Grades permanecem em re-simulação."""
    if grid is None:
        return [command]
    check(quote["source"] in ("base", "terminal", "treino"), "Fonte de simulação desconhecida.")
    vector = isinstance(grid, dict) and grid.get("mode") == "gradiente_vetor"
    fields = {"mode", "levels", "distance"} | ({"volumes"} if vector else set())
    check(isinstance(grid, dict) and set(grid) == fields
          and grid["mode"] in gradients.MODES
          and type(grid["levels"]) is int and 1 <= grid["levels"] <= 4
          and type(grid["distance"]) is int and 1 <= grid["distance"] <= 1000,
          "Confira o modo, de uma a quatro adições e o espaçamento da grade.")
    check(command["action"] == "chart.place" and type(command["kind"]) is str
          and command["kind"] in chart_orders.KINDS and type(command["method"]) is str
          and command["method"] in chart_orders.POLICIES
          and (command["stop"] or command["method"] == "signal_guard" or "targets" in command),
          "A grade exige uma entrada de SIM e proteção inicial por preço, sinal ou por parcial.")
    check(not vector or command["target"] or "targets" in command or command["method"] == "alvo_r",
          "Vetor precisa de um alvo de preço, de um alvo em R ou de uma agenda de parciais.")
    basis = chart_orders._price(command["limit_price"] if command["kind"] == "stop_limit" else command["level"])
    volumes = grid.get("volumes", [command["volume"]] * (grid["levels"] + 1))
    check(isinstance(volumes, list) and len(volumes) == grid["levels"] + 1 and
          all(type(v) is int and v > 0 for v in volumes) and volumes[0] == command["volume"],
          "Informe o vetor completo em unidades SIM, começando pelo volume da entrada.")
    replace = grid["mode"] == "gradiente_reposicao"
    check(sum(volumes) + (sum(volumes[1:]) if replace else 0) <= 5, "A grade ultrapassa cinco unidades de SIM.")
    mode = grid["mode"]
    try:
        distance = gradients.stride(mode, grid["distance"] * (1000 if mode in gradients.ATR else 1),
                                    atr=quote.get("atr"), point=1, tick=1)
    except (ValueError, ArithmeticError):
        raise sim.SimulationError("ATR anterior insuficiente para armar a grade.") from None
    direction = 1 if command["side"] == "compra" else -1
    mark = quote["bid" if direction > 0 else "ask"]
    if command["kind"] == "market" and command["stop"]:
        check((mark - command["stop"]) * direction > 0, "O spread já atinge o stop. Confira os preços.")
    weights = volumes + volumes[1:] if replace else volumes
    legs = [command]
    for i, offset, prior, volume in gradients.layout(mode, grid["levels"], weights)[1:]:
        returning = i > grid["levels"]
        kind = "stop" if mode in gradients.FORWARD and not returning else "limit"
        legs.append(dict(command, level=basis + direction * distance * offset, limit_price=None,
                         volume=volume, intent_id=str(uuid.uuid4()), request_id=str(uuid.uuid4()), kind=kind,
                         **({"after_fill": legs[prior]["intent_id"]} if returning else {})))
    return legs


def _react(db, events, parent, now, quote):
    """Reage só depois dos fills e das saídas deste fechamento, no mesmo commit."""
    items = sim._snapshot(events)[0]
    for event in list(sim._account_events(events)):
        if not event.get("plan"):
            continue
        gid = event["intent"]["grid_id"]
        if event["intent"]["intent_id"] != gid or not items[gid]["open"]:
            continue
        root = items[gid]
        if any(i.get("grid_id") == gid and i["filled"] > i["open"] for i in items.values()):
            continue  # A agenda de saídas já começou, congelar o alvo coletivo.
        group = [i for i in items.values() if i.get("grid_id") == gid and (i["open"] or i["pending"])]
        filled = [i for i in group if i["open"]]
        sign = chart_orders._sign(root)
        price = quote["bid" if sign > 0 else "ask"]
        mode = event["plan"]["mode"]

        def move(item, field, value, reason):
            prior = item["protection"].get(field)
            if prior == value or field == "stop" and prior is not None and (value-prior)*sign <= 0:
                return
            cmd = dict(action="chart.grid", scope=item["scope"], intent_id=item["intent_id"],
                       request_id=str(uuid.uuid4()), expected_seq=len(events), field=field, price=value)
            sim._append(db, events, cmd, now, parent=parent["request_id"], trigger=reason)

        if mode == "gradiente_direcional" and len(filled) > 1:
            # Duas adições no mesmo salto têm o mesmo preço. Nunca colocar stop no próprio fill.
            refs = [i["entry_price"] for i in filled[:-1]
                    if (price - i["entry_price"]) * sign > 0]
            if refs and (refs[-1] - root["protection"]["stop"]) * sign > 0:
                for i in group:
                    move(i, "stop", refs[-1], "Stop na entrada anterior")
        elif mode == "gradiente_vetor" and len(filled) > 1:
            total = sum(i["open"] for i in filled)
            cost = sum(i["entry_price"] * i["open"] for i in filled)
            average = gradients.average(sign, cost, total)
            first_fill = next(e["intent"] for e in sim._account_events(events) if e.get("intent") and
                              e["intent"]["intent_id"] == gid and e["intent"]["open"])
            target = average + first_fill["protection"]["target"] - root["entry_price"]
            for i in group:
                move(i, "target", target, "Alvo pelo preço médio")
        elif mode == "gradiente_reancorado" and len(filled) == 1 and len(group) > 1:
            # Um passo de ATR congelado a favor desloca as pendências e a proteção.
            # Não recriar níveis cancelados, nem mover a âncora após a primeira adição.
            first = next((i for i in group if i["pending"]), None)
            if not first:
                continue
            initial = next(e["intent"] for e in sim._account_events(events) if e.get("plan") and
                           e["intent"]["grid_id"] == gid and e["intent"]["intent_id"] != gid)
            origin = root["chart"].get("grid_basis", event["command"]["level"])
            stride = abs(initial["chart"]["level"] - origin)
            offset = first["chart"].get("grid_offset", -sign*stride)
            anchor = first["chart"]["level"] - offset
            shift = gradients.shift(sign, price, anchor, stride) if stride and (price-anchor)*sign >= stride else 0
            # A mesma transição de UGShift/UGProtect. Um trailing já ativo só
            # permite deslocamento se o novo stop continuar aquém da marca.
            new = root["protection"]["stop"] + shift
            if shift and (price - new) * sign > 0:
                for i in group:
                    move(i, "stop", new, "Reancoragem por ATR")


def _settle(db, events, parent, now, quote):
    price = quote["bid"]
    sim._protect_positions(db, events, parent, now, price)
    # Uma saída do conjunto retira as adições ainda sem fill antes de um eventual salto.
    def retire():
        items, _, _ = sim._snapshot(events)
        done = {i["grid_id"] for i in items.values() if i.get("grid_id") and (
            i["filled"] > i["open"] or (i["intent_id"] == i["grid_id"] and not (i["pending"] or i["open"])))}
        for i in items.values():
            link = i.get("chart", {}).get("after_fill")
            inactive = link and not items[link]["pending"] and not items[link]["open"]
            if (inactive or i.get("grid_id") in done) and i["pending"]:
                child = dict(action="cancel", scope=i["scope"], intent_id=i["intent_id"],
                             request_id=str(uuid.uuid4()), expected_seq=len(events))
                sim._append(db, events, child, now, parent=parent["request_id"], trigger="fim da grade")
    retire()
    chart_orders.advance(db, events, parent, now, price)
    from .market_basket import synchronize, protect
    synchronize(db, events, parent, now)
    sim._protect_positions(db, events, parent, now, price)
    retire()
    if parent["action"] == "chart.quote":
        _react(db, events, parent, now, quote)
        protect(db, events, parent, now, quote)
        sim._protect_positions(db, events, parent, now, price)
        retire()


def _presets(db):
    return [json.loads(row[0]) for row in db.execute("SELECT payload FROM exit_presets ORDER BY rowid")]


def _save_preset(db, p):
    fields = {"scope", "name", "version", "method", "parameter", "stop", "target", "parts"}
    check(isinstance(p, dict) and set(p) == fields and p["scope"] in sim.PORTFOLIOS
          and isinstance(p["name"], str) and 1 <= len(p["name"]) <= 40
          and p["name"].isprintable() and p["name"] == p["name"].strip()
          and isinstance(p["method"], str) and p["method"] in chart_orders.POLICIES
          and type(p["version"]) is int and 1 <= p["version"] <= 2**53 - 1
          and type(p["parameter"]) is int and 1 <= p["parameter"] <= 60
          and all(type(p[k]) is int and 0 <= p[k] <= 10**6 for k in ("stop", "target"))
          and isinstance(p["parts"], str) and len(p["parts"]) <= 128,
          "Confira os campos da pré-configuração.")
    check(p["method"] != "alvo_r" or p["stop"], "Informe o stop para calcular o alvo em R.")
    if p["parts"]:
        parts = _parts(p["parts"])
        check(len(parts) <= 5 and sum(t[0] for t in parts) == 100
              and all(0 < t[0] <= 100 and 0 < t[1] <= 10**6 and 0 <= t[2] <= 10**6 for t in parts)
              and all(a[1] < b[1] for a, b in zip(parts, parts[1:]))
              and (all(t[2] for t in parts) or (not any(t[2] for t in parts) and
                                                   (p["stop"] or p["method"] == "signal_guard"))),
              "Confira percentuais, alvos crescentes e stop comum ou individual das parciais.")
    versions = [s for s in _presets(db) if (s["scope"], s["name"]) == (p["scope"], p["name"])]
    if p in versions:
        return
    check(p["version"] == len(versions) + 1, "Revisão de saída alterada. Releia a carteira.")
    db.execute("INSERT INTO exit_presets VALUES (?, ?, ?, ?)",
               (p["scope"], p["name"], p["version"], json.dumps(p)))


def _parts(text):
    result = []
    for part in text.split(","):
        m = re.fullmatch(r"([1-9][0-9]*)@([1-9][0-9]*)(?:/([1-9][0-9]*))?", part.strip())
        check(m, "Use percentual@alvo ou percentual@alvo/stop.")
        result.append(tuple(map(int, m.groups("0"))))
    return result


def _verify_preset(db, command, ref):
    check(command["action"] == "chart.place" and isinstance(ref, dict) and set(ref) == {"name", "version"}
          and type(ref["version"]) is int, "Revisão de saída inválida.")
    p = next((s for s in _presets(db) if s["scope"] == command["scope"]
              and s["name"] == ref["name"] and s["version"] == ref["version"]), None)
    check(p, "Saída ausente nesta carteira.")
    price = command["limit_price"] if command["kind"] == "stop_limit" else command["level"]
    check(sim.valid_price(price), "Confira a referência de preço.")
    sign = 1 if command["side"] == "compra" else -1
    stop = price - sign * p["stop"] if p["stop"] and p["method"] != "signal_guard" else None
    target = price + sign * p["target"] if p["target"] and p["method"] != "alvo_r" else None
    targets = None
    if p["parts"]:
        target, targets = None, []
        for percent, gain, loss in _parts(p["parts"]):
            row = dict(percent=percent, price=price + sign * gain)
            if loss:
                stop = None
                row["stop"] = price - sign * loss
            targets.append(row)
    check((command["method"], command["parameter"], command["stop"], command["target"], command.get("targets"))
          == (p["method"], p["parameter"], stop, target, targets), "Saídas divergentes da revisão selecionada.")


def _manage_wallet(db, events, command, quote, now):
    """Cancela antes de liquidar. Todas as pernas e o recibo são atômicos."""
    scope, action = command["scope"], command["action"]
    state = sim._result(events)
    check(state["reconciled"], "Confira a execução incerta antes de alterar a carteira.")
    rows = [i for i in state["intents"] if i["scope"] == scope]
    pending = [i for i in rows if i["pending"]]
    opened = [i for i in rows if i["open"]]
    closing = action != "chart.cancel_all"
    check(pending or (closing and opened), "Nenhum saldo elegível nesta carteira SIM.")

    def append(operation, uid, **fields):
        child = dict(request_id=str(uuid.uuid4()), scope=scope, expected_seq=len(events),
                     action=operation, intent_id=uid, **fields)
        sim._validate(child)
        sim._append(db, events, child, now, parent=command["request_id"])
        return child

    if action == "chart.reverse":
        check(opened and len({i["side"] for i in opened}) == 1 and not pending and
              not any(i.get("grid_id") for i in opened),
              "Para inverter, cancele as pendências e mantenha posições de um único lado sem grade.")
        stop, target = command["stop_ticks"], command["target_ticks"]
        check(type(stop) is int and type(target) is int and 0 < stop <= 10**6 and 0 < target <= 10**6
              and stop > quote["ask"] - quote["bid"], "Confira stop, spread e alvo da inversão.")
    for item in pending:
        append("cancel", item["intent_id"])
    if closing:
        for item in opened:
            append("chart.close", item["intent_id"], volume=item["open"])
    if action == "chart.reverse":
        sign = -1 if opened[0]["side"] == "compra" else 1
        price = quote["ask" if sign == 1 else "bid"]
        volume = sum(i["open"] for i in opened)
        uid = str(uuid.uuid4())
        entry = append("chart.place", uid, side="compra" if sign == 1 else "venda", level=price,
                       kind="market", limit_price=None, validity="gtc", volume=volume,
                       account_mode=opened[0]["chart"]["account_mode"], method="ponto_fixo", parameter=1,
                       stop=price-sign*stop, target=price+sign*target)
        # A inversão não é um tick. Não antecipar expirações ou proteções
        # de outra carteira ao preencher a entrada recém-criada.
        chart_orders.advance(db, events, entry, now, price, only_intent=uid)
        check(sim._snapshot(events)[0][uid]["open"] == volume,
              "Inversão recusada. A posição anterior foi preservada.")
    sim._append(db, events, command, now, affected=len(pending)+(len(opened) if closing else 0))


def _apply(db, events, data, quote, now):
    command = data["command"]
    sim._validate(command)
    check(command["action"] in ALLOWED, "O gráfico não aceita cotações ou execução informadas pelo cliente.")
    if command["action"] != "chart.place":
        check("grid" not in data and "preset" not in data, "O plano só se aplica a uma entrada.")
    if "preset" in data:
        _verify_preset(db, command, data["preset"])
    previous = next((e for e in events if e["command"]["request_id"] == command["request_id"]), None)
    if previous:
        same = previous["command"] == command and previous.get("plan") == data.get("grid")
        if command["action"] == "chart.place":
            same = same and previous["intent"].get("exit_preset") == data.get("preset")
        check(same, "Pedido reutilizado.")
        return
    check(command["expected_seq"] == len(events), "O mercado ou a posição mudou. Confira a nova revisão.")
    if command["action"] in sim.MARKET_GROUP:
        return _manage_wallet(db, events, command, quote, now)
    old = sim._snapshot(events)[0].get(command["intent_id"])
    check(not old or not old.get("grid_id") or command["action"] in ("cancel", "chart.close"),
          "O plano controla os níveis. Cancele as pendências ou encerre o conjunto.")
    if old and old.get("grid_id") and old["open"]:
        check(command.get("volume") == old["open"], "Confirme todo o volume da perna para fechar o conjunto.")
    plan = _plan(command, data.get("grid"), quote)
    # Dependências e reservas passam pelo diário mesmo quando a raiz é pendente.
    for n, leg in enumerate(plan):
        if n:
            leg["expected_seq"] = len(events)
        sim._append(db, events, leg, now, parent=command["request_id"] if n else None,
                    exit_preset=data.get("preset"), grid=(command["intent_id"], data["grid"]) if len(plan) > 1 else None)
    if old and old.get("grid_id") and command["action"] == "chart.close":
        for item in sim._snapshot(events)[0].values():
            if item.get("grid_id") == old["grid_id"] and item["open"]:
                child = dict(command, expected_seq=len(events), request_id=str(uuid.uuid4()),
                             intent_id=item["intent_id"], volume=item["open"])
                sim._append(db, events, child, now, parent=command["request_id"])
    if command["action"] in ("chart.close", "cancel") or command.get("kind") == "market":
        _settle(db, events, command, now, quote)


def _cash(db, data, trade):
    from .harmonic_replay import _advance, _arm
    op = data["op"]
    db.execute("CREATE TABLE IF NOT EXISTS cash_grid(id INTEGER PRIMARY KEY, payload TEXT)")
    row = db.execute("SELECT payload FROM cash_grid ORDER BY id DESC LIMIT 1").fetchone()
    if trade is None:
        check(not row, "Contrato B3 sem confirmação. Estoque SIM preservado.")
        return None
    state = json.loads(row[0]) if row else None
    if not state and not trade:
        return {"waiting": True}
    if op in ("cash_arm", "cash_exit"):
        check(type(data["revision"]) is int and state and state["seq"] == data["revision"],
              "Revise a grade harmônica antes de confirmar.")
    if op == "cash_exit":
        check(state["orders"] and not state.get("liquidate"), "Sem grade para liquidar.")
        state["liquidate"] = True
        for order in state["orders"]:
            order.update(remaining=0, closing=True)
        # Nenhuma saída no negócio anterior à confirmação.
        state["after"] = max(state["stamp"], (trade or {}).get("stamp", 0))
    elif op == "cash_arm":
        check(trade and trade["stamp"] == state["stamp"] and trade["price"] == state["price"],
              "Negócio mudou. Releia antes de armar.")
        check(not state["shares"] and not any(o["remaining"] for o in state["orders"]), "Grade já ativa.")
        plan = data["cash_plan"]
        check(isinstance(plan, dict) and set(plan) == {"cash", "low", "levels", "fee", "sell"},
              "Confira as parcelas e a saída.")
        state.update(orders=[], fills=[], liquidate=False)
        _arm(state, plan)
    elif op != "sync" or not trade or (state and trade["stamp"] <= max(state["stamp"], state.get("after", 0))):
        return state
    else:
        stamp = trade["stamp"]
        if not state:
            state = dict(orders=[], fills=[], cursor=0, shares=0, equity=0, cash=0, seq=0)
        if state["orders"] and (state["shares"] or any(o["remaining"] for o in state["orders"])):
            check(stamp // sim.DAY_MS == state["stamp"] // sim.DAY_MS,
                  "Mudança de pregão. Confira eventos societários e estoque antes de retomar.")
        state["stamp"] = stamp
        _advance(state, [(state["cursor"] + 1, stamp, None, trade["price"], trade["size"])])
    state["seq"] += 1
    db.execute("INSERT INTO cash_grid VALUES(?,?)", (state["seq"], json.dumps(state)))
    return state


def _wallets(state):
    """Um resumo por carteira, com saldo e custo na mesma unidade do diário."""
    positions = {i["intent_id"]: i for i in state["intents"]}
    rows = sim._portfolios(positions, state["deals"], state["risk_day"], state["reconciled"])
    for row in rows:
        own = [i for i in positions.values() if i["scope"] == row["scope"]]
        row["pending"] = sum(i["pending"] for i in own)
        row["open"] = sum(i["open"] for i in own)
        row["sides"] = []
        for side in ("compra", "venda"):
            opened = [i for i in own if i["side"] == side and i["open"]]
            volume = sum(i["open"] for i in opened)
            if volume:
                average = sum(i["entry_price"] * i["open"] for i in opened) / volume
                row["sides"].append(dict(side=side, volume=volume, average=average))
    return rows


def _prior_quote(events):
    return next((e["command"]["quote"] for e in reversed(events) if e["state"] == "COTACAO"), None)


def chart_studies(ctx, body):
    """Recalcula no registro de Operar somente barras fechadas no cursor desta mesa."""
    import pandas as pd

    fields = {"source", "symbol", "timeframe", "book", "cursor", "indicators"}
    history_count = None
    if isinstance(body, dict) and "count" in body:
        history_count = body["count"]
        check(body.get("source") == "terminal" and type(history_count) is int and 10 <= history_count <= 5000,
              "A janela de consulta exige o terminal e de 10 a 5.000 barras.")
        fields.add("count")
    check(isinstance(body, dict) and set(body) == fields and body["source"] in ("base", "terminal", "treino") and
          isinstance(body["symbol"], str) and 0 < len(body["symbol"]) <= 64 and body["symbol"].isprintable() and
          isinstance(body["timeframe"], str) and body["timeframe"] in timeframes.Timeframe.__members__ and
          isinstance(body["book"], str) and type(body["cursor"]) is int and
          isinstance(body["indicators"], list) and len(body["indicators"]) <= 256 and
          (history_count is not None or len(body["indicators"]) > 0) and
          all(isinstance(k, str) and 0 < len(k) <= 100 for k in body["indicators"]),
          "Confira a série e os indicadores da mesa.")
    tf = timeframes.Timeframe[body["timeframe"]]
    source = body["source"]
    book, bars, frame, *_ = _source(ctx, body["symbol"], tf, source, history_count=history_count)
    check(book == body["book"], "Conta ou série alterada. Reabra o gráfico.")
    if source == "terminal":
        check(bars[-1]["time"] == body["cursor"], "A vela virou. Aguardando o novo fechamento.")
        end = len(bars)-1
        frame["time"] = pd.to_datetime(frame["time"], unit="s")
    else:
        # Nunca confiar no cursor enviado pela tela para revelar barras futuras.
        path = Path(ctx.config_path).resolve().with_name("market-sim-" + book + ".sqlite3")
        check(path.is_file() and not path.is_symlink(), "Inicie a reprodução para calcular os indicadores.")
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
            db.execute("BEGIN")
            prior = _prior_quote(sim._read_journal(db))
        check(prior and prior["book"] == book and prior["bar"]["time"] == body["cursor"],
              "O ponto da reprodução mudou. Confira os indicadores novamente.")
        end = prior["index"]+1
        check(0 < end <= len(bars) and bars[end-1] == prior["bar"], "Fechamento da reprodução divergente.")
    keys = list(dict.fromkeys(body["indicators"]))
    catalog = {i["id"]: i for i in ctx._chart_indicators()} if keys else {}
    check(all(k in catalog and catalog[k]["plot"] and not catalog[k].get("angular_output") for k in keys),
          "Use indicadores do registro de preço. A investigação de angulação fica na consulta.")
    times = [b["time"] for b in bars[:end]]
    studies = ctx._indicators(frame.iloc[:end].copy(), times, keys, symbol=body["symbol"],
                              timeframe=tf.name, source=source)
    result = dict(book=book, cursor=body["cursor"], last_open=times[-1], count=end, indicators=studies)
    if history_count:
        result["history"] = _display_bars(bars, frame)
    return result


def _recent_executions(events):
    """Usar a vela da observação que liquidou o negócio, inclusive na virada de fuso."""
    recent = deque(maxlen=50)
    bar = None
    for event in sim._account_events(events):
        if event["state"] == "COTACAO":
            bar = event["command"]["quote"]["bar"]["time"]
        if event["deal"]:
            recent.append(dict(event["deal"], bar_time=bar))
    return list(recent)


def _session(db, events, data, market):
    book, bars, frame, step, bid, ask, stamp, offset, trade = market
    op, source = data["op"], data["source"]
    prior = _prior_quote(events)
    if source in ("base", "treino"):
        first = b3_training.HISTORY if source == "treino" else max(16, len(bars) - 30)
        index = prior["index"] if prior else first-1
        if op == "next":
            check(prior and data.get("seq") == len(events) and index + 1 < len(bars),
                  "Fim da reprodução ou revisão alterada.")
            index += 1
        bid = ask = _ticks(bars[index]["close"], step)
        stamp = bars[index]["time"] * 1000
        if source == "treino":
            ask += 1
            stamp += 59_999
    else:
        _fresh(stamp)
        check(op != "next", "Avanço manual exclusivo da base.")
        index = len(bars) - 1
        if prior:
            check(stamp >= prior["stamp"], "Cotação anterior à última observação.")
    # ATR de barras fechadas. Só a sincronização da mesma vela pode usar o
    # valor já conferido no diário. Toda ação relê a janela completa.
    if frame is None:
        atr_ticks, index = prior["atr"], prior["index"]
        bar = bars[-1]
    else:
        atr = indicators.atr(frame.iloc[:index], 14).iloc[-1]
        atr_ticks = math.ceil(round(float(atr) / step, 8)) if math.isfinite(atr) else 0
        bar = bars[index]
    quote = dict(book=book, symbol=data["symbol"], timeframe=data["timeframe"], source=source, index=index,
                 bar=bar, bid=bid, ask=ask, stamp=stamp, step=step, atr=atr_ticks)
    if source == "terminal":
        tf = timeframes.Timeframe[data["timeframe"]]
        quote["server_stamp"] = stamp + offset
        quote["duration"] = _duration(tf, bar["time"])
    changed = not prior or any(quote[k] != prior[k] for k in ("bid", "ask", "bar", "index", "atr"))
    now = stamp if source in ("base", "treino") else time.time_ns() // 1_000_000
    check(not events or now >= events[-1]["time_msc"], "Relógio anterior ao último registro.")
    # Uma mesa sem exposição só acompanha preços. Não acrescentar milhares
    # de marcas ociosas ao diário de quem está preparando uma primeira ordem.
    # A revisão é uma dica de leitura, nunca autoriza pular uma liquidação.
    following = (data.get("follow_seq") == len(events) and frame is None and trade is None and
                 prior is not None and now // sim.DAY_MS == events[-1]["time_msc"] // sim.DAY_MS)
    if following:
        items, _, halted = sim._snapshot(events)
        if not halted and not any(i["open"] or i["pending"] or i["state"] == "INCERTA" for i in items.values()):
            _cash(db, data, trade)  # também recusa estoque B3 que perdeu a fonte
            return dict(observation=True, book=book, quote=dict(quote, spread=ask-bid), seq=len(events),
                        presets=_presets(db))
    if op in ("preview", "confirm"):
        check(prior and not changed, "Cotação alterada. Atualize o gráfico e confira novamente.")
    token = sim.MARKET.set(quote)
    try:
        start = len(events)
        if changed:
            parent = dict(action="chart.quote", expected_seq=start, scope=sim.SCOPE, request_id=str(uuid.uuid4()),
                          price=bid, quote=quote)
            sim._append(db, events, parent, now)
            _settle(db, events, parent, now, quote)
        if op == "save_exit":
            _save_preset(db, data["preset"])
        if op in ("preview", "confirm"):
            _apply(db, events, data, quote, now)
        cash = _cash(db, data, trade) if source == "terminal" else None
        check(op not in ("cash_arm", "cash_exit") or cash, "Harmônico exige ação à vista B3 elegível.")
        # Na mesma revisão de partida, sem ações nem movimentos de ordem,
        # a tela fechada de recibos não precisa serializar o dossiê inteiro.
        passive = following and not cash and len(events) == start + int(changed)
        state = sim._result(events, defer_digest=passive)
        for i in state["intents"]:
            if i.get("grid_id"):
                i["plan"] = next(e["plan"] for e in sim._account_events(events) if e.get("plan") and
                                 e["intent"]["intent_id"] == i["grid_id"])
        risk = state["reserved"] + state["exposure"]
        bands = {}
        if source in ("base", "treino"):
            from ..analytics.harmonic_bands import preview
            # Usar só o histórico disponível quando a reprodução começou.
            prices = [_ticks(bar["close"], step) for bar in bars[:first]]
            for count in (3, 5, 8, 12):
                try:
                    bands[str(count)] = preview(prices, count)
                except ValueError:
                    continue  # A precisão observada é insuficiente para separar todos os níveis.
        return dict(book=book, presets=_presets(db), quote=quote, seq=len(events), intents=state["intents"],
                    spread=ask-bid, wallets=_wallets(state), daily_loss=state["daily_loss"],
                    risk_limit=sim.LIMIT, risk_pct=risk * 100 / sim.CAPITAL,
                    harmonic=bands, cash=cash,
                    reserved_plan=risk, available=state["remaining"], realized=state["realized"],
                    floating=state["floating"], net=state["performance"]["summary"].get("net"),
                    deals=_recent_executions(events), digest=state["digest"], net_position=state.get("net_position"),
                    history=[] if data.get("compact") else _display_bars(bars[:index + 1], frame),
                    remaining=0 if source == "terminal" else len(bars) - index - 1,
                    events=[dict(seq=e["seq"], state=e["state"], action=e["command"]["action"],
                                 trigger=e.get("trigger")) for e in events[-12:]])
    finally:
        sim.MARKET.reset(token)


def _begin(db):
    db.execute("BEGIN IMMEDIATE")
    db.execute("CREATE TABLE IF NOT EXISTS journal(seq INTEGER PRIMARY KEY, request_id TEXT UNIQUE, payload TEXT NOT NULL)")
    db.execute("CREATE TABLE IF NOT EXISTS exit_presets(scope TEXT, name TEXT, version INTEGER, "
               "payload TEXT NOT NULL, PRIMARY KEY(scope, name, version))")


def _file_revision(path):
    check(not path.is_symlink(), "Diário de SIM inválido.")
    stat = path.stat()
    return path, stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns


class _Follow:
    """Uma janela verificada no cache da API. Só para acompanhar, nunca para uma ação."""

    def __init__(self):
        self.lock = threading.Lock()
        self.db = self.events = self.file = self.version = None

    def discard(self):
        if self.db is not None:
            self.close()
        self.db = self.events = self.file = self.version = None

    @contextmanager
    def transaction(self, path):
        # Comparar data_version apenas na MESMA conexão, depois de excluir
        # escritores. Edição por outra janela invalida a sequência inteira.
        with self.lock:
            retain = False
            try:
                if self.db is not None and (not path.is_file() or self.file != _file_revision(path)):
                    self.discard()
                if self.db is None:
                    self.db = sqlite3.connect(path, check_same_thread=False)
                    self.close = weakref.finalize(self, self.db.close)
                db = self.db
                with db:
                    _begin(db)
                    version = db.execute("PRAGMA data_version").fetchone()
                    if self.events is None or version is None or version != self.version:
                        self.events = sim._MarketJournal(sim._read_journal(db, migrate=True))
                    start, changes = len(self.events), db.total_changes
                    yield db, self.events
                    # Cada evento é uma inserção e seu selo. Conferir o que
                    # realmente entrou antes de reaproveitar o índice.
                    delta = len(self.events) - start
                    check(db.total_changes - changes == 2 * delta and
                          sim._read_journal(db, after=start) == self.events[start:],
                          "Divergência ao gravar o diário simulado.")
                self.file, self.version = _file_revision(path), version
                retain = len(self.events) <= 16384 and self.file[3] <= 24 * 1024**2
            finally:
                if not retain:
                    self.discard()


@contextmanager
def _journal(ctx, path, follow):
    if follow and hasattr(ctx, "cached"):
        with ctx.cached("market.follow", 60, _Follow).transaction(path) as pair:
            yield pair
    else:
        with closing(sqlite3.connect(path)) as db, db:
            _begin(db)
            yield db, sim._read_journal(db, migrate=True)


def market_session(ctx, data):
    if isinstance(data, dict) and data.get("source") == "treino":
        check(data.get("op") in ("sync", "next", "preview", "confirm", "save_exit"),
              "Ação indisponível no treino B3.")
    check(isinstance(data, dict), "Informe uma ação de SIM.")
    study = data.get("op") == "study_preview"
    if study:
        check(isinstance(data.get("grid"), dict) and isinstance(data.get("command"), dict)
              and data["command"].get("action") == "chart.place",
              "Escolha uma nova grade para preparar o rascunho.")
        data = dict(data, op="preview")
    op = data.get("op")
    check(op in ("sync", "next", "preview", "confirm", "save_exit", "cash_arm", "cash_exit"), "Ação indisponível.")
    fields = {"op", "source", "symbol", "timeframe", "book"}
    if op == "next":
        fields.add("seq")
    if op in ("preview", "confirm"):
        fields.add("command")
        if "grid" in data:
            fields.add("grid")
    if op in ("cash_arm", "cash_exit"):
        fields.add("revision")
        if op == "cash_arm":
            fields.add("cash_plan")
    if op == "save_exit" or (op in ("preview", "confirm") and "preset" in data):
        fields.add("preset")
    if op == "sync" and "book" not in data:
        fields.remove("book")
    elif op == "sync" and data.get("source") == "terminal" and data.get("compact") is True:
        fields.add("compact")
        if "follow_seq" in data:
            check(type(data["follow_seq"]) is int and 0 < data["follow_seq"] <= 2**53-1,
                  "Revisão inválida para acompanhar a cotação.")
            fields.add("follow_seq")
    check(set(data) == fields and data["source"] in ("terminal", "base", "treino") and
          isinstance(data["symbol"], str) and 0 < len(data["symbol"]) <= 64 and
          isinstance(data["timeframe"], str) and data["timeframe"] in timeframes.Timeframe.__members__,
          "Contexto inválido. Preços são obtidos apenas da fonte.")
    tf = timeframes.Timeframe[data["timeframe"]]
    market = _source(ctx, data["symbol"], tf, data["source"], compact=data.get("compact", False))
    book = market[0]
    check(data.get("book", book) == book, "Conta, contrato ou série alterada. Reabra o gráfico.")
    path = Path(ctx.config_path).resolve().with_name("market-sim-" + book + ".sqlite3")
    check(not path.is_symlink(), "Diário de SIM inválido.")
    # Estoque harmônico tem seu próprio registro de negócios. O índice
    # incremental atende exclusivamente ao seguidor de cotações do diário.
    follow = "follow_seq" in data and market[-1] is None
    with _journal(ctx, path, follow) as (db, events):
        if data.get("compact"):
            if not isinstance(events, sim._MarketJournal):
                events = sim._MarketJournal(events)
            prior = _prior_quote(events)
            if not prior or prior["book"] != book or prior["bar"]["time"] != market[1][-1]["time"]:
                market = _source(ctx, data["symbol"], tf, data["source"])
                check(market[0] == book, "Conta ou contrato alterado na virada da vela.")
        result = _session(db, events, data, market)
        if data["source"] == "treino":
            result["training"] = b3_training.snapshot(result["quote"])
            b3_training.project_brl(result)
        if follow:
            result = deepcopy(result)
        if data["source"] == "terminal" and op != "sync":
            _fresh(result["quote"]["stamp"])
        if op == "preview":
            db.rollback()
        if study:
            from .market_study import draft
            return draft(data, result, ctx.db.get_symbol_spec(data["symbol"]))
        return result
