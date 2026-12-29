"""Observações de mercado para o diário fictício do Plus. Sem transporte de ordens."""
from __future__ import annotations

import json
import math
import re
import sqlite3
import time
import uuid
from contextlib import closing
from decimal import Decimal
from pathlib import Path

from mt5_extracao import timeframes
from mt5_extracao.composition import ultra_gradients as gradients
from mt5_extracao.strategies import indicators
from . import chart_orders, simulation as sim

check = chart_orders._check
ALLOWED = {"chart.place", "chart.move", "chart.resize", "chart.close", "cancel"}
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


def _source(ctx, symbol, tf, source):
    import pandas as pd

    offset, trade = 0, None
    if source == "terminal":
        observed = ctx.gateway.chart_observation(symbol, tf.mt5)
        check(observed, "Cotação indisponível. Confira o terminal e a identidade da fonte.")
        owner, tick, step, raw = observed
        check(isinstance(step, (float, int)) and math.isfinite(step) and step > 0, "Tick do contrato indisponível.")
        frame = pd.DataFrame(raw)
        server_stamp = int(tick.time_msc)
        offset = _offset_ms(ctx, owner)
        stamp = server_stamp - offset
        _fresh(stamp)
        bid, ask = _ticks(tick.bid, step), _ticks(tick.ask, step)
        check(bid <= ask, "Bid e ask divergentes.")
        revision = sim._digest(owner)
        if re.fullmatch("[A-Z]{4}[3456]", symbol) and hasattr(ctx.gateway, "cash_contract"):
            if ctx.gateway.cash_contract(symbol, owner):
                # LAST e negócio efetivo. Mudança de bid/ask não reaproveita volume anterior.
                if (int(getattr(tick, "flags", 0)) & 8 and getattr(tick, "last", 0) > 0
                        and 0 < getattr(tick, "volume_real", 0) <= 10**9):
                    trade = dict(price=_ticks(tick.last, .01), size=int(tick.volume_real), stamp=server_stamp)
                else:
                    trade = {}
        times = [int(t) for t in frame.time]
        check(times and times[-1] * 1000 <= server_stamp < (times[-1] + _duration(tf, times[-1])) * 1000,
              "Cotação fora da barra do terminal. Recarregue a fonte.")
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
        bid = ask = stamp = revision = None
    check(len(times) >= 18 and all(b > a for a, b in zip(times, times[1:])), "Histórico insuficiente ou fora de ordem.")
    bars = []
    for t, row in zip(times, frame.itertuples()):
        o, h, low, c = [float(x) for x in (row.open, row.high, row.low, row.close)]
        check(all(math.isfinite(p) for p in (o, h, low, c)) and 0 < low <= min(o, c) <= max(o, c) <= h,
              "Barra sem preços consistentes.")
        bars.append(dict(time=t, open=o, high=h, low=low, close=c))
    key = sim._digest([symbol, tf.name, source, step, revision or sim._digest(bars)])
    return key, bars, frame, step, bid, ask, stamp, offset, trade


def _plan(command, grid, quote):
    """Plano congelado antes do primeiro fill. Grades permanecem em re-simulação."""
    if grid is None:
        return [command]
    check(quote["source"] in ("base", "terminal"), "Fonte de simulação desconhecida.")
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
    for event in list(events):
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
            first_fill = next(e["intent"] for e in events if e.get("intent") and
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
            initial = next(e["intent"] for e in events if e.get("plan") and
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


def _apply(db, events, data, quote, now):
    command = data["command"]
    sim._validate(command)
    check(command["action"] in ALLOWED, "O gráfico não aceita cotações ou execução informadas pelo cliente.")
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


def _session(db, events, data, market):
    book, bars, frame, step, bid, ask, stamp, offset, trade = market
    op, source = data["op"], data["source"]
    previous = next((e for e in reversed(events) if e["state"] == "COTACAO"), None)
    prior = previous["command"]["quote"] if previous else None
    if source == "base":
        index = prior["index"] if prior else max(15, len(bars) - 31)
        if op == "next":
            check(prior and data.get("seq") == len(events) and index + 1 < len(bars),
                  "Fim da reprodução ou revisão alterada.")
            index += 1
        bid = ask = _ticks(bars[index]["close"], step)
        stamp = bars[index]["time"] * 1000
    else:
        _fresh(stamp)
        check(op != "next", "Avanço manual exclusivo da base.")
        index = len(bars) - 1
        if prior:
            check(stamp >= prior["stamp"], "Cotação anterior à última observação.")
    # O valor do ATR é sempre anterior à barra selecionada.
    atr = indicators.atr(frame.iloc[:index], 14).iloc[-1]
    quote = dict(book=book, symbol=data["symbol"], timeframe=data["timeframe"], source=source, index=index,
                 bar=bars[index], bid=bid, ask=ask, stamp=stamp, step=step,
                 atr=math.ceil(round(float(atr) / step, 8)) if math.isfinite(atr) else 0)
    if source == "terminal":
        tf = timeframes.Timeframe[data["timeframe"]]
        quote["server_stamp"] = stamp + offset
        quote["duration"] = _duration(tf, bars[index]["time"])
    changed = not prior or any(quote[k] != prior[k] for k in ("bid", "ask", "bar", "index"))
    now = stamp if source == "base" else time.time_ns() // 1_000_000
    check(not events or now >= events[-1]["time_msc"], "Relógio anterior ao último registro.")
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
        state = sim._result(events)
        for i in state["intents"]:
            if i.get("grid_id"):
                i["plan"] = next(e["plan"] for e in events if e.get("plan") and
                                 e["intent"]["intent_id"] == i["grid_id"])
        risk = state["reserved"] + state["exposure"]
        bands = {}
        if source == "base":
            from ..analytics.harmonic_bands import preview
            # Usar só o histórico disponível quando a reprodução começou.
            prices = [_ticks(bar["close"], step) for bar in bars[:max(16, len(bars) - 30)]]
            for count in (3, 5, 8, 12):
                try:
                    bands[str(count)] = preview(prices, count)
                except ValueError:
                    continue  # A precisão observada é insuficiente para separar todos os níveis.
        return dict(book=book, presets=_presets(db), quote=quote, seq=len(events), intents=state["intents"],
                    harmonic=bands, cash=cash,
                    reserved_plan=risk, available=state["remaining"], realized=state["realized"],
                    floating=state["floating"], net=state["performance"]["summary"].get("net"),
                    deals=state["deals"][-50:], digest=state["digest"], net_position=state.get("net_position"),
                    history=bars[:index + 1], remaining=len(bars) - index - 1,
                    events=[dict(seq=e["seq"], state=e["state"], action=e["command"]["action"],
                                 trigger=e.get("trigger")) for e in events[-12:]])
    finally:
        sim.MARKET.reset(token)


def market_session(ctx, data):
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
    check(set(data) == fields and data["source"] in ("terminal", "base") and
          isinstance(data["symbol"], str) and 0 < len(data["symbol"]) <= 64 and
          isinstance(data["timeframe"], str) and data["timeframe"] in timeframes.Timeframe.__members__,
          "Contexto inválido. Preços são obtidos apenas da fonte.")
    tf = timeframes.Timeframe[data["timeframe"]]
    market = _source(ctx, data["symbol"], tf, data["source"])
    book = market[0]
    check(data.get("book", book) == book, "Conta, contrato ou série alterada. Reabra o gráfico.")
    path = Path(ctx.config_path).resolve().with_name("market-sim-" + book + ".sqlite3")
    check(not path.is_symlink(), "Diário de SIM inválido.")
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        db.execute("CREATE TABLE IF NOT EXISTS journal(seq INTEGER PRIMARY KEY, request_id TEXT UNIQUE, payload TEXT NOT NULL)")
        db.execute("CREATE TABLE IF NOT EXISTS exit_presets(scope TEXT, name TEXT, version INTEGER, "
                   "payload TEXT NOT NULL, PRIMARY KEY(scope, name, version))")
        events = sim._read_journal(db, migrate=True)
        result = _session(db, events, data, market)
        if data["source"] == "terminal" and op != "sync":
            _fresh(result["quote"]["stamp"])
        if op == "preview":
            db.rollback()
        if study:
            from .market_study import draft
            return draft(data, result, ctx.db.get_symbol_spec(data["symbol"]))
        return result
