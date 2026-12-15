"""Observações de mercado para o diário fictício do Plus. Sem transporte de ordens."""
from __future__ import annotations

import math
import sqlite3
import time
import uuid
from contextlib import closing
from decimal import Decimal
from pathlib import Path

from mt5_extracao import timeframes
from mt5_extracao.strategies import indicators
from . import chart_orders, simulation as sim

check = chart_orders._check
ALLOWED = {"chart.place", "chart.move", "chart.resize", "chart.close", "cancel"}
MAX_AGE_MS = 10_000


def _ticks(value, step):
    n = Decimal(str(value)) / Decimal(str(step))
    check(n.is_finite() and 0 < n <= 10**12 and abs(n - round(n)) < Decimal("0.00001"),
          "Preço incompatível com o incremento de preço da fonte.")
    return int(round(n))


def _source(ctx, symbol, tf, source):
    import pandas as pd

    if source == "terminal":
        observed = ctx.gateway.chart_observation(symbol, tf.mt5)
        check(observed, "Cotação indisponível. Confira o terminal e a identidade da fonte.")
        owner, tick, step, raw = observed
        check(isinstance(step, (float, int)) and math.isfinite(step) and step > 0, "Tick do contrato indisponível.")
        frame = pd.DataFrame(raw)
        stamp = int(tick.time_msc)
        check(-1000 <= time.time_ns() // 1_000_000 - stamp <= MAX_AGE_MS, "Cotação vencida ou relógio divergente.")
        bid, ask = _ticks(tick.bid, step), _ticks(tick.ask, step)
        check(bid <= ask, "Bid e ask divergentes.")
        revision = sim._digest(owner)
        times = [int(t) for t in frame.time]
        check(times and times[-1] * 1000 <= stamp < (times[-1] + tf.minutes * 60) * 1000,
              "Cotação fora da barra do terminal. Recarregue a fonte.")
    else:
        frame, _ = ctx.bars(symbol, tf.name, 180, "base")
        times = [int(t.value // 10**9) for t in frame.time]
        # A precisão dos fechamentos não certifica tick, lote ou moeda da corretora.
        # O SQLite pode devolver 1.0883099999999999 em vez de 1.08831. Descartar
        # apenas ruído de até duas unidades do último bit, sem olhar os preços futuros.
        past = frame.close.iloc[:max(16, len(frame) - 30)]
        decimals = next((n for n in range(11) if all(
            abs(float(p) - round(float(p), n)) <= 2 * math.ulp(float(p)) for p in past)), None)
        check(decimals is not None, "Precisão dos fechamentos indisponível.")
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
    return key, bars, frame, step, bid, ask, stamp


def _plan(command, grid, quote):
    """Plano congelado antes do primeiro fill. Grades permanecem em re-simulação."""
    if grid is None:
        return [command]
    from mt5_extracao.trade_analytics.execution.engine import ExitPolicy
    from mt5_extracao.trade_analytics.execution.modes import MODES

    check(quote["source"] == "base", "Grades exigem o ensaio de pesquisa sobre a base.")
    check(isinstance(grid, dict) and set(grid) == {"mode", "levels", "distance"}
          and grid["mode"] in ("gradiente_fixo", "gradiente_dinamico")
          and type(grid["levels"]) is int and 1 <= grid["levels"] <= 4
          and type(grid["distance"]) is int and 1 <= grid["distance"] <= 1000,
          "Confira o modo, de uma a quatro adições e o espaçamento da grade.")
    check(command["action"] == "chart.place" and command["kind"] == "market" and command["method"] == "ponto_fixo"
          and command["stop"] and command["target"] and "targets" not in command,
          "A grade exige entrada a mercado, stop e alvo comuns em preço.")
    check(command["volume"] * (1 + grid["levels"]) <= 5, "A grade ultrapassa cinco unidades de SIM.")
    mode = MODES[grid["mode"]]
    policy = mode.policy(ExitPolicy(), {"niveis": grid["levels"], "k_atr": grid["distance"],
                                        "espacamento_pontos": grid["distance"]})
    distance = int(policy.grid_spacing_points or (policy.grid_spacing_atr * quote["atr"]))
    check(distance > 0, "ATR anterior insuficiente para armar a grade.")
    direction = 1 if command["side"] == "compra" else -1
    return [command] + [dict(command, level=command["level"] - direction * distance * n,
                             intent_id=str(uuid.uuid4()), request_id=str(uuid.uuid4()), kind="limit")
                        for n in range(1, policy.grid_levels + 1)]


def _settle(db, events, parent, now, quote):
    price = quote["bid"]
    sim._protect_positions(db, events, parent, now, price)
    # Uma saída do conjunto retira as adições ainda sem fill antes de um eventual salto.
    def retire():
        items, _, _ = sim._snapshot(events)
        done = {i["grid_id"] for i in items.values() if i.get("grid_id") and i["filled"] and not i["open"]}
        for i in items.values():
            if i.get("grid_id") in done and i["pending"]:
                child = dict(action="cancel", scope=i["scope"], intent_id=i["intent_id"],
                             request_id=str(uuid.uuid4()), expected_seq=len(events))
                sim._append(db, events, child, now, parent=parent["request_id"], trigger="fim da grade")
    retire()
    chart_orders.advance(db, events, parent, now, price)
    sim._protect_positions(db, events, parent, now, price)
    retire()


def _apply(db, events, data, quote, now):
    command = data["command"]
    sim._validate(command)
    check(command["action"] in ALLOWED, "O gráfico não aceita cotações ou execução informadas pelo cliente.")
    previous = next((e for e in events if e["command"]["request_id"] == command["request_id"]), None)
    if previous:
        check(previous["command"] == command and previous.get("plan") == data.get("grid"), "Pedido reutilizado.")
        return
    check(command["expected_seq"] == len(events), "O mercado ou a posição mudou. Confira a nova revisão.")
    old = sim._snapshot(events)[0].get(command["intent_id"])
    check(not old or not old.get("grid_id") or command["action"] in ("cancel", "chart.close"),
          "A grade tem níveis congelados. Cancele as pendências ou encerre o conjunto.")
    if old and old.get("grid_id") and old["open"]:
        check(command.get("volume") == old["open"], "Confirme todo o volume da perna para fechar o conjunto.")
    plan = _plan(command, data.get("grid"), quote)
    for n, leg in enumerate(plan):
        if n:
            leg["expected_seq"] = len(events)
        sim._append(db, events, leg, now, parent=command["request_id"] if n else None,
                    grid=(command["intent_id"], data["grid"]) if len(plan) > 1 else None)
    if old and old.get("grid_id") and command["action"] == "chart.close":
        for item in sim._snapshot(events)[0].values():
            if item.get("grid_id") == old["grid_id"] and item["open"]:
                child = dict(command, expected_seq=len(events), request_id=str(uuid.uuid4()),
                             intent_id=item["intent_id"], volume=item["open"])
                sim._append(db, events, child, now, parent=command["request_id"])
    if command["action"] == "chart.close" or command.get("kind") == "market":
        _settle(db, events, command, now, quote)


def _session(db, events, data, market):
    book, bars, frame, step, bid, ask, stamp = market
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
        check(op != "next", "Avanço manual exclusivo da base.")
        index = len(bars) - 1
        if prior:
            check(stamp >= prior["stamp"], "Cotação anterior à última observação.")
    # O valor do ATR é sempre anterior à barra selecionada.
    atr = indicators.atr(frame.iloc[:index], 14).iloc[-1]
    quote = dict(book=book, symbol=data["symbol"], timeframe=data["timeframe"], source=source, index=index,
                 bar=bars[index], bid=bid, ask=ask, stamp=stamp, step=step,
                 atr=math.ceil(round(float(atr) / step, 8)) if math.isfinite(atr) else 0)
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
        if op in ("preview", "confirm"):
            _apply(db, events, data, quote, now)
        state = sim._result(events)
        for i in state["intents"]:
            if i.get("grid_id"):
                i["plan"] = next(e["plan"] for e in events if e.get("plan") and
                                 e["intent"]["intent_id"] == i["grid_id"])
        risk = state["reserved"] + state["exposure"]
        return dict(book=book, quote=quote, seq=len(events), intents=state["intents"],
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
    op = data.get("op")
    check(op in ("sync", "next", "preview", "confirm"), "Ação indisponível.")
    fields = {"op", "source", "symbol", "timeframe", "book"}
    if op == "next":
        fields.add("seq")
    if op in ("preview", "confirm"):
        fields.add("command")
        if "grid" in data:
            fields.add("grid")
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
        events = sim._read_journal(db, migrate=True)
        result = _session(db, events, data, market)
        if op == "preview":
            db.rollback()
        return result
