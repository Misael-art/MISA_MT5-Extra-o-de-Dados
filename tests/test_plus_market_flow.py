"""Leitura do MT5 com uma fonte sintética, sem pacote nativo nem autenticação."""
import json
import math
import threading
import time
from collections import namedtuple
from contextlib import contextmanager

import numpy as np
import pytest

from mt5_extracao import mt5_backend
from mt5_extracao.api import session, topics
from mt5_extracao.api.market_flow import MarketStream, MAX_TRADES, estimate, feed_id
from mt5_extracao.api.market_simulation import chart_studies, market_session
from mt5_extracao.api.simulation import SimulationError
from mt5_extracao.api.terminal import TerminalGateway
from tests.fakes import BookInfo, FakeMT5, TICKS_DTYPE
from tests.test_mt5_plus_chart_trading import _replay_context


PriceTick = namedtuple("PriceTick", "time_msc bid ask")
FeedInfo = namedtuple("FeedInfo", "name custom visible trade_tick_size digits description path "
                      "point trade_tick_value volume_min volume_step volume_max trade_contract_size "
                      "spread currency_profit trade_stops_level", defaults=[.01, 1., 1., 1., 5., 1., 2, "BRL", 0])
FeedAccount = namedtuple("FeedAccount", "server login trade_mode margin_mode currency balance margin_free",
                         defaults=["BRL", 10_000., 9_000.])
FeedTerminal = namedtuple("FeedTerminal", "connected name path")


class MarketFeed(FakeMT5):
    COPY_TICKS_TRADE = 1

    def __init__(self):
        super().__init__(symbols=("QA", "AUX"))
        self.bid = 12000
        self.ask = 12002
        self.age = 0
        self.disabled = False
        self.switch = False
        self.owner = 123456
        self.stamp = int(time.time() * 1000)
        self.contract = .01
        self.books = []
        self.offers = [BookInfo(1, 120.04, 5, 5.), BookInfo(1, 120.02, 6, 6.5),
                       BookInfo(1, 120.02, 2, 2.), BookInfo(2, 120., 4, 0.),
                       BookInfo(2, 119.98, 20, 20.), BookInfo(3, 0, 10, 10.)]
        self.trades = []
        self.windows = []
        self.counts = []
        self.running = False
        self.lot_specs = {}
        self.calcs = []

    def terminal_info(self):
        return FeedTerminal(**vars(super().terminal_info()))

    def account_info(self):
        return FeedAccount(server="Somente Teste", login=self.owner, trade_mode=0, margin_mode=2)

    def positions_get(self):
        return ()

    def orders_get(self):
        return ()

    def symbol_info(self, symbol):
        return FeedInfo(name=symbol, custom=False, visible=not self.disabled,
                        trade_tick_size=self.contract, digits=2, description="Teste", path="QA", **self.lot_specs)

    def order_calc_profit(self, action, symbol, volume, price, close):
        self.calcs.append((action, symbol, volume, price, close))
        return round((close-price)*(1 if action == 0 else -1)*volume, 6)

    def order_calc_margin(self, action, symbol, volume, price):
        self.calcs.append((action, symbol, volume, price))
        return round(volume*price/10, 6)

    def symbol_info_tick(self, symbol):
        if self.switch:
            self.owner += 1
        if self.running:
            self.stamp = int(time.time() * 1000)
        return PriceTick(time_msc=self.stamp - self.age, bid=self.bid/100, ask=self.ask/100)

    def copy_rates_from_pos(self, symbol, timeframe, start_pos, count):
        self.counts.append(count)
        end = (int(time.time() * 1000) if self.running else self.stamp) // 60000 * 60
        rows = self._rates(range(end - (count-1)*60, end + 1, 60))
        index = np.arange(1-count, 1)
        values = 120 + np.sin(index*.33)*.09 + index*.0008
        rows["open"], rows["close"] = values, values + np.cos(index*.6)*.045
        rows["close"][-1] = self.bid/100
        rows["high"] = np.maximum(rows["open"], rows["close"]) + .02
        rows["low"] = np.minimum(rows["open"], rows["close"]) - .02
        for field in ("open", "close", "low", "high"):
            rows[field] = np.round(rows[field], 2)
        return rows

    def market_book_add(self, symbol):
        self.books.append(("add", symbol))
        return True

    def market_book_get(self, symbol):
        self.books.append(("get", symbol))
        return self.offers

    def market_book_release(self, symbol):
        self.books.append(("release", symbol))
        return True

    def copy_ticks_from(self, symbol, start, count, flags):
        assert flags == self.COPY_TICKS_TRADE
        self.windows.append(start)
        return np.array([(t//1000, 120, 120.02, p, int(q), t, f, q)
                         for t, p, q, f in self.trades if t >= start*1000][:count], dtype=TICKS_DTYPE)


@contextmanager
def remote_feed(feed, *, legacy=False, restricted=False):
    rpyc = pytest.importorskip("rpyc")
    from rpyc.utils.server import ThreadedServer
    from scripts.mt5_bridge_server import ALLOWED, make_service
    service = make_service(rpyc, feed, ALLOWED - {"account_info", "symbols_get"} if restricted else ALLOWED)
    if legacy:
        del service.exposed_visible_symbols
        del service.exposed_chart_sample
        del service.exposed_flow_sample
        del service.exposed_quote_depth
    server = ThreadedServer(service, hostname="127.0.0.1", port=0, protocol_config={"allow_pickle": False})
    worker = threading.Thread(target=server.start, daemon=True)
    worker.start()
    try:
        # A porta já foi reservada no construtor, mas listen() ocorre na
        # outra thread. Sincronizar antes de conectar e de medir a ponte.
        deadline = time.monotonic() + 5
        while not server.active:
            assert worker.is_alive() and time.monotonic() < deadline, "Ponte de teste não iniciou."
            time.sleep(.005)
        remote = mt5_backend.RemoteMT5(port=server.port)
        try:
            yield remote
        finally:
            remote._conn.close()
    finally:
        server.close()
        worker.join(5)
        assert not worker.is_alive()


@pytest.mark.parametrize("legacy", [False, True])
def test_bridge_and_local_have_same_contract_and_fail_closed_on_switch(stream, legacy):
    feed, ctx, start = stream
    local = start("quote").read()
    with remote_feed(feed, legacy=legacy) as remote:
        ctx.gateway = TerminalGateway(ctx.config_path, provider=lambda: remote)
        assert start("quote").read() == local
        assert (remote._chart_reader is NotImplemented) == legacy
        assert start("watch").read()["account"] == local["account"]
        assert market_session(ctx, dict(source="terminal", symbol="QA", timeframe="M1", op="sync"))["book"] == local["book"]
        depth = start("depth")
        assert depth.read()["levels"][1]["ask"] == 8.5
        depth.close()
        feed.trades = [(feed.stamp, 120, 3, 32)]
        assert start("tape").read()["tape"]["delta"] == 3
        feed.switch = True
        assert not start("quote").read()["available"]
        assert not feed.calls


@pytest.mark.parametrize("legacy", [False, True])
def test_depth_and_tape_use_only_registered_and_incremental_reads_on_the_bridge(stream, legacy):
    feed, ctx, start = stream
    feed.trades = [(feed.stamp, 120, 3, 32)]
    with remote_feed(feed, legacy=legacy) as remote:
        ctx.gateway = TerminalGateway(ctx.config_path, provider=lambda: remote)
        depth, tape = start("depth"), start("tape")
        first = depth.read()
        assert first["available"] and tape.read()["tape"]["delta"] == 3
        assert remote._flow_reader is None
        assert feed.windows == [feed.stamp // 1000 - 60]
        feed.trades.append((feed.stamp, 120, 4, 64))
        feed.offers[0] = feed.offers[0]._replace(volume=7, volume_dbl=7.)
        assert depth.read()["levels"][0]["ask"] == 7
        assert tape.read()["tape"]["delta"] == -1
        assert (remote._flow_reader is NotImplemented) == legacy
        assert feed.windows[-1] == feed.stamp // 1000
        assert feed.books == [("add", "QA"), ("get", "QA"), ("get", "QA")]
        feed.owner += 1
        feed.trades = [(feed.stamp, 120, 6, 32)]
        assert depth.read()["book"] != first["book"]
        assert tape.read()["tape"]["delta"] == 6 and feed.windows[-1] == feed.windows[0]
        feed.switch = True
        assert not depth.read()["available"] and depth.subscription is None
        assert not tape.read()["available"] and tape.tape.end is None and not tape.tape.rows
        depth.close()
        assert feed.books.count(("add", "QA")) == feed.books.count(("release", "QA")) == 2
        assert not feed.calls


@pytest.mark.parametrize("legacy", [False, True])
def test_chart_catalog_projects_only_visible_symbols_and_never_selects_an_instrument(stream, legacy):
    feed, ctx, _ = stream
    visible = feed.symbol_info("QA")
    hidden = feed.symbol_info("AUX")._replace(visible=False)
    feed.symbols_get = lambda: (visible, hidden)
    feed.symbol_info = lambda s: visible if s == visible.name else hidden
    feed.symbol_select = lambda *args: pytest.fail("A consulta da mesa não pode mudar a lista do terminal")
    expected = [dict(name="QA", description="Teste", path="QA", digits=2)]
    assert ctx.gateway.symbols() == expected
    with remote_feed(feed, legacy=legacy) as remote:
        ctx.gateway = TerminalGateway(ctx.config_path, provider=lambda: remote)
        assert ctx.gateway.symbols() == expected
        assert (remote._visible_reader is NotImplemented) == legacy
        assert len(ctx.gateway.symbols(visible_only=False)) == 2
        assert ctx.bars("QA", "M1", 10, "terminal")[1]["source"] == "terminal"
        with pytest.raises(LookupError):
            ctx.bars("AUX", "M1", 10, "terminal")
        feed.symbols_get = lambda: ()
        assert ctx.gateway.symbols() == []
        feed.symbols_get = lambda: None
        assert ctx.gateway.symbols() is None
    assert feed.counts == [10] and not feed.calls


def test_batch_cannot_expand_the_bridge_scope_or_accept_unbounded_inputs(stream):
    feed, ctx, start = stream
    with remote_feed(feed, restricted=True) as remote:
        with pytest.raises(PermissionError):
            remote.visible_symbols()
        with pytest.raises(PermissionError):
            remote.chart_sample("QA", 1, 1)
        with pytest.raises(PermissionError):
            remote.quote_depth("QA", 1)
        for name, since in (("depth", None), ("tape", feed.stamp // 1000)):
            with pytest.raises(PermissionError):
                remote.flow_sample("QA", name, since)
    with remote_feed(feed) as remote:
        for args in [("QA", 1, 99999), ("QA", True, 1), ("QA\n", 1, 1), ("QA", -1, 180)]:
            with pytest.raises(ValueError):
                remote.chart_sample(*args)
        for args in [("QA", -1), ("QA", True), ("", 1)]:
            with pytest.raises(ValueError):
                remote.quote_depth(*args)
        for args in [("QA", "depth", 1), ("QA", "tape", None), ("QA", "tape", -1), ("QA", "tape", True),
                     ("QA", "tape", 2**38), ("QA", "market_book_add", None), ("", "depth", None)]:
            with pytest.raises(ValueError):
                remote.flow_sample(*args)
    assert not feed.counts and not feed.books and not feed.windows and not feed.calls


def test_quoted_depth_keeps_one_subscription_and_checks_the_same_owner_twice(stream):
    feed, ctx, start = stream
    with remote_feed(feed) as remote:
        ctx.gateway = TerminalGateway(ctx.config_path, provider=lambda: remote)
        quote, ladder = start("quote"), start("depth")
        assert quote.quote_with_depth(ladder) == (quote.read(), None)
        assert not feed.books and remote._quote_depth_reader is None
        first = ladder.read()
        assert first["available"]
        counts = []
        account, terminal = feed.account_info, feed.terminal_info
        feed.account_info = lambda: counts.append("account") or account()
        feed.terminal_info = lambda: counts.append("terminal") or terminal()
        feed.counts.clear()
        q, d = quote.quote_with_depth(ladder)
        assert counts == ["terminal", "account"] * 2
        assert feed.counts == [1]
        assert q["book"] == d["book"] == first["book"]
        assert q["available"] and d["available"] and q["stamp"] == d["stamp"] == feed.stamp
        assert q == quote.read() and d["levels"] == first["levels"] and d["totals"] == first["totals"]
        assert feed.books == [("add", "QA"), ("get", "QA"), ("get", "QA")]
        feed.offers = []
        q, d = quote.quote_with_depth(ladder)
        assert q["available"] and not d["available"] and "Sem ofertas" in d["reason"]
        assert ladder.subscription is not None
        feed.age = 60000
        q, d = quote.quote_with_depth(ladder)
        assert not q["available"] and "clock" in q and not d["available"] and "levels" not in d
        assert ladder.subscription is None and feed.books[-1] == ("release", "QA")
        assert not feed.calls and not feed.windows


@pytest.mark.parametrize("change", ["mid_sample", "between_samples", "contract"])
def test_paired_depth_never_reuses_another_book(stream, change):
    feed, ctx, start = stream
    with remote_feed(feed) as remote:
        ctx.gateway = TerminalGateway(ctx.config_path, provider=lambda: remote)
        quote, ladder = start("quote"), start("depth")
        previous = ladder.read()
        if change == "mid_sample":
            feed.switch = True
        elif change == "contract":
            feed.contract = .02
        else:
            feed.owner += 1
        q, d = quote.quote_with_depth(ladder)
        assert not d["available"] and "levels" not in d
        if change == "mid_sample":
            assert not q["available"]
        else:
            assert q.get("book") != previous["book"]
        assert ladder.subscription is None and feed.books[-1] == ("release", "QA")
        assert not feed.calls


@pytest.mark.parametrize("provider", ["legacy", "direct"])
def test_paired_depth_falls_back_to_independent_reads(stream, provider):
    feed, ctx, start = stream

    def check():
        ladder, quote = start("depth"), start("quote")
        assert ladder.read()["available"]
        q, d = quote.quote_with_depth(ladder)
        assert q["available"] and d is None and ladder.read()["available"]
        assert feed.books.count(("add", "QA")) == 1
        ladder.close()
        assert feed.books.count(("release", "QA")) == 1
    if provider == "direct":
        check()
    else:
        with remote_feed(feed, legacy=True) as remote:
            ctx.gateway = TerminalGateway(ctx.config_path, provider=lambda: remote)
            check()
            assert remote._quote_depth_reader is NotImplemented


def test_quote_depth_does_not_combine_unrelated_symbols_or_intervals(stream):
    feed, ctx, start = stream
    with remote_feed(feed) as remote:
        ctx.gateway = TerminalGateway(ctx.config_path, provider=lambda: remote)
        quote = start("quote")
        for symbol, tf in (("AUX", "M1"), ("QA", "M5")):
            params = {"instance": "principal", "symbol": symbol, "timeframe": tf}
            ladder = MarketStream(ctx, "depth", params)
            assert ladder.read()["available"]
            q, d = quote.quote_with_depth(ladder)
            assert q["available"] and d is None
            assert remote._quote_depth_reader is None
            ladder.close()


def test_time_to_read_the_same_quote_and_ladder_together_and_separately(stream):
    feed, ctx, start = stream
    with remote_feed(feed) as remote:
        ctx.gateway = TerminalGateway(ctx.config_path, provider=lambda: remote)
        quote, ladder = start("quote"), start("depth")
        assert ladder.read()["available"]
        samples = {"separadas": [], "juntas": []}
        try:
            for i in range(50):
                for mode in (("separadas", "juntas") if i % 2 else ("juntas", "separadas")):
                    t = time.perf_counter_ns()
                    if mode == "juntas":
                        q, d = quote.quote_with_depth(ladder)
                    else:
                        q, d = quote.read(), ladder.read()
                    elapsed = (time.perf_counter_ns() - t) / 1e6
                    assert q["available"] and d["available"] and q["stamp"] == d["stamp"]
                    assert q["book"] == d["book"] and d["levels"]
                    if i >= 10:
                        samples[mode].append(elapsed)
            for mode, durations in samples.items():
                durations.sort()
                values = [round(durations[math.ceil(len(durations)*p)-1], 3) for p in (.50, .95, .99)]
                print("Cotação e escada via RPyC", mode, len(durations), "pares, ms p50/95/99", values)
            assert feed.books.count(("add", "QA")) == 1
            assert feed.books.count(("get", "QA")) == 101
        finally:
            ladder.close()
        assert feed.books.count(("release", "QA")) == 1 and not feed.calls


def test_loopback_latency_and_traffic_for_the_same_number_of_quotes(stream):
    """Com pytest -s, registra p50/95/99 sem transformar tempo de máquina em gate funcional."""
    feed, ctx, start = stream
    feed.running = True
    size = 100
    for legacy in (True, False):
        with remote_feed(feed, legacy=legacy) as remote:
            ctx.gateway = TerminalGateway(ctx.config_path, provider=lambda: remote)
            quote = start("quote")
            assert quote.read()["available"]
            feed.counts.clear()
            elapsed = []
            for n in range(size):
                feed.bid, feed.ask = 12000 + n % 2, 12002 + n % 2
                t = time.perf_counter_ns()
                sample = quote.read()
                elapsed.append((time.perf_counter_ns() - t) / 1e6)
                assert sample["available"] and sample["bid"] == feed.bid and sample["ask"] == feed.ask
            assert feed.counts == [1] * size
            assert not feed.books and not feed.windows
            elapsed.sort()
            values = [round(elapsed[math.ceil(size*p)-1], 3) for p in (.50, .95, .99)]
            print("Cotação via RPyC", "anterior" if legacy else "agrupada", size, "leituras, ms p50/95/99", values)


def test_loopback_latency_for_ladder_and_tape_does_not_resubscribe(stream):
    feed, ctx, start = stream
    size = 40
    for legacy in (True, False):
        with remote_feed(feed, legacy=legacy) as remote:
            ctx.gateway = TerminalGateway(ctx.config_path, provider=lambda: remote)
            feed.books.clear()
            feed.windows.clear()
            feed.trades = []
            depth, tape = start("depth"), start("tape")
            assert depth.read()["available"] and tape.read()["available"]
            elapsed = []
            for n in range(size):
                feed.stamp += 1
                feed.trades.append((feed.stamp, 120, 1, 32))
                t = time.perf_counter_ns()
                levels, trades = depth.read(), tape.read()
                elapsed.append((time.perf_counter_ns() - t) / 1e6)
                assert levels["available"] and trades["tape"]["delta"] == n+1
            depth.close()
            tape.close()
            assert len(feed.windows) == size + 1
            assert feed.books == [("add", "QA")] + [("get", "QA")] * (size + 1) + [("release", "QA")]
            elapsed.sort()
            values = [round(elapsed[math.ceil(size*p)-1], 3) for p in (.50, .95, .99)]
            print("Escada + fita via RPyC", "anterior" if legacy else "agrupada", size, "pares, ms p50/95/99", values)


@pytest.fixture
def stream(tmp_path):
    ctx = _replay_context(tmp_path)
    feed = MarketFeed()
    ctx.gateway = TerminalGateway(ctx.config_path, provider=lambda: feed)
    def open_stream(name):
        return MarketStream(ctx, name, {"instance": "principal", "symbol": "QA", "timeframe": "M1"})
    return feed, ctx, open_stream


def test_chart_reuses_only_identical_closed_studies_and_never_reuses_live_prices(stream, monkeypatch):
    from mt5_extracao.analytics import indicator_registry as registry
    feed, ctx, _ = stream
    calculations = []
    core = registry.iter_core

    def record(*args, **kwargs):
        calculations.append(tuple(kwargs["feature_ids"]))
        return core(*args, **kwargs)

    monkeypatch.setattr(registry, "iter_core", record)
    ids = ["momentum.rsi_14", "momentum.cci_20"]

    def chart(tf="M1", selected=ids, **kwargs):
        return ctx.chart("QA", tf, 300, selected, "terminal", closed_only=True, **kwargs)

    first = chart()
    chart("M5")
    feed.bid += 4
    same = chart()
    assert feed.counts == [300, 300, 300] and len(calculations) == 2
    assert same["bars"][-1]["close"] == feed.bid / 100 != first["bars"][-1]["close"]
    assert same["indicators"] == first["indicators"]
    first["indicators"][0]["points"].clear()
    assert chart()["indicators"] == same["indicators"]
    assert len(calculations) == 2
    history = feed.copy_rates_from_pos

    def revised(*args, **kwargs):
        rates = history(*args, **kwargs)
        rates["close"][-19] += .01
        return rates

    monkeypatch.setattr(feed, "copy_rates_from_pos", revised)
    changed = chart()
    assert changed["indicators"] != same["indicators"] and len(calculations) == 3
    assert changed["closed_through"] == same["closed_through"]
    assert chart(selected=ids[::-1])["indicators"] == changed["indicators"][::-1]
    feed.stamp += 60000
    assert chart()["closed_through"] == changed["closed_through"] + 60
    assert len(calculations) == 5
    chart("M5")
    chart("M15")
    chart("H1")
    chart("H4")
    assert len(ctx._closed_studies) == 4
    chart()
    assert len(calculations) == 10
    feed.running = False
    monkeypatch.setattr(feed, "copy_rates_from_pos", lambda *args, **kwargs: None)
    with pytest.raises(LookupError):
        chart()


def test_quote_is_lightweight_owner_bound_and_does_not_create_a_journal(stream, tmp_path):
    feed, ctx, start = stream
    quote = start("quote")
    result = quote.read()
    assert result["available"] and result["spread"] == 2 and result["bar"]["close"] == 120
    assert feed.counts == [1] and not feed.books and not list(tmp_path.glob("market-sim-*"))
    assert "Somente Teste" not in str(result)
    snapshot = market_session(ctx, dict(source="terminal", symbol="QA", timeframe="M1", op="sync"))
    assert snapshot["book"] == result["book"] and snapshot["quote"]["stamp"] == result["stamp"]
    compact = market_session(ctx, dict(source="terminal", symbol="QA", timeframe="M1", op="sync",
                                       book=snapshot["book"], compact=True))
    assert not compact["history"] and dict(compact, history=snapshot["history"]) == snapshot
    feed.switch = True
    assert not quote.read()["available"]
    feed.switch = False
    assert quote.read()["book"] != result["book"]
    feed.disabled = True
    assert not quote.read()["available"]


def test_charts_start_with_history_then_read_only_current_bar_until_rollover(stream, tmp_path, monkeypatch):
    feed, _, start = stream
    panel = start("chart")
    first = panel.read()
    assert len(first["bars"]) == 180 and first["bars"][-1]["time"] == first["bar"]["time"]
    assert first["bar"]["volume"] == 10 + (first["bar"]["time"] // 60) % 7
    assert first["bars"][-1]["until"] == first["bar"]["time"] + 60
    feed.bid += 1
    same = panel.read()
    assert "bars" not in same and same["bar"]["close"] == feed.bid/100
    assert feed.counts == [180, 1]
    feed.stamp += 120_000
    monkeypatch.setattr(time, "time_ns", lambda: feed.stamp * 10**6)
    rollover = panel.read()
    assert feed.counts[-2:] == [1, 180]
    assert rollover["bars"][-3]["time"] == first["bar"]["time"]
    feed.owner += 1
    switched = panel.read()
    assert switched["bars"] and switched["book"] != first["book"]
    feed.disabled = True
    assert not panel.read()["available"]
    feed.disabled = False
    assert len(panel.read()["bars"]) == 180
    assert not list(tmp_path.glob("market-sim-*"))
    original = feed.copy_rates_from_pos

    def duplicate(*args):
        rows = original(*args)
        rows[0] = rows[1]
        return rows

    feed.copy_rates_from_pos = duplicate
    assert "fora de ordem" in start("chart").read()["reason"]


@pytest.mark.parametrize("lot,maximum,quantity", [(100., 1000., 200.), (.01, 100., .03)])
@pytest.mark.parametrize("side,action,entry,stop,target", [
    ("compra", 0, 120.02, 119.94, 120.14), ("venda", 1, 120., 120.08, 119.88)])
def test_contract_uses_bid_ask_and_native_money_with_whole_and_fractional_lots(
        stream, tmp_path, lot, maximum, quantity, side, action, entry, stop, target):
    feed, ctx, start = stream
    feed.lot_specs = dict(volume_min=lot, volume_step=lot, volume_max=maximum, trade_stops_level=4)
    args = dict(symbol="QA", timeframe="M1", book=start("quote").read()["book"])
    info = estimate(ctx, args)
    assert info["account_mode"] == "DEMO" and info["currency"] == "BRL"
    assert info["volume_step"] == lot and info["stop_min"] == 6 and info["target_min"] == 2
    assert not feed.calcs
    body = dict(args, volume=quantity, stop_ticks=8, target_ticks=12, side=side)
    for bad in (dict(volume=lot/2), dict(volume=maximum+lot), dict(volume=quantity+lot/2),
                dict(volume=True), dict(stop_ticks=5), dict(target_ticks=1), dict(price=120),
                dict(stop_ticks="6"), dict(symbol="AUX"), dict(timeframe="M5"), dict(side="BUY")):
        with pytest.raises(SimulationError):
            estimate(ctx, dict(body, **bad))
    assert not feed.calcs
    with remote_feed(feed) as remote:
        ctx.gateway = TerminalGateway(ctx.config_path, provider=lambda: remote)
        result = estimate(ctx, body)
    call = (action, "QA", quantity, entry)
    assert feed.calcs == [call + (stop,), call + (target,), call]
    assert result["margin"] == pytest.approx(quantity * entry/10)
    assert result["loss"] == pytest.approx(quantity * .08)
    assert result["gain"] == pytest.approx(quantity * .12)
    assert result["gain_loss_ratio"] == pytest.approx(1.5)
    assert result["loss_pct_balance"] == pytest.approx(quantity * .08 / 100)
    assert result["margin_free"] == 9000
    assert "Somente Teste" not in str(result) and str(feed.owner) not in str(result)
    assert not feed.calls and not list(tmp_path.glob("market-sim-*"))


@pytest.mark.parametrize("symbol,step,digits,bid,lot,currency", [
    ("QA-WIN", 5., 0, 131000., 1., "BRL"), ("QA-WDO", .5, 1, 5300.5, 1., "BRL"),
    ("QA-EURUSD", .00001, 5, 1.10002, .01, "USD"), ("QA-USDJPY", .001, 3, 153.002, .01, "USD")])
def test_contract_price_grid_does_not_assume_two_decimals(stream, symbol, step, digits, bid, lot, currency):
    feed, ctx, _ = stream
    info = feed.symbol_info(symbol)._replace(point=10.**-digits, digits=digits, trade_tick_size=step,
                                             volume_min=lot, volume_step=lot, trade_stops_level=3,
                                             currency_profit=currency)
    account = feed.account_info()._replace(currency=currency)
    feed.account_info = lambda: account
    feed.symbol_info = lambda _: info
    feed.symbol_info_tick = lambda _: PriceTick(feed.stamp, bid, bid + 2 * step)
    feed.offers = [BookInfo(1, bid + 2 * step, 20, 20.), BookInfo(2, bid, 10, 10.)]
    feed.order_calc_profit = lambda action, _, v, a, b: (b-a)*v*(1 if action == 0 else -1)
    params = dict(instance="principal", symbol=symbol, timeframe="M1")
    book = MarketStream(ctx, "depth", params)
    try:
        result = book.read()
        assert result["spread"] == 2 and result["levels"][1]["price"] == result["bid"] == round(bid / step)
        order = dict(symbol=symbol, timeframe="M1", book=result["book"], volume=lot,
                     side="venda", stop_ticks=8, target_ticks=20)
        valid = estimate(ctx, order)
        assert valid["stop"] == pytest.approx(bid + 8 * step)
        assert valid["target"] == pytest.approx(bid - 20 * step)
        assert valid["digits"] == digits and valid["currency"] == currency
        assert valid["stop_min"] == (3 if step > info.point * 3 else 5)
        feed.account_info = lambda: account._replace(balance=0, margin_free=None)
        missing = estimate(ctx, order)
        assert missing["loss_pct_balance"] is None and missing["margin_free"] is None
        feed.account_info = lambda: account._replace(trade_mode=False)
        with pytest.raises(SimulationError):
            estimate(ctx, order)
    finally:
        book.close()


@pytest.mark.parametrize("unit,value,step,cap,expected", [
    ("risk_money", .23999, 1., 5., 2.), ("risk_money", .24, 1., 5., 3.),
    ("risk_money", 12., 1., 5., 5.), ("risk_money", 9., 100., 500., 100.),
    ("risk_pct", .000024, .01, 2., .03), ("risk_pct", .00002399, .01, 2., .02)])
def test_account_budget_respects_steps_and_checks_native_loss(stream, unit, value, step, cap, expected):
    feed, ctx, start = stream
    feed.lot_specs = dict(volume_min=step, volume_step=step, volume_max=cap)
    args = dict(symbol="QA", timeframe="M1", book=start("quote").read()["book"],
                side="venda", stop_ticks=8, target_ticks=12)
    result = estimate(ctx, {**args, unit: value})
    assert result["volume"] == expected
    assert result["loss"] <= result["risk_budget"]
    assert feed.calcs[1][2] == feed.calcs[2][2] == feed.calcs[3][2] == expected
    assert not feed.calls


def test_account_budget_requires_exactly_one_unit_and_a_confirmed_stop(stream):
    feed, ctx, start = stream
    args = dict(symbol="QA", timeframe="M1", book=start("quote").read()["book"],
                side="compra", stop_ticks=8, target_ticks=12)
    for extra in (dict(volume=1, risk_money=100), dict(risk_money=True), dict(risk_money=0),
                  dict(risk_pct=101), dict(risk_pct=1, risk_money=1), dict(risk_pct="2")):
        with pytest.raises(SimulationError):
            estimate(ctx, dict(args, **extra))
    assert not feed.calcs
    with pytest.raises(SimulationError, match="volume mínimo"):
        estimate(ctx, dict(args, risk_money=.01))
    account = feed.account_info()
    feed.account_info = lambda: account._replace(balance=0)
    with pytest.raises(SimulationError, match="Saldo positivo"):
        estimate(ctx, dict(args, risk_pct=1))
    feed.order_calc_profit = lambda *a: None
    with pytest.raises(SimulationError, match="referência"):
        estimate(ctx, dict(args, risk_money=1))
    # Não aprovar o tamanho se uma cotação de conversão variar após o dimensionamento.
    feed.order_calc_profit = lambda action, symbol, volume, price, stop: -.08 if volume == 1 else -.33
    with pytest.raises(SimulationError, match="ultrapassa"):
        estimate(ctx, dict(args, risk_money=.32))
    assert not feed.calls


def test_no_estimate_when_contract_or_feed_is_not_confirmed(stream):
    feed, ctx, start = stream
    args = dict(symbol="QA", timeframe="M1", book=start("quote").read()["book"],
                side="compra", volume=1, stop_ticks=8, target_ticks=12)
    feed.lot_specs["trade_tick_value"] = 0
    with pytest.raises(SimulationError):
        estimate(ctx, args)
    feed.lot_specs.clear()
    feed.age = 20000
    with pytest.raises(SimulationError):
        estimate(ctx, args)
    feed.age = 0
    assert not feed.calcs
    feed.switch = True
    with pytest.raises(SimulationError):
        estimate(ctx, args)
    feed.switch = False
    feed.owner -= 1
    feed.order_calc_margin = lambda *args: None
    with pytest.raises(SimulationError, match="margem"):
        estimate(ctx, args)


def test_b3_training_needs_no_terminal_or_bars_and_caps_the_visible_history(tmp_path):
    from mt5_extracao.api.context import ApiContext
    from mt5_extracao.api.server import create_app
    from fastapi.testclient import TestClient

    ctx = ApiContext(str(tmp_path / "config.ini"), gateway=object(), log_dir=tmp_path)
    guard = session.SessionGuard(key="test", port=18765)
    with TestClient(create_app(ctx, guard), base_url="http://127.0.0.1:18765",
                    headers={session.KEY_HEADER: guard.key}) as client:
        catalog = client.get("/api/chart/catalog?training=true").json()
        assert catalog["symbols_source"] == "treino" and not catalog["base_series"] and catalog["rounds"] == 20
        assert [row["name"] for row in catalog["timeframes"]] == ["M1"]
        assert {row["name"] for row in catalog["symbols"]} == {
            f"{root}.SIM{n}" for root in ("WIN", "WDO") for n in (1, 2, 3)}
        series = dict(source="treino", symbol="WIN.SIM1", timeframe="M1")
        url = "/api/chart/bars"
        bars = client.get(url, params=dict(series, count=5000)).json()
        assert bars["clock"] == "fictício" and len(bars["bars"]) == 120
        assert client.get(url, params=dict(series, count=10)).json()["bars"] == bars["bars"][-10:]
        for bad in (dict(symbol="WIN"), dict(symbol="WDO.SIM4"), dict(timeframe="M5"),
                    dict(symbol="WIN.SIM1.R1"), dict(symbol="WDO.SIM1.R21"), dict(symbol="WIN.SIM1.R02"),
                    dict(date_from="2025-02-11"), dict(source="simulado")):
            assert client.get(url, params=dict(series, **bad)).status_code == 400
    assert not list(tmp_path.glob("market-sim-*"))


def test_training_reconciles_bars_book_tape_and_cursor_without_sharing_journals(tmp_path):
    from mt5_extracao.api.b3_training import SERIES
    from mt5_extracao.api.context import ApiContext
    from tests.test_mt5_plus_chart_trading import place

    ctx = ApiContext(str(tmp_path / "config.ini"), gateway=object(), log_dir=tmp_path)
    saved = {}
    for symbol in SERIES:
        request = dict(symbol=symbol, timeframe="M1", source="treino", op="sync")
        state = market_session(ctx, request)
        assert state["remaining"] == 240 and not state["deals"] and not state["cash"]
        step = 5 if symbol.startswith("WIN") else .5
        q, sample = state["quote"], state["training"]
        assert sample["step"] == q["step"] == step and sample["book"] == state["book"]
        assert q["ask"]-q["bid"] == state["spread"] == 1 and q["index"] == 119
        assert q["stamp"] == q["bar"]["time"] * 1000 + 59999
        assert state["history"] == ctx.chart(symbol, "M1", 5000, source="treino")["bars"]
        assert [r["price"] for r in sample["levels"]] == list(range(q["ask"]+19, q["bid"]-20, -1))
        for side in ("bid", "ask"):
            rows = [r for r in sample["levels"] if r[side]]
            assert len(rows) == 20 and sum(r[side] for r in rows) == sample["totals"]["20"][side]
            assert next(r["price"] for r in rows if r["rank"] == 1) == q[side]
        tape = sample["tape"]
        assert len(tape["rows"]) == tape["count"] == state["history"][-1]["volume"]
        assert tape["rows"][0]["stamp"] == q["stamp"] and tape["rows"][0]["cumulative"] == tape["delta"]
        prices = [r["price"]*step for r in reversed(tape["rows"])]
        assert (prices[0], max(prices), min(prices), prices[-1]) == tuple(q["bar"][k] for k in ("open", "high", "low", "close"))
        assert tape["buy"] + tape["sell"] == sum(r["size"] for r in tape["rows"])
        args = dict(request, book=state["book"])
        for change in (dict(op="cash_arm"), dict(op="study_preview"), dict(symbol="EURUSD"), dict(timeframe="M5"),
                       dict(price=10), dict(seq=state["seq"]+1, op="next"), dict(compact=True)):
            with pytest.raises(SimulationError):
                market_session(ctx, dict(args, **change))
        if saved:
            with pytest.raises(SimulationError):
                market_session(ctx, dict(args, book=next(iter(saved.values()))["book"]))
        buy = symbol.startswith("WIN")
        price, sign = (q["ask"], 1) if buy else (q["bid"], -1)
        order = place(tmp_path/"test.ini", side="compra" if buy else "venda", price=price,
                      stop=price-sign*10, target=price+sign*14, expected_seq=state["seq"])
        preview = market_session(ctx, dict(args, op="preview", command=order))
        assert preview["deals"][-1]["price"] == price and preview["training"] == sample
        assert market_session(ctx, args) == state
        done = market_session(ctx, dict(args, op="confirm", command=order))
        assert done["wallets"] == preview["wallets"] and done["wallets"][0]["open"] == 1
        tick = 1 if buy else 5
        assert done["brl"] == preview["brl"] == dict(tick=tick, reserved_plan=done["reserved_plan"]*tick)
        assert done["wallets"][0]["brl"] == dict(realized=-tick, floating=-tick, total=-2*tick)
        assert done["wallets"][1]["brl"] == dict(realized=0, floating=0, total=0)
        after = market_session(ctx, dict(args, op="next", seq=done["seq"]))
        wallet = after["wallets"][0]
        assert wallet["brl"]["total"] == (wallet["realized"]+wallet["floating"])*tick
        assert after["remaining"] == 239 and after["history"][:-1] == state["history"]
        assert after["training"]["stamp"] == sample["stamp"] + 60000
        assert after["training"]["tape"] != sample["tape"]
        saved[symbol] = after
    assert len(list(tmp_path.glob("market-sim-*.sqlite3"))) == 6
    again = ApiContext(ctx.config_path, gateway=object(), log_dir=tmp_path)
    for symbol, expected in saved.items():
        assert market_session(again, dict(request, symbol=symbol)) == expected
    other = dict(request, symbol="WIN.SIM1.R2")
    new = market_session(again, other)
    win = saved["WIN.SIM1"]
    assert new["remaining"] == 240 and not new["deals"] and new["book"] != win["book"]
    assert new["history"] == win["history"][:-1]
    replay = market_session(again, dict(other, op="next", seq=new["seq"], book=new["book"]))
    assert replay["training"] == dict(win["training"], book=new["book"])
    assert replay["brl"] == dict(tick=1, reserved_plan=0)
    assert market_session(again, dict(request, symbol="WIN.SIM1")) == win


def test_b3_training_never_treats_a_missing_mark_as_zero():
    from mt5_extracao.api.b3_training import project_brl
    value = dict(quote=dict(symbol="WDO.SIM2.R20"), wallets=[dict(realized=2, floating=None)], reserved_plan=7)
    project_brl(value)
    assert value["brl"] == dict(tick=5, reserved_plan=35)
    assert value["wallets"][0]["brl"] == dict(realized=10, floating=None, total=None)


@pytest.mark.parametrize("source,symbol", [("terminal", "QA"), ("base", "EURUSD"), ("treino", "WIN.SIM1")])
def test_chart_indicators_use_only_closed_bars_up_to_the_authoritative_cursor(stream, source, symbol):
    feed, ctx, _ = stream
    request = dict(symbol=symbol, timeframe="M1", source=source)
    state = market_session(ctx, dict(request, op="sync"))
    args = dict(request, book=state["book"], cursor=state["quote"]["bar"]["time"],
                indicators=["momentum.rsi_14", "channel.donchian_20_current_upper"])
    study = chart_studies(ctx, args)
    n = {"terminal": 179, "base": 150, "treino": 120}[source]
    assert study["count"] == n and study["last_open"] == state["history"][n-1]["time"]
    assert study["indicators"][1]["points"][-1]["time"] == study["last_open"]
    assert all(point["time"] <= study["last_open"] for i in study["indicators"] for point in i["points"])
    assert market_session(ctx, dict(request, op="sync"))["digest"] == state["digest"]
    for bad in (dict(cursor=args["cursor"] + 60), dict(indicators=[]), dict(indicators=["OUTRO"]),
                dict(book="ignorar"), dict(indicators=[{}]), dict(bars=state["history"])):
        with pytest.raises(SimulationError):
            chart_studies(ctx, dict(args, **bad))
    if source in ("base", "treino"):
        with pytest.raises(SimulationError):
            chart_studies(ctx, dict(args, count=180))
        after = market_session(ctx, dict(request, book=state["book"], op="next", seq=state["seq"]))
        with pytest.raises(SimulationError):
            chart_studies(ctx, args)
        other = chart_studies(ctx, dict(args, cursor=after["quote"]["bar"]["time"]))
        assert other["count"] == n+1
        assert other["indicators"][1]["points"][:-1] == study["indicators"][1]["points"]
    else:
        for count in (True, None, 9, 5001, "20"):
            with pytest.raises(SimulationError):
                chart_studies(ctx, dict(args, count=count))
        plain = chart_studies(ctx, dict(args, count=300, indicators=[]))
        assert len(plain["history"]) == 300 and plain["indicators"] == []
        assert plain["history"][-1]["time"] == args["cursor"]
        with pytest.raises(SimulationError):
            chart_studies(ctx, dict(args, count=300, indicators=[], book="outra"))
        consultation = chart_studies(ctx, dict(args, count=300))
        assert len(consultation["history"]) == 300 and consultation["count"] == 299
        assert consultation["history"][-1]["time"] == args["cursor"]
        assert consultation["history"][-2]["time"] == consultation["last_open"]
        initial = ctx.chart(symbol, "M1", 300, args["indicators"], "terminal", closed_only=True)
        assert initial["closed_through"] == consultation["last_open"]
        assert initial["indicators"] == consultation["indicators"]
        feed.bid -= 4
        assert chart_studies(ctx, args)["indicators"] == study["indicators"]
        feed.owner += 1
        with pytest.raises(SimulationError):
            chart_studies(ctx, args)
        with pytest.raises(SimulationError):
            chart_studies(ctx, dict(args, count=300))


@pytest.mark.parametrize("key,value", [("age", 10001), ("age", -5000), ("bid", 12005), ("contract", 1e-99),
                                       ("contract", 0.), ("contract", float("nan"))])
def test_quote_validates_even_in_fast_mode(stream, key, value):
    feed, _, start = stream
    setattr(feed, key, value)
    assert not start("quote").read()["available"]


def test_warm_quote_pages_preserve_every_field_and_recheck_sqlite_before_settlement(stream, tmp_path, monkeypatch):
    from contextlib import closing
    import sqlite3
    from mt5_extracao.api import simulation as sim

    feed, ctx, start = stream
    feed.running = True
    transact, order, _ = _trade_desk(stream, tmp_path)
    opened = transact("confirm", order(sim.SCOPE))
    reads = []
    read_journal = sim._read_journal

    def count(db, **kwargs):
        reads.append(kwargs.get("after", 0))
        return read_journal(db, **kwargs)

    monkeypatch.setattr(sim, "_read_journal", count)
    marked = opened
    for i in range(68):
        feed.bid, feed.ask = 12000 + (i % 2), 12002 + (i % 2)
        marked = transact(compact=True, follow_seq=marked["seq"])
    assert marked["seq"] > 64 and marked["wallets"][0]["open"] == 1
    assert reads.count(0) == 1 and reads[-1] == marked["seq"] - 1
    assert marked["digest"] is None
    marked["quote"]["bar"]["close"] = -1
    marked["intents"][0]["protection"]["stop"] = -1
    clean = transact(compact=True, follow_seq=marked["seq"])
    assert clean["seq"] == marked["seq"] and clean["quote"]["bar"]["close"] == 120.01
    assert clean["intents"][0]["protection"]["stop"] == 11996
    assert transact(compact=True)["digest"] == transact()["digest"]
    path = tmp_path / ("market-sim-" + opened["book"] + ".sqlite3")
    with closing(sqlite3.connect(path)) as db:
        original = sim._read_journal(db)
        decoded = sim._read_journal(db)
        assert original == decoded
        decoded[0]["command"]["quote"]["bar"]["close"] = -1
        decoded[0]["command"]["price"] = -1
        assert original == sim._read_journal(db)
        for query in ("UPDATE journal SET payload=payload || ' ' WHERE seq=1",
                      "UPDATE journal SET request_id='outro' WHERE seq=1",
                      "UPDATE journal_checks SET digest='incorreto' WHERE seq=1",
                      "DELETE FROM journal WHERE seq=1", "DELETE FROM journal_checks WHERE seq=1"):
            db.execute(query)
            with pytest.raises(SimulationError):
                sim._read_journal(db)
            db.rollback()
        with db:
            db.execute("UPDATE journal SET payload=payload || ' ' WHERE seq=1")
        feed.bid, feed.ask = 11995, 11997
        with pytest.raises(SimulationError, match="Conteúdo divergente"):
            transact(compact=True, follow_seq=marked["seq"])
        with pytest.raises(SimulationError, match="Conteúdo divergente"):
            transact(compact=True)
        assert db.execute("SELECT MAX(seq) FROM journal").fetchone()[0] == marked["seq"]
    start("quote").close()
    assert "market.follow" not in ctx._cache


def test_follow_invalidation_checks_the_same_connection_even_with_unchanged_file_clock(stream, tmp_path, monkeypatch):
    import sqlite3
    from contextlib import closing
    from mt5_extracao.api import simulation as sim, market_simulation as market
    feed, ctx, _ = stream
    transact, order, _ = _trade_desk(stream, tmp_path)
    opened = transact("confirm", order(sim.SCOPE))
    path = tmp_path / ("market-sim-" + opened["book"] + ".sqlite3")
    stamp = market._file_revision(path)
    monkeypatch.setattr(market, "_file_revision", lambda _: stamp)
    follow = dict(compact=True, follow_seq=opened["seq"])
    assert transact(**follow)["seq"] == opened["seq"]
    with closing(sqlite3.connect(path)) as other, other:
        other.execute("UPDATE journal_checks SET digest='inválido' WHERE seq=1")
    feed.bid, feed.ask = 11995, 11997
    with pytest.raises(SimulationError, match="Conteúdo divergente"):
        transact(**follow)
    ctx.release_market_journal()


def test_follow_discards_changes_after_rollback_and_never_hides_a_concurrent_close(stream, tmp_path, monkeypatch):
    from mt5_extracao.api import simulation as sim, market_simulation as market
    feed, ctx, _ = stream
    transact, order, group = _trade_desk(stream, tmp_path)
    opened = transact("confirm", order(sim.SCOPE))
    feed.bid, feed.ask = 12001, 12003
    state = transact(compact=True, follow_seq=opened["seq"])
    assert state["seq"] == opened["seq"] + 1
    feed.bid, feed.ask = 12002, 12004

    def interrupt(*args):
        raise SimulationError("interrupção de teste")

    with monkeypatch.context() as m:
        m.setattr(market, "_settle", interrupt)
        with pytest.raises(SimulationError, match="interrupção de teste"):
            transact(compact=True, follow_seq=state["seq"])
    next_mark = transact(compact=True, follow_seq=state["seq"])
    assert next_mark["seq"] == state["seq"] + 1
    closed = transact("confirm", group("chart.flatten", sim.SCOPE))
    observed = transact(compact=True, follow_seq=next_mark["seq"])
    assert observed == dict(closed, history=[])
    assert observed["wallets"][0]["open"] == 0
    ctx.release_market_journal()


def test_clock_is_declared_not_assumed_from_age_and_bound_to_its_account(stream):
    feed, ctx, start = stream
    original = feed.stamp
    feed.stamp += 7200000
    q = start("quote")
    missing = q.read()
    assert not missing["available"] and "Último carimbo MT5" in missing["reason"]
    assert "UTC+0 h" in missing["reason"] and "bid" not in missing
    assert missing["clock"] == {"offset": 0, "feed": feed_id((feed.owner, "Somente Teste")), "server_stamp": feed.stamp}
    assert "clock" not in start("depth").read()
    ctx.sim_clock = ((feed.owner, "Somente Teste"), 7200000)
    current = q.read()
    assert current["available"] and current["stamp"] == original and current["server_stamp"] == feed.stamp
    assert "clock" not in current
    feed.owner += 1
    changed = q.read()
    assert not changed["available"] and changed["clock"]["feed"] != missing["clock"]["feed"]


def seed_recorded_book(db, symbol="QA"):
    from datetime import datetime, timezone

    name = db.get_table_name_for_symbol(symbol, "book")
    rows = []
    for i in range(65):
        stamp = 1719400000000 + i*120 + (600 if i > 20 else 0)
        for side in (1, 2):
            for depth in range(20):
                sign = 1 if side == 1 else -1
                price = 120 + ((i//8)%4 + sign*(1+depth))/100
                rows.append(dict(time_msc=stamp, time_utc=datetime.fromtimestamp(stamp/1000, timezone.utc).isoformat(),
                                 type=side, price=round(price, 2), volume=float((i+side*7+depth*4) % 32 + 1)))
    assert db.save_book(name, rows) == len(rows)
    return name


def test_local_book_history_pages_only_complete_registered_snapshots(stream):
    from mt5_extracao.api.chart_book import history
    feed, ctx, _ = stream
    table = seed_recorded_book(ctx.db, "WIN$N")
    recent = history(ctx.db, "WIN$N")
    assert recent["clock"] == "collector_utc" and recent["peak"] == 32
    assert recent["gap_max_ms"] == 720 and recent["gap_min_ms"] == 120
    assert recent["prices"] == sorted(set(recent["prices"]), reverse=True)
    earlier = history(ctx.db, "WIN$N", recent["before"])
    assert len(earlier["items"]) == 5 and earlier["before"] is None and len(recent["items"]) == 60
    assert earlier["items"][-1]["stamp"] + 120 == recent["items"][0]["stamp"] == recent["before"]
    for s in earlier["items"] + recent["items"]:
        assert s["bid"] < s["ask"] and len(s["levels"]) == 40 and not s["limited"] and not s["crossed"]
    with pytest.raises(LookupError):
        history(ctx.db, "WIN_N")
    with pytest.raises(LookupError):
        history(ctx.db, "WIN$N", 1)
    with pytest.raises(ValueError):
        history(ctx.db, "WIN$N\n")
    ctx.db.save_book(table, [dict(time_utc="2026-01-01 00:00:00", time_msc=1767225600000,
                                  type=1, price=120, volume=-1)])
    with pytest.raises(ValueError):
        history(ctx.db, "WIN$N")
    assert not feed.counts and not feed.calls and not feed.books


def test_book_merges_only_limit_orders_and_releases_subscription(stream):
    feed, _, start = stream
    book = start("depth")
    data = book.read()
    assert data["levels"] == [dict(price=12004, bid=None, ask=5., rank=2, cumulative=13.5),
                              dict(price=12002, bid=None, ask=8.5, rank=1, cumulative=8.5),
                              dict(price=12000, bid=4., ask=None, rank=1, cumulative=4.),
                              dict(price=11998, bid=20., ask=None, rank=2, cumulative=24.)]
    assert data["totals"]["1"] == dict(bid=4., ask=8.5, bid_pct=32, ask_pct=68)
    for count in ("5", "10", "20"):
        assert data["totals"][count] == dict(bid=24., ask=13.5, bid_pct=64, ask_pct=36)
    assert book.read()["available"]
    assert feed.books == [("add", "QA"), ("get", "QA"), ("get", "QA")]
    feed.offers.append(BookInfo(2, 120.03, 1, 1))
    assert not book.read()["available"]
    book.close()
    assert feed.books.count(("release", "QA")) == 1
    feed.offers = None
    assert not book.read()["available"]
    assert feed.books.count(("release", "QA")) == 2


def test_book_can_warm_up_without_accumulating_registrations_or_showing_stale_levels(stream):
    feed, _, start = stream
    book = start("depth")
    initial, feed.offers = feed.offers, ()
    empty = book.read()
    assert not empty["available"] and not empty["levels"]
    feed.offers = initial
    assert book.read()["levels"]
    feed.offers = [BookInfo(3, 0, 10, 10.)]
    assert not book.read()["levels"]
    book.close()
    book.close()
    assert feed.books == [(action, "QA") for action in ["add", "get", "get", "get", "release"]]


def test_tape_replaces_boundary_preserves_ties_and_reports_missing_side(stream):
    feed, _, start = stream
    tape = start("tape")
    t = feed.stamp
    feed.trades = [(t-60000, 120, 900, 32), (t-5000, 120, 1, 8 | 64),
                   (t-20, 120, 10, 2), (t-10, 120, 2, 8), (t, 120.02, 2.5, 8 | 32)]
    initial = tape.read()["tape"]
    assert initial["count"] == 3 and initial["unknown"] == 2 and initial["delta"] == 1.5
    assert [t["cumulative"] for t in initial["rows"]] == [1.5, -1, -1]
    assert tape.read()["tape"] == initial
    feed.trades += [feed.trades[-1], (t, 120, 5, 32 | 64)]
    result = tape.read()["tape"]
    assert feed.windows[-1] == t//1000
    assert result["count"] == 5 and result["unknown"] == 7
    assert result["buy"] == 5 and result["sell"] == 1 and result["delta"] == 4
    assert result["levels"][0]["volume"] == 8 and result["levels"][0]["delta"] == -1
    feed.trades += [(t, 120, 1, 8)] * MAX_TRADES
    assert not tape.read()["available"]
    feed.trades = [(t, 120, 1, 16)]
    assert tape.read()["tape"]["delta"] is None
    feed.trades = []
    assert tape.read()["tape"]["rows"] == []


def test_quote_regains_priority_between_slow_panel_reads_without_starving_the_others():
    pytest.importorskip("fastapi")
    from mt5_extracao.api.server import _poll_order
    from mt5_extracao.api.topics import resolve
    price = "quote:principal:QA:M1"
    panels = ["chart:principal:QA:M1", "watch:principal:QA", "positions:principal", "orders:principal"]
    subscriptions = {name: (*resolve(name), "", 0., 0) for name in [*panels, price]}
    now = 10.
    def clock():
        return now

    seen = []
    for name, started in _poll_order(subscriptions, now, clock):
        topic, params, digest, _, seq = subscriptions[name]
        subscriptions[name] = (topic, params, digest, started, seq+1)
        seen.append(name)
        if name != price:
            assert started == 10.
        # Uma cotação lenta seguida de tópicos sem custo também precisa ceder a vez.
        now += .10 if name == price else .06 if name in panels[:2] else 0.
    assert seen == [price, panels[0], price, panels[1], price, *panels[2:]]
    del subscriptions[price]
    assert list(_poll_order(subscriptions, now, clock)) == [(name, now) for name in panels]


def test_market_pace_is_local_to_one_subscription_and_leaves_background_topics_alone():
    for name, times in {"quote": (20, 40, 100), "depth": (80, 200, 400), "tape": (100, 250, 500)}.items():
        topic = topics.TOPICS[name]
        assert [topics.market_pace(topic, p).interval_s * 1000
                for p in ("fast", "standard", "eco")] == list(times)
        assert topic.interval_s * 1000 == times[1]
    for name in ("chart", "watch", "positions", "intents", "jobs"):
        assert topics.market_pace(topics.TOPICS[name], "fast") is topics.TOPICS[name]


def test_ws_shares_a_due_quote_and_registered_depth_without_sharing_sequence(stream):
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient
    from mt5_extracao.api.server import create_app

    feed, ctx, start = stream
    feed.running = True
    get = feed.market_book_get

    def opening(symbol):
        result = get(symbol)
        if feed.books.count(("get", "QA")) == 1:
            # A primeira leitura abre a assinatura. Ao voltar, ambas estão vencidas.
            time.sleep(.11)
        return result

    feed.market_book_get = opening
    with remote_feed(feed) as remote:
        ctx.gateway = TerminalGateway(ctx.config_path, provider=lambda: remote)
        guard = session.SessionGuard(key="test", port=18765)
        app = session.GuardMiddleware(create_app(ctx, guard), guard, session.content_security_policy(guard.origins()))
        client = TestClient(app, base_url="http://127.0.0.1:18765")
        quote, ladder = "quote:principal:QA:M1", "depth:principal:QA:M1"
        with client.websocket_connect("ws://127.0.0.1:18765/api/ws", headers={session.KEY_HEADER: guard.key}) as ws:
            ws.send_json({"op": "subscribe", "topics": [quote], "market_pace": "fast", "market_id": 1})
            assert ws.receive_json()["topic"] == quote
            ws.send_json({"op": "subscribe", "topics": [ladder], "market_pace": "fast", "market_id": 2})
            latest = None
            for _ in range(30):
                state = ws.receive_json()
                assert state["data"]["available"] and state["snapshot"] == (state["seq"] == 1)
                assert state["market_id"] == (1 if state["topic"] == quote else 2)
                if state["topic"] == quote:
                    latest = state
                elif state["seq"] == 2:
                    assert state["topic"] == ladder and latest and latest["seq"] >= 2
                    assert latest["data"]["stamp"] == state["data"]["stamp"]
                    assert latest["data"]["read_ms"] == state["data"]["read_ms"]
                    assert latest["data"]["interval_ms"] == 20 and state["data"]["interval_ms"] == 80
                    break
            else:
                pytest.fail("A escada não recebeu a atualização conjunta.")
            assert remote._quote_depth_reader is not None and remote._quote_depth_reader is not NotImplemented
        assert feed.books.count(("add", "QA")) == feed.books.count(("release", "QA")) == 1
        assert not feed.calls


def test_ws_validates_scope_and_frees_book_on_disconnect(tmp_path):
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient
    from mt5_extracao.api.server import create_app
    ctx = _replay_context(tmp_path)
    feed = MarketFeed()
    ctx.gateway = TerminalGateway(ctx.config_path, provider=lambda: feed)
    guard = session.SessionGuard(key="test", port=18765)
    app = session.GuardMiddleware(create_app(ctx, guard), guard, session.content_security_policy(guard.origins()))
    client = TestClient(app, base_url="http://127.0.0.1:18765")
    url = "ws://127.0.0.1:18765/api/ws"
    with client.websocket_connect(url, headers={session.KEY_HEADER: guard.key}) as ws:
        ws.send_json({"op": "subscribe", "topics": ["quote:other:QA:M1", "depth:principal:QA:XX"]})
        assert [ws.receive_json()["type"] for _ in range(2)] == ["error", "error"]
        for pace in (True, "0.0001", None, 0, [], "turbo"):
            ws.send_json({"op": "subscribe", "topics": ["quote:principal:QA:M1"], "market_pace": pace})
            assert ws.receive_json()["type"] == "error"
        assert not feed.books and not feed.counts
        grid = [f"chart:principal:QA:M{i}" for i in [1, 2, 3, 4, 5, 6, 10]]
        for invalid in (True, 0, None, "5", 2**53):
            ws.send_json({"op": "subscribe", "topics": [grid[0]], "market_id": invalid})
            assert ws.receive_json()["type"] == "error"
        ws.send_json({"op": "subscribe", "topics": grid, "market_id": 1})
        denied = ws.receive_json()
        assert denied["type"] == "error" and denied["topic"] == grid[-1]
        for item in grid[:-1]:
            state = ws.receive_json()
            assert state["topic"] == item and state["market_id"] == 1
            assert len(state["data"]["bars"]) == 180
        ws.send_json({"op": "unsubscribe", "topics": grid})
        ws.send_json({"op": "subscribe", "topics": grid[:1], "market_id": 2})
        returned = ws.receive_json()
        assert returned["market_id"] == 2 and returned["snapshot"] and returned["data"]["bars"]
        ws.send_json({"op": "unsubscribe", "topics": grid[:1]})
        topic = "tape:principal:QA:M1"
        feed.trades = [(feed.stamp-7000, 120, 10, 8), (feed.stamp-100, 120.01, 2, 32)]
        for choice in (True, 0, "5", 61, {}, None):
            ws.send_json({"op": "subscribe", "topics": [topic], "tape_seconds": choice})
            assert ws.receive_json()["type"] == "error"
        assert not feed.windows
        for seconds in (60, 30, 15, 5):
            ws.send_json({"op": "subscribe", "topics": [topic], "tape_seconds": seconds})
            sample = ws.receive_json()["data"]
            assert sample["window_seconds"] == seconds and sample["interval_ms"] == 250
            assert sample["tape"]["end"] - sample["tape"]["start"] == seconds * 1000
            assert sample["tape"]["count"] == (1 if seconds == 5 else 2)
            ws.send_json({"op": "unsubscribe", "topics": [topic]})
        ws.send_json({"op": "subscribe", "topics": ["quote:principal:QA:M1", "depth:principal:QA:M1"],
                      "market_pace": "fast"})
        for topic in ("quote", "depth"):
            msg = ws.receive_json()
            assert msg["snapshot"] and msg["topic"].startswith(topic)
            assert msg["class"] == topics.CONFLATABLE
            assert msg["data"]["read_ms"] >= 0 and msg["data"]["available"]
            assert msg["data"]["interval_ms"] == (20 if topic == "quote" else 80)
            assert "Somente Teste" not in json.dumps(msg)
        feed.bid += 1
        tick = ws.receive_json()
        assert tick["topic"].startswith("quote") and tick["data"]["bid"] == feed.bid
    assert feed.books[-1] == ("release", "QA")


def _trade_desk(stream, tmp_path):
    from tests.test_mt5_plus_chart_trading import place, command
    feed, ctx, _ = stream
    args = dict(source="terminal", symbol="QA", timeframe="M1")
    state = market_session(ctx, dict(args, op="sync"))
    args["book"] = state["book"]

    def transact(op="sync", cmd=None, **extra):
        fields = {"command": cmd} if cmd else {}
        return market_session(ctx, dict(args, op=op, **fields, **extra))

    def order(scope, kind="market", side="compra", volume=1):
        level = (feed.ask if side == "compra" else feed.bid)
        sign = 1 if side == "compra" else -1
        if kind == "limit":
            level -= sign*4
        return place(tmp_path/"test.ini", side=side, price=level, kind=kind, scope=scope, volume=volume,
                     stop=level-6*sign, target=level+10*sign, expected_seq=transact()["seq"])

    def group(action, scope, **extra):
        return command(tmp_path/"test.ini", action, scope=scope, expected_seq=transact()["seq"], **extra)
    return transact, order, group


def test_cancel_and_flatten_are_atomic_scoped_and_use_liquidation_side(stream, tmp_path):
    from mt5_extracao.api import simulation as sim
    transact, order, group = _trade_desk(stream, tmp_path)
    first, second = sim.PORTFOLIOS
    for scope in (first, second):
        transact("confirm", order(scope))
        transact("confirm", order(scope, "limit"))
    cancel = group("chart.cancel_all", first)
    assert [w["pending"] for w in transact("preview", cancel)["wallets"]] == [0, 1]
    assert [w["pending"] for w in transact()["wallets"]] == [1, 1]
    assert [w["open"] for w in transact("confirm", cancel)["wallets"]] == [1, 1]
    assert [w["pending"] for w in transact("confirm", cancel)["wallets"]] == [0, 1]
    transact("confirm", order(first, "limit"))
    transact("confirm", order(first, side="venda"))
    close = group("chart.flatten", first)
    with pytest.raises(sim.SimulationError):
        transact("confirm", dict(close, scope=sim.ACCOUNT))
    with pytest.raises(sim.SimulationError):
        transact("confirm", dict(close, price=12000))
    with pytest.raises(sim.SimulationError):
        transact("confirm", dict(close, expected_seq=0))
    with pytest.raises(sim.SimulationError):
        sim.run(ctx_path := tmp_path/"test.ini", close)
    assert sim.run(ctx_path)["seq"] == 0
    closed = transact("confirm", close)
    assert [(w["open"], w["pending"]) for w in closed["wallets"]] == [(0, 0), (1, 1)]
    assert [d["price"] for d in closed["deals"][-2:]] == [12000, 12002]
    assert closed["wallets"][0]["realized"] == -8
    assert closed["wallets"][1]["realized"] == -1
    assert transact("confirm", close)["digest"] == closed["digest"]


@pytest.mark.parametrize("side", ["compra", "venda"])
def test_reverse_is_close_then_open_without_double_counting_or_partial_commit(stream, tmp_path, side):
    from mt5_extracao.api import simulation as sim
    transact, order, group = _trade_desk(stream, tmp_path)
    opened = transact("confirm", order(sim.SCOPE, side=side, volume=2))
    reverse = group("chart.reverse", sim.SCOPE, stop_ticks=7, target_ticks=10)
    for bad in (0, 2, True, 100, -1, "8"):
        with pytest.raises(sim.SimulationError):
            transact("confirm", dict(reverse, stop_ticks=bad))
        assert transact()["digest"] == opened["digest"]
    preview = transact("preview", reverse)
    assert transact()["digest"] == opened["digest"]
    result = transact("confirm", reverse)
    assert result["wallets"] == preview["wallets"]
    assert result["wallets"][0]["sides"] == [dict(side="venda" if side == "compra" else "compra",
                                                    volume=2, average=12000 if side == "compra" else 12002)]
    assert [d["entry"] for d in result["deals"]] == [0, 1, 0]
    assert result["events"][-1]["state"] == "POSICAO_INVERTIDA"
    assert transact("confirm", reverse)["seq"] == result["seq"]


def test_cancel_and_reverse_recheck_server_sequence_and_freshness(stream, tmp_path):
    from mt5_extracao.api import simulation as sim
    feed, _, _ = stream
    transact, order, group = _trade_desk(stream, tmp_path)
    transact("confirm", order(sim.SCOPE))
    reverse = group("chart.reverse", sim.SCOPE, stop_ticks=7, target_ticks=10)
    transact("preview", reverse)
    feed.age = 30000
    with pytest.raises(sim.SimulationError):
        transact("confirm", reverse)
    feed.age = 0
    transact("confirm", order(sim.SCOPE, "limit"))
    with pytest.raises(sim.SimulationError):
        transact("confirm", reverse)
    with pytest.raises(sim.SimulationError, match="pendências"):
        transact("preview", group("chart.reverse", sim.SCOPE, stop_ticks=7, target_ticks=10))
    assert transact()["wallets"][0]["pending"] == 1


def test_reverse_preserves_other_wallet_position_and_limit(stream, tmp_path):
    from mt5_extracao.api import simulation as sim
    transact, order, group = _trade_desk(stream, tmp_path)
    first, second = sim.PORTFOLIOS
    transact("confirm", order(first))
    transact("confirm", order(second))
    before = transact("confirm", order(second, "limit"))
    command = group("chart.reverse", first, stop_ticks=7, target_ticks=10)
    result = transact("confirm", command)
    assert result["wallets"][1] == before["wallets"][1]
    assert [i for i in result["intents"] if i["scope"] == second] == [
        i for i in before["intents"] if i["scope"] == second]


def test_compact_sync_only_reuses_closed_bar_atr_and_reloads_at_rollover(stream, monkeypatch):
    feed, ctx, _ = stream
    request = dict(symbol="QA", timeframe="M1", source="terminal", op="sync")
    original = market_session(ctx, request)
    args = dict(request, book=original["book"], compact=True)
    feed.bid -= 2
    same = market_session(ctx, args)
    assert feed.counts == [180, 1] and same["quote"]["atr"] == original["quote"]["atr"]
    assert same["quote"]["bid"] == feed.bid and same["seq"] > original["seq"]
    feed.stamp += 60000
    monkeypatch.setattr(time, "time_ns", lambda: feed.stamp * 10**6)
    next_bar = market_session(ctx, args)
    assert feed.counts[-2:] == [1, 180]
    assert not next_bar["history"] and next_bar["remaining"] == 0
    assert next_bar["quote"]["bar"]["time"] == same["quote"]["bar"]["time"] + 60
    assert market_session(ctx, request)["quote"] == next_bar["quote"]


def test_follow_marks_every_price_and_defers_only_the_full_dossier_until_read_or_stop(stream, tmp_path):
    from mt5_extracao.api import simulation as sim
    feed, _, _ = stream
    transact, order, _ = _trade_desk(stream, tmp_path)
    initial = transact("confirm", order(sim.SCOPE))
    assert initial["digest"]
    feed.bid, feed.ask = 12002, 12004
    mark = transact(compact=True, follow_seq=initial["seq"])
    assert mark["digest"] is None and mark["seq"] == initial["seq"] + 1 and mark["floating"] == 0
    receipt = transact(compact=True)
    assert receipt["digest"] and dict(mark, digest=receipt["digest"]) == receipt
    assert transact()["digest"] == receipt["digest"]
    feed.bid, feed.ask = 11995, 11997
    stopped = transact(compact=True, follow_seq=mark["seq"])
    assert stopped["digest"] and stopped["wallets"][0]["open"] == 0
    assert stopped["digest"] == transact()["digest"]


@pytest.mark.parametrize("side", ("compra", "venda"))
def test_compact_ledger_keeps_all_prior_prices_for_trailing_and_matches_full_receipts(stream, tmp_path, side):
    from mt5_extracao.api import simulation as sim
    feed, _, _ = stream
    transact, order, _ = _trade_desk(stream, tmp_path)
    entry = dict(order(sim.SCOPE, side=side), method="trailing_barras", parameter=3)
    state = transact("confirm", entry)
    sign = 1 if side == "compra" else -1
    base = feed.bid if sign == 1 else feed.ask

    def compare_receipt(compact, full, *, passive):
        assert len(full["history"]) == 180
        last = full["history"][-1]
        assert {key: last[key] for key in ("time", "open", "high", "low", "close")} == full["quote"]["bar"]
        assert full["digest"]
        assert compact == dict(full, history=[], digest=None if passive else full["digest"])

    # As duas primeiras observações só marcam preço. A partir da terceira,
    # cada novo extremo deve gerar uma alteração de stop e um recibo completo.
    for move, locked in zip((1, 3, 4, 6, 7, 8, 9), (None, None, 0, 1, 3, 4, 6)):
        feed.bid = base + sign * move - (2 if sign == -1 else 0)
        feed.ask = feed.bid + 2
        mark = transact(compact=True, follow_seq=state["seq"])
        assert mark["seq"] == state["seq"] + (1 if locked is None else 2)
        state = transact()
        compare_receipt(mark, state, passive=locked is None)
        if locked is not None:
            assert mark["events"][-1]["action"] == "chart.tighten"
            assert mark["intents"][0]["protection"]["stop"] == 12000 + sign * locked
        assert state["wallets"][0]["open"] == 1
    # O trailing considera as três observações anteriores. Na venda, o
    # histórico é de bids e a liquidação usa o ask.
    stop = state["intents"][0]["protection"]["stop"]
    assert stop == base + 6*sign - (2 if sign == -1 else 0)
    feed.bid = stop - (2 if sign == -1 else 0)
    feed.ask = feed.bid + 2
    closed = transact(compact=True, follow_seq=state["seq"])
    compare_receipt(closed, transact(), passive=False)
    assert closed["wallets"][0]["open"] == 0 and closed["deals"][-1]["price"] == stop


def test_idle_follow_does_not_grow_journal_and_never_skips_a_stop_in_either_wallet(stream, tmp_path):
    from mt5_extracao.api import simulation as sim
    feed, _, _ = stream
    transact, order, _ = _trade_desk(stream, tmp_path)
    initial = transact()
    for n in range(20):
        feed.bid += 1
        feed.ask += 1
        obs = transact(compact=True, follow_seq=initial["seq"])
        assert obs["observation"] and obs["seq"] == initial["seq"] and obs["quote"]["bid"] == feed.bid
        assert "intents" not in obs and "digest" not in obs
    for bad in (True, "1", 0, 2**53):
        with pytest.raises(SimulationError):
            transact(compact=True, follow_seq=bad)
    marked = transact(compact=True)
    assert marked["seq"] == initial["seq"]+1 and marked["events"][-1]["state"] == "COTACAO"
    entry = order(sim.PORTFOLIOS[1])
    with pytest.raises(SimulationError):
        transact("preview", entry, follow_seq=marked["seq"])
    opened = transact("confirm", entry)
    assert transact(compact=True, follow_seq=marked["seq"])["digest"] == opened["digest"]
    feed.bid -= 10
    feed.ask -= 10
    closed = transact(compact=True, follow_seq=opened["seq"])
    assert closed["wallets"][1]["open"] == 0 and closed["deals"][-1]["price"] == feed.bid
    assert transact(compact=True, follow_seq=closed["seq"])["observation"]
