"""Fonte de teste local com bid/ask e relógio do servidor independentes do diário."""
import time
from types import SimpleNamespace

import pytest

from mt5_extracao.api import simulation as sim
from mt5_extracao.api.market_simulation import market_session
from tests.test_mt5_plus_chart_trading import place, _replay_context


class Quote:
    price = 10000
    offset = 0
    spread = 2
    age = 0
    owner = (11, "QA")
    def chart_observation(self, symbol, frame):
        stamp = int(time.time()*1000) + self.offset*3600000 - self.age
        tick = SimpleNamespace(bid=self.price/100, ask=(self.price+self.spread)/100, time_msc=stamp)
        bars = [dict(time=stamp//60000*60-i*60, high=100.01, low=99.99, open=100, close=100)
                for i in reversed(range(180))]
        return self.owner, tick, .01, bars


@pytest.fixture
def quote_clock(monkeypatch):
    # A barra de teste não deve mudar enquanto o processo aguarda CPU ou disco.
    clock = SimpleNamespace(seconds=1_700_000_000)
    monkeypatch.setattr(time, "time", lambda: clock.seconds)
    monkeypatch.setattr(time, "time_ns", lambda: clock.seconds * 10**9)
    return clock


@pytest.mark.parametrize("mode", ["fixo", "dinamico", "direcional", "vetor", "reancorado", "reposicao"])
@pytest.mark.parametrize("side", ["compra", "venda"])
def test_live_paper_grid_with_spread_and_restart(tmp_path, mode, side, quote_clock):
    ctx = _replay_context(tmp_path)
    feed = ctx.gateway = Quote()
    base = dict(source="terminal", symbol="QA", timeframe="M1")
    def run(op, **extra):
        return market_session(ctx, dict(base, op=op, **extra))
    state = run("sync")
    base["book"] = state["book"]
    sign = 1 if side == "compra" else -1
    price = 10002 if sign > 0 else 10000
    order = place(tmp_path/"test.ini", side=side, price=price, stop=price-8*sign, target=price+14*sign,
                  expected_seq=state["seq"])
    grid = dict(mode="gradiente_"+mode, levels=1, distance=1 if mode in ("dinamico", "reancorado") else 2)
    if mode == "vetor":
        grid["volumes"] = [1, 2]
    run("preview", command=order, grid=grid)
    assert not run("sync")["deals"]
    feed.price += 1
    with pytest.raises(sim.SimulationError):
        run("confirm", command=order, grid=grid)
    feed.price -= 1
    state = run("confirm", command=order, grid=grid)
    assert len(state["deals"]) == 1 and state["deals"][0]["price"] == price and state["floating"] == -2
    feed.price += sign * (4 if mode in ("direcional", "reancorado", "reposicao") else -2)
    state = run("sync")
    if mode == "reancorado":
        assert state["intents"][1]["chart"]["level"] == price
        assert state["intents"][0]["protection"]["stop"] == price - sign*6
    else:
        assert len(state["deals"]) == 2
    if mode == "direcional":
        assert all(i["protection"]["stop"] == price for i in state["intents"])
    assert run("sync")["deals"] == state["deals"]
    feed.age = 15000
    with pytest.raises(sim.SimulationError):
        run("sync")
    feed.age = 0
    feed.owner = (11, "other")
    with pytest.raises(sim.SimulationError):
        run("sync")
    feed.owner = (11, "QA")
    feed.price += sign * 30
    closed = run("sync")
    assert closed["reserved_plan"] == 0
    assert all(d["price"] == feed.price + (0 if sign > 0 else 2) for d in closed["deals"] if d["entry"])
    assert not sim.run(ctx.config_path)["events"]


@pytest.mark.parametrize("op", ["preview", "confirm"])
def test_quote_with_same_price_but_new_bar_needs_resync(tmp_path, quote_clock, op):
    ctx = _replay_context(tmp_path)
    ctx.gateway = Quote()
    base = dict(source="terminal", symbol="QA", timeframe="M1")
    quote_clock.seconds += 59 - quote_clock.seconds % 60
    first = market_session(ctx, dict(base, op="sync"))
    base["book"] = first["book"]
    order = place(tmp_path/"test.ini", price=10002, stop=9994, target=10016, expected_seq=first["seq"])
    grid = dict(mode="gradiente_fixo", levels=1, distance=2)
    market_session(ctx, dict(base, op="preview", command=order, grid=grid))
    quote_clock.seconds += 1
    with pytest.raises(sim.SimulationError, match="Cotação alterada"):
        market_session(ctx, dict(base, op=op, command=order, grid=grid))
    second = market_session(ctx, dict(base, op="sync"))
    assert second["quote"]["bar"]["time"] == first["quote"]["bar"]["time"] + 60
    assert second["seq"] > first["seq"] and not second["deals"] and not second["intents"]
    order["expected_seq"] = second["seq"]
    market_session(ctx, dict(base, op="preview", command=order, grid=grid))


def test_clock_validates_server_bar_and_utc_age_independently(tmp_path):
    ctx = _replay_context(tmp_path)
    ctx.gateway = Quote()
    ctx.gateway.offset = 2
    data = dict(source="terminal", symbol="QA", timeframe="M1", op="sync")
    with pytest.raises(sim.SimulationError):
        market_session(ctx, data)
    ctx.config["APP"] = {"broker_utc_offset": "2"}
    q = market_session(ctx, data)["quote"]
    assert q["server_stamp"] - q["stamp"] == 7200000
    ctx.gateway.age = 20000
    with pytest.raises(sim.SimulationError):
        market_session(ctx, data)


def test_live_cash_spot_only_partial_dedup_and_no_sale_on_old_tick(tmp_path):
    class Spot(Quote):
        flags = 8
        stamp = int(time.time()*1000) - 2000
        certified = False

        def cash_contract(self, symbol, owner):
            return self.certified

        def chart_observation(self, symbol, frame):
            owner, tick, step, bars = super().chart_observation(symbol, frame)
            tick.time_msc = self.stamp
            delta = self.stamp//60000*60 - bars[-1]["time"]
            for bar in bars:
                bar["time"] += delta
            tick.flags, tick.last, tick.volume_real = self.flags, self.price/100, 100
            return owner, tick, step, bars

    ctx = _replay_context(tmp_path)
    feed = ctx.gateway = Spot()
    base = dict(source="terminal", symbol="PETR4", timeframe="M1")
    def run(op="sync", **extra):
        return market_session(ctx, dict(base, op=op, **extra))["cash"]

    base["book"] = market_session(ctx, dict(base, op="sync"))["book"]
    plan = dict(cash=2500000, low=9900, fee=50, levels=1, sell=100)
    assert run() is None
    with pytest.raises(sim.SimulationError):
        run("cash_arm", revision=1, cash_plan=plan)
    feed.certified = True
    state = run()
    armed = run("cash_arm", revision=state["seq"], cash_plan=plan)
    assert armed["orders"][0]["remaining"] == 200 and not armed["shares"]
    with pytest.raises(sim.SimulationError):
        run("cash_arm", revision=state["seq"], cash_plan=plan)
    feed.flags, feed.price = 2, 9900
    feed.stamp += 10
    assert not run()["fills"]
    feed.flags = 8
    feed.stamp += 10
    bought = run()
    assert bought["shares"] == 100 and bought["equity"] == 2499950
    assert run() == bought
    assert run("cash_exit", revision=bought["seq"])["shares"] == 100
    assert run()["shares"] == 100
    feed.stamp += 10
    feed.price = 10000
    sold = run()
    assert sold["shares"] == 0 and sold["cash"] == 2509900 and len(sold["fills"]) == 2
    feed.certified = False
    with pytest.raises(sim.SimulationError):
        run()


def test_background_refuses_unowned_and_visible_fallback(tmp_path, monkeypatch):
    from mt5_extracao.api import backstage
    ctx = _replay_context(tmp_path)
    monkeypatch.setattr(backstage.shutil, "which", lambda cmd: None)
    with pytest.raises(RuntimeError, match="Tela privada"):
        backstage._wrapper(["test"], tmp_path)
    with pytest.raises(ValueError):
        backstage.control(ctx, "start_order", tmp_path)
    monkeypatch.setattr(ctx.gateway, "status", lambda **kw: {"terminal": {"connected": True, "trade_allowed": True}})
    with pytest.raises(RuntimeError, match="preservada"):
        backstage.control(ctx, "background", tmp_path)
    assert "Enabled=0" in backstage.NO_TRADING and "AllowLiveTrading=0" in backstage.NO_TRADING


@pytest.mark.parametrize("year,month,days", [(2026, 2, 28), (2028, 2, 29), (2026, 4, 30), (2026, 12, 31)])
def test_live_month_uses_calendar_boundary(tmp_path, monkeypatch, year, month, days):
    from datetime import datetime, timezone
    opening = int(datetime(year, month, 1, tzinfo=timezone.utc).timestamp())
    closing = opening + days * 86400

    class Monthly(Quote):
        def chart_observation(self, symbol, frame):
            assert frame == 49153
            owner, tick, step, bars = super().chart_observation(symbol, frame)
            for i, row in enumerate(reversed(bars)):
                y, m = divmod(year * 12 + month - 1 - i, 12)
                row["time"] = int(datetime(y, m + 1, 1, tzinfo=timezone.utc).timestamp())
            return owner, tick, step, bars

    ctx = _replay_context(tmp_path)
    ctx.gateway = Monthly()
    data = dict(source="terminal", symbol="QA", timeframe="MN1", op="sync")
    now = closing - 1
    monkeypatch.setattr(time, "time_ns", lambda: now * 10**9)
    monkeypatch.setattr(time, "time", lambda: now)
    assert market_session(ctx, data)["quote"]["duration"] == days * 86400
    now = closing
    with pytest.raises(sim.SimulationError, match="fora da barra"):
        market_session(ctx, data)
