"""Negociação exclusivamente no instrumento fictício SIM, com o diário de Operar."""
import uuid

import pytest

from mt5_extracao.api import simulation as sim


def command(path, action, **fields):
    snapshot = sim.run(path)
    return dict(action=action, request_id=str(uuid.uuid4()), scope=fields.pop("scope", snapshot["scope"]),
                expected_seq=fields.pop("expected_seq", snapshot["seq"]), **fields)


def place(path, kind="market", side="compra", price=100, **extra):
    return command(path, "chart.place", **dict(dict(intent_id=str(uuid.uuid4()), side=side, kind=kind,
                  level=price, limit_price=None, stop=None, target=None, volume=1, account_mode="hedging",
                  validity="gtc", method="ponto_fixo", parameter=1, scope=sim.SCOPE), **extra))


def tick(path, price):
    return sim.run(path, command(path, "mark", price=price))


@pytest.mark.parametrize("side,sign", [("compra", 1), ("venda", -1)])
@pytest.mark.parametrize("kind", ["market", "market_next_open", "limit", "stop", "stop_limit"])
def test_chart_order_touch_gap_replay_and_cash(tmp_path, kind, side, sign):
    path = tmp_path / "book.ini"
    expected = 100 if kind in ("market", "market_next_open") else 100 + sign * (-2 if kind == "limit" else 2)
    order = place(path, kind, side, expected, limit_price=100 + sign if kind == "stop_limit" else None)
    state = sim.run(path, order)
    assert sim.run(path, order) == state
    if kind != "market":
        assert not state["deals"] and state["reserved"] > 0
        if kind != "market_next_open":
            assert not tick(path, 100)["deals"]
        if kind == "stop_limit":
            armed = tick(path, 100 + sign * 3)
            assert not armed["deals"] and armed["intents"][0]["triggered"]
            expected = 100 + sign
        else:
            expected += sign * (-1 if kind == "limit" else 1)
        state = tick(path, expected)
    assert len(state["deals"]) == 1 and state["deals"][0]["price"] == expected
    assert state["reserved"] == 0 and state["exposure"] == 12 + sign * (expected - 100)
    cut = state["seq"], state["digest"], state["risk_day"]
    assert tick(path, expected + sign * 3)["floating"] == 3
    closing = command(path, "chart.close", intent_id=order["intent_id"], volume=1, scope=sim.SCOPE)
    result = sim.run(path, closing)
    assert sim.run(path, closing) == result
    assert len(result["deals"]) == 2 and result["balance"] == result["equity"] == 10001
    assert result["calendar"]["days"][0]["net"] == 1
    assert result["performance"]["summary"]["net"] == 1
    assert sim.run(path, cut=cut) == state


def test_chart_drag_refused_stale_canceled_and_no_manual_fill(tmp_path):
    path = tmp_path / "sim.ini"
    order = place(path, "limit", price=98, stop=93, target=103)
    before = sim.run(path, order)
    uid = order["intent_id"]
    change = command(path, "chart.move", intent_id=uid, field="level", price=97)
    for forged in (dict(change, price=101), dict(change, price=True), dict(change, scope=sim.PORTFOLIOS[1]),
                   command(path, "fill", intent_id=uid, volume=1), command(path, "accept", intent_id=uid),
                   command(path, "chart.fill", intent_id=uid, price=97), dict(change, field="scope")):
        with pytest.raises(sim.SimulationError):
            sim.run(path, forged)
        assert sim.run(path) == before
    assert sim.run(path, change)["reserved"] == 9
    stale = command(path, "chart.move", intent_id=uid, field="target", price=102)
    assert not tick(path, 98)["deals"]
    with pytest.raises(sim.SimulationError):
        sim.run(path, stale)
    state = sim.run(path, command(path, "cancel", intent_id=uid))
    assert state["reserved"] == 0 and not state["deals"]


def test_chart_move_protection_partial_then_gap(tmp_path):
    path = tmp_path / "sim.ini"
    order = place(path, "stop", price=102, volume=2, stop=97, target=108)
    sim.run(path, order)
    assert tick(path, 103)["exposure"] == 30
    uid = order["intent_id"]
    sim.run(path, command(path, "chart.move", intent_id=uid, field="stop", price=101))
    assert tick(path, 105)["floating"] == 4
    sim.run(path, command(path, "chart.close", intent_id=uid, volume=1))
    end = tick(path, 99)
    assert end["balance"] == 9994 and end["exposure"] == 0
    assert [d["profit"] for d in end["deals"]] == [0, 2, -4]
    assert end["events"][-1]["trigger"] == "stop"


def test_chart_expiry_and_halt_keep_exit_working(tmp_path, monkeypatch):
    path = tmp_path / "sim.ini"
    now = 1_000_000_000
    from types import SimpleNamespace
    monkeypatch.setattr(sim, "time", SimpleNamespace(time_ns=lambda: now * 1000000))
    sim.run(path, place(path, stop=96, target=104))
    sim.run(path, place(path, "limit", price=98, validity="minute"))
    sim.run(path, command(path, "halt"))
    with pytest.raises(sim.SimulationError):
        sim.run(path, place(path))
    assert tick(path, 97)["reserved"] > 0
    now += 60000
    end = tick(path, 95)
    assert end["intents"][1]["state"] == "EXPIRADA"
    assert end["balance"] == 9993 and end["exposure"] == end["reserved"] == 0


@pytest.mark.parametrize("mode", ["netting", "exchange"])
def test_chart_shared_ownership_has_no_implicit_reversal(tmp_path, mode):
    path = tmp_path / "sim.ini"
    sim.run(path, place(path, account_mode=mode))
    state = sim.run(path, place(path, account_mode=mode))
    assert state["exposure"] == 24
    assert state["net_position"]["average"] == 100 and state["net_position"]["volume"] == 2
    for other in (place(path, account_mode=mode, scope=sim.PORTFOLIOS[1]),
                  place(path, account_mode=mode, side="venda"), place(path),
                  command(path, "reserve", intent_id=str(uuid.uuid4()), side="venda", volume=1)):
        with pytest.raises(sim.SimulationError):
            sim.run(path, other)
    assert sim.run(path) == state


def test_chart_rejects_excess_risk_foreign_modes_and_bad_prices(tmp_path):
    path = tmp_path / "sim.ini"
    for fields in (dict(method="martingale"), dict(account_mode="REAL"), dict(scope="DEMO"),
                   dict(kind="stop", price=105, volume=3), dict(kind="limit", price=101),
                   dict(kind="stop_limit", price=101, limit_price=102), dict(price=99),
                   dict(kind="stop", price=102, validity="forever"), dict(volume=True)):
        with pytest.raises(sim.SimulationError):
            sim.run(path, place(path, **fields))
    assert sim.run(path)["seq"] == 0


def test_calendar_overnight_blocks_fill_but_never_protection(tmp_path, monkeypatch):
    from types import SimpleNamespace
    path = tmp_path / "sim.ini"
    minute = 23 * 60
    monkeypatch.setattr(sim, "time", SimpleNamespace(time_ns=lambda: minute * 60_000_000_000))
    calendar = dict(ranges=[[1380, 60]], weekdays=[3, 4], month_days=[1, 2])
    sim.run(path, place(path, "limit", price=98, calendar=calendar))
    minute += 90
    sim.run(path, place(path, stop=99, calendar=calendar))
    minute += 30
    state = tick(path, 98)
    assert state["reserved"] == 10 and state["exposure"] == 0 and state["realized"] == -4
    with pytest.raises(sim.SimulationError):
        sim.run(path, place(path, price=98, calendar=calendar))
    minute += 22 * 60
    assert tick(path, 97)["intents"][0]["entry_price"] == 97


@pytest.mark.parametrize("method,stop", [("break_even", 100), ("trailing_points", 103),
                                         ("trailing_atr", 102), ("trailing_barras", 100)])
def test_simulated_dynamic_stops(tmp_path, method, stop):
    path = tmp_path / "sim.ini"
    for price in (99, 100, 99, 100):
        sim.run(path, command(path, "chart.quote", price=price))
    order = place(path, method=method, stop=96)
    sim.run(path, order)
    assert tick(path, 104)["intents"][0]["protection"]["stop"] == stop
    with pytest.raises(sim.SimulationError):
        sim.run(path, command(path, "chart.move", intent_id=order["intent_id"], field="stop", price=95))
    assert tick(path, stop)["realized"] == stop - 102


@pytest.mark.parametrize("method", ["time_exit", "session_exit", "signal_exit", "signal_guard"])
def test_chart_automatic_closing_methods(tmp_path, monkeypatch, method):
    from types import SimpleNamespace
    path = tmp_path / "sim.ini"
    now = sim.DAY_MS - 60_000
    monkeypatch.setattr(sim, "time", SimpleNamespace(time_ns=lambda: now * 1_000_000))
    sim.run(path, command(path, "chart.quote", price=100))
    sim.run(path, place(path, method=method))
    now += 60_000
    state = tick(path, 99)
    assert state["realized"] == -3 and not state["exposure"]
    assert state["events"][-1]["trigger"] == ("stop" if method == "signal_guard" else method)


@pytest.mark.parametrize("mode", ["hedging", "netting", "exchange"])
def test_chart_plan_at_entry_reprices_and_closes_legs(tmp_path, mode):
    from mt5_extracao.api import chart_orders
    path = tmp_path / "sim.ini"
    order = place(path, "limit", price=99, account_mode=mode, volume=3,
                  targets=[dict(price=101, percent=40, stop=94), dict(price=104, percent=60, stop=93)])
    review = chart_orders.preview(path, order)
    assert review["net"] == dict(stop=-23, target=6) and review["risk"] == 33
    assert [leg["volume"] for leg in review["legs"]] == [1, 2]
    assert sim.run(path)["seq"] == 0
    sim.run(path, order)
    assert tick(path, 98)["intents"][0]["protection"]["estimate"]["at_targets"] == 9
    after = tick(path, 101)
    assert after["exposure"] == 20 and after["intents"][0]["open"] == 2
    if mode != "hedging":
        assert after["net_position"]["volume"] == 2 and after["net_position"]["average"] == 98
    assert tick(path, 105)["performance"]["summary"]["net"] == 11
    assert sim.run(path, cut=(after["seq"], after["digest"], after["risk_day"])) == after


def test_chart_leg_volume_failures_and_gap_through_stop(tmp_path):
    path = tmp_path / "sim.ini"
    targets = [dict(price=103, percent=50), dict(price=105, percent=50)]
    order = place(path, "limit", price=98, stop=96, targets=targets, volume=2)
    for invalid in (dict(order, volume=1), dict(order, target=104), dict(order, method="break_even"),
                    dict(order, targets=list(reversed(targets))), dict(order, stop=None)):
        with pytest.raises(sim.SimulationError):
            sim.run(path, invalid)
    assert sim.run(path)["seq"] == 0
    sim.run(path, order)
    with pytest.raises(sim.SimulationError):
        sim.run(path, command(path, "chart.move", intent_id=order["intent_id"], field="level", price=95))
    result = tick(path, 93)
    assert result["exposure"] == result["reserved"] == 0
    assert result["realized"] == -4 and [d["price"] for d in result["deals"]] == [93, 93]


def test_chart_resize_revalidates_budget_legs_and_expected_revision(tmp_path):
    from mt5_extracao.api import chart_orders
    path = tmp_path / "sim.ini"
    targets = [dict(price=103, percent=50), dict(price=105, percent=50)]
    order = place(path, "limit", price=98, stop=95, targets=targets, volume=2)
    sim.run(path, command(path, "wallet_limit", limit=40))
    with pytest.raises(sim.SimulationError, match="simulação mudou"):
        sim.run(path, order)
    order = place(path, "limit", price=98, stop=95, targets=targets, volume=2)
    state = sim.run(path, order)
    uid = order["intent_id"]
    amend = command(path, "chart.resize", intent_id=uid, volume=4)
    review = chart_orders.preview(path, amend)
    assert review["risk"] == 40 and [leg["volume"] for leg in review["legs"]] == [2, 2]
    for qty in (True, 0, 1, 2, 5):
        with pytest.raises(sim.SimulationError):
            sim.run(path, dict(amend, volume=qty))
    assert sim.run(path) == state
    result = sim.run(path, amend)
    assert result["reserved"] == 40 and sim.run(path, amend) == result
    assert sim.run(path, cut=(state["seq"], state["digest"], state["risk_day"])) == state
    assert tick(path, 98)["exposure"] == 40
    with pytest.raises(sim.SimulationError):
        sim.run(path, command(path, "chart.resize", intent_id=uid, volume=3))
    assert tick(path, 103)["intents"][0]["open"] == 2
    assert tick(path, 105)["performance"]["summary"]["net"] == 16


def test_triggered_limit_resize_keeps_trigger_and_expiry(tmp_path):
    path = tmp_path / "sim.ini"
    order = place(path, "stop_limit", price=104, limit_price=101, validity="hour")
    sim.run(path, order)
    armed = tick(path, 104)
    amend = command(path, "chart.resize", intent_id=order["intent_id"], volume=3)
    candidate = sim.run(path, amend)["intents"][0]
    assert candidate["triggered"] and candidate["expires_at"] == armed["intents"][0]["expires_at"]
    assert tick(path, 101)["deals"][0]["volume"] == 3


def test_chart_competing_orders_only_one_reservation_survives(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    path = tmp_path / "sim.ini"
    sim.run(path, command(path, "chart.quote", price=100))
    orders = [place(path, "stop", price=101, volume=2, scope=scope) for scope in sim.PORTFOLIOS]
    barrier = Barrier(2)

    def execute(order):
        barrier.wait()
        try:
            sim.run(path, order)
            return order
        except sim.SimulationError:
            return None

    with ThreadPoolExecutor(max_workers=2) as threads:
        winners = [item for item in threads.map(execute, orders) if item]
    assert len(winners) == 1
    record = sim.run(path, winners[0])
    assert record["reserved"] == 44 and len(record["intents"]) == 1
    assert len(tick(path, 105)["deals"]) == 1
    assert len(sim.run(path, winners[0])["deals"]) == 1


def test_chart_gap_rollback_includes_quote_and_children(tmp_path, monkeypatch):
    path = tmp_path / "sim.ini"
    order = place(path, "limit", price=98, stop=96)
    original = sim.run(path, order)
    quote = command(path, "chart.quote", price=94)
    append = sim._append

    def interrupt(*args, **kwargs):
        append(*args, **kwargs)
        if kwargs.get("trigger") == "stop":
            raise RuntimeError("interrupção sintética")

    with monkeypatch.context() as scoped:
        scoped.setattr(sim, "_append", interrupt)
        with pytest.raises(RuntimeError, match="interrupção sintética"):
            sim.run(path, quote)
    assert sim.run(path) == original
    receipt = sim.run(path, quote)
    assert receipt["realized"] == -2 and receipt["exposure"] == receipt["reserved"] == 0
    assert sim.run(path, quote) == receipt


def _replay_context(tmp_path):
    import pandas as pd
    from mt5_extracao.api.context import ApiContext
    from mt5_extracao.api.terminal import TerminalGateway
    path = tmp_path / "config.ini"
    path.write_text(f"[DATABASE]\ntype = sqlite\npath = {tmp_path/'bars.db'}\n[BRIDGE]\nenabled = false\n")
    ctx = ApiContext(str(path), gateway=TerminalGateway(str(path), provider=lambda: None), log_dir=tmp_path)
    data = pd.DataFrame({"time": pd.date_range("2025-02-01", periods=180, freq="min"), "open": 1.0900,
                         "close": 1.0900, "high": 1.0901, "low": 1.0899, "tick_volume": 100,
                         "spread": 1, "real_volume": 0})
    for n, value in ((150, 1.0898), (151, 1.0896), (152, 1.0910)):
        data.loc[n, ["close", "low", "high"]] = value, min(value, 1.0899), max(value, 1.0901)
    assert ctx.db.save_ohlcv_data("EURUSD", "1 minuto", data)
    return ctx


def test_market_grid_freezes_atr_reprices_and_replays(tmp_path):
    from mt5_extracao.api.market_simulation import market_session
    ctx = _replay_context(tmp_path)
    base = dict(source="base", symbol="EURUSD", timeframe="M1")
    def run(op, **extra):
        return market_session(ctx, dict(base, op=op, **extra))

    current = run("sync")
    base["book"] = current["book"]
    assert len(current["history"]) == 150 and current["quote"]["bid"] == 10900
    assert current["quote"]["atr"] == 2
    order = place(tmp_path / "blank.ini", price=10900, stop=10892, target=10910,
                  account_mode="netting", expected_seq=current["seq"])
    grid = dict(mode="gradiente_dinamico", levels=2, distance=1)
    for invalid in (dict(grid, levels=7), dict(grid, distance=10), dict(grid, mode="martingale")):
        with pytest.raises(sim.SimulationError):
            run("confirm", command=order, grid=invalid)
    with pytest.raises(sim.SimulationError):
        run("confirm", command=dict(order, stop=10870), grid=grid)
    preview = run("preview", command=order, grid=grid)
    assert preview["reserved_plan"] == 24 and not run("sync")["intents"]
    armed = run("confirm", command=order, grid=grid)
    assert [i["chart"]["level"] for i in armed["intents"]] == [10900, 10898, 10896]
    assert run("confirm", command=order, grid=grid)["seq"] == armed["seq"]
    second = run("next", seq=armed["seq"])
    assert second["net_position"]["volume"] == 2
    with pytest.raises(sim.SimulationError):
        run("next", seq=armed["seq"])
    third = run("next", seq=second["seq"])
    assert third["net_position"]["average"] == 10898
    final = run("next", seq=third["seq"])
    assert final["net"] == final["realized"] == 30
    assert final["reserved_plan"] == 0 and len(final["deals"]) == 6
    assert run("sync")["digest"] == final["digest"]
    assert sim.run(ctx.config_path)["seq"] == 0


def test_market_preset_revision_wallet_and_partial_receipt(tmp_path):
    from mt5_extracao.api.market_simulation import market_session

    ctx = _replay_context(tmp_path)
    base = dict(source="base", symbol="EURUSD", timeframe="M1")
    snap = market_session(ctx, dict(base, op="sync"))
    base["book"] = snap["book"]

    def run(op, **values):
        return market_session(ctx, dict(base, op=op, **values))

    p = dict(scope=sim.SCOPE, name="Escada", version=1, stop=8, target=12,
             method="ponto_fixo", parameter=1, parts="50@5/6,50@10/8")
    for invalid in (dict(p, parts="50@10,50@5"), dict(p, parts="10@2"), dict(p, parts="50@5,50@6/2"),
                    dict(p, version=2), dict(p, scope="REAL"), dict(p, method="desconhecido")):
        with pytest.raises(sim.SimulationError):
            run("save_exit", preset=invalid)
    assert run("save_exit", preset=p)["presets"] == [p]
    assert run("save_exit", preset=p)["presets"] == [p]
    with pytest.raises(sim.SimulationError):
        run("save_exit", preset=dict(p, stop=20))
    run("save_exit", preset=dict(p, version=2, parts="50@6/6,50@10/8"))
    order = place(tmp_path / "blank.ini", side="venda", price=10900, stop=None, target=None,
                  volume=2, expected_seq=snap["seq"], targets=[dict(percent=50, price=10895, stop=10906),
                                                              dict(percent=50, price=10890, stop=10908)])
    ref = dict(name="Escada", version=1)
    for cmd, tag in ((dict(order, scope=sim.PORTFOLIOS[1]), ref), (order, dict(ref, version=2)),
                     (order, dict(ref, version=3)), (dict(order, stop=10908), ref)):
        with pytest.raises(sim.SimulationError):
            run("confirm", command=cmd, preset=tag)
    assert run("preview", command=order, preset=ref)["intents"][0]["exit_preset"] == ref
    assert not run("sync")["intents"]
    opened = run("confirm", command=order, preset=ref)
    assert run("confirm", command=order, preset=ref)["seq"] == opened["seq"]
    with pytest.raises(sim.SimulationError):
        run("confirm", command=order)
    after = run("sync")
    assert after["intents"][0]["exit_preset"] == ref and len(after["presets"]) == 2


def test_market_manual_flatten_retires_unfilled_grid(tmp_path):
    from mt5_extracao.api.market_simulation import market_session
    ctx = _replay_context(tmp_path)
    base = dict(source="base", symbol="EURUSD", timeframe="M1")
    snap = market_session(ctx, dict(base, op="sync"))
    order = place(tmp_path / "blank.ini", price=10900, stop=10892, target=10910, expected_seq=snap["seq"])
    base.update(book=snap["book"], op="confirm")
    grid = dict(mode="gradiente_fixo", levels=2, distance=2)
    armed = market_session(ctx, dict(base, command=order, grid=grid))
    close = command(tmp_path / "blank.ini", "chart.close", intent_id=order["intent_id"], volume=1)
    close["expected_seq"] = armed["seq"]
    end = market_session(ctx, dict(base, command=close))
    assert end["realized"] == -2 and end["reserved_plan"] == 0
    assert all(not i["open"] and not i["pending"] for i in end["intents"])


def test_harmonic_intervals_floor_without_fills(tmp_path):
    from mt5_extracao.analytics.harmonic_bands import preview
    from mt5_extracao.api.market_simulation import market_session
    assert preview([1000, 8000], 3)["levels"] == [8000, 4000, 2000, 1000]
    for count in (3, 5, 8, 12):
        levels = preview([109002, 109351], count)["levels"]
        for i, n in enumerate(levels):
            assert n**count <= 109351**(count-i)*109002**i < (n+1)**count
    with pytest.raises(ValueError):
        preview([10, 12], 3)
    ctx = _replay_context(tmp_path)
    base = dict(source="base", symbol="EURUSD", timeframe="M1")
    snap = market_session(ctx, dict(base, op="sync"))
    assert not snap["harmonic"]  # Fechamentos iguais até o cursor, sem usar o futuro.
    order = place(tmp_path / "blank.ini", price=10900, stop=10892, target=10910, expected_seq=snap["seq"])
    with pytest.raises(sim.SimulationError):
        market_session(ctx, dict(base, op="confirm", book=snap["book"], command=order,
                                 grid=dict(mode="harmonic_cash", levels=2, distance=2)))
    assert not market_session(ctx, dict(base, op="sync"))["deals"]
