"""Gráfico SIM com cotações controladas. Nenhum processo MT5, arquivo de conta ou ordem externa."""
import pytest

from mt5_extracao.api import chart_orders, simulation as sim
from mt5_extracao.api.market_simulation import market_session
from mt5_extracao.composition import ultra_gradients as grids
from tests.test_mt5_plus_chart_trading import place, _replay_context, command
from tests.test_mt5_plus_live_grid import Quote, quote_clock
from tests.test_mt5_plus_simulation_browser import _desk_input, _open_market, chrome_plus, wait_for


def setup(tmp_path):
    ctx = _replay_context(tmp_path)
    feed = ctx.gateway = Quote()
    base = dict(source="terminal",symbol="QA",timeframe="M1")

    def run(op="sync", **args):
        return market_session(ctx, dict(base,op=op,**args))

    initial = run()
    base["book"] = initial["book"]
    return feed, run, initial


def plan(mode, levels=1, distance=2):
    return dict(mode=mode,levels=levels,distance=1 if mode in grids.ATR else distance,
                **({"volumes":[1]*(levels+1)} if mode==grids.MODES[3] else {}))


@pytest.mark.parametrize("mode",grids.MODES)
@pytest.mark.parametrize("method",chart_orders.POLICIES)
@pytest.mark.parametrize("kind",chart_orders.KINDS)
@pytest.mark.parametrize("side", ["compra", "venda"])
def test_root_choices_are_composable_atomic_and_respect_dependencies(tmp_path, quote_clock, mode, method, kind, side):
    feed, run, initial = setup(tmp_path)
    sign = 1 if side == "compra" else -1
    spread = feed.spread if sign > 0 else 0
    here = feed.price + spread
    price = here + sign * {"limit": -3, "stop": 3, "stop_limit": 6}.get(kind, 0)
    back = here + sign * 3 if kind == "stop_limit" else None
    basis = back or price
    order = place(tmp_path/"qa.ini", side=side, kind=kind, price=price, limit_price=back,
                  stop=None if method=="signal_guard" else basis-8*sign, method=method,
                  target=None if method=="alvo_r" else basis+14*sign, expected_seq=initial["seq"],
                  parameter=9 if method=="signal_guard" else 2)
    options = dict(command=order, grid=plan(mode))
    view = run("preview",**options)
    assert run()==initial
    armed = run("confirm",**options)
    assert armed["seq"] == view["seq"] and armed["reserved_plan"] > 0
    assert run("confirm",**options)["seq"]==armed["seq"]
    if kind!="market":
        assert not armed["deals"] and all(t["pending"] for t in armed["intents"])
        if kind=="market_next_open":
            quote_clock.seconds += 60
        else:
            feed.price = price - spread
        armed = run()
        if kind=="stop_limit":
            assert not armed["deals"] and armed["intents"][0]["triggered"]
            feed.price = back - spread
            armed = run()
    assert len(armed["deals"])==1 and armed["deals"][0]["price"]==basis
    root, *children = armed["intents"]
    assert root["open"]==1 and children and all(c["pending"] for c in children)
    assert all(c["chart"]["grid_root"]==root["intent_id"] for c in children)
    assert all(it["chart"]["method"]==method for it in armed["intents"])
    if method=="alvo_r":
        assert {i["protection"]["target"] for i in armed["intents"]}=={basis+16*sign}
    feed.price = basis - 25 * sign
    final = run()
    assert not final["reserved_plan"] and len(final["deals"])==2
    assert not any(i["pending"] or i["open"] for i in final["intents"])
    assert run()==final


@pytest.mark.parametrize("mode",grids.MODES)
@pytest.mark.parametrize("individual",[False,True])
def test_percentage_allocated_once_per_basket_in_integer_units(tmp_path,quote_clock,mode,individual):
    feed, run, initial = setup(tmp_path)
    targets = [dict(price=10008,percent=50),dict(price=10016,percent=50)]
    if individual:
        for i, part in enumerate(targets):
            part["stop"] = 9994-i
    order = place(tmp_path/"qa.ini", price=10002, targets=targets, stop=None if individual else 9994,
                  expected_seq=initial["seq"], method="trailing_points", parameter=9)
    view = run("confirm",command=order,grid=plan(mode))
    assert sum(t["open"] for t in view["intents"])==1
    feed.price = 10002 if mode in grids.FORWARD else 9998
    added = run()
    assert sum(t["open"] for t in added["intents"])==2
    feed.price = 10008
    partial = run()
    assert sum(t["open"] for t in partial["intents"])==1
    assert not any(t["pending"] for t in partial["intents"])
    assert [d["volume"] for d in partial["deals"] if d["entry"]]==[1]
    assert run()==partial
    feed.price=10024
    done=run()
    assert not done["reserved_plan"] and [t["volume"] for t in done["deals"] if t["entry"]]==[1,1]


@pytest.mark.parametrize("mode",grids.MODES)
def test_cancel_root_and_invalid_partial_leave_no_orphans(tmp_path, quote_clock, mode):
    feed,run,initial=setup(tmp_path)
    order=place(tmp_path/"qa.ini",kind="limit",price=9999,stop=9991,target=10013,
                expected_seq=initial["seq"])
    malformed=dict(order,target=None,targets=[dict(price=10004,percent=20),dict(price=10013,percent=80)])
    with pytest.raises(sim.SimulationError):
        run("confirm",command=malformed,grid=plan(mode))
    assert run()==initial
    armed=run("confirm",command=order,grid=plan(mode))
    cancel=command(tmp_path/"qa.ini","cancel",intent_id=order["intent_id"],expected_seq=armed["seq"])
    end=run("confirm",command=cancel)
    assert end["reserved_plan"]==0
    feed.price=9993
    assert not run()["deals"]


def test_time_exit_uses_first_fill_and_cancels_other_levels_before_a_touch(tmp_path,quote_clock):
    feed,run,initial=setup(tmp_path)
    order=place(tmp_path/"qa.ini",price=10002,stop=9994,method="time_exit",parameter=1,
                expected_seq=initial["seq"])
    run("confirm",command=order,grid=plan(grids.MODES[0],levels=2))
    feed.price=9998
    assert len(run()["deals"])==2
    quote_clock.seconds+=60
    feed.price=9996
    end=run()
    assert [d["entry"] for d in end["deals"]]==[0,0,1,1]
    assert end["reserved_plan"]==0


def test_equal_timestamps_do_not_undo_reanchoring(tmp_path, quote_clock):
    feed, run, initial = setup(tmp_path)
    order = place(tmp_path / "qa.ini", price=10002, stop=9994, target=10016, expected_seq=initial["seq"])
    run("confirm", command=order, grid=plan("gradiente_reancorado"))
    feed.price = 10004
    state = run()
    assert state["intents"][1]["chart"]["level"] == 10002
    feed.price = 10003
    state = run()
    assert state["intents"][1]["chart"]["level"] == 10002
    feed.price = 10000
    added = run()
    assert [d["price"] for d in added["deals"]] == [10002, 10002]
    assert len({d["time_msc"] for d in added["deals"]}) == 1


@pytest.mark.parametrize("side,sign", [("compra", 1), ("venda", -1)])
def test_break_even_uses_the_filled_average_on_both_sides(tmp_path, quote_clock, side, sign):
    feed, run, initial = setup(tmp_path)
    entry = 10002 if sign > 0 else 10000
    order = place(tmp_path / "qa.ini", side=side, price=entry, stop=entry-sign*8,
                  method="break_even", parameter=2, expected_seq=initial["seq"])
    run("confirm", command=order, grid=plan("gradiente_fixo"))
    feed.price -= sign * 2
    assert len(run()["deals"]) == 2
    mean = entry - sign
    feed.price = mean + 2 * sign - (2 if sign < 0 else 0)
    assert {i["protection"]["stop"] for i in run()["intents"]} == {mean}
    feed.price -= sign * 2
    closed = run()
    assert [d["price"] for d in closed["deals"] if d["entry"]] == [mean, mean]
    assert not closed["reserved_plan"]


def test_retire_unfilled_level_outside_the_new_stop(tmp_path, quote_clock):
    feed, run, initial = setup(tmp_path)
    order = place(tmp_path / "qa.ini", price=10002, stop=9994, method="trailing_points",
                  parameter=1, expected_seq=initial["seq"])
    run("confirm", command=order, grid=plan("gradiente_fixo"))
    feed.price = 10001
    root, second = run()["intents"]
    assert root["protection"]["stop"] == 10000 and not second["pending"]
    feed.price = 9998
    state = run()
    assert [d["entry"] for d in state["deals"]] == [0, 1] and not state["reserved_plan"]


def test_r_and_levels_follow_fill_not_the_requested_price(tmp_path, quote_clock):
    feed, run, initial = setup(tmp_path)
    order = place(tmp_path / "qa.ini", kind="stop", price=10006, stop=9998,
                  method="alvo_r", parameter=2, expected_seq=initial["seq"])
    run("confirm", command=order, grid=plan("gradiente_fixo"))
    feed.price = 10006
    root, second = run()["intents"]
    assert root["entry_price"] == 10008 and second["chart"]["level"] == 10006
    assert root["protection"]["target"] == second["protection"]["target"] == 10028


def test_r_uses_adverse_envelope_with_individual_stops(tmp_path, quote_clock):
    feed, run, initial = setup(tmp_path)
    targets = [dict(price=10010, percent=50, stop=9995), dict(price=10018, percent=50, stop=9994)]
    order = place(tmp_path / "qa.ini", price=10002, targets=targets, method="alvo_r",
                  parameter=2, expected_seq=initial["seq"])
    armed = run("confirm", command=order, grid=plan("gradiente_fixo"))
    assert all(i["protection"]["target"] == 10018 for i in armed["intents"])
    feed.price = 9998
    assert len(run()["deals"]) == 2
    feed.price = 9995
    partial = run()
    assert sum(i["open"] for i in partial["intents"]) == 1
    feed.price = 9994
    assert not run()["reserved_plan"]


def test_pending_vector_trailing_and_basket_targets_in_browser(chrome_plus, tmp_path):
    page, ctx = chrome_plus
    folder = tmp_path / "fixture"
    folder.mkdir()
    source = _replay_context(folder)
    _open_market(page, ctx, source.db.load_ohlcv("EURUSD", "1 minuto"))
    page.click("Grades · pesquisa")
    for label, value in [
        ("Tipo da ordem SIM", "limit"), ("Preço de entrada SIM", "1.0898"),
        ("Grade de pesquisa", "gradiente_vetor"), ("Adições da grade", 1),
        ("Vetor de lotes", "1,1"), ("Espaçamento da grade", 2),
        ("Método de saída", "trailing_points"), ("Parâmetro da saída", 9),
        ("Saídas parciais SIM", "50@4, 50@10"),
    ]:
        _desk_input(page, label, value)
    page.click("Conferir no gráfico")
    page.text("Risco conjunto estimado")
    assert not page.js("document.querySelector('.market-order')")
    page.click("Confirmar")

    def counts(opened, pending):
        wait_for("posições e níveis pendentes", lambda: page.js("""
            (() => {
              const rows = Array.from(document.querySelectorAll('.market-order strong'));
              return rows.filter(el => el.textContent.includes('Posição 1')).length === %d &&
                     rows.filter(el => el.textContent.includes('Pendente 1')).length === %d;
            })()""" % (opened, pending)))

    counts(0, 2)
    for step, expected in [(29, (1, 1)), (28, (2, 0)), (27, (0, 0))]:
        page.click("Próximo fechamento")
        page.text(f"faltam {step}")
        counts(*expected)
    page.text("realizado 22 · flutuante 0 · risco 0")
    page.call("Page.reload", ignoreCache=True)
    page.click("Simular neste gráfico")
    page.text("realizado 22 · flutuante 0 · risco 0")
    page.click("Recibos e negócios SIM")
    # 12 + 14 ticks brutos e quatro comissões, uma por preenchimento.
    page.text("Entrada · 1 a 1.0898 · bruto 0 · comissão -1")
    page.text("Entrada · 1 a 1.0896 · bruto 0 · comissão -1")
    page.text("Saída · 1 a 1.0910 · bruto 12 · comissão -1")
    page.text("Saída · 1 a 1.0910 · bruto 14 · comissão -1")
    page.capture("gradientes-sim-recibos")
    assert not sim.run(ctx.config_path)["events"] and not page.errors
