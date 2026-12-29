"""A proposta da mesa vira parâmetros de pesquisa. Nunca cria ordem ou trabalho de backtest."""
from copy import deepcopy
from itertools import product

from decimal import Decimal

import pandas as pd
import pytest

from mt5_extracao.api import chart_orders, market_study
from mt5_extracao.api.market_simulation import market_session
from mt5_extracao.api.simulation import SimulationError
from mt5_extracao.composition import BaseAdapter, base_composition, gradient_options, ultra_gradients as grids
from mt5_extracao.robots import operational, store
from mt5_extracao.trade_analytics.execution.modes import gradient
from tests.test_mt5_plus_chart_trading import _replay_context, place
from tests.test_mt5_plus_live_grid import Quote, quote_clock
from tests.test_mt5_plus_simulation_browser import _desk_input, _open_market, chrome_plus
from tests.test_plus_grid_methods_sim import plan


def spec(ctx, symbol="EURUSD", tick=.0001):
    ctx.db.save_symbol_spec(symbol, dict(point=tick/10, digits=5, tick_size=tick, tick_value=1.,
                                      volume_min=.01, volume_step=.01, volume_max=100.,
                                      contract_size=100000., spread=1., currency_profit="USD"),
                            source="synthetic_test")


@pytest.mark.parametrize("side", ("compra","venda"))
@pytest.mark.parametrize("staged", (False, True))
def test_all_sim_families_form_valid_compositions_without_moving_money(side, staged):
    sign = 1 if side=="compra" else -1
    quote = dict(symbol="EURUSD",timeframe="M1",source="terminal",ask=10002,bid=10000,step=.01)
    here = quote["ask" if sign>0 else "bid"]
    for method,mode,kind in product(chart_orders.POLICIES,grids.MODES,chart_orders.KINDS):
        price = here + sign * {"limit":-3, "stop":3,"stop_limit":6}.get(kind,0)
        back = here + sign*3 if kind=="stop_limit" else None
        ref = back or price
        g = plan(mode)
        current = dict(grid_id="x",intent_id="x",plan=g,protection=dict(stop=ref-sign*8))
        data = dict(grid=g,command=dict(intent_id="x",level=price,limit_price=back,side=side,kind=kind,
                    stop=ref-sign*8 if method!="signal_guard" else None, method=method,parameter=2,
                    target=ref+sign*14 if method!="alvo_r" else None))
        if staged:
            data["command"].update(target=None, targets=[
                dict(price=ref+sign*4, percent=25), dict(price=ref+sign*8, percent=25),
                dict(price=ref+sign*(16 if method=="alvo_r" else 14), percent=50)])
        preview = dict(quote=quote, intents=[current])
        result = market_study.draft(data,preview,dict(point=.001,tick_size=.01))
        assert set(result)=={"origin","symbol","timeframe","values","composition","summary","notices"}
        assert result["origin"]=="sim" and result["notices"] and result["summary"]
        profile = result["composition"]
        assert profile["entry"]["mode"]==("market_next_open" if kind=="market" else kind)
        if kind not in ("market","market_next_open"):
            assert profile["entry"]["params"]["distance_points"]==(60 if back else 30)
        if back:
            assert profile["entry"]["params"]["return_points"]==30
        if method in ("signal_exit","time_exit","session_exit"):
            assert profile["profit_exit"]["mode"]==method and any("substitui o alvo" in n for n in result["notices"])
        if method in ("break_even","trailing_points","trailing_atr"):
            assert "Stop de 80 pontos" in result["summary"]
            assert ("Break-even" in result["summary"]) == (method=="break_even")
            assert ("Trailing" in result["summary"]) == method.startswith("trailing")
            assert profile["protection"]["mode"]=="managed_v1"
            assert profile["protection"]["params"]["stop_points"]==80
        partial = profile["partial_exit_plan"]
        if staged:
            assert partial["mode"]=="staged_fraction"
            p = partial["params"]
            assert (p["count"],p["trigger1_r"],p["trigger2_r"],p["quantity1"],p["quantity2"])==(2,.5,1.,.25,.25)
            assert any("25% em 0,5 R" in n for n in result["notices"])
            if method in ("signal_guard","trailing_barras"):
                assert any("novo stop do Expert" in n for n in result["notices"])
        else:
            assert partial["mode"]=="disabled"
        if mode in grids.ATR:
            assert result["values"][mode]["k_atr"]==1
        else:
            assert result["values"][mode]["espacamento_pontos"]==20
        normalized = operational.normalize(dict(gradients=[mode],gradient_values=result["values"],gradient_profile=profile))
        value = gradient(mode,normalized["gradient_values"][mode])
        base = base_composition("ema_atr",symbol="EURUSD",timeframe="M1",risk_fraction=.0005,gradient=value)
        BaseAdapter(gradient_options.apply(base.to_dict(),profile)).rules()


def test_study_preview_rolls_back_with_no_order_and_rejects_unconfirmed_prices(tmp_path,quote_clock):
    ctx = _replay_context(tmp_path)
    ctx.gateway = Quote()
    query = dict(symbol="QA",timeframe="M1",source="terminal")
    initial = market_session(ctx,dict(query,op="sync"))
    order = place(tmp_path/"qa.ini",kind="stop_limit",price=10008,limit_price=10005,stop=9997,
                  expected_seq=initial["seq"],targets=[dict(price=10009,percent=50),dict(price=10015,percent=50)])
    request = dict(query,book=initial["book"],op="study_preview",command=order,grid=plan(grids.MODES[3]))
    with pytest.raises(SimulationError,match="contrato"):
        market_session(ctx,request)
    spec(ctx,"QA",.02)
    with pytest.raises(SimulationError,match="diverge"):
        market_session(ctx,request)
    spec(ctx,"QA",.01)
    before = deepcopy(request)
    draft = market_session(ctx,request)
    assert before==request
    assert draft["composition"]["profit_exit"]["params"]==dict(target_points=100)
    assert draft["composition"]["partial_exit_plan"]["params"]["trigger1_r"]==.5
    assert draft["composition"]["partial_exit_plan"]["params"]["quantity1"]==.5
    assert market_session(ctx,dict(query,op="sync"))==initial
    assert store.load_run_summaries(ctx.db)==[]
    with pytest.raises(SimulationError):
        market_session(ctx,dict(request,quote=initial["quote"]))
    with pytest.raises(SimulationError):
        market_session(ctx,dict(request,command=dict(order,action="chart.close")))
    ctx.gateway.price+=1
    with pytest.raises(SimulationError,match="Cotação alterada"):
        market_session(ctx,request)


@pytest.mark.parametrize("method", chart_orders.POLICIES)
def test_preview_of_a_basket_with_reductions_keeps_the_exit_and_rolls_back(tmp_path, quote_clock, method):
    ctx = _replay_context(tmp_path)
    ctx.gateway = Quote()
    spec(ctx,"QA",.01)
    base = dict(symbol="QA",timeframe="M1",source="terminal")
    initial = market_session(ctx,dict(base,op="sync"))
    order = place(tmp_path/"qa.ini",price=10002,method=method,expected_seq=initial["seq"],
                  parameter=9 if method=="signal_guard" else 2,
                  stop=None if method=="signal_guard" else 9994,
                  targets=[dict(price=10006,percent=50),dict(price=10018,percent=50)])
    draft = market_session(ctx,dict(base,op="study_preview",book=initial["book"],command=order,
                                   grid=plan(grids.MODES[3])))
    profile = draft["composition"]
    assert profile["partial_exit_plan"]["params"]["quantity1"]==.5
    if method in {"signal_exit","time_exit","session_exit"}:
        assert profile["profit_exit"]["mode"]==method
        assert any("alvo final em preço" in text for text in draft["notices"])
    elif method in {"signal_guard","trailing_barras"}:
        assert profile["protection"]["mode"]==method
        assert any("novo stop" in text for text in draft["notices"])
    elif method=="alvo_r":
        assert profile["profit_exit"]["params"]==dict(target_r=2)
    else:
        assert profile["profit_exit"]["params"]==dict(target_points=160)
    assert market_session(ctx,dict(base,op="sync"))==initial and not store.load_run_summaries(ctx.db)


@pytest.mark.parametrize("side", (1,-1))
def test_transfer_of_break_even_preserves_first_executable_tick(side):
    grid = plan(grids.MODES[0])
    order = dict(intent_id="x",side="compra" if side>0 else "venda",level=100,kind="market",
                 method="break_even",stop=100-side*6,target=100+side*11,parameter=1)
    q = dict(symbol="X",timeframe="M5",step=.01,source="base",ask=100,bid=100)
    item = dict(intent_id="x",grid_id="x",plan=grid)
    preview = dict(quote=q,intents=[item])
    draft = market_study.draft(dict(grid=grid,command=order),preview,dict(point=.001,tick_size=.001))
    p = draft["composition"]["protection"]["params"]
    assert p["stop_points"]==60
    assert 9 < Decimal(str(p["breakeven_trigger_r"])) * 60 <= 10
    # Mesmo stop e alvo final admissíveis, mas o disparo em .01 não cabe no tick .02.
    order.update(target=100+side*12)
    with pytest.raises(SimulationError,match="Distância"):
        market_study.draft(dict(grid=grid,command=order),preview,dict(point=.01,tick_size=.02))
    order.update(method="ponto_fixo",target=None,targets=[dict(price=100+side*3,percent=50),
                                                          dict(price=100+side*10,percent=50)])
    with pytest.raises(SimulationError,match="Distância"):
        market_study.draft(dict(grid=grid,command=order),preview,dict(point=.01,tick_size=.02))


def test_rejects_incompatible_partial_stops_and_rounding():
    mode = grids.MODES[0]
    grid = plan(mode)
    quote = dict(symbol="X",timeframe="M5",step=.01,source="base",ask=100,bid=100)
    item = dict(intent_id="x",grid_id="x",plan=grid)
    preview = dict(quote=quote,intents=[item])
    order = dict(intent_id="x",side="compra",level=100,kind="market",method="ponto_fixo",
                 stop=None,target=None,parameter=2,targets=[dict(price=104,stop=96,percent=50),
                                                           dict(price=108,stop=93,percent=50)])
    with pytest.raises(SimulationError,match="stop comum"):
        market_study.draft(dict(grid=grid,command=order),preview,dict(point=.01,tick_size=.01))
    with pytest.raises(SimulationError,match="Distância"):
        market_study.draft(dict(grid=grid,command=order),preview,dict(point=.01,tick_size=.03))


def test_market_draft_to_batch_editor_without_submitting(chrome_plus,tmp_path):
    page,ctx=chrome_plus
    fixture=tmp_path/"source"
    fixture.mkdir()
    raw=_replay_context(fixture).db.load_ohlcv("EURUSD","1 minuto")
    data=pd.concat([raw.assign(time=raw.time-pd.Timedelta(minutes=180*i)) for i in reversed(range(5))],
                   ignore_index=True)
    spec(ctx)
    _open_market(page,ctx,data)
    page.click("Grades · pesquisa")
    for label,value in [
        ("Tipo da ordem SIM","limit"), ("Preço de entrada SIM","1.0898"),
        ("Grade de pesquisa","gradiente_vetor"), ("Adições da grade",1),
        ("Vetor de lotes","1,1"), ("Espaçamento da grade",2),
        ("Método de saída","trailing_points"), ("Parâmetro da saída",9),
        ("Saídas parciais SIM","50@4, 50@10"),
    ]:
        _desk_input(page,label,value)
    page.click("Levar regras ao backtest")
    page.text("Abrir rascunho de backtest")
    assert page.js("""(() => {
        const box = document.querySelector("dialog[open]");
        return box.querySelectorAll("li").length >= 5 && box.scrollWidth <= box.clientWidth
            && box.textContent.includes("Reduções de 50% em 0,5 R") && box.textContent.includes("Nenhuma ordem")
            && box.textContent.includes("Trailing de ") && !box.textContent.toLowerCase().includes("break-even");
    })()""")
    page.capture("revisar-rascunho")
    page.click("Cancelar")
    assert not page.js("document.querySelector('.market-order')")
    page.click("Levar regras ao backtest")
    page.text("Abrir rascunho de backtest")
    page.click("Confirmar")
    page.text("Rascunho da mesa SIM · EURUSD M1")
    page.text("Escolha os Experts")
    assert page.js("""(() => {
        const value = label => document.querySelector('[aria-label="Gradientes · '+label+'"]').value;
        return value("Entrada")==="limit" && value("Proteção")==="managed_v1" &&
               value("Parcial")==="staged_fraction" && value("Saída")==="fixed_points" &&
               document.querySelector('[aria-label="Data inicial do lote"]').value &&
               !document.querySelector('[aria-label="Tendência EMA+ATR"]').checked &&
               !location.hash.includes("EURUSD");
    })()""")
    page.click("Tendência EMA+ATR")
    page.click("Revisar lote")
    page.text("2 de 2 na fila")
    page.capture("rascunho-mesa")
    assert store.load_run_summaries(ctx.db)==[] and not page.errors
    page.call("Page.reload",ignoreCache=True)
    page.text("Rascunho expirado")
