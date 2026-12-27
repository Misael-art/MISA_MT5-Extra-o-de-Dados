"""A matriz indica a série de cálculo e abre o livro exato das variantes."""
import json
import pytest

from mt5_extracao.robots import backtest, catalog
from tests.test_mt5_plus_simulation_browser import chrome_plus, wait_for
from tests.test_mt5_plus_studies import _bars


def choose(page, key):
    script = """(() => {
      const robot = document.querySelector('select[aria-label="Robô da matriz"]');
      if (!robot?.offsetWidth) return false;
      robot.value = """ + json.dumps("python:" + key) + """;
      if(!robot.value)return false;
      robot.dispatchEvent(new Event('change', {bubbles:true}));
      return true;
    })()"""
    wait_for(key, lambda: page.js(script))


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_results_keep_source_and_open_saved_history(chrome_plus):
    page, ctx = chrome_plus
    db = ctx.db
    assert db.save_ohlcv_data("ORIGEM", "1 minuto", _bars(850, "min"))
    assert db.save_ohlcv_data("SERIE", "5 minutos", _bars(800))
    db.save_symbol_spec("SERIE", dict(point=.01, digits=2, tick_size=.01, tick_value=1., volume_min=1.,
                                      volume_step=1., volume_max=100., contract_size=100., spread=1.,
                                      currency_profit="BRL"), source="synthetic_test")
    robot = next(r for r in catalog.python_robots() if r.key == "python:ema_atr")
    first = backtest.run_python(db,None,robot,"SERIE","M5", params={"fast":16})["run_id"]
    second = backtest.run_python(db,None,robot,"SERIE","M5")["run_id"]
    page.route("backtests")
    page.text("Selecionar todos os robôs")
    page.js("location.hash='#/laboratorio?destino=matriz'")
    choose(page, "super_atr_cross")
    page.text("Fonte exigida para este robô · M1")
    assert page.js("""(() => {
      const goto = prefix => document.querySelector('#lab-matrix a[aria-label^="' + prefix + '"]');
      const prep = goto('ORIGEM M5 · sem teste');
      const need = goto('SERIE M5 · sem base');
      return !goto('ORIGEM M1 ') && prep?.hash.includes("tf=M5") && prep.hash.includes("strategy=super_atr_cross") &&
        need?.hash.includes("abrir=coleta") && need.hash.includes("tf=M1");
    })()""")
    page.js("""document.querySelector("#lab-matrix").scrollIntoView({block:"start"})""")
    page.capture("matriz-fonte")
    choose(page, "ema_atr")
    page.js("""document.querySelector('#lab-matrix button[aria-label^="SERIE M5 "]').click()""")
    page.text(second)
    page.click("Ficha do método gravado")
    page.text("EMA(20) cruza acima")
    page.click("Histórico desta combinação")
    page.text(first[:12])
    assert page.js("""[...document.querySelectorAll(".matrix-detail tbody tr")].map(r=>r.cells[0].innerText)""") == [
        second[:12], first[:12]]
    page.js("""document.querySelector(".matrix-detail details[open].card").scrollIntoView({block:"center"})""")
    page.capture("matriz-variantes")
    page.js("""document.querySelectorAll(".matrix-detail tbody button")[1].click()""")
    page.text("Livro do backtest · SERIE M5")
    page.text("Execução " + first)
    page.click("Fechar livro")
    assert not page.errors
