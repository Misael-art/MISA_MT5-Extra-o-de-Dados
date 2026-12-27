"""Jornada do Plus com navegador isolado e base artificial, sem terminal."""
import pytest

from tests.test_mt5_plus_simulation_browser import chrome_plus, wait_for
from tests.test_mt5_plus_studies import _bars


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_batch_dates_review_confirmation_and_reopen(chrome_plus):
    page, ctx = chrome_plus
    db = ctx.db
    assert db.save_ohlcv_data("SERIE", "5 minutos", _bars(800))
    db.save_symbol_spec("SERIE", dict(point=.01, digits=2, tick_size=.01, tick_value=1., volume_min=1.,
                                      volume_step=1., volume_max=100., contract_size=100., spread=1.,
                                      currency_profit="BRL"), source="synthetic_test")
    page.route("backtests")
    page.text("Selecionar todos os robôs")
    page.click("Selecionar todos os robôs")
    page.text("12 robô(s)")
    page.click("Limpar seleção")
    page.click("Tendência EMA+ATR")
    page.click("SERIE")
    page.click("M5")
    page.text("1 combinação")
    assert page.js("""document.querySelector('[aria-label="Data inicial do lote"]').value""") == "2025-01-06"
    assert page.js("""document.querySelector('[aria-label="Data final do lote"]').value""") == "2025-01-08"
    page.click("Exigir evidência financeira completa")
    page.click("Revisar lote")
    page.text("0 de 1 na fila")
    assert page.js("""[...document.querySelectorAll('button')].some(b=>b.innerText==='Confirmar execução'&&b.disabled)""")
    page.click("Exigir evidência financeira completa")
    page.text("Seleção alterada")
    page.click("Revisar lote")
    page.text("1 de 1 na fila")
    assert page.js("""[...document.querySelectorAll('.batch-grid th')].length === 6 &&
         [...document.querySelectorAll('.batch-grid th')].every(t=>t.clientWidth >= 85 && t.clientHeight < 90)""")
    page.capture("revisao-lote")
    page.click("Confirmar execução")
    page.text("Concluído · 1/1 · lote")
    page.text("Calculados 1 · Exploratórios 1")
    page.capture("fim-lote")
    page.route("dados")
    page.text("Histórico de barras do MT5")
    page.route("backtests")
    page.text("Concluído · 1/1 · lote")
    assert not page.errors
