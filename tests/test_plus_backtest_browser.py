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
    page.click("Separar confirmação e reserva")
    page.text("Dias de embargo")
    assert page.js("""document.querySelector('[aria-label="Exigir evidência financeira completa"]').checked &&
        document.querySelector('[aria-label="Exigir evidência financeira completa"]').disabled &&
        !document.querySelector('[aria-label="Pular combinações já testadas"]').checked &&
        document.querySelector('[aria-label="Período do lote"]').value === 'custom'""")
    page.click("Separar confirmação e reserva")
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
    page.click("Ver livro")
    page.text("Livro do backtest · SERIE")
    page.text("Identidade dos dados e do cálculo")
    page.js("document.querySelector('.run-book .method-description summary').click()")
    wait_for("regra no livro", lambda: page.js("document.querySelector('.run-book').innerText.includes('EMA(20) cruza acima')"))
    page.capture("livro-operacoes")
    page.click("Reprodução e robustez por ensaio")
    page.click("Verificar reprodução e robustez")
    page.text("Reprodução conferida.")
    page.text("Bonferroni para 1")
    page.text("Adverso")
    page.capture("livro-diagnostico")
    page.click("Fechar livro")
    page.route("dados")
    page.text("Histórico de barras do MT5")
    page.route("backtests")
    page.text("Concluído · 1/1 · lote")
    assert not page.errors

@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_individual_methods_and_battery_picker(chrome_plus):
    page, ctx = chrome_plus
    ctx.db.save_ohlcv_data("SERIE", "5 minutos", _bars(800))
    ctx.db.save_symbol_spec("SERIE", dict(point=.01, digits=2, tick_size=.01, tick_value=1., volume_min=1.,
                                         volume_step=1., volume_max=100., contract_size=100., spread=1.,
                                         currency_profit="BRL"), source="synthetic_test")
    page.route("backtests")
    wait_for("revisão antes de executar", lambda: page.js(
        "document.querySelector('.strategy-premises h3')?.textContent==='Revisão antes de executar'"))
    page.js("""(() => { const x = document.querySelector('[aria-label="Parâmetro fast"]');
        x.value = '13'; x.dispatchEvent(new Event('input', {bubbles:true})); })()""")
    page.text("fast=13")
    page.click("Comparar métodos no lote")
    page.text("Referência + 13 métodos")
    page.text("Parâmetros individuais de Tendência")
    page.capture("selecao-metodos")
    page.click("Revisar lote")
    page.text("10 de 10 na fila")
    page.text("4 alternativas incompatíveis")
    page.click("Referência")
    page.text("EMA(13) cruza acima")
    page.capture("ficha-metodos")
    page.click("Fechar ficha")
    page.click("Parâmetros operacionais")
    page.js("""(() => { const x=document.querySelector('[aria-label="Alvo em R"]');
        x.value = '1.75'; x.dispatchEvent(new Event('input',{bubbles:true})); })()""")
    page.text("Seleção alterada")
    page.click("Revisar lote")
    page.text("10 de 10 na fila")
    page.js("document.querySelectorAll('.batch-grid .method-open')[1].click()")
    page.text("1.75 × distância")
    page.click("Fechar ficha")
    page.route("dados")
    page.text("Histórico de barras do MT5")
    page.text("SERIE")
    page.js("""[...document.querySelectorAll('tr')].find(x=>x.innerText.includes('SERIE')).querySelector('input[type=checkbox]').click()""")
    page.click("Revisar lote")
    page.text("Conferir elegibilidade")
    page.click("Tendência EMA+ATR")
    page.click("Testar todos os métodos compatíveis")
    assert page.js("""document.querySelector('[aria-label="Data final da bateria"]').value""") == "2025-01-08"
    page.click("Conferir elegibilidade")
    page.text("10 de 10 na fila")
    assert not page.errors
