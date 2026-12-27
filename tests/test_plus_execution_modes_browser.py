"""Comparar modos nas mesmas entradas do livro, sem negociar."""
import pytest

from tests.test_mt5_plus_simulation_browser import chrome_plus, wait_for
from tests.test_mt5_plus_studies import _bars


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_compare_book(chrome_plus):
    page, ctx = chrome_plus
    db = ctx.db
    assert db.save_ohlcv_data("SERIE", "5 minutos", _bars(800))
    db.save_symbol_spec("SERIE", dict(point=.01, digits=2, tick_size=.01, tick_value=1., volume_min=1.,
                                      volume_step=1., volume_max=100., contract_size=100., spread=1.,
                                      currency_profit="BRL"), source="synthetic_test")
    page.route("backtests")
    page.text("Selecionar todos os robôs")
    page.click("Onde testar cada método de compra, venda e gestão")
    page.text("Entrada pendente")
    page.text("Dimensionamento sequencial")
    assert page.js("document.querySelectorAll('.method-routes tbody tr').length") == 8
    assert page.js("""((box) => box.scrollWidth <= box.clientWidth + 1)(document.querySelector('.method-routes .table-wrap'))""")
    page.js("document.querySelector('.method-routes').scrollIntoView({block:'center'})")
    page.capture("metodos-por-motor")
    page.click("Onde testar cada método de compra, venda e gestão")
    for label in ("Tendência EMA+ATR", "SERIE", "M5", "Revisar lote"):
        page.click(label)
    page.text("1 de 1 na fila")
    page.click("Confirmar execução")
    page.text("Concluído · 1/1 · lote")
    page.click("Ver livro")
    page.text("Livro do backtest · SERIE")
    page.click("Comparar modos nas mesmas entradas")
    page.text("Marcar todos os modos compatíveis")
    page.click("Limpar modos")
    key = "[...document.querySelectorAll('.run-book details')].find(d=>d.querySelector('summary')?.innerText==='Comparar modos nas mesmas entradas')"
    assert page.js(key+".querySelector('button.primary').disabled")
    page.click("Marcar todos os modos compatíveis")
    assert page.js(key+".querySelectorAll('input:checked').length") == 8
    assert page.js(key+".querySelectorAll('input:disabled').length") == 2
    page.click("Comparar selecionados")
    page.text("Referência reproduzida")
    wait_for("oito modos", lambda:page.js(key+".querySelectorAll('tbody tr').length") == 8)
    page.js(key+".querySelector('table').scrollIntoView({block:'center'})")
    page.capture("modos-reproduzidos")
    assert not page.errors
