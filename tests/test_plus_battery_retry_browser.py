"""Uma bateria mantém o livro, as exclusões e os limites ao sair de Dados."""
import pytest

from mt5_extracao.robots import store
from tests.test_mt5_plus_simulation_browser import chrome_plus, wait_for
from tests.test_mt5_plus_studies import _bars


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_data_resume_retains_first_and_shows_exclusions(chrome_plus):
    page, ctx = chrome_plus
    db = ctx.db
    assert db.save_ohlcv_data("SERIE", "5 minutos", _bars(800))
    db.save_symbol_spec("SERIE", dict(point=.01, digits=2, tick_size=.01, tick_value=1., volume_min=1.,
                                      volume_step=1., volume_max=100., contract_size=100., spread=1.,
                                      currency_profit="BRL"), source="synthetic_test")
    ctx.config["ROBOTS"] = {"batch_max_jobs":"1"}
    assert db.save_ohlcv_data("CURTA", "5 minutos", _bars(30))
    page.route("dados")
    page.text("SERIE M5")
    page.click("Marcar visíveis")
    page.click("Revisar lote")
    page.text("Revisão do lote")
    page.click("Tendência EMA+ATR")
    page.click("Donchian/Turtle")
    page.click("Conferir elegibilidade")
    page.text("2 de 4 na fila")
    page.click("Confirmar execução")
    page.text("Interrompido · 1/2")
    page.text("Falhas 0 · Pendentes 1")
    page.text("2 fora da fila de 4 pedidos")
    first, = store.load_run_summaries(db)
    page.route("backtests")
    page.text("Selecionar todos os robôs")
    assert not page.js("!!document.querySelector('.retry-batch')")
    page.route("dados")
    page.text("Interrompido · 1/2")
    page.text("2 fora da fila de 4 pedidos")
    page.click("Revisar retomada do lote")
    page.text("manter 1 de 2")
    assert not page.js("!!document.querySelector('.inventory tbody input:checked')")
    page.js("""document.querySelector('.retry-batch').scrollIntoView({block:'center'})""")
    assert page.js("""document.querySelector('section[aria-label="Andamento do lote"]').innerText
                   .split("Orçamento de testes do lote atingido").length""") == 2
    page.capture("retomar-bateria")
    ctx.config["ROBOTS"]["batch_max_jobs"] = "2"
    page.click("Confirmar retomada do lote")
    page.text("Concluído · 2/2")
    page.text("Reutilizados 1 · Falhas 0 · Pendentes 0")
    page.text("Reutilizado · Exploratório")
    page.text("Desempenho da última tentativa")
    page.text("Exclusões por motivo principal")
    wait_for("encerrar", lambda: not page.js("!!document.querySelector('.retry-batch')"))
    entries = store.load_run_summaries(db)
    assert len(entries) == 2 and first["run_id"] in {r["run_id"] for r in entries}
    assert not page.errors
