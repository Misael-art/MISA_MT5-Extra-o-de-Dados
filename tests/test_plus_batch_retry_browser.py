"""Retomar um lote interrompido no navegador usa a revisão anterior, mesmo com outra seleção."""
import pytest

from mt5_extracao.robots import store
from tests.test_mt5_plus_simulation_browser import chrome_plus, wait_for
from tests.test_mt5_plus_studies import _bars


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_retry_keeps_original_selection_and_previous_run(chrome_plus):
    page, ctx = chrome_plus
    db = ctx.db
    assert db.save_ohlcv_data("SERIE", "5 minutos", _bars(800))
    db.save_symbol_spec("SERIE", dict(point=.01, digits=2, tick_size=.01, tick_value=1., volume_min=1.,
                                      volume_step=1., volume_max=100., contract_size=100., spread=1.,
                                      currency_profit="BRL"), source="synthetic_test")
    ctx.config["ROBOTS"] = {"batch_max_jobs":"1"}
    page.route("backtests")
    page.text("Selecionar todos os robôs")
    page.click("Limpar seleção")
    for label in ("Tendência EMA+ATR","Donchian/Turtle","SERIE","M5"):
        page.click(label)
    page.click("Revisar lote")
    page.text("2 de 2 na fila")
    page.js("""window.fechamentos = 0;
        window.addEventListener('backtest-finished', () => ++window.fechamentos); true""")
    page.click("Confirmar execução")
    page.text("Interrompido · 1/2")
    page.text("Falhas 0 · Pendentes 1")
    first, = store.load_run_summaries(db)
    page.click("Limpar seleção")
    page.click("Revisar retomada do lote")
    page.text("manter 1 de 2")
    page.js("""document.querySelector('.retry-batch').scrollIntoView({block:'center'})""")
    wait_for("Monitor do lote interrompido", lambda: page.js("""(() => {
        const bar = document.querySelector('.bt-summary')?.innerText || '';
        return window.fechamentos >= 1 && bar.includes('Encerrado com pendências') &&
          bar.includes('1 de 2 concluído') && bar.includes('Interrompidos 1');
    })()"""))
    page.capture("retomar-plano")
    ctx.config["ROBOTS"]["batch_max_jobs"] = "2"
    page.click("Confirmar retomada do lote")
    page.text("Concluído · 2/2")
    page.text("Reutilizados 1 · Falhas 0 · Pendentes 0")
    page.text("Reutilizado · Exploratório")
    wait_for("Encerramento da retomada",lambda: not page.js("!!document.querySelector('.retry-batch')"))
    wait_for("Monitor da retomada", lambda: page.js("""(() => {
        const bar = document.querySelector('.bt-summary')?.innerText || '';
        return window.fechamentos >= 2 && bar.includes('Concluído') &&
          bar.includes('2 de 2 concluídos') && bar.includes('1 reutilizado');
    })()"""))
    entries = store.load_run_summaries(db)
    assert len(entries) == 2 and first["run_id"] in {row["run_id"] for row in entries}
    assert not page.errors
