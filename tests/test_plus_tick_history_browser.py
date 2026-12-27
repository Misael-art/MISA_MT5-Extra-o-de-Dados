"""Só ativa a escrita após consentimento no formulário da base de QA privada."""
import pytest

from mt5_extracao.api.terminal import TerminalGateway
from tests.test_mt5_plus_simulation_browser import chrome_plus, wait_for
from tests.test_plus_tick_history import Ticks, _seed_eurusd, read


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_ticks_link_dates_consent_and_result(chrome_plus):
    page, ctx = chrome_plus
    feed = Ticks(symbols=["EURUSD"])
    ctx.gateway = TerminalGateway(str(ctx.config_path), provider=lambda: feed, cache_seconds=0)
    _seed_eurusd(ctx, feed)
    page.js("location.hash='#/dados?abrir=ticks&symbol=EURUSD&tf=M1'")
    page.text("Coletar ticks")
    assert page.js("document.querySelector('[aria-label=\"Atualização incremental do MT5\"] h2').innerText") == "Histórico de ticks do MT5"
    assert page.js("[...document.querySelectorAll('button')].find(b=>b.textContent==='Adicionar ativo').disabled")
    wait_for("datas da base", lambda: page.js("""(() => {
      const dates = ["inicial", "final"].map(k=>document.querySelector('[aria-label="Data '+k+' no servidor"]'));
      return dates.every(v=>v.value === "2024-06-28");
    })()"""))
    assert feed.calls_tick == 0
    page.click("Confirmo a coleta de ticks no banco local para este ativo e período")
    assert page.js("""(() => {
      const start = document.querySelector('[aria-label="Data inicial no servidor"]');
      start.value = '2024-06-27';
      start.dispatchEvent(new Event("input"));
      return !start.form.checkValidity();
    })()""")
    page.js("""(() => {
      const range = document.querySelector('[aria-label="Período da coleta"]');
      range.value="full"; range.dispatchEvent(new Event("change"));
    })()""")
    page.click("Confirmo a coleta de ticks no banco local para este ativo e período")
    page.capture("coleta-ticks")
    page.click("Coletar ticks")
    page.text("54 ticks conferidos")
    assert len(read(ctx.db)) == 54
    assert feed.calls_tick == 18 and not page.errors
