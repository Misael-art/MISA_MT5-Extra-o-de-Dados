"""Prova sintética da consulta de matriz e leitura de recibo no navegador do Plus."""
import pytest

from tests.test_plus_archive import historical
from tests.test_mt5_plus_simulation_browser import chrome_plus, wait_for  # noqa: F401


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_open_archived_portfolio(chrome_plus, tmp_path, monkeypatch):
    page, ctx = chrome_plus
    historical(ctx.db, tmp_path, monkeypatch)
    page.route("laboratorio")
    page.click("Validar e comparar")
    page.text("Preparar plano")
    page.click("Histórico nativo · Matrizes e carteiras do Tester")
    page.text("2 de 6 com resultado")
    page.text("Executor encerrado")
    page.text("Baixar pendências da matriz · 4")
    page.click("Executor encerrado")
    page.text("procurar recibo e relatório do passe interrompido")
    page.click("Interrupção ou ticks")
    page.text("Localizar série em Dados")
    query = page.js("""[...document.links].find(a=>a.innerText==='Conferir período de ticks em Dados').hash""")
    assert query == "#/dados?symbol=QA&tf=M2&abrir=ticks&date_from=1970-01-01&date_to=1970-01-01"
    page.js("document.querySelector('.campaign-archive .archive-ids summary').click()")
    page.text("Trabalho ")
    page.js("document.querySelector('.archive-ids[open]').open=false")
    assert page.js("""(() => {
      const b=document.querySelector('.campaign-archive button[aria-pressed="true"]');
      return getComputedStyle(b).color === getComputedStyle(document.body).color;
    })()""")
    page.capture("pendencias-nativas")
    page.click("Conciliar")
    page.text("1 entrada pareada")
    page.click("Recusas, exposição e margem")
    page.text("Margem ou proteção/preço")
    page.text("Baixar conciliação por posição")
    page.text("0x400 em 471 ticks")
    page.js("""document.querySelector('[aria-label="Diferença entre o estudo e a carteira"]').scrollIntoView({block:'start'})""")
    page.capture("carteira-conciliada")
    page.js("""document.querySelector('[download^="carteira-"]').scrollIntoView({block:'center'})""")
    page.capture("mascara-carteira")
    page.click("Conferir encerramento")
    wait_for("último negócio da carteira", lambda: page.js(
        """document.querySelector('[aria-label="Negócio do recibo"]')?.value === '4'"""))
    assert not page.errors
