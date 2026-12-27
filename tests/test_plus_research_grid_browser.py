"""Revisão no navegador. Série gerada para o teste, sem conta."""
import pytest

from tests.test_mt5_plus_simulation_browser import chrome_plus
from tests.test_mt5_plus_studies import _bars


@pytest.mark.parametrize("chrome_plus",["serie_sintetica_utc"],indirect=True)
def test_registered_and_custom_axis_review(chrome_plus):
    page,ctx=chrome_plus
    db=ctx.db
    assert db.save_ohlcv_data("PESQUISA","5 minutos",_bars(800))
    db.save_symbol_spec("PESQUISA",dict(point=.01,digits=2,tick_size=.01,tick_value=1.,volume_min=1.,
                       volume_step=1.,volume_max=100.,contract_size=100.,spread=1.,currency_profit="BRL"),
                       source="synthetic_test")
    page.route("backtests")
    page.text("Selecionar todos os robôs")
    page.click("Limpar seleção")
    page.click("Tendência EMA+ATR")
    page.click("PESQUISA")
    page.click("M5")
    page.click("Comparar parâmetros de entrada")
    page.click("Incluir a grade")
    assert page.js("""(() => {
      const menu=document.querySelector('[aria-label="Robô e parâmetro da grade"]');
      menu.value=[...menu.options].find(o=>o.textContent.endsWith("· fast") && o.textContent.includes("EMA")).value;
      menu.dispatchEvent(new Event("change",{bubbles:true}));
      const input=document.querySelector('[aria-label="Valores adicionais para comparar"]');
      input.value="12 13";
      input.dispatchEvent(new Event("input",{bubbles:true}));
      return true;
    })()""")
    page.click("Adicionar valores")
    page.text("2 valores · 12 / 13")
    page.click("Revisar lote")
    page.text("6 de 6 na fila")
    page.text("fast = 13")
    page.text("slow = 100")
    page.capture("grade-parametros")
    page.click("Voltar à seleção")
    page.click("Remover Tendência")
    page.click("Revisar lote")
    page.text("4 de 4 na fila")
