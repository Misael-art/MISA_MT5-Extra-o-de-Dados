"""Interação no Plus com séries sintéticas e sem terminal."""
from pathlib import Path
import pytest

from tests.test_mt5_plus_simulation_browser import chrome_plus, wait_for
from tests.test_plus_comparison import sample


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_period_filters_and_sides(chrome_plus):
    page,ctx=chrome_plus
    sample(Path(ctx.config_path).parent)
    page.route("backtests")
    page.click("Comparar resultados")
    page.text("Resultado líquido por semana")
    assert page.js("document.querySelectorAll('.cmp-fill').length")==4
    assert page.js("document.querySelector('.cmp-matrix').innerText.includes('USD 8,00')")
    page.call('Emulation.setDeviceMetricsOverride',width=428,height=920,deviceScaleFactor=1,mobile=False)
    assert page.js("""['.cmp','.cmp-matrix','.cmp-plot'].every(k=>{
       const el=document.querySelector(k);return el.clientWidth+1>=el.scrollWidth;})""")
    page.call('Emulation.clearDeviceMetricsOverride')
    page.click("Ampliar gráfico")
    assert page.js("!!document.querySelector('dialog.cmp-wide[open] .cmp-plot')")
    page.click("Sair da tela cheia")
    wait_for("tabela",lambda:page.js("!!document.querySelector('.cmp-matrix')?.offsetWidth"))
    page.js("document.querySelector('.cmp-matrix tbody tr:nth-child(2) button').click()")
    page.text("Acerto por semana")
    page.click("Compras × vendas")
    page.text("USD 12,00")
    page.click("Escolher séries")
    page.js("""(()=>{const el=document.querySelector('[aria-label="Comparar por"]');
       el.value="moment";el.dispatchEvent(new Event("change"));})()""")
    page.click("Escolher uma por tipo")
    page.text("3 de 12 séries")
    page.click("Retirar todas")
    page.js("""(()=>{const el=document.querySelector('[aria-label="Momento da ação"]');
       el.value="close";el.dispatchEvent(new Event("change"));})()""")
    assert page.js("document.querySelectorAll('.cmp-option').length")==1
    page.js("document.querySelector('.cmp-option button').click()")
    page.click("Aplicar séries")
    page.text("Acerto por semana")
    assert page.js("document.querySelector('.cmp-series').innerText.includes('Controle')")
    page.js("document.querySelector('.cmp-range').click()")
    page.text("Acerto por dia")
    assert page.js("document.querySelectorAll('.cmp-group').length")==7
    page.click("Período comum")
    wait_for("período completo",lambda:page.js("document.querySelectorAll('.cmp-group').length===19"))
    page.js("document.querySelector('.cmp-segment button:last-child').click()")
    page.text("Acerto por mês")
    assert page.js("document.querySelectorAll('.cmp-group').length")==1
    assert not page.errors
