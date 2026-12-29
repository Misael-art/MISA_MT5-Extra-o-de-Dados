"""A comparação usa o executor do Tester somente após confirmação explícita."""
import pytest

from tests.test_mt5_plus_simulation_browser import chrome_plus
from tests.test_mt5_plus_studies import _bars


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_comparison_selection_and_methods_without_launch(chrome_plus):
    page,ctx=chrome_plus
    assert ctx.db.save_ohlcv_data("EURUSD","5 minutos",_bars(800))
    page.route("backtests")
    page.text("Selecionar todos os robôs")
    page.click("Limpar seleção")
    page.click("Tendência EMA+ATR")
    assert page.js("document.querySelector('.ultra-setup').hidden")
    page.click("Selecionar todos os robôs")
    page.click("EURUSD")
    page.click("M5")
    page.click("Comparar Experts por timeframe")
    page.text("Passe separado no Strategy Tester")
    assert page.js("""document.querySelector('.ultra-setup select').value==="EURUSD M5" &&
        document.querySelector('.ultra-setup details').querySelector('summary').innerText.length>0""")
    page.js("document.querySelector('.ultra-setup details').open=true")
    page.click("Marcar seis Gradientes")
    page.text("Dinâmico ATR")
    assert page.js("document.querySelectorAll('.ultra-setup details[open] input:checked').length")==6
    page.js("window.confirm=message=>{window.confirmedText=message;return false;}")
    page.click("Revisar e testar em DEMO")
    assert page.js("window.confirmedText.includes('EURUSD M5')")
    page.click("Limpar seleção")
    assert page.js("document.querySelector('.ultra-setup').hidden")
    result=page.call("Runtime.evaluate",returnByValue=True,awaitPromise=True,expression="""(async()=>{
      const {cyclePanel}=await import("/assets/js/ultra_cycles.js");
      const stats={cycles:1,adds:0,wins:1,losses:0,flat:0,peak:1,net:120};
      const base={symbol:'EURUSD',start:0,currency:'USD',totals:stats,rows:[{...stats,mode:'gradiente_fixo',
        strategy:'donchian',gross_win:120,pf:null,dd:80,entries:{Inicial:{count:1,...stats}},
        exits:{Alvo:{count:1,...stats}},owner:4,preset:'ab',avg_ms:62000,win_ms:62000}]};
      const custom={...base.rows[0],priority:0,armed:3,touched:2,expired:1,refused:1,pending:0,
        reductions:2,reduced_tickets:3,protection_changes:1,protection_by_reason:{"Entrada anterior":1},
        methods:{entry:'Limite',profit_exit:'Alvo em pontos',protection:'Stop em degraus',
        partial_exit_plan:'Etapas em lotes'}};
      const panel=cyclePanel([{...base,timeframe:'M5',rows:[custom],portfolio_peak:8,strategy_peaks:{donchian:5}},{...base,timeframe:'H1'}]);
      document.querySelector("main").append(panel);
      panel.querySelector(".uc-open").click();
      if(!panel.innerText.includes('Pico simultâneo da carteira')||
         !panel.innerText.includes('em todas as variantes · 5 posições'))return false;
      if(!panel.innerText.includes('Inicial')||!panel.innerText.includes('Alvo')||!panel.innerText.includes('∞'))return false;
      panel.querySelector('[aria-pressed]:nth-child(3)').click();
      if(!panel.innerText.includes('00:01:02'))return false;
      const tab=Array.from(panel.querySelectorAll('[aria-pressed]')).find(b=>b.innerText==='Execução');
      tab.click();
      if(!panel.innerText.includes('Stop em degraus')||!panel.innerText.includes('Intenções')||
         !panel.innerText.includes('Negócios de redução · 3')||!panel.innerText.includes('Entrada anterior (1)')||
         !panel.innerText.includes('Sem desfecho')||!panel.innerText.includes('Etapas em lotes'))return false;
      const pick=panel.querySelector('select');
      pick.value='1';pick.dispatchEvent(new Event('change'));
      return !panel.querySelector('.uc-detail') && !panel.innerText.includes('Intenções') && !panel.innerText.includes('Pico simultâneo') && pick.selectedOptions[0].innerText.includes('H1');
    })()""")
    assert result["result"].get("value") is True, result
