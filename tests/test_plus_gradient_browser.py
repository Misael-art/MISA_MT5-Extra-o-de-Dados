"""Do botão do lote ao recibo reaberto. Usa Brave/Chrome e a API local, sem conta."""
import pytest

from mt5_extracao.composition.ultra_gradients import MODES
from mt5_extracao.robots import store
from tests.test_mt5_plus_simulation_browser import chrome_plus
from tests.test_mt5_plus_studies import _bars
from tests.test_plus_forward_group_browser import _await


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_batch_to_candidate_to_replayable_gradient_study(chrome_plus):
    page, ctx = chrome_plus
    assert ctx.db.save_ohlcv_data("SERIE", "5 minutos", _bars(800))
    ctx.db.save_symbol_spec("SERIE", dict(point=.01, digits=2, tick_size=.01, tick_value=1.,
                                         volume_min=.01, volume_step=.01, volume_max=100.,
                                         contract_size=100., spread=1., currency_profit="BRL"),
                            source="synthetic_test")
    page.route("backtests")
    page.text("Selecionar todos os robôs")
    page.click("Limpar seleção")
    page.click("Tendência EMA+ATR")
    page.click("SERIE")
    page.click("M5")
    page.click("Marcar os seis Gradientes")
    page.click("Reduzir o risco neste lote")
    page.click("Revisar lote")
    page.text("7 de 7 na fila")
    page.click("Confirmar execução")
    _await(page, "Concluído · 7/7 · lote")
    rows = store.load_run_summaries(ctx.db)
    assert {r["metrics"]["gradient"]["mode"] for r in rows if r["metrics"].get("gradient")} == set(MODES)
    assert page.js("""(() => {
        const book = [...document.querySelectorAll("tr button")].find(b =>
          b.innerText === "Ver livro" && b.closest("tr").innerText.includes("Gradiente Fixo"));
        if (!book) return false;
        book.click();
        return true;
    })()""")
    page.text("Livro do backtest · SERIE")
    page.click("Preset de pesquisa e paridade no Tester")
    page.click("Gerar revisão candidata")
    _await(page, "Reunir Gradientes no UltraPreset de pesquisa")
    page.click("Reunir Gradientes no UltraPreset de pesquisa")
    page.text("1 de 6 selecionadas")
    page.click("Marcar todas as revisões")
    page.text("6 de 6 selecionadas")
    page.click("Limpar revisões adicionais")
    page.text("1 de 6 selecionadas")
    assert page.js("""(() => {
        const c = document.querySelectorAll(".gradient-study tbody input");
        c[3].click();
        c[1].click();
        return c[0].disabled && c[3].closest("tr").cells[1].innerText === "2"
               && c[1].closest("tr").cells[1].innerText === "3";
    })()""")
    page.click("Marcar todas as revisões")
    page.click("Reproduzir e montar carteira")
    _await(page, "UltraPreset de pesquisa salvo")
    page.text("Exportar UltraPreset de pesquisa")
    assert page.js("document.querySelectorAll('.gradient-report tbody tr').length") == 6
    page.js("document.querySelector('.gradient-report').scrollIntoView({block:'center'})")
    assert page.js("""(() => {
        const facts = document.querySelector('.gradient-report tbody .gradient-facts');
        facts.open = true;
        const ok = facts.parentElement.innerText.includes('Tendência EMA+ATR') &&
                   facts.innerText.includes('Gradiente ·') && facts.innerText.includes('Compra ·');
        facts.open = false;
        return ok;
    })()""")
    page.capture("gradientes-carteira")
    assert page.js("""(() => {
        const panel = document.querySelector('.gradient-report');
        const order = panel.querySelector('[aria-label="Ordenar as estratégias por"]');
        order.value = '5';
        order.dispatchEvent(new Event('change'));
        const peaks = [...panel.querySelectorAll('.gradient-peak')].map(n => Number(n.innerText));
        const ranks = [...panel.querySelectorAll('.gradient-rank')].map(n=>Number(n.innerText));
        return panel.querySelectorAll('.gradient-totals strong').length === 4 &&
               peaks.length > 0 && peaks.every((v,i) => !i || v <= peaks[i-1]) &&
               ranks.sort((a,b)=>a-b).join(',') === '1,2,3,4,5,6';
    })()""")
    for i, label in enumerate(["Fator de lucro", "Tempo médio", "Pico vendido (lotes)",
                               "Entrada inicial", "Motivo do encerramento"], 1):
        page.js(f"""(() => {{
            const pick = document.querySelector(".gradient-report select");
            pick.value="{i}";
            pick.dispatchEvent(new Event("change"));
        }})()""")
        assert page.js(f"document.querySelector('.gradient-report').innerText.includes('{label}')")
    page.capture("gradientes-saidas")
    page.js("document.querySelector('.gradient-report button').click()")
    _await(page, "Reprodução conferida · ")
    assert not page.js("document.querySelector('.gradient-study').innerText.includes('Testar a carteira salva em DEMO')")
    page.click("Comparar modos nas mesmas entradas")
    page.click("Marcar todos os modos compatíveis")
    page.click("Comparar selecionados")
    _await(page, "Levar os Gradientes comparados ao lote")
    page.click("Levar os Gradientes comparados ao lote")
    page.text("Gradientes do comparador")
    page.text("6 de 6 selecionados")
    assert page.js("!document.querySelector('.gradient-profile').hidden")
    page.click("Revisar lote")
    page.text("7 de 7 na fila")
    assert len(store.load_run_summaries(ctx.db)) == 7
    assert not page.errors
