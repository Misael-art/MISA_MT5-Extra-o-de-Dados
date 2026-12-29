"""Lote real do Plus sobre barras artificiais, sem terminal e sem conta."""
import pytest

from mt5_extracao.robots import store
from tests.test_mt5_plus_simulation_browser import chrome_plus, wait_for
from tests.test_mt5_plus_studies import _bars


def prepare(page, ctx):
    assert ctx.db.save_ohlcv_data("SERIE", "5 minutos", _bars(800))
    ctx.db.save_symbol_spec("SERIE", dict(point=.01, digits=2, tick_size=.01, tick_value=1., volume_min=1.,
                                          volume_step=1., volume_max=100., contract_size=100., spread=1.,
                                          currency_profit="BRL"), source="synthetic_test")
    page.route("backtests")
    page.click("Comparar resultados")
    page.text("Ainda não há execuções")
    page.click("Executar pendentes")
    page.text("Backtests do comparador")
    page.click("Tendência EMA+ATR")
    page.click("SERIE")
    page.click("M5")


def submit(page):
    assert page.js("""(()=>{const box=document.querySelector('.cmp-plan [aria-label="Pular combinações já testadas"]');
        return box?.checked && box.disabled;})()""")
    page.click("Revisar combinações")
    page.text("Só serão calculadas combinações")
    page.click("Executar só pendentes")


def check_chart(page, summary, n):
    wait_for(summary, lambda: page.js(f"document.querySelector('.cmp-batch')?.innerText.includes('{summary}')"))
    wait_for("gráfico do recibo", lambda: page.js(f"""document.querySelectorAll('.cmp-matrix thead th').length==={n+1}
        && !!document.querySelector('.cmp-plot') && !document.querySelector('.cmp-plan')"""))
    assert not page.errors


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_comparator_only_calculates_missing_and_refreshes(chrome_plus):
    page,ctx=chrome_plus
    prepare(page,ctx)
    submit(page)
    check_chart(page,"1 novo · 0 reutilizados",1)
    before={r["run_id"] for r in store.load_run_summaries(ctx.db)}
    assert len(before)==1
    page.js("document.querySelector('.cmp-matrix tbody tr:first-child button').click()")
    page.click("Executar pendentes")
    page.click("Escolher métodos individualmente")
    page.click("Janela de entrada no relógio da base")
    submit(page)
    check_chart(page,"1 novo · 1 reutilizado",2)
    page.text("Operações por semana")
    after={r["run_id"] for r in store.load_run_summaries(ctx.db)}
    assert len(after)==2 and before < after
    assert all(page.js(f"document.querySelector('.cmp-facts').textContent.includes('{key[-8:]}')") for key in after)
    page.click("Executar pendentes")
    submit(page)
    check_chart(page,"0 novos · 2 reutilizados",2)
    assert {r["run_id"] for r in store.load_run_summaries(ctx.db)}==after
    assert not page.js("""document.querySelector('[aria-label="Pular combinações já testadas"]').disabled""")
    page.text("0 barras calculadas")


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_comparator_invalidates_review_and_closes_without_submission(chrome_plus):
    page,ctx=chrome_plus
    prepare(page,ctx)
    page.click("Revisar combinações")
    page.text("Executar só pendentes")
    page.click("Exigir evidência financeira completa")
    page.text("Seleção alterada")
    assert not page.js("document.querySelector('.cmp-plan').innerText.includes('Executar só pendentes')")
    page.click("Voltar ao gráfico")
    assert not page.js("document.querySelector('.cmp-plan')")
    page.text("Revisar lote")
    assert not list(store.load_run_summaries(ctx.db))
    assert not page.errors


def change(page, label, value):
    page.js(f"""(()=>{{
        const input=document.querySelector('[aria-label="{label}"]');
        input.value='{value}';
        input.dispatchEvent(new Event('input', {{bubbles:true}}));
        input.dispatchEvent(new Event('change', {{bubbles:true}}));
    }})()""")


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_comparator_picker_uses_edited_range_and_distinguishes_costs(chrome_plus):
    page,ctx=chrome_plus
    prepare(page,ctx)
    page.click("Declarar moeda e custos neste lote")
    change(page,"Moeda da simulação","BRL")
    change(page,"Comissão por lote e por lado","1")
    change(page,"Slippage em pontos","0")
    submit(page)
    check_chart(page,"1 novo · 0 reutilizados",1)
    change(page,"Início da comparação","2025-01-07")
    page.text("Resultado líquido por semana")
    page.click("Escolher séries")
    change(page,"Lado da nova série","-1")
    page.click("Executar pendentes")
    page.text("Período editado no gráfico")
    assert page.js("""document.querySelector('.cmp-plan [aria-label="Data inicial do lote"]').value""")=="2025-01-07"
    assert page.js("""document.querySelector('.cmp-plan [aria-label="Lado no gráfico"]').value""")=="-1"
    submit(page)
    check_chart(page,"1 novo · 0 reutilizados",2)
    assert page.js("""document.querySelector('.cmp-series').innerText.includes('Vendas')""")
    assert not page.js("document.querySelector('.cmp-picker')")
    assert len(list(store.load_run_summaries(ctx.db)))==2
    page.click("Executar pendentes")
    change(page,"Comissão por lote e por lado","2")
    submit(page)
    check_chart(page,"1 novo · 0 reutilizados",1)
    assert len(list(store.load_run_summaries(ctx.db)))==3
    page.click("Executar pendentes")
    submit(page)
    check_chart(page,"0 novos · 1 reutilizado",1)
    assert len(list(store.load_run_summaries(ctx.db)))==3
