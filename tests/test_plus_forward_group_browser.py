"""Navegador isolado. Controle de paginação, confirmação do lote e bloqueio para amostra insuficiente."""
import threading
from time import monotonic

import pytest

from mt5_extracao.experiments import forward
from mt5_extracao.robots import store
from tests.test_mt5_plus_simulation_browser import chrome_plus
from tests.test_plus_forward import observed


def _await(page, text):
    until = monotonic() + 90
    while monotonic() < until:
        if page.js(f"document.body.innerText.includes('{text}')"):
            return
        assert not page.errors
        threading.Event().wait(.15)
    pytest.fail("Prazo excedido no navegador para " + text)


def _run(chrome_plus):
    page, ctx = chrome_plus
    observed(ctx)
    page.route("backtests")
    page.text("Selecionar todos os robôs")
    page.click("Limpar seleção")
    page.click("Tendência EMA+ATR")
    page.click("Q")
    page.click("H1")
    page.click("Escolher métodos individualmente")
    page.click("Alvo em risco inicial")
    page.click("Separar confirmação e reserva")
    page.text("Dias de embargo")
    assert page.js("""(() => {
      const to=document.querySelector('[aria-label="Data final do lote"]');
      const first=document.querySelector('[aria-label="Data inicial do lote"]');
      const dates=[to,...document.querySelectorAll('.forward-plan input[type=date]')];
      if(first.value !== '2025-01-01'||dates.length!==3) return false;
      for(const [i,v] of ['2025-02-01','2025-03-05','2025-04-10'].entries()) {
        dates[i].value=v;
        dates[i].dispatchEvent(new Event("input",{bubbles:true}));
      }
      return true;
    })()""")
    page.click("Declaro que os dois períodos")
    page.click("Revisar lote")
    _await(page, "2 de 2 na fila")
    assert page.js("""[...document.querySelectorAll('.batch-review h3')].some(h =>
        h.getClientRects().length && h.textContent==='Janelas congeladas para a pesquisa')""")
    assert page.js("""[...document.querySelectorAll('.batch-review table:first-of-type tbody tr')]
                    .slice(0,3).map(r=>Array.from(r.cells,c=>c.innerText))""") == [
        ["Procura","2025-01-01 00:00:00","2025-02-01 23:00:00","32","768"],
        ["Confirmação","2025-02-03 00:00:00","2025-03-05 23:00:00","31","744"],
        ["Reserva","2025-03-07 00:00:00","2025-04-10 23:00:00","35","840"],
    ]
    page.text("Intervalo contínuo na janela")
    page.capture("janelas-pesquisa")
    page.click("Confirmar execução")
    _await(page, "Concluído · 2/2 · lote")
    return page, ctx


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_group_page_checkboxes_and_controlled_review(chrome_plus, monkeypatch):
    page, ctx = _run(chrome_plus)
    orig = forward.state
    def for_display_only(*args, **kw):
        result = orig(*args, **kw)
        example = result["choices"][0]
        rows = [dict(example, variant=f"Exemplo {i}", run=f"exemplo-{i}") for i in range(100)]
        return dict(result, choices=result["choices"]+rows)
    with monkeypatch.context() as patch:
        patch.setattr(forward, "state", for_display_only)
        page.click("Ver livro")
        page.text("1 de 102 marcadas")
        page.click("Escolher as hipóteses")
        page.click("Marcar toda a grade")
        page.text("102 de 102 marcadas")
        page.click("Próximas hipóteses")
        page.text("51 a 100 de 102")
        page.click("Próximas hipóteses")
        page.text("101 a 102 de 102")
        page.click("Congelo as hipóteses")
        page.click("ema_atr · Exemplo 99")
        page.text("101 de 102 marcadas")
        page.click("Hipóteses anteriores")
        page.click("Próximas hipóteses")
        assert not page.js("""document.querySelector('.run-book .forward-plan .chip input').checked""")
        assert page.js("""[...document.querySelectorAll('.run-book .forward-plan .check input')].map(x=>x.checked)""") == [True, False]
        page.click("Só o ensaio aberto")
        page.text("1 de 102 marcadas")
        page.click("Fechar livro")
    page.click("Ver livro")
    page.text("1 de 2 marcadas")
    page.click("Marcar toda a grade")
    page.text("2 de 2 marcadas")
    page.text("Até 6 cálculos na seleção e 9 por etapa posterior")
    page.click("Congelar seleção")
    page.text("Confirme a declaração antes de prosseguir.")
    page.click("Congelo as hipóteses")
    page.click("Congelar seleção")
    _await(page, "Grupo congelado · 0 de 2")
    page.text("Critérios pendentes")
    assert not page.js("""document.querySelector('.run-book').innerText.includes('Abrir reserva uma vez')""")
    assert all(forward.state(ctx.db, row)["step"] is None for row in store.load_run_summaries(ctx.db))
    page.js("document.querySelector('.run-book .forward-plan').scrollIntoView()")
    page.capture("grupo-pesquisa")
