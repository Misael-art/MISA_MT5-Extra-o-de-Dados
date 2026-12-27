"""O filtro explica os vetos sem recortar o pedido nem tocar nos contratos."""
import json

import pytest

from mt5_extracao.robots import store
from tests.test_mt5_plus_simulation_browser import chrome_plus
from tests.test_mt5_plus_studies import _bars


def _visible(page, value):
    return page.js("""(() => {
        const menu = document.querySelector('select[aria-label="Filtrar revisão"]');
        menu.value = """ + json.dumps(value) + """;
        menu.dispatchEvent(new Event("change",{bubbles:true}));
        return [...document.querySelectorAll('.batch-grid tbody tr')].map(tr => tr.cells[1].innerText.split(" ")[0]);
    })()""")


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
@pytest.mark.parametrize("route", ["backtests", "dados"])
def test_primary_cause_does_not_change_review(chrome_plus, route):
    page, ctx = chrome_plus
    db = ctx.db
    for name, n in (("CURTA", 30), ("SEMCON", 800), ("VALIDA", 800)):
        assert db.save_ohlcv_data(name, "5 minutos", _bars(n))
    db.save_symbol_spec("VALIDA", dict(point=.01, digits=2, tick_size=.01, tick_value=1., volume_min=1.,
                                       volume_step=1., volume_max=100., contract_size=100., spread=1.,
                                       currency_profit="BRL"), source="synthetic_test")
    page.route(route)
    if route == "dados":
        page.text("SEMCON M5")
        page.click("Marcar visíveis")
        page.click("Revisar lote")
        page.text("Revisão do lote")
        page.click("Tendência EMA+ATR")
        page.click("Conferir elegibilidade")
    else:
        page.text("Selecionar todos os robôs")
        page.click("Limpar seleção")
        for label in ("Tendência EMA+ATR", "CURTA", "SEMCON", "VALIDA", "M5", "Revisar lote"):
            page.click(label)
    page.text("1 de 3 na fila")
    page.text("Fora da fila por motivo principal")
    page.text("1 · amostra curta")
    page.text("1 · contrato ausente")
    assert _visible(page, "cause:contract") == ["SEMCON"]
    assert _visible(page, "cause:sample") == ["CURTA"]
    assert _visible(page, "run") == ["VALIDA"]
    assert len(_visible(page, "all")) == 3
    assert set(_visible(page, "out")) == {"CURTA", "SEMCON"}
    page.js("""document.querySelector(".batch-exclusions").scrollIntoView({block:"center"})""")
    page.capture("exclusoes-" + route)
    page.click("Conferir contratos dos ativos")
    assert page.js("""document.activeElement.matches("details[open]>summary") &&
        document.activeElement.innerText.includes("Contratos e custos dos ativos selecionados")""")
    page.text("1 de 3 na fila")
    assert not store.load_run_summaries(db)
    page.click("Confirmar execução")
    page.text("Concluído · 1/1")
    page.text("2 fora da fila de 3 pedidos")
    run, = store.load_run_summaries(db)
    assert run["symbol"] == "VALIDA"
    assert not page.errors
