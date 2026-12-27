"""Vigência pela interface do lote. Sem abrir arquivos privados ou conectar ao MT5."""
import json

import pytest

from mt5_extracao.analytics import instruments
from tests.test_mt5_plus_simulation_browser import chrome_plus, wait_for
from tests.test_plus_contract_history import prepare, bulletin


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_review_and_record_past_contract(chrome_plus):
    page, ctx = chrome_plus
    prepare(ctx, "BOLETIM")
    page.route("backtests")
    page.text("Selecionar todos os robôs")
    page.click("BOLETIM")
    # A mesma ficha também está no formulário individual.
    assert page.js("""(() => {
        const panels = [...document.querySelectorAll('summary')].filter(
          n => n.textContent.startsWith('Contratos e custos dos ativos selecionados'));
        const last = panels.at(-1);
        last.click();
        return last.parentElement.open;
    })()""")
    page.click("Vigência documentada do contrato")
    page.text("Baixar modelo em branco")
    doc = json.dumps(bulletin("BOLETIM"))
    assert page.js("""(() => {
        const input = document.querySelector('input[aria-label="Boletim histórico em JSON"]');
        const transfer = new DataTransfer();
        transfer.items.add(new File([""" + json.dumps(doc) + """], 'historico.json', {type:'application/json'}));
        input.files=transfer.files;
        input.dispatchEvent(new Event('change',{bubbles:true}));
        return true;
    })()""")
    page.text("Termos 12")
    page.text("Ponto 0,00001")
    page.text("distância mínima 2 pts")
    page.text("alavancagem 1 para 100")
    page.text("USD 1.166,27")
    page.text("Aplicável a partir de 2024-12-24")
    assert page.js("""[...document.querySelectorAll('button')].some(
        n => n.innerText.trim() === 'Registrar vigência local' && n.disabled)""")
    assert instruments.history(ctx.db,"BOLETIM").empty
    page.click("Conferi a vigência")
    page.js("""document.querySelector('input[aria-label="Boletim histórico em JSON"]').scrollIntoView({block:'center'})""")
    page.capture("vigencia")
    page.click("Registrar vigência local")
    page.text("Vigência registrada para BOLETIM")
    page.click("Consultar histórico da seleção")
    page.text("1 de 1 revisões")
    wait_for("já salvo", lambda: len(instruments.history(ctx.db,"BOLETIM")) == 1)
    assert ctx.db.get_symbol_spec("BOLETIM") is None



@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_declared_clock_through_review_and_book(chrome_plus):
    page, ctx = chrome_plus
    prepare(ctx,"BOLETIM")
    ctx.db.offset_declared = False
    doc = bulletin("BOLETIM")
    from mt5_extracao.api import instrument_history
    body = dict(symbol="BOLETIM",document=json.dumps(doc))
    result = instrument_history.save(ctx.config,ctx.db,body)
    instrument_history.save(ctx.config,ctx.db,dict(body,review_id=result["review_id"],attested=True))
    page.route("backtests")
    page.text("Selecionar todos os robôs")
    page.click("Limpar seleção")
    page.click("Tendência EMA+ATR")
    page.click("BOLETIM")
    page.click("H1")
    page.text("Servidor · fuso não declarado")
    page.click("Declarar o fuso da pesquisa neste lote")
    assert page.js("""(()=>{
      for (const [name,value] of [["Horas em relação a UTC para a pesquisa","2.5"],["Fonte do fuso da pesquisa","Relógio sintético"]]) {
        const field=document.querySelector('[aria-label="'+name+'"]');
        if (!field || !field.offsetWidth || field.value!=="") return false;
        field.value=value;
        field.dispatchEvent(new Event("input",{bubbles:true}));
      }
      return true;
    })()""")
    page.click("Confirmei o mesmo fuso fixo")
    page.click("Revisar lote")
    page.text("Servidor · UTC+02:30 · declarado só neste ensaio · Relógio sintético")
    page.click("Confirmar execução")
    page.text("Concluído · 1/1 · lote")
    page.click("Ver livro")
    page.text("Relógio do ensaio · Servidor · UTC+02:30")
    assert ctx.db.time_context()["offset_state"] == "unknown"
