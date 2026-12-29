"""Jornada do Plus com navegador isolado e base artificial, sem terminal."""
import pytest

from tests.test_mt5_plus_simulation_browser import chrome_plus, wait_for
from tests.test_mt5_plus_studies import _bars


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_batch_dates_review_confirmation_and_reopen(chrome_plus):
    page, ctx = chrome_plus
    db = ctx.db
    assert db.save_ohlcv_data("SERIE", "5 minutos", _bars(800))
    db.save_symbol_spec("SERIE", dict(point=.01, digits=2, tick_size=.01, tick_value=1., volume_min=1.,
                                      volume_step=1., volume_max=100., contract_size=100., spread=1.,
                                      currency_profit="BRL"), source="synthetic_test")
    page.route("backtests")
    page.text("Selecionar todos os robôs")
    page.click("Selecionar todos os robôs")
    page.text("13 robô(s)")
    page.click("Limpar seleção")
    page.click("Tendência EMA+ATR")
    page.click("SERIE")
    page.click("M5")
    page.text("1 combinação")
    assert page.js("""document.querySelector('[aria-label="Data inicial do lote"]').value""") == "2025-01-06"
    assert page.js("""document.querySelector('[aria-label="Data final do lote"]').value""") == "2025-01-08"
    page.click("Separar confirmação e reserva")
    page.text("Dias de embargo")
    assert page.js("""document.querySelector('[aria-label="Exigir evidência financeira completa"]').checked &&
        document.querySelector('[aria-label="Exigir evidência financeira completa"]').disabled &&
        !document.querySelector('[aria-label="Pular combinações já testadas"]').checked &&
        document.querySelector('[aria-label="Período do lote"]').value === 'custom'""")
    page.click("Separar confirmação e reserva")
    assert page.js("""document.querySelector('[aria-label="Data final do lote"]').value""") == "2025-01-08"
    page.click("Exigir evidência financeira completa")
    page.click("Revisar lote")
    page.text("0 de 1 na fila")
    assert page.js("""[...document.querySelectorAll('button')].some(b=>b.innerText==='Confirmar execução'&&b.disabled)""")
    page.click("Exigir evidência financeira completa")
    page.text("Seleção alterada")
    page.click("Declarar moeda e custos neste lote")
    assert page.js("""(()=>{
      const inputs = {"Moeda da simulação":"brl","Comissão por lote e por lado":"0.8","Slippage em pontos":"1"};
      for(const [name, value] of Object.entries(inputs)){
        const field=document.querySelector('[aria-label="'+name+'"]');
        if(!field||!field.offsetWidth) return false;
        field.value=value;
        field.dispatchEvent(new Event("input",{bubbles:true}));
      }
      return true;
    })()""")
    page.click("Reduzir o risco neste lote")
    assert page.js("""document.querySelector('[aria-label="Risco por operação no ensaio em porcentagem"]').valueAsNumber""") == .5
    page.click("Revisar lote")
    page.text("Risco deste ensaio")
    page.text("Premissas do lote · BRL")
    page.text("1 de 1 na fila")
    assert page.js("""[...document.querySelectorAll('.batch-grid th')].length === 6 &&
         [...document.querySelectorAll('.batch-grid th')].every(t=>t.clientWidth >= 85 && t.clientHeight < 90)""")
    page.capture("revisao-lote")
    page.click("Confirmar execução")
    page.text("Concluído · 1/1 · lote")
    page.text("Calculados 1 · Exploratórios 1")
    page.text("Desempenho da última tentativa")
    page.capture("fim-lote")
    page.js("""[...document.querySelectorAll("summary")].find(x => x.textContent.includes("Desempenho da última tentativa")).click()""")
    page.text("Captura de dados")
    page.text("Serialização")
    page.click("Ver livro")
    page.text("Livro do backtest · SERIE")
    page.text("Identidade dos dados e do cálculo")
    page.js("document.querySelector('.run-book .method-description summary').click()")
    wait_for("regra no livro", lambda: page.js("document.querySelector('.run-book').innerText.includes('EMA(20) cruza acima')"))
    page.capture("livro-operacoes")
    page.click("Reprodução e robustez por ensaio")
    page.click("Verificar reprodução e robustez")
    page.text("Reprodução conferida.")
    page.text("Bonferroni para 1")
    page.text("Adverso")
    page.capture("livro-diagnostico")
    page.click("Preset de pesquisa e paridade no Tester")
    page.click("Gerar revisão candidata")
    page.text("Exportar revisão JSON")
    doc = page.call("Runtime.evaluate", awaitPromise=True, returnByValue=True, expression="""(async()=>{
      const a=document.querySelector('.research-candidate a[download]');
      const response=await fetch(a.href,{cache:"no-store"});
      if(!response.ok || !response.headers.get('Content-Disposition')?.startsWith('attachment')) return false;
      const data=await response.blob(), transfer=new DataTransfer();
      transfer.items.add(new File([data],'pesquisa.json',{type:'application/json'}));
      const file=document.querySelector('.research-candidate input[type=file]');
      file.files=transfer.files;
      return data.size>0;
    })()""")
    assert doc["result"]["value"] is True
    page.click("Reimportar e reproduzir")
    page.text("Reprodução conferida após reimportar")
    page.js("document.querySelector('.research-candidate').scrollIntoView({block:'center'})")
    assert not page.js("document.body.innerText.includes('Executar teste no Tester')")
    page.capture("livro-candidato")
    page.click("Fechar livro")
    page.route("dados")
    page.text("Histórico de barras do MT5")
    page.route("backtests")
    page.text("Concluído · 1/1 · lote")
    assert not page.errors

@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_individual_methods_and_battery_picker(chrome_plus):
    page, ctx = chrome_plus
    ctx.db.save_ohlcv_data("SERIE", "5 minutos", _bars(800))
    ctx.db.save_symbol_spec("SERIE", dict(point=.01, digits=2, tick_size=.01, tick_value=1., volume_min=1.,
                                         volume_step=1., volume_max=100., contract_size=100., spread=1.,
                                         currency_profit="BRL"), source="synthetic_test")
    page.route("backtests")
    wait_for("revisão antes de executar", lambda: page.js(
        "document.querySelector('.strategy-premises h3')?.textContent==='Revisão antes de executar'"))
    page.js("""(() => { const x = document.querySelector('[aria-label="Parâmetro fast"]');
        x.value = '13'; x.dispatchEvent(new Event('input', {bubbles:true})); })()""")
    page.text("fast=13")
    page.click("Comparar métodos no lote")
    page.text("Referência + 13 métodos")
    page.text("6 de 6 selecionados")
    page.text("Parâmetros individuais de Tendência")
    page.capture("selecao-metodos")
    page.click("Revisar lote")
    page.text("16 de 16 na fila")
    page.text("4 alternativas incompatíveis")
    page.click("Referência")
    page.text("EMA(13) cruza acima")
    page.capture("ficha-metodos")
    page.click("Fechar ficha")
    page.click("Parâmetros operacionais")
    page.js("""(() => { const x=document.querySelector('[aria-label="Alvo em R"]');
        x.value = '1.75'; x.dispatchEvent(new Event('input',{bubbles:true})); })()""")
    page.text("Seleção alterada")
    page.click("Revisar lote")
    page.text("16 de 16 na fila")
    page.js("document.querySelectorAll('.batch-grid .method-open')[1].click()")
    page.text("1.75 × distância")
    page.click("Fechar ficha")
    page.click("Somente a referência")
    page.click("Marcar os seis Gradientes")
    page.click("Personalizar as regras dos Gradientes")
    page.text("Pendente válida por uma barra")
    page.js("""(() => {
        for (const [label,value] of Object.entries({"Entrada":"stop_limit", "Proteção":"managed_v1",
            "Saída":"postfill_r_v1", "Sentido":"inverted", "Parcial":"staged_fraction"})) {
          const el=document.querySelector('[aria-label="Gradientes · '+label+'"]');
          el.value=value; el.dispatchEvent(new Event("change", {bubbles:true}));
        }
        const stop=document.querySelector('[aria-label$="· Stop inicial"]');
        stop.value="1"; stop.dispatchEvent(new Event("change", {bubbles:true}));
    })()""")
    page.text("Stop em ATR")
    page.capture("gradientes-perfil")
    page.click("Revisar lote")
    page.text("7 de 7 na fila")
    page.js("document.querySelectorAll('.batch-grid .method-open')[1].click()")
    page.text("Stop-limit com retorno")
    page.text("retorno de 10 pontos")
    page.text("2 × ATR desde a entrada")
    page.text("Invertido")
    page.text("25% do saldo")
    page.click("Fechar ficha")
    page.route("dados")
    page.text("Histórico de barras do MT5")
    page.text("SERIE")
    page.js("""[...document.querySelectorAll('tr')].find(x=>x.innerText.includes('SERIE')).querySelector('input[type=checkbox]').click()""")
    page.click("Revisar lote")
    page.text("Conferir elegibilidade")
    page.click("Tendência EMA+ATR")
    page.click("Testar todos os métodos compatíveis")
    assert page.js("""document.querySelector('[aria-label="Data final da bateria"]').value""") == "2025-01-08"
    page.click("Conferir elegibilidade")
    page.text("16 de 16 na fila")
    assert not page.errors


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_dates_before_selection_filter_and_never_select_or_invent_a_series(chrome_plus):
    page, ctx = chrome_plus
    assert ctx.db.save_ohlcv_data("PRIMEIRA", "5 minutos", _bars(800))
    assert ctx.db.save_ohlcv_data("SEGUNDA", "5 minutos", _bars(360, start="2025-03-01"))
    assert ctx.db.save_ohlcv_data("TERCEIRA", "1 hora", _bars(48, freq="h", start="2025-04-01"))

    def value(field):
        return page.js(f"""document.querySelector('[aria-label="{field}"]').value""")

    def change(field, target):
        assert page.js(f"""(() => {{
            const node=document.querySelector('[aria-label="{field}"]');
            node.value="{target}";
            node.dispatchEvent(new Event("change", {{bubbles:true}}));
            return node.value==="{target}";
        }})()""")

    def toggle(field):
        assert page.js(f"""(() => {{
            const node=document.querySelector('input[type="checkbox"][aria-label="{field}"]');
            node.click();
            return true;
        }})()""")

    page.route("backtests")
    page.text("Selecionar todos os robôs")
    first, last = "Data inicial do lote", "Data final do lote"
    assert (value(first),value(last)) == ("2025-01-06","2025-04-02")
    page.text("cobertura provisória")
    page.text("0 combinações")
    assert page.js("""[...document.querySelectorAll('button')].find(b=>b.innerText==='Revisar lote').disabled""")
    toggle("TF M5")
    assert value(last) == "2025-03-02"
    toggle("PRIMEIRA")
    assert value(last) == "2025-01-08"
    toggle("PRIMEIRA")
    toggle("TERCEIRA")
    assert not value(first) and not value(last)  # não reconstruir M5 de H1
    toggle("TF M5")
    toggle("TF H1")
    assert (value(first),value(last)) == ("2025-04-01","2025-04-02")
    change(first,"2025-03-15")
    toggle("TERCEIRA")
    toggle("TF H1")
    assert value(first) == "2025-03-15" and value("Período do lote") == "custom"
    change("Período do lote","full")
    assert (value(first),value(last)) == ("2025-01-06","2025-04-02")

    page.route("dados")
    wait_for("Datas da cobertura",lambda:page.js("""!!document.querySelector('[aria-label="Resample de"]') &&
                !!document.querySelector('[aria-label="Exportação de"]')"""))
    change("Timeframe de origem","M5")
    assert (value("Resample de"),value("Resample até")) == ("2025-01-06","2025-03-02")
    assert (value("Exportação de"),value("Exportação até")) == ("2025-01-06","2025-04-02")
    assert page.js("""[...document.querySelectorAll('[aria-label="Ativos do resample"],[aria-label="Tabelas a exportar"]')]
        .every(e=>!e.selectedOptions.length) &&
        document.querySelector('section[aria-label="Exportar múltiplas tabelas"] a').getAttribute('aria-disabled')==='true'""")
    change("Ativos do resample","SEGUNDA")
    assert (value("Resample de"),value("Resample até")) == ("2025-03-01","2025-03-02")
    assert page.js("""(() => {
        const n = document.querySelector('[aria-label="Tabelas a exportar"]');
        [...n.options].find(o=>o.innerText.includes("PRIMEIRA")).selected=true;
        n.dispatchEvent(new Event("change"));
        return n.selectedOptions.length === 1;
    })()""")
    assert value("Exportação até") == "2025-01-08"
    assert not page.errors


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_ao_ac_entry_selector_previews_each_mode(chrome_plus):
    page, ctx = chrome_plus
    ctx.db.save_ohlcv_data("SERIE", "1 minuto", _bars(800, "min"))
    page.route("backtests")
    page.text("Rodar backtest")
    page.js("""(() => { const el=document.querySelector('select[aria-label="Estratégia"]');
        el.value="ao_ac_slope"; el.dispatchEvent(new Event("change",{bubbles:true})); })()""")
    page.text("Inclinações")
    assert page.js("""document.querySelector('[aria-label="Entrada pelas inclinações"]').options.length""") == 3
    for mode in (1, 2):
        page.js("""(() => { const el=document.querySelector('[aria-label="Entrada pelas inclinações"]');
            el.value='%d'; el.dispatchEvent(new Event("input",{bubbles:true})); })()""" % mode)
        page.text(f"entry_mode={mode}")
    assert not page.errors
