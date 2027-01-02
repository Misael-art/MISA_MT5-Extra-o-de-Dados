"""F2. Navegação e recorte da tela por teclado em perfil isolado."""
from tests.test_mt5_plus_simulation_browser import chrome_plus, wait_for  # noqa: F401


def key(page, name, code, ctrl=False):
    for event in ("rawKeyDown", "keyUp"):
        page.call("Input.dispatchKeyEvent", type=event, key=name, windowsVirtualKeyCode=code,
                  modifiers=2 if ctrl else 0)


def test_palette_search_keyboard_escape_and_period(chrome_plus):
    page, ctx = chrome_plus
    page.text("Paleta de comandos")
    page.js("document.getElementById('open-commands').focus()")
    page.click("Paleta de comandos")
    page.text("Buscar tela ou período")
    assert page.js('document.activeElement.getAttribute("role")') == "combobox"
    entries = page.js("""Array.from(document.querySelectorAll('[role=listbox] [role=option]'),
        el => [el.firstChild.textContent, el.querySelector('small').textContent])""")
    assert [name for name, group in entries if group == "Operar"] == [
        "Mesa de negociação", "Treino B3 local · WIN e WDO"]
    assert len([name for name, group in entries if group != "Operar"]) == 34
    page.call("Input.insertText", text="vender")
    page.text("Nenhum comando encontrado")
    key(page, "Enter", 13)
    assert page.js("location.hash") == "#/operar"
    key(page, "Escape", 27)
    wait_for("devolução do foco", lambda: page.js('document.activeElement.id === "open-commands"'))
    key(page, "k", 75, ctrl=True)
    page.text("Buscar tela ou período")
    page.call("Input.insertText", text="CALENDARIO")
    assert page.js('document.querySelector("[role=option]").innerText.includes("Calendário")')
    page.capture("paleta")
    key(page, "Enter", 13)
    wait_for("abertura de Calendário", lambda: page.js("document.title.startsWith('Calendário')"))
    key(page, "k", 75, ctrl=True)
    page.text("Buscar tela ou período")
    page.call("Input.insertText", text="periodo")
    key(page, "ArrowDown", 40)
    key(page, "Enter", 13)
    wait_for("sete dias", lambda: page.js('document.querySelector(\'[aria-label="Período global"]\').value === "7"'))
    assert page.js("location.hash") == "#/calendario"
    assert not page.js('document.querySelector("dialog[open]") !== null')


def test_palette_operate_shortcuts_open_consultation_and_local_training_by_keyboard(chrome_plus):
    page, _ = chrome_plus
    page.text("Paleta de comandos")
    for text, destination in (("mesa de negociacao", "#/operar?destino=mesa"),
                              ("treino b3", "#/operar?destino=mesa&treino=b3")):
        key(page, "k", 75, ctrl=True)
        page.text("Buscar tela ou período")
        page.call("Input.insertText", text=text)
        assert page.js('document.querySelectorAll("#command-results [role=option]").length') == 1
        key(page, "Enter", 13)
        wait_for(destination, lambda: page.js("location.hash") == destination)
        if text == "mesa de negociacao":
            page.text("Restaurar painéis")
            assert page.js("!document.querySelector('.market-desk').open")
        else:
            page.text("WIN.SIM1 · M1 · Treino B3")
            page.text("Ofertas fictícias")
            page.text("faltam 240")
            assert page.js("document.querySelector('.market-desk').open")
    assert not page.errors


def test_reading_layout_keeps_identity_in_tab_and_fits_missing_monitor(chrome_plus):
    page, _ = chrome_plus
    page.route("configuracoes")
    page.click("Aparência")
    page.text("Layouts de leitura")
    page.js("""(() => {
      sessionStorage.setItem("mt5p.history", JSON.stringify({account:'[42,"QA|A"]'}));
      const change = v => {
        const el = document.querySelector('[aria-label="Escala"]');
        el.value = v;
        el.dispatchEvent(new Event("change"));
      };
      change("1.3");
      document.querySelector('[aria-label="Nome do layout"]').value = "Leitura";
      document.querySelector('main form [type="checkbox"]').click();
      document.querySelector('main form [type="submit"]').click();
      change("1");
      sessionStorage.removeItem("mt5p.history");
    })()""")
    page.text("Layout Leitura salvo.")
    assert "QA|A" not in page.js("JSON.stringify(localStorage)")
    page.call("Page.reload", ignoreCache=True)
    page.text("Layouts de leitura")
    page.js("""document.querySelector('[aria-label="Aplicar layout Leitura"]').click()""")
    assert page.js("localStorage.getItem('mt5p.scale')") == "1.3"
    assert "QA|A" in page.js("sessionStorage.getItem('mt5p.history')")
    page.click("Desfazer aplicação")
    assert page.js("localStorage.getItem('mt5p.scale')") == "1"
    assert page.js("sessionStorage.getItem('mt5p.history')") is None
    check = page.call("Runtime.evaluate", returnByValue=True, awaitPromise=True, expression="""
        import("/assets/js/reading_layout.js").then(({fitBounds}) => {
          const screen = {availLeft: 0, availTop: 32, availWidth: 1280, availHeight: 768};
          return [fitBounds({width:800, height:600, left:2900, top:-100}, screen),
                  fitBounds({width:2200, height:1300, left:0, top:0}, screen),
                  fitBounds({width:800, height:600, left:-1100, top:80}, {...screen, availLeft:-1280})];
        })""")
    assert check["result"]["value"] == [
        {"width": 800, "height": 600, "left": 240, "top": 116},
        {"width": 1280, "height": 768, "left": 0, "top": 32},
        {"width": 800, "height": 600, "left": -1100, "top": 80}]
    assert not page.errors

def test_compact_menu_names_keyboard_and_direct_read_destinations(chrome_plus):
    page, ctx = chrome_plus
    page.call("Page.bringToFront")
    page.call("Emulation.setFocusEmulationEnabled",enabled=True)
    names = ["Visão geral","Operar","Performance","Calendário","Dados","Laboratório","Backtests","Robôs","Dossiê","Atividade","Configurações"]
    for width in (880,900,901,1280):
        page.call("Emulation.setDeviceMetricsOverride",width=width,height=800,deviceScaleFactor=1,mobile=False)
        wait_for(f"janela {width}",lambda:page.js("innerWidth")==width)
        assert page.js("[...document.querySelectorAll('#nav a')].map(a=>a.getAttribute('aria-label'))")==names
        assert page.js("document.querySelectorAll('#nav a[aria-current=page]').length")==1
        ax=page.call("Accessibility.getFullAXTree")["nodes"]
        link_names={n.get("name",{}).get("value") for n in ax if n.get("role",{}).get("value")=="link"}
        assert set(names)<=link_names
        assert page.js("document.documentElement.scrollWidth===document.documentElement.clientWidth")
        page.js("document.querySelector('#nav a').blur();document.querySelector('#nav a').focus()")
        if width<=900:
            wait_for("nome ao focar menu",lambda: page.js("""document.activeElement===document.querySelector('#nav a') && getComputedStyle(document.activeElement,'::after').content.includes('Visão geral')"""))
            page.js("document.querySelector('.nav-toggle').click()")
            assert page.js("document.querySelector('.shell').hasAttribute('data-nav-expanded')")
            assert page.js("getComputedStyle(document.querySelector('#nav a .label')).display!=='none'")
            page.js("document.querySelector('.nav-toggle').click()")
        if width==880:page.capture("menu-compacto-nomes")
    # Os comandos abrem destinos; nenhum inicia consulta com efeito nem backtest.
    page.js("document.getElementById('open-commands').focus()")
    key(page,"k",75,ctrl=True)
    page.call("Input.insertText",text="CONEXAO")
    key(page,"Enter",13)
    page.text("Instância principal (config.ini)")
    assert page.js("document.querySelector('[role=tab][aria-selected=true]').textContent")=="Conexão e instâncias"
    key(page,"k",75,ctrl=True)
    page.call("Input.insertText",text="historico de testes")
    key(page,"Enter",13)
    page.text("Resultados individuais")
    wait_for("foco dos resultados",lambda:page.js("document.activeElement.textContent==='Resultados individuais'"))
    key(page,"k",75,ctrl=True)
    page.call("Input.insertText",text="matriz de resultados")
    key(page,"Enter",13)
    wait_for("foco da matriz",lambda:page.js("document.activeElement.closest('#lab-matrix')!==null"))
    key(page,"k",75,ctrl=True)
    page.call("Input.insertText",text="estudos salvos")
    key(page,"Enter",13)
    wait_for("foco dos estudos",lambda:page.js("document.activeElement.closest('[aria-label=\"Estudos salvos\"]')!==null"))
    assert not page.errors


def test_robot_detail_focus_and_return_preserve_catalog(chrome_plus):
    page,_=chrome_plus
    page.route("robos")
    wait_for("catálogo",lambda:page.js("document.querySelectorAll('[data-robot-key]').length>1"))
    def choose(last=False):
        name=page.js("""(() =>{const items=[...document.querySelectorAll('[data-robot-key]')];
          const b=items[%s];b.scrollIntoView({block:'nearest'});b.focus();return b.textContent})()""" % ("items.length-1" if last else "0"))
        top=page.js("document.querySelector('.robot-catalog .table-wrap').scrollTop")
        assert page.js("document.activeElement.textContent")==name
        page.call("Input.dispatchKeyEvent",type="keyDown",key="Enter",code="Enter",windowsVirtualKeyCode=13,nativeVirtualKeyCode=13,text="\r")
        page.call("Input.dispatchKeyEvent",type="keyUp",key="Enter",code="Enter",windowsVirtualKeyCode=13,nativeVirtualKeyCode=13)
        wait_for("robô selecionado",lambda:page.js("document.querySelector('[data-robot-key][aria-pressed=true]')?.textContent") == name)
        wait_for("título do detalhe",lambda:page.js("document.activeElement.classList.contains('robot-detail-title')"))
        assert page.js("document.querySelector('[data-robot-key][aria-pressed=true]').textContent")==name
        assert page.js("""(() =>{const box=document.activeElement.getBoundingClientRect();return box.top>=0&&box.bottom<=innerHeight})()""")
        page.capture("detalhe-ultimo" if last else "detalhe-primeiro")
        page.click("Voltar ao catálogo")
        assert page.js("document.activeElement.textContent")==name
        assert page.js("document.querySelector('.robot-catalog .table-wrap').scrollTop")==top
    choose()
    choose(True)
    page.js("""(()=>{const search=document.querySelector('[aria-label="Buscar robôs"]');search.value='Tendencia EMA+ATR';search.dispatchEvent(new Event('input'))})()""")
    wait_for("filtro local",lambda:page.js("document.querySelectorAll('[data-robot-key]').length===1"))
    choose()
    assert page.js("document.querySelector('[aria-label=\"Buscar robôs\"]').value")=="Tendencia EMA+ATR"
    assert not page.errors

def test_catalog_filters_show_requirements_without_activation(chrome_plus):
    page,ctx=chrome_plus
    page.route("robos")
    wait_for("catálogo",lambda:page.js("document.querySelectorAll('[data-robot-key]').length>1"))
    assert "Implantar e executar no terminal não estão disponíveis" in page.js("document.body.innerText")
    page.js("""(()=>{const s=document.querySelector('[aria-label="Compatibilidade do teste"]');s.value='missing';s.dispatchEvent(new Event('change'))})()""")
    wait_for("sem série",lambda:page.js("document.querySelector('.robot-catalog').innerText.includes('Sem série local')"))
    page.js("""(()=>{const s=document.querySelector('[aria-label="Compatibilidade do teste"]');s.value='';s.dispatchEvent(new Event('change'));const q=document.querySelector('[aria-label="Buscar robôs"]');q.value='Tendencia EMA+ATR';q.dispatchEvent(new Event('input'))})()""")
    assert page.js("document.querySelectorAll('[data-robot-key]').length")==1
    page.click("Tendência EMA+ATR")
    page.text("Estratégia de pesquisa")
    page.click("Voltar ao catálogo")
    assert page.js("document.querySelector('[aria-label=\"Buscar robôs\"]').value")=="Tendencia EMA+ATR"
    assert not page.errors
