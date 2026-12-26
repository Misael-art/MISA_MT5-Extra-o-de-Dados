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
    assert page.js('document.querySelectorAll("[role=listbox] [role=option]").length') == 18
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
