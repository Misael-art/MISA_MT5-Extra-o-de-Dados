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
    assert page.js('document.querySelectorAll("[role=listbox] [role=option]").length') == 16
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
