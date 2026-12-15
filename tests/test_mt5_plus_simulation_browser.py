"""Chrome real em perfil temporário. Serve o Plus autenticado com terminal ausente."""
from contextlib import ExitStack
import base64
import json
import os
import shutil
import socket
import subprocess
import threading
import time
from urllib.request import urlopen

import pytest

uvicorn = pytest.importorskip("uvicorn")
from websockets.sync.client import connect

from mt5_extracao.api import session
from mt5_extracao.api.context import ApiContext
from mt5_extracao.api.server import create_app
from mt5_extracao.api.terminal import TerminalGateway


def wait_for(label, condition):
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        value = condition()
        if value:
            return value
        threading.Event().wait(0.05)
    pytest.fail(f"Não apareceu no navegador: {label}")


class Page:
    def __init__(self, stack, target):
        self.ws = stack.enter_context(connect(target["webSocketDebuggerUrl"], open_timeout=5))
        self.errors = []
        self.seq = 0
        self.call("Page.enable")
        self.call("Runtime.enable")

    def call(self, method, **params):
        self.seq += 1
        self.ws.send(json.dumps(dict(id=self.seq, method=method, params=params)))
        while True:
            msg = json.loads(self.ws.recv(timeout=8))
            if msg.get("method") == "Runtime.exceptionThrown":
                self.errors.append(msg["params"]["exceptionDetails"]["text"])
            if msg.get("method") == "Runtime.consoleAPICalled" and msg["params"]["type"] == "error":
                self.errors.append("console.error")
            if msg.get("id") == self.seq:
                assert "error" not in msg, method
                return msg["result"]

    def js(self, code):
        result = self.call("Runtime.evaluate", expression=code, returnByValue=True)
        assert "exceptionDetails" not in result, result.get("exceptionDetails", {}).get("text")
        return result["result"].get("value")

    def text(self, label):
        wait_for(label, lambda: self.js(f"document.body?.innerText.includes({json.dumps(label)})"))

    def click(self, label):
        selector = "button,summary,a,label"
        wait_for(label, lambda: self.js(f"""(() => {{
          const el = [...document.querySelectorAll('{selector}')].find(e =>
            !e.disabled && !e.closest('[inert]') && e.getClientRects().length &&
            e.innerText.trim().startsWith({json.dumps(label)}));
          if (!el) return false;
          el.click();
          return true;
        }})()"""))

    def capture(self, name):
        if self.evidence is not None:
            assert self.js("document.visibilityState") == "visible"
            image = self.call("Page.captureScreenshot", format="png")
            (self.evidence / f"{name}.png").write_bytes(base64.b64decode(image["data"]))

    def route(self, name):
        wait_for(name, lambda: self.js(f"""(() => {{
          const link = document.querySelector('#nav a[href="#/{name}"]');
          if (!link) return false;
          link.click();
          return true;
        }})()"""))


@pytest.fixture
def chrome_plus(tmp_path):
    executable = os.environ.get("MT5_PLUS_TEST_BROWSER") or next((path for name in ("google-chrome-stable", "google-chrome", "chromium", "brave")
                       if (path := shutil.which(name))), None)
    if not executable:
        pytest.skip("Chrome/Chromium indisponível para a jornada do Plus")
    config = tmp_path / "config.ini"
    config.write_text(f"[DATABASE]\ntype = sqlite\npath = {tmp_path / 'base.db'}\n[BRIDGE]\nenabled = false\n",
                      encoding="utf-8")
    ctx = ApiContext(str(config), gateway=TerminalGateway(str(config), provider=lambda: None), log_dir=tmp_path)
    with ExitStack() as stack:
        sock = stack.enter_context(socket.socket())
        sock.bind((session.HOST, 0))
        guard = session.SessionGuard(port=sock.getsockname()[1])
        app = session.GuardMiddleware(create_app(ctx, guard), guard, session.content_security_policy(guard.origins()))
        server = uvicorn.Server(uvicorn.Config(app, log_level="warning", access_log=False, lifespan="off"))
        thread = threading.Thread(target=server.run, kwargs={"sockets": [sock]}, daemon=True)
        thread.start()
        stack.callback(thread.join, 5)
        stack.callback(setattr, server, "should_exit", True)
        wait_for("API local", lambda: server.started)
        profile = tmp_path / "perfil"
        diagnostics = stack.enter_context((tmp_path / "chrome.log").open("wb"))
        visible = os.environ.get("MT5_PLUS_TEST_VISIBLE") == "1"
        window = [] if visible else ["--headless=new", "--disable-gpu"]
        browser = stack.enter_context(subprocess.Popen(
            [executable, *window, "--disable-background-networking",
             "--no-first-run", "--no-default-browser-check", "--window-size=1280,800",
             f"--user-data-dir={profile}", "--remote-debugging-port=0", "about:blank"],
            stdout=subprocess.DEVNULL, stderr=diagnostics))
        stack.callback(browser.terminate)
        port_file = profile / "DevToolsActivePort"
        def ready():
            if browser.poll() is not None:
                pytest.fail(f"Chrome encerrou na inicialização (código {browser.returncode}). Confira chrome.log.")
            return port_file.exists() and port_file.stat().st_size
        wait_for("Chrome", ready)
        port = port_file.read_text().splitlines()[0]

        def tabs():
            with urlopen(f"http://127.0.0.1:{port}/json/list", timeout=3) as response:
                return [tab for tab in json.load(response) if tab["type"] == "page"]

        page = Page(stack, wait_for("aba do Plus", tabs)[0])
        page.evidence = tmp_path if visible else None
        page.call("Page.navigate", url=guard.entry_url())
        page.route("operar")
        def another_tab():
            target = page.call("Target.createTarget", url="about:blank")["targetId"]
            tab = wait_for("segunda aba", lambda: next((t for t in tabs() if t["id"] == target), None))
            other = Page(stack, tab)
            other.evidence = page.evidence
            other.call("Page.navigate", url=guard.origins()[0] + "/")
            return other

        page.another_tab = another_tab
        yield page, ctx
        assert not page.errors


def test_simulation_from_ticket_to_calendar_in_chrome(chrome_plus):
    page, ctx = chrome_plus
    page.click("Boleta de simulação")
    page.text("Comissão de ida e volta 2,00 · reserva 12,00")
    page.click("Reservar na simulação")
    page.click("Simular aceite")
    page.click("Simular perda de confirmação")
    page.text("Execução incerta")
    page.capture("incerta")
    assert page.js("document.querySelector('#main form button').disabled")
    before = page.js("performance.timeOrigin")
    page.call("Page.reload", ignoreCache=True)
    wait_for("nova página", lambda: page.js("performance.timeOrigin") != before)
    page.click("Boleta de simulação")
    page.click("Conferir recibo")
    page.text("POSIÇÃO ABERTA 1")
    page.text("Realizado -1,00 · flutuante 0,00")
    wait_for("preço de saída", lambda: page.js("""(() => {
      const price = document.querySelector('input[min="90"]');
      if (!price || price.closest('[inert]')) return false;
      price.value = '110';
      return true;
    })()"""))
    page.click("Simular saída")
    page.text("líquido 8,00")
    page.click("Abrir simulação em Performance")
    page.text("Voltar a Operar")
    page.text("Realizado +8,00 · flutuante 0,00")
    wait_for("curva simulada", lambda: page.js(
        """!!document.querySelector('[aria-label="Curva de patrimônio da simulação"] canvas')"""))
    page.text("líquido 8,00")
    page.capture("performance")
    page.route("calendario")
    page.click("Calendário da simulação")
    page.text("líquido 8,00")
    page.text("Recibo verificado")
    page.text("ENCERRADA")
    from mt5_extracao.api import simulation
    state = simulation.run(ctx.config_path)
    assert len(state["deals"]) == 2
    assert state["balance"] == 10008
    assert state["seq"] == 5
    page.click("Abrir dossiê desta revisão")
    page.text("Revisão congelada 5")
    page.text("líquido 8,00")
    assert state["digest"] in page.js("document.body.innerText")
    page.capture("dossie")
    page.click("Voltar à simulação atual em Performance")
    page.text("Realizado +8,00 · flutuante 0,00")


def test_emergency_simulated_scope_and_read_only_observer(chrome_plus):
    page, ctx = chrome_plus
    page.click("Boleta de simulação")
    page.text("Limite de risco 60")
    observer = page.another_tab()
    observer.route("performance")
    observer.click("Simulação")
    observer.text("Voltar a Operar")
    page.call("Page.bringToFront")
    page.click("Reservar na simulação")
    page.click("Simular aceite")
    page.click("Simular execução")
    page.text("POSIÇÃO ABERTA 1")
    page.click("Reservar na simulação")
    page.text("reservado 12 · exposição 12")
    page.click("Bloquear entradas simuladas")
    page.click("Cancelar pendências da carteira")
    page.text("Cancelar apenas o volume pendente")
    page.call("Input.dispatchKeyEvent", type="keyDown", key="Escape", code="Escape", windowsVirtualKeyCode=27)
    wait_for("diálogo fechado", lambda: page.js("!document.querySelector('dialog[open]')"))
    page.text("reservado 12 · exposição 12")
    page.click("Cancelar pendências da carteira")
    page.click("Confirmar na carteira simulada")
    page.text("reservado 0 · exposição 12")
    page.click("Encerrar posições da carteira")
    page.text("Preço simulado de saída 100,00")
    page.capture("escopo")
    page.click("Confirmar na carteira simulada")
    page.text("reservado 0 · exposição 0")
    page.text("Entradas bloqueadas")
    observer.call("Page.bringToFront")
    observer.text("POSICOES_ENCERRADAS")
    observer.text("líquido -2,00")
    assert not observer.errors
    from mt5_extracao.api import simulation
    snapshot = simulation.run(ctx.config_path)
    assert snapshot["halted"] and snapshot["balance"] == 9998 and len(snapshot["deals"]) == 2
