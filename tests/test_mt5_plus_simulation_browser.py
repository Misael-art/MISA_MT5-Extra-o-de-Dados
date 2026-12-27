"""Chrome real em perfil temporário. Serve o Plus autenticado com terminal ausente."""
from contextlib import ExitStack
import base64
import json
import multiprocessing
import os
import shutil
import socket
import subprocess
import threading
import tempfile
import time
from urllib.error import URLError
from urllib.parse import urlsplit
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
        # O aceite do CDP pode preceder a troca de documento. /entrar ainda faz
        # outra navegação depois de obter o cookie. Nunca avaliar JS nesse intervalo.
        target = None
        if method in ("Page.navigate", "Page.reload"):
            current = self.call("Page.getFrameTree")["frameTree"]["frame"]
            url = urlsplit(params.get("url", current["url"]))
            path = "/" if url.path == "/entrar" else url.path
            target = (url.scheme, url.netloc, path)
        self.seq += 1
        self.ws.send(json.dumps(dict(id=self.seq, method=method, params=params)))
        result = None
        ready = target is None
        matched = False
        deadline = time.monotonic() + 8
        while result is None or not ready:
            remaining = deadline - time.monotonic()
            assert remaining > 0, method
            msg = json.loads(self.ws.recv(timeout=remaining))
            if msg.get("method") == "Runtime.exceptionThrown":
                self.errors.append(msg["params"]["exceptionDetails"]["text"])
            if msg.get("method") == "Runtime.consoleAPICalled" and msg["params"]["type"] == "error":
                self.errors.append("console.error")
            if target and msg.get("method") == "Page.frameNavigated":
                frame = msg["params"]["frame"]
                if not frame.get("parentId"):
                    url = urlsplit(frame["url"])
                    matched = (url.scheme, url.netloc, url.path) == target and frame["loaderId"] != current["loaderId"]
                    ready = False
            if matched and msg.get("method") == "Page.domContentEventFired":
                ready = True
            if msg.get("id") == self.seq:
                assert "error" not in msg, method
                result = msg["result"]
        return result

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


def _replacement_api(config, ready):
    """Processo novo. Somente o SQLite do cenário sobrevive à API anterior."""
    ctx = ApiContext(str(config), gateway=TerminalGateway(str(config), provider=lambda: None), log_dir=config.parent)
    with socket.socket() as sock, ready:
        sock.bind((session.HOST, 0))
        guard = session.SessionGuard(port=sock.getsockname()[1])
        app = session.GuardMiddleware(create_app(ctx, guard), guard, session.content_security_policy(guard.origins()))

        class LocalServer(uvicorn.Server):
            async def startup(self, sockets=None):
                await super().startup(sockets=sockets)
                if self.started:
                    ready.send((guard.entry_url(), guard.origins()[0]))

        LocalServer(uvicorn.Config(app, log_level="warning", access_log=False, lifespan="off")).run(sockets=[sock])


def _stop_worker(worker):
    if worker.is_alive():
        worker.terminate()
    worker.join(5)
    if worker.is_alive():
        worker.kill()
        worker.join(5)
    assert not worker.is_alive()


def _chrome_port(browser, port_file):
    code = browser.poll()
    if code is not None:
        pytest.fail(f"Chrome encerrou na inicialização (código {code}).")
    try:
        info = port_file.read_bytes().splitlines()
    except FileNotFoundError:
        return None
    # Não interpretar o primeiro dígito gravado como a porta pronta.
    prefix = b"/devtools/browser/"
    if (len(info) < 2 or not info[1].startswith(prefix) or not info[1][len(prefix):].strip()
            or not info[0].isdigit()
            or len(info[0]) > 5 or not 0 < int(info[0]) <= 65535):
        return None
    return int(info[0])


def _chrome_tab(browser, port, *, target=None, opener=urlopen):
    """A porta publicada pode aceitar a conexão antes de responder à lista de abas."""
    deadline = time.monotonic() + 10
    transient = (TimeoutError, ConnectionRefusedError, ConnectionResetError)

    def tabs():
        code = browser.poll()
        if code is not None:
            pytest.fail(f"Chrome encerrou ao abrir a aba (código {code}).")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None
        try:
            with opener(f"http://127.0.0.1:{port}/json/list", timeout=min(3, remaining)) as response:
                pages = [tab for tab in json.load(response) if tab["type"] == "page"]
        except URLError as error:
            if not isinstance(error.reason, transient):
                raise
            return None
        except transient:
            return None
        if time.monotonic() <= deadline:
            return next((tab for tab in pages if target is None or tab["id"] == target), None)
        return None

    return wait_for("aba do Plus" if target is None else "segunda aba", tabs)


def test_chrome_tab_waits_only_for_transient_startup_errors(monkeypatch):
    from io import BytesIO
    from types import SimpleNamespace

    browser = SimpleNamespace(poll=lambda: None)
    calls = []
    states = iter((TimeoutError(), URLError(ConnectionRefusedError()), ConnectionResetError(),
                   b'[{"type":"worker"}]', b'[{"type":"page","id":"found"}]'))

    def opening(url, *, timeout):
        calls.append((url, timeout))
        reply = next(states)
        if isinstance(reply, Exception):
            raise reply
        return BytesIO(reply)

    assert _chrome_tab(browser, 12345, opener=opening)["id"] == "found"
    assert len(calls) == 5
    replies = iter((b'[{"type":"page","id":"first"}]',
                    b'[{"type":"page","id":"first"},{"type":"page","id":"second"}]'))
    assert _chrome_tab(browser, 12345, target="second",
                       opener=lambda *a, **kw: BytesIO(next(replies)))["id"] == "second"
    assert all(url == "http://127.0.0.1:12345/json/list" and 0 < seconds <= 3 for url, seconds in calls)
    with pytest.raises(json.JSONDecodeError):
        _chrome_tab(browser, 1, opener=lambda *a, **kw: BytesIO(b"{"))

    def invalid(*args, **kwargs):
        raise URLError("permanent")

    with pytest.raises(URLError):
        _chrome_tab(browser, 1, opener=invalid)
    browser.poll = lambda: 7
    with pytest.raises(pytest.fail.Exception, match="código 7"):
        _chrome_tab(browser, 1, opener=invalid)

    browser.poll = lambda: None
    attempts = []
    clock = [0.]
    monkeypatch.setitem(wait_for.__globals__, "time", SimpleNamespace(monotonic=lambda: clock[0]))

    def timeout_each(url, *, timeout):
        attempts.append(timeout)
        clock[0] += timeout
        raise TimeoutError()

    with pytest.raises(pytest.fail.Exception, match="aba do Plus"):
        _chrome_tab(browser, 1, opener=timeout_each)
    assert attempts == [3, 3, 3, 1]


def _chrome_summary(log, port_file):
    stage = "perfil ausente" if not port_file.parent.is_dir() else (
        "porta incompleta" if port_file.exists() else "sem arquivo de porta")
    try:
        with log.open("rb") as stream:
            fragment = stream.read(65536)
    except OSError:
        return stage + ", diagnóstico indisponível"
    # A saída original pode incluir caminhos, endereços e identificadores de sessão.
    names = [(b"DevTools listening", "DevTools"), (b"Failed to connect to the bus", "D-Bus"),
             (b"Singleton", "perfil em uso"), (b"No space left", "sem espaço"),
             (b"Permission denied", "permissão"), (b"Missing X server", "display"),
             (b"ERROR:gpu", "GPU"), (b"FATAL:", "fatal")]
    return stage + ", registros reconhecidos " + (", ".join(n for key, n in names if key in fragment) or "nenhum")


def test_chrome_port_file_rejects_intermediate_content_and_early_exit(tmp_path):
    from types import SimpleNamespace
    browser = SimpleNamespace(poll=lambda: None)
    port_file = tmp_path / "DevToolsActivePort"
    assert not _chrome_port(browser, port_file)
    for partial in (b"", b"3", b"34\n", b"xx\n/devtools/browser/x", b"0\n/devtools/browser/x",
                    b"65536\n/devtools/browser/x", b"42\nwrong", b"42\n/devtools/browser/", b"\xff\n/devtools/browser/x"):
        port_file.write_bytes(partial)
        assert not _chrome_port(browser, port_file)
    port_file.write_bytes(b"45123\n/devtools/browser/qa-test")
    assert _chrome_port(browser, port_file) == 45123
    port_file.write_bytes(b"45123\r\n/devtools/browser/qa-test\r\n")
    assert _chrome_port(browser, port_file) == 45123
    browser.poll = lambda: 17
    with pytest.raises(pytest.fail.Exception, match="código 17"):
        _chrome_port(browser, port_file)


def test_chrome_diagnostics_never_repeat_profile_or_session(tmp_path):
    log = tmp_path / "chrome.log"
    port_file = tmp_path / "perfil" / "DevToolsActivePort"
    assert "perfil ausente" in _chrome_summary(log, port_file)
    port_file.parent.mkdir()
    log.write_bytes(b"DevTools listening on ws://127.0.0.1:12345/private\nFailed to connect to the bus\n"
                    b"ERROR:net/socket/ssl_client_socket_impl.cc private\n")
    text = _chrome_summary(log, port_file)
    assert "sem arquivo de porta" in text and "DevTools" in text and "D-Bus" in text
    assert "private" not in text and "127.0" not in text and "12345" not in text and str(tmp_path) not in text
    port_file.write_bytes(b"42")
    assert "porta incompleta" in _chrome_summary(log, port_file)


@pytest.fixture
def chrome_plus(tmp_path, request):
    browsers = ("google-chrome-stable", "google-chrome", "chromium", "brave")
    executable = os.environ.get("MT5_PLUS_TEST_BROWSER") or next(
        (path for name in browsers if (path := shutil.which(name))), None)
    if not executable:
        pytest.skip("Chrome/Chromium indisponível para a jornada do Plus")
    config = tmp_path / "config.ini"
    config.write_text(f"[DATABASE]\ntype = sqlite\npath = {tmp_path / 'base.db'}\n[BRIDGE]\nenabled = false\n",
                      encoding="utf-8")
    if getattr(request, "param", None) == "serie_sintetica_utc":
        with config.open("a", encoding="utf-8") as stream:
            stream.write("[APP]\nbroker_utc_offset = 0\n")
    ctx = ApiContext(str(config), gateway=TerminalGateway(str(config), provider=lambda: None), log_dir=tmp_path)
    with ExitStack() as stack:
        sock = stack.enter_context(socket.socket())
        sock.bind((session.HOST, 0))
        guard = session.SessionGuard(port=sock.getsockname()[1])
        app = session.GuardMiddleware(create_app(ctx, guard), guard, session.content_security_policy(guard.origins()))
        ctx.test_sampler = app.app.state.sampler
        stack.callback(ctx.test_sampler.close)
        server = uvicorn.Server(uvicorn.Config(app, log_level="warning", access_log=False, lifespan="off"))
        thread = threading.Thread(target=server.run, kwargs={"sockets": [sock]}, daemon=True)
        thread.start()
        stack.callback(thread.join, 5)
        stack.callback(setattr, server, "should_exit", True)
        wait_for("API local", lambda: server.started)
        # Perfil curto e exclusivo. Chrome cria sockets Unix no perfil e no temporário.
        from pathlib import Path
        profile = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="p-")))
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

        try:
            port = wait_for("Chrome", lambda: _chrome_port(browser, port_file))
        except pytest.fail.Exception as error:
            pytest.fail(f"{error} · {_chrome_summary(tmp_path / 'chrome.log', port_file)}")

        try:
            tab = _chrome_tab(browser, port)
        except pytest.fail.Exception as error:
            pytest.fail(f"{error} · {_chrome_summary(tmp_path / 'chrome.log', port_file)}")
        page = Page(stack, tab)
        # O encerramento pelo CDP deixa o Chrome concluir a escrita do perfil
        # antes de remover a pasta. terminate fica como salvaguarda do ExitStack.
        def close_profile():
            from websockets.exceptions import ConnectionClosed
            if browser.poll() is None:
                try:
                    page.call("Browser.close")
                except ConnectionClosed:
                    pass  # Algumas versões fecham o socket antes de responder.
                browser.wait(timeout=5)
        stack.callback(close_profile)
        page.evidence = tmp_path if visible else None
        page.call("Page.navigate", url=guard.entry_url())
        page.route("operar")

        def another_tab():
            target = page.call("Target.createTarget", url="about:blank")["targetId"]
            tab = _chrome_tab(browser, port, target=target)
            other = Page(stack, tab)
            other.evidence = page.evidence
            other.call("Page.navigate", url=guard.origins()[0] + "/")
            return other

        def restart_api(*, archived=False, during_outage=None):
            server.should_exit = True
            thread.join(5)
            assert not thread.is_alive()
            page.text("Diário desconectado. Ações bloqueadas até a releitura.")
            assert page.js("""!!document.querySelector('#main .simulation-content[inert] select[aria-label="Carteira simulada"]')""")
            if archived:
                assert page.js("""(() => {
                  const panel = document.querySelector("#main .simulation-content[inert]");
                  return !panel.querySelector("form") && ![...panel.querySelectorAll("button")].some(
                    b => b.innerText === "Reservar na simulação");
                })()""")
            else:
                assert page.js("!!document.querySelector('#main [inert] form')")
            assert page.js("""[...document.querySelectorAll(".simulation-content button")].every(
                b => Number(getComputedStyle(b).opacity) < 1)""")
            page.capture("desconectada")
            if during_outage is not None:
                page.call("Page.navigate", url="about:blank")
                wait_for("janela do Plus descarregada", lambda: page.js(
                    'location.href === "about:blank" && !document.querySelector("#main")'))
                during_outage()
            mp = multiprocessing.get_context("spawn")
            receiver, sender = mp.Pipe(duplex=False)
            with receiver, sender:
                worker = mp.Process(target=_replacement_api, args=(config, sender))
                worker.start()
                stack.callback(_stop_worker, worker)
                assert receiver.poll(10), "O processo da nova API não iniciou."
                entry, origin = receiver.recv()
            page.call("Page.navigate", url=entry)
            wait_for("nova sessão do Plus", lambda: page.js("location.origin") == origin)
            page.route("operar")

        page.restart_api = restart_api
        page.another_tab = another_tab
        yield page, ctx
        assert not page.errors


@pytest.mark.parametrize("reload_document", [False, True])
def test_simulated_damaged_reservation_blocks_browser_until_recovery(chrome_plus, reload_document):
    from contextlib import closing
    from pathlib import Path
    import sqlite3

    page, ctx = chrome_plus
    page.click("Boleta de simulação")
    page.text("Comissão de ida e volta")
    if not reload_document:
        page.js("""(() => {
          const url = performance.getEntriesByType("resource").find(r => r.name.endsWith("/ws.js")).name;
          import(url).then(ws => {
            ws.subscribe("intents:simulacao", event => { window.lastReceipt = event.seq; });
            window.observing = true;
          });
        })()""")
        wait_for("observador de intenções", lambda: page.js("window.observing"))
    page.click("Reservar na simulação")
    page.text("reservado 12 · exposição 0")
    if not reload_document:
        wait_for("reserva já entregue", lambda: page.js("window.lastReceipt === 1"))
    path = Path(ctx.config_path).with_suffix(".plus-simulation.sqlite3")
    with closing(sqlite3.connect(path)) as db, db:
        original = db.execute("SELECT payload FROM journal WHERE seq=1").fetchone()[0]
        damaged = json.loads(original)
        damaged["intent"]["pending"] = 0
        db.execute("UPDATE journal SET payload=? WHERE seq=1", (json.dumps(damaged),))
    if reload_document:
        before = page.js("performance.timeOrigin")
        page.call("Page.reload", ignoreCache=True)
        wait_for("outra sessão de leitura", lambda: page.js("performance.timeOrigin") != before)
        page.click("Boleta de simulação")
        page.text("Diário indisponível. Confira a integridade")
    else:
        page.click("Reler diário")
        page.text("Conteúdo divergente")
    assert "reservado 0" not in page.js("document.body.innerText")
    assert not page.js("document.querySelector('.simulation-content button') !== null")
    page.capture("diario-integro-pendente")
    with closing(sqlite3.connect(path)) as db, db:
        assert db.execute("SELECT COUNT(*) FROM journal").fetchone()[0] == 1
        db.execute("UPDATE journal SET payload=? WHERE seq=1", (original,))
    page.click("Reler diário")
    page.text("reservado 12 · exposição 0")
    page.click("Cancelar saldo pendente")
    page.text("reservado 0 · exposição 0")


def test_simulated_deadline_is_confirmed_and_protection_not_inferred(chrome_plus):
    from mt5_extracao.api import simulation
    page, ctx = chrome_plus
    page.click("Boleta de simulação")
    # Atraso controlado antes da resposta do serviço; a UI não pode aceitar
    # nem mostrar risco liberado enquanto a confirmação ainda não chegou.
    page.js("""(() => {
      const original=window.fetch;
      window.fetch=async (path, options) => {
        if (String(path).endsWith('/api/simulation') && options?.method==='POST' &&
            JSON.parse(options.body).action==='expire') {
          window.__expirePending=true;
          await new Promise(resolve=>setTimeout(resolve,700));
        }
        return original(path,options);
      };
    })()""")
    page.click("Reservar na simulação")
    page.text("Restam aproximadamente")
    assert simulation.run(ctx.config_path)["reserved"] == 12
    page.capture("prazo-e-reserva")
    wait_for("vencimento a conferir",lambda: page.js("window.__expirePending===true"))
    assert page.js("""[...document.querySelectorAll('button')].filter(b=>b.textContent==='Simular aceite').every(b=>b.disabled || b.closest('[inert]'))""")
    assert simulation.run(ctx.config_path)["reserved"] == 12
    page.text("Prazo encerrado · Sem execução · 12,00 unidades liberadas")
    receipt = simulation.run(ctx.config_path)
    assert receipt["seq"] == 2 and receipt["remaining"] == 60 and receipt["reserved"] == receipt["exposure"] == 0
    assert receipt["events"][-1]["command"]["action"] == "expire" and not receipt["deals"]
    page.capture("expiracao-confirmada")
    page.click("Preparar outra intenção")
    assert page.js("document.activeElement.textContent") == "Reservar na simulação"
    assert simulation.run(ctx.config_path)["seq"] == 2
    page.click("Reservar na simulação")
    page.click("Simular aceite")
    page.click("Simular execução")
    page.text("Sem proteção vigente")
    page.text("Níveis propostos (não aplicados até a confirmação)")
    assert not simulation.run(ctx.config_path)["intents"][-1].get("protection")
    page.capture("sem-protecao-apesar-dos-campos")
    page.click("Aplicar proteção")
    page.text("Proteção vigente")
    page.text("Volume com stop confirmado 1 de 1")
    applied = simulation.run(ctx.config_path)
    assert applied["events"][-1]["state"] == "PROTEGIDA" and applied["intents"][-1]["protection"]["stop"] == 95
    assert str(applied["events"][-1]["command"]["request_id"]) in page.js("document.querySelector('[aria-label=\"Estado confirmado da proteção\"]').innerText")
    page.capture("protecao-vigente")
    assert not page.errors


def test_simulation_from_ticket_to_calendar_in_chrome(chrome_plus):
    page, ctx = chrome_plus
    page.click("Boleta de simulação")
    page.text("Comissão de ida e volta 2,00 · reserva 12,00")
    page.text("A reserva não é execução")
    assert page.js("""(() => { const r=document.querySelector('[aria-label="Revisão antes da reserva"]');const b=[...document.querySelectorAll('button')].find(x=>x.textContent==='Reservar na simulação');return r && b && !!(r.compareDocumentPosition(b) & Node.DOCUMENT_POSITION_FOLLOWING); })()""")
    page.click("Reservar na simulação")
    page.click("Simular aceite")
    page.click("Simular perda de confirmação")
    page.text("Execução incerta")
    page.capture("incerta")
    assert page.js("[...document.querySelectorAll('#main form button')].some(b => b.innerText.trim() === 'Reservar na simulação' && b.disabled)")
    before = page.js("performance.timeOrigin")
    page.call("Page.reload", ignoreCache=True)
    wait_for("nova página", lambda: page.js("performance.timeOrigin") != before)
    page.click("Boleta de simulação")
    page.click("Conferir recibo")
    page.text("POSIÇÃO ABERTA 1")
    page.text("Realizado -1,00 · flutuante 0,00")
    wait_for("preço de saída", lambda: page.js("""(() => {
      const price = [...document.querySelectorAll('#main label')].find(el =>
        el.innerText.trim() === 'Preço de saída' && el.getClientRects().length)?.querySelector('input');
      if (!price || price.disabled || price.closest('[inert]') || price.min !== '90' || price.max !== '110') return false;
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
    assert state["deals"][1]["price"] == 110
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
    page.text("Perdas realizadas no dia UTC 2,00 · disponível 58,00")
    page.text("Entradas bloqueadas")
    observer.call("Page.bringToFront")
    observer.text("POSICOES_ENCERRADAS")
    observer.text("líquido -2,00")
    assert not observer.errors
    from mt5_extracao.api import simulation
    snapshot = simulation.run(ctx.config_path)
    assert snapshot["halted"] and snapshot["balance"] == 9998 and len(snapshot["deals"]) == 2


def test_browser_recovers_lost_ack_in_new_server_process(chrome_plus):
    from mt5_extracao.api import simulation

    page, ctx = chrome_plus
    page.click("Boleta de simulação")
    page.click("Reservar na simulação")
    page.click("Simular aceite")
    page.click("Simular perda de confirmação")
    page.text("Execução incerta")
    uncertain = simulation.run(ctx.config_path)
    assert uncertain["reserved"] == 12 and len(uncertain["events"]) == 3
    page.restart_api()
    page.click("Boleta de simulação")
    page.text("Execução incerta")
    assert simulation.run(ctx.config_path) == uncertain
    page.click("Conferir recibo")
    page.text("POSIÇÃO ABERTA 1")
    page.click("Simular saída")
    page.text("líquido -2,00")
    page.capture("reconciliada")
    final = simulation.run(ctx.config_path)
    assert final["seq"] == 5 and final["balance"] == 9998
    assert [d["intent_id"] for d in final["deals"]] == [uncertain["intents"][0]["intent_id"]] * 2
    assert final["reserved"] == final["exposure"] == 0


def test_simulated_protection_on_restart_and_frozen_dossier(chrome_plus):
    page, ctx = chrome_plus
    page.click("Boleta de simulação")
    page.click("Reservar na simulação")
    page.click("Simular aceite")
    page.click("Simular execução")
    page.click("Aplicar proteção")
    page.text("Stop 95 · alvo 105 · volume protegido 1")
    page.restart_api()
    page.click("Boleta de simulação")
    page.text("Stop 95 · alvo 105 · volume protegido 1")
    page.click("Bloquear entradas simuladas")
    page.text("Entradas bloqueadas")
    wait_for("cotação fictícia", lambda: page.js("""(() => {
      const price = document.querySelector('input[aria-label="Cotação fictícia de SIM"]');
      if (!price || price.closest('[inert]')) return false;
      price.value = '94';
      return true;
    })()"""))
    page.click("Marcar posições abertas")
    page.text("Saída por stop")
    page.text("líquido -8,00")
    page.text("exposição 0")
    page.capture("stop")
    page.click("Abrir dossiê desta revisão")
    page.text("Revisão congelada 7")
    page.text("Saída por stop")
    page.text("95 / 105")
    page.text("Realizado -8,00 · flutuante 0,00")
    assert not page.js("document.body.innerText.includes('Aplicar proteção')")


def test_browser_with_unconfirmed_exit_never_resends(chrome_plus):
    page, ctx = chrome_plus
    page.click("Boleta de simulação")
    page.click("Reservar na simulação")
    page.click("Simular aceite")
    page.click("Simular execução")
    page.click("Simular perda de confirmação da saída")
    page.text("Saída incerta")
    page.text("exposição 12")
    page.restart_api()
    page.click("Boleta de simulação")
    page.text("Saída incerta")
    assert not page.js("document.body.innerText.includes('Simular saída')")
    page.capture("saida-incerta")
    page.click("Conferir recibo")
    page.text("ENCERRADA")
    page.text("líquido -2,00")
    page.text("exposição 0")
    page.click("Abrir dossiê desta revisão")
    page.text("Revisão congelada 5")
    page.text("Realizado -2,00 · flutuante 0,00")
    from mt5_extracao.api import simulation
    closed = simulation.run(ctx.config_path)
    assert closed["exposure"] == 0 and [d["entry"] for d in closed["deals"]] == [0, 1]


def test_amend_partial_entry_cancel_balance_and_two_exits(chrome_plus):
    from mt5_extracao.api import simulation
    page, ctx = chrome_plus

    def edit(label, value):
        wait_for(label, lambda: page.js(f"""(() => {{
          const input = [...document.querySelectorAll('#main label')].find(
            el => el.innerText.trim() === '{label}' && !el.closest('[inert]'))?.querySelector('input');
          if (!input) return false;
          input.value = '{value}';
          input.dispatchEvent(new Event('input', {{bubbles: true}}));
          return true;
        }})()"""))

    page.click("Boleta de simulação")
    page.click("Reservar na simulação")
    page.click("Simular aceite")
    edit("Quantidade", 3)
    page.text("Nova reserva 36,00 · disponível após alteração 24,00")
    page.text("comissão de ida e volta 6,00 · 0,36% da conta · percentual da carteira sem capital informado")
    assert page.js("""[...document.querySelectorAll('button')].filter(e =>
        e.innerText === 'Simular execução' || e.innerText === 'Simular perda de confirmação')
        .filter(e => e.disabled).length""") == 2
    page.click("Alterar volume")
    page.text("reservado 36 · exposição 0")
    edit("Quantidade", 2)
    page.click("Simular execução")
    page.text("reservado 12 · exposição 24")
    page.click("Cancelar saldo pendente")
    page.text("SALDO CANCELADO · PENDENTE 0 · POSIÇÃO ABERTA 2")
    page.text("reservado 0 · exposição 24")
    page.capture("saldo-cancelado")
    edit("Quantidade", 1)
    edit("Preço de saída", 96)
    page.click("Simular saída")
    page.text("reservado 0 · exposição 12")
    page.text("Perdas realizadas no dia UTC 6,00 · disponível 42,00")
    page.text("Realizado -7,00 · flutuante -4,00")
    page.capture("saida-parcial")
    edit("Preço de saída", 110)
    page.click("Simular saída")
    page.text("reservado 0 · exposição 0")
    page.text("Perdas realizadas no dia UTC 6,00 · disponível 54,00")
    page.click("Abrir simulação em Performance")
    page.text("1 operação · líquido 2,00")
    page.click("Abrir dossiê desta revisão")
    page.text("Revisão congelada 7")
    page.text("Realizado +2,00 · flutuante 0,00")
    snapshot = simulation.run(ctx.config_path)
    assert snapshot["digest"] in page.js("document.body.innerText")
    assert [d["volume"] for d in snapshot["deals"]] == [2, 1, 1]
    assert len({d["position_id"] for d in snapshot["deals"]}) == 1
    assert snapshot["balance"] == snapshot["equity"] == 10002
    assert snapshot["calendar"]["days"][0]["net"] == snapshot["performance"]["summary"]["net"] == 2


def test_frozen_simulation_filters_by_intent_and_exports_exact_dossier(chrome_plus, tmp_path):
    from mt5_extracao.api import simulation
    page, ctx = chrome_plus
    page.click("Boleta de simulação")
    for n in (1, 2):
        page.click("Reservar na simulação")
        page.click("Simular aceite")
        page.click("Simular execução")
        page.text(f"reservado 0 · exposição {12 * n}")
    page.click("Bloquear entradas simuladas")
    page.click("Encerrar posições da carteira")
    page.click("Confirmar na carteira simulada")
    page.text("reservado 0 · exposição 0")
    page.click("Abrir dossiê desta revisão")
    page.text("Revisão congelada 10")
    snapshot = simulation.run(ctx.config_path)
    first, second = [item["intent_id"] for item in snapshot["intents"]]
    page.text("Filtrar diário por intenção")
    assert page.js("""(() => {
      const select = document.querySelector('[aria-label="Filtrar diário por intenção"]');
      select.value = %s;
      select.dispatchEvent(new Event('change'));
      return select.value;
    })()""" % json.dumps(second)) == second
    detail = page.js("""document.querySelector('[aria-label="Eventos da intenção"]').innerText""")
    assert second in detail and first not in detail
    assert "Saída da carteira" in detail
    assert snapshot["events"][-1]["command"]["request_id"] in detail
    assert "Reserva" in detail and "Aceite" in detail and "Execução" in detail
    assert page.js("""document.querySelectorAll('[aria-label="Eventos da intenção"] tbody tr').length""") == 5
    page.capture("trilha")
    # Uma nova revisão em outra aba não pode entrar no arquivo.
    other = page.another_tab()
    other.route("operar")
    other.click("Boleta de simulação")
    other.click("Liberar entradas simuladas")
    other.text("Revisão 11")
    page.call("Page.bringToFront")
    page.call("Browser.setDownloadBehavior", behavior="allow", downloadPath=str(tmp_path))
    page.js("""(() => {
      const read = window.fetch;
      window.fetch = async (...args) => {
        if (!String(args[0]).startsWith('/api/simulation/dossier?')) return read(...args);
        window.fetch = read;
        return Response.json({error: 'Diário modificado desde a abertura.'}, {status: 409});
      };
    })()""")
    page.click("Exportar revisão inteira em JSON")
    page.text("Diário modificado desde a abertura.")
    assert not list(tmp_path.glob("mt5plus-sim-*"))
    page.click("Exportar revisão inteira em JSON")
    exported = wait_for("arquivo do dossiê", lambda: next(tmp_path.glob("mt5plus-sim-10-*.json"), None))
    receipt = json.loads(exported.read_text(encoding="utf-8"))
    # A ordenação de saída é uma tupla no serviço e um array no protocolo JSON.
    assert receipt == json.loads(json.dumps(snapshot, allow_nan=False))
    assert receipt["seq"] == 10 and receipt["digest"] == snapshot["digest"]
    digest = receipt.pop("digest")
    assert digest == simulation._digest(receipt)
    frozen_url = page.js("location.hash")
    page.text("O período global de Histórico não altera esta fotografia")
    assert page.js("document.querySelector('[aria-label=\"Período global\"]').disabled")
    assert page.js("document.querySelector('[aria-label=\"SHA-256 da revisão\"]').textContent") == snapshot["digest"]
    page.click("Novo dossiê")
    page.text("Gerar dossiê")
    assert page.js("location.hash") == "#/dossie"
    page.js("history.back()")
    page.text("Revisão congelada 10")
    assert page.js("location.hash") == frozen_url
    page.js("history.forward()")
    page.text("Gerar dossiê")
    page.js("location.hash=" + json.dumps(frozen_url))
    page.text("Revisão congelada 10")
    page.call("Page.reload", ignoreCache=True)
    page.text("Revisão congelada 10")
    assert page.js("location.hash") == frozen_url
    assert not other.errors


def test_sim_price_uses_confirmed_receipts_and_follows_live_revision(chrome_plus):
    page, ctx = chrome_plus
    page.click("Boleta de simulação")
    page.click("Reservar na simulação")
    page.click("Simular aceite")
    page.click("Simular perda de confirmação")
    page.text("Execução incerta")
    selector = 'section[aria-label="Preços e negócios confirmados de SIM"]'
    assert not page.js(f"document.querySelector('{selector}') !== null")
    page.click("Conferir recibo")
    page.text("Entrada · compra · negócio 1 · posição 1 · 1 a 100,00")
    wait_for("preço confirmado", lambda: page.js(f"!!document.querySelector('{selector} canvas')"))
    observer = page.another_tab()
    observer.route("performance")
    observer.click("Simulação")
    observer.text("Entrada · compra · negócio 1 · posição 1 · 1 a 100,00")
    original = observer.js("performance.timeOrigin")
    page.call("Page.bringToFront")
    page.click("Aplicar proteção")
    page.text("Stop 95 · alvo 105")
    wait_for("marcação", lambda: page.js("""(() => {
      const mark = document.querySelector('input[aria-label="Cotação fictícia de SIM"]');
      if (!mark || mark.closest('[inert]')) return false;
      mark.value = '107';
      return true;
    })()"""))
    page.click("Marcar posições abertas")
    page.text("Saída por alvo")
    observer.call("Page.bringToFront")
    observer.text("Saída · venda · negócio 2 · posição 1 · 1 a 107,00")
    assert observer.js("performance.timeOrigin") == original
    assert observer.js(f"document.querySelectorAll('{selector} option').length") == 3
    observer.js(f"""(() => {{
        const select = document.querySelector('{selector} select');
        select.selectedIndex = 1;
        select.dispatchEvent(new Event('change'));
        select.scrollIntoView({{block:'center'}});
    }})()""")
    observer.text("Cotação · 107,00 · evento 6")
    assert observer.js("document.querySelector('[aria-label=\"Evento na curva de patrimônio\"]').value")=="6"
    assert observer.js("!!document.querySelector('[data-sim-event=\"6\"].sim-event-selected')")
    observer.js(f"""window.previousSimSelect = document.querySelector('{selector} select'); true""")
    observer.click("Reler diário")
    wait_for("novo recibo após a releitura", lambda: observer.js(f"""
        !!document.querySelector('{selector} select') && !window.previousSimSelect.isConnected"""))
    assert observer.js(f"""document.querySelector('{selector} select').value""") == "6"
    observer.text("Cotação · 107,00 · evento 6")
    observer.js(f"""document.querySelector('{selector}').scrollIntoView({{block:'center'}})""")
    observer.capture("marcacao")
    observer.click("Seguir último evento")
    assert observer.js(f"""document.querySelector('{selector} select').value""") == "7"
    assert observer.js("document.querySelector('[aria-label=\"Evento na curva de patrimônio\"]').value")=="7"
    assert observer.js("!!document.querySelector('.receipt-id[data-sim-event=\"7\"].sim-event-selected')")
    observer.js("""(()=>{const sel=document.querySelector('[aria-label="Evento na curva de patrimônio"]');sel.value='6';sel.dispatchEvent(new Event('change'))})()""")
    assert observer.js(f"""document.querySelector('{selector} select').value""") == "6"
    observer.click("Seguir último evento")
    observer.click("Abrir dossiê desta revisão")
    observer.text("Revisão congelada 7")
    observer.text("Saída · venda · negócio 2 · posição 1 · 1 a 107,00")
    observer.text("líquido 5,00")
    assert not observer.errors


def test_simulated_wallet_switch_keeps_account_budget_and_scoped_cancel(chrome_plus):
    from mt5_extracao.api import simulation
    page, ctx = chrome_plus
    page.click("Boleta de simulação")
    page.text("Comissão de ida e volta 2,00")
    page.click("Reservar na simulação")
    page.text("reservado 12 · exposição 0")

    def select(wallet):
        wait_for("carteira da boleta", lambda: page.js("""(() => {
          const field = document.querySelector('select[aria-label="Carteira simulada"]');
          if (!field || field.closest('[inert]')) return false;
          field.value = '%s';
          field.dispatchEvent(new Event('change'));
          return true;
        })()""" % wallet))

    select(2)
    page.text("Carteira 2 · reservado 0 · exposição 0")
    assert not page.js("document.body.innerText.includes('Cancelar saldo pendente')")
    page.click("Reservar na simulação")
    page.text("Conta simulada · reservado 24 · exposição 0")
    page.text("Carteira 2 · reservado 12 · exposição 0")
    page.click("Bloquear entradas simuladas")
    page.click("Cancelar pendências da carteira")
    dialog = page.js("document.querySelector('dialog[open]').innerText")
    assert "carteira 2" in dialog
    before = simulation.run(ctx.config_path)
    assert before["intents"][0]["intent_id"] not in dialog
    assert before["intents"][1]["intent_id"] in dialog
    page.click("Confirmar na carteira simulada")
    page.text("Carteira 2 · reservado 0 · exposição 0")
    select(1)
    page.text("Carteira 1 · reservado 12 · exposição 0")
    assert "Revisão 5 · Carteira 2 · Pendências canceladas" in page.js("document.body.innerText")
    page.capture("carteiras")
    page.click("Abrir dossiê desta revisão")
    page.text("Revisão congelada 5")
    page.text("Risco por carteira")
    page.text("Carteira 2")
    result = simulation.run(ctx.config_path)
    assert result["halted"] and result["remaining"] == 48
    assert [item["pending"] for item in result["intents"]] == [1, 0]


def test_portfolio_switch_preserves_confirmed_price_chart(chrome_plus):
    page, _ = chrome_plus
    page.click("Boleta de simulação")
    page.click("Reservar na simulação")
    page.click("Simular aceite")
    page.click("Simular execução")
    page.text("Entrada · compra · negócio 1 · posição 1")
    root = 'section[aria-label="Preços e negócios confirmados de SIM"]'
    series = f"""document.querySelectorAll('{root} canvas').length"""
    count = wait_for("preço exibido", lambda: page.js(series))
    for wallet in (2, 1):
        wait_for("troca na boleta", lambda: page.js("""(() => {
          const field = document.querySelector('select[aria-label="Carteira simulada"]');
          if (!field || field.closest('[inert]')) return false;
          field.value = '%s';
          field.dispatchEvent(new Event('change'));
          return true;
        })()""" % wallet))
        page.text(f"Carteira {wallet} · reservado 0 · exposição {12 if wallet == 1 else 0}")
        assert page.js(series) == count


@pytest.mark.parametrize("final", [False, True])
def test_simulation_socket_recovers_omitted_event_without_skipping_cursor(chrome_plus, final):
    page, ctx = chrome_plus
    page.call("Page.addScriptToEvaluateOnNewDocument", source="""{
      window.sequences = [];
      window.skipped = false;
      window.resumed = false;
      window.WebSocket = class extends WebSocket {
        addEventListener(type, listener, ...options) {
          if (type !== "message") return super.addEventListener(type, listener, ...options);
          return super.addEventListener(type, event => {
            const packet = JSON.parse(event.data);
            if (packet.topic === "intents:simulacao" && packet.seq === 2 && packet.type === "event" && !window.skipped) {
              window.skipped = true;
              return;
            }
            // No cenário intermediário, a mensagem 3 deve revelar o salto por si só.
            if (window.dropCheckpoint && packet.type === "checkpoint" && packet.seq === 2) return;
            listener(event);
          }, ...options);
        }
        send(raw) {
          const msg = JSON.parse(raw);
          if (window.skipped && msg.op === "subscribe" && msg.since?.["intents:simulacao"] === 1)
            window.resumed = true;
          return super.send(raw);
        }
      };
    }""")
    page.call("Page.reload", ignoreCache=True)
    wait_for("novo documento", lambda: page.js("window.skipped === false"))
    if not final:
        page.js("window.dropCheckpoint = true")
    page.click("Boleta de simulação")
    page.text("Comissão de ida e volta")
    page.js("""(() => {
      const url = performance.getEntriesByType("resource").find(r => r.name.endsWith("/ws.js")).name;
      import(url).then(ws => {
        ws.subscribe("intents:simulacao", event => {
          if (event.type === "event") window.sequences.push(event.seq);
        });
        window.observing = true;
      });
    })()""")
    wait_for("observador de intenções", lambda: page.js("window.observing"))
    page.click("Reservar na simulação")
    wait_for("primeiro evento", lambda: page.js("window.sequences.length === 1"))
    page.click("Cancelar saldo pendente")
    page.text("reservado 0 · exposição 0")
    if final:
        wait_for("perda provocada", lambda: page.js("window.skipped"))
        wait_for("retomada sem um terceiro comando", lambda: page.js("window.sequences.includes(2)"))
        assert page.js("window.sequences") == [1, 2]
        assert page.js("window.resumed")
        page.text("Revisão 2 · Carteira 1 · Saldo cancelado")
        assert page.js("[...document.querySelectorAll('#main form button')].some(b => b.innerText.trim() === 'Reservar na simulação' && !b.disabled)")
        return
    page.click("Bloquear entradas simuladas")
    wait_for("retomada ou salto", lambda: page.js("window.sequences.includes(3)"))
    assert page.js("window.sequences") == [1, 2, 3]
    assert page.js("window.skipped && window.resumed")
    page.text("Entradas bloqueadas")
    assert page.js("[...document.querySelectorAll('#main form button')].some(b => b.innerText.trim() === 'Reservar na simulação' && b.disabled)")


def test_simulated_wallet_limit_confirm_reload_and_apply(chrome_plus):
    from mt5_extracao.api import simulation
    page, ctx = chrome_plus

    def limit(value):
        wait_for("limite editável", lambda: page.js("""(() => {
          const field = [...document.querySelectorAll('#main label')].find(
            el => el.innerText.trim() === 'Limite da carteira' && !el.closest('[inert]'))?.querySelector('input');
          if (!field) return false;
          field.value = '%s';
          field.dispatchEvent(new Event('input', {bubbles:true}));
          return true;
        })()""" % value))

    page.click("Boleta de simulação")
    limit(12)
    page.click("Revisar limite")
    page.text("Alterar o limite diário da carteira de 60 para 12?")
    page.click("Cancelar")
    assert not simulation.run(ctx.config_path)["events"]
    page.click("Revisar limite")
    page.click("Confirmar")
    page.text("Revisão 1 · Carteira 1 · Limite atualizado")
    page.text("disponível na carteira 12,00")
    page.click("Reservar na simulação")
    page.text("Comprometido 12 · disponível na carteira 0,00")
    before = page.js("performance.timeOrigin")
    page.call("Page.reload", ignoreCache=True)
    wait_for("nova página", lambda: page.js("performance.timeOrigin") != before)
    page.click("Boleta de simulação")
    page.text("Comprometido 12 · disponível na carteira 0,00")
    page.text("volume acima do limite disponível")
    limit(11)
    page.text("Vigente 12 · Comprometido 12")
    page.text("Informe um inteiro de 12 a 60.")
    assert page.js("""['Revisar limite','Reservar na simulação'].every(name =>
      [...document.querySelectorAll('button')].some(b => b.innerText.trim() === name && b.disabled))""")
    page.js("""document.querySelector('#main .simulation-content form').scrollIntoView({block:'center',behavior:'instant'})""")
    page.capture("limite-carteira")
    page.click("Abrir dossiê desta revisão")
    page.text("Revisão congelada 2")
    page.text("Limite da carteira · 12,00")
    state = simulation.run(ctx.config_path)
    assert state["seq"] == 2 and state["remaining"] == 48
    assert [row["available"] for row in state["portfolios"]] == [0, 48]


def test_wallet_limit_change_requires_confirmation_after_another_window_reserves(chrome_plus):
    from mt5_extracao.api import simulation
    page, ctx = chrome_plus
    page.click("Boleta de simulação")
    wait_for("limite da carteira", lambda: page.js("""(() => {
        const input = document.querySelector('#main input[max="60"]');
        if (!input || input.closest('[inert]')) return false;
        input.value = "24";
        input.dispatchEvent(new Event("input", {bubbles:true}));
        return true;
    })()"""))
    page.click("Revisar limite")
    page.text("Alterar o limite diário da carteira de 60 para 24?")
    peer = page.another_tab()
    peer.route("operar")
    peer.click("Boleta de simulação")
    peer.click("Reservar na simulação")
    peer.text("Conta simulada · reservado 12")
    page.call("Page.bringToFront")
    page.text("Conta simulada · reservado 12")
    page.click("Confirmar")
    page.text("Confira o saldo e revise o limite novamente.")
    state = simulation.run(ctx.config_path)
    assert state["seq"] == 1 and state["remaining"] == 48
    assert "portfolios" not in state


def test_simulated_settlements_explain_two_dates_and_follow_ticket_to_receipt(chrome_plus, monkeypatch):
    from types import SimpleNamespace
    from mt5_extracao.api import simulation
    page, ctx = chrome_plus
    clock = SimpleNamespace(ms=20000 * simulation.DAY_MS - 20)
    monkeypatch.setattr(simulation, "time", SimpleNamespace(time_ns=lambda: clock.ms * 1000000))
    page.click("Boleta de simulação")
    page.click("Reservar na simulação")
    page.click("Simular aceite")
    page.click("Simular execução")
    page.text("POSIÇÃO ABERTA 1")
    clock.ms += 40
    page.click("Simular perda de confirmação da saída")
    page.text("Saída incerta")
    page.click("Conferir recibo")
    page.text("líquido -2,00")
    state = simulation.run(ctx.config_path)
    assert len(state["cash_days"]) == 2
    region = 'section[aria-label="Movimentos confirmados em SIM"]'
    cells = """Array.from(document.querySelectorAll('%s tbody tr'), tr =>
      [...tr.cells].map(td => td.innerText.trim()))""" % region

    def check():
        wait_for("movimentos visíveis", lambda: page.js("""(() => {
            const title = document.querySelector('%s h3');
            return !!title?.getClientRects().length &&
              title.innerText.toLowerCase().includes("movimentos por data do negócio");
        })()""" % region))
        values = page.js(cells)
        assert [row[0] for row in values] == [day["date"] for day in state["cash_days"]]
        assert [row[1:6] for row in values] == [
            ["0,00", "-1,00", "-1,00", "0,00", "0,00"],
            ["0,00", "-1,00", "-1,00", "-2,00", "2,00"]]

    check()
    page.click("Abrir simulação em Performance")
    check()
    page.route("calendario")
    page.click("Calendário da simulação")
    check()
    page.click("Abrir dossiê desta revisão")
    page.text("Revisão congelada 5")
    check()
    page.click("Ver negócios do dia " + state["cash_days"][1]["date"])
    page.text("Negócios confirmados em " + state["cash_days"][1]["date"])
    selected = page.js("""document.querySelector('[aria-label="Recibos do dia"]').innerText""")
    assert state["events"][-1]["command"]["request_id"] in selected
    assert state["events"][2]["command"]["request_id"] not in selected
    assert "Recibo verificado" in selected
    assert "1 ciclo encerrado" in selected and "Líquido dos ciclos fechados" in selected
    assert "Saldo confirmado" in selected and "Quantidade" in selected and "Comissão" in selected
    assert page.js("""document.querySelector('[aria-label="Recibos do dia"] .receipt-id code').innerText""")
    assert page.js("""(() => {
      const wrap = document.querySelector('[aria-label="Recibos do dia"] .table-wrap');
      return wrap.scrollWidth <= wrap.clientWidth;
    })()""")
    page.js("""document.querySelector('%s').scrollIntoView({block:'center',behavior:'instant'})""" % region)
    page.capture("movimentos")


@pytest.mark.parametrize("committed", [False, True])
def test_simulation_lost_post_response_requires_proof_in_same_tab_after_reload(chrome_plus, committed):
    from mt5_extracao.api import simulation
    page, ctx = chrome_plus
    page.click("Boleta de simulação")
    page.text("Comissão de ida e volta")
    page.js("""(() => {
      const fetchOriginal = window.fetch;
      window.fetch = async (url, options) => {
        if (url !== "/api/simulation" || options?.method !== "POST") return fetchOriginal(url, options);
        window.fetch = fetchOriginal;
        window.sent = JSON.parse(options.body);
        if (%s) await fetchOriginal(url, options);
        throw new TypeError("Resposta suprimida no teste");
      };
    })()""" % json.dumps(committed))
    page.click("Reservar na simulação")
    sent = wait_for("pedido local", lambda: page.js("window.sent"))
    if committed:
        page.text("Pedido localizado no diário")
        page.text("reservado 12 · exposição 0")
    else:
        page.text("Entrega sem confirmação")
        assert not page.js("document.body.innerText.includes('Reservar na simulação')")
    assert sent["request_id"] in page.js("document.body.innerText")
    before = page.js("performance.timeOrigin")
    page.call("Page.reload", ignoreCache=True)
    wait_for("nova página", lambda: page.js("performance.timeOrigin") != before)
    page.click("Boleta de simulação")
    if committed:
        page.text("reservado 12 · exposição 0")
        state = simulation.run(ctx.config_path)
        assert state["seq"] == 1 and state["events"][0]["command"] == sent
    else:
        page.text("Entrega sem confirmação")
        page.click("Bloquear a entrega pendente")
        page.text("Impedir a chegada tardia")
        page.click("Confirmar")
        page.text("Entrega bloqueada")
        page.text("Entradas bloqueadas")
        state = simulation.run(ctx.config_path)
        assert state["halted"] and state["seq"] == 1 and not state["intents"]
        assert state["events"][0]["command"]["blocked_id"] == sent["request_id"]
        with pytest.raises(simulation.SimulationError, match="entrega bloqueada"):
            simulation.run(ctx.config_path, sent)
        page.capture("entrega-bloqueada")


def test_simulated_partial_protected_from_first_fill_after_restart(chrome_plus):
    from mt5_extracao.api import simulation
    page, ctx = chrome_plus

    def edit(label, value):
        wait_for(label, lambda: page.js(f"""(() => {{
          const input = [...document.querySelectorAll('#main label')].find(
            el => el.innerText.trim() === '{label}' && !el.closest('[inert]'))?.querySelector('input');
          if (!input) return false;
          input.value = '{value}';
          input.dispatchEvent(new Event('input', {{bubbles: true}}));
          return true;
        }})()"""))

    page.click("Boleta de simulação")
    page.click("Proteger desde a primeira execução")
    edit("Volume", 3)
    edit("Stop inicial", 101)
    assert page.js("""[...document.querySelectorAll('button')].some(
      b => b.innerText === 'Reservar na simulação' && b.disabled)""")
    edit("Stop inicial", 95)
    page.text("reserva 36,00")
    page.text("Líquido estimado nos níveis · stop -21,00")
    page.text("distância em ticks de SIM até o stop 5 e até o alvo 5")
    page.click("Reservar na simulação")
    page.text("Stop 95 · alvo 105 · aguardando execução")
    page.click("Simular aceite")
    edit("Quantidade", 2)
    page.text("stop a 5 ticks, líquido -14,00 · alvo a 5 ticks, líquido +6,00")
    page.click("Simular execução")
    page.text("Stop 95 · alvo 105 · volume protegido 2")
    page.text("reservado 12 · exposição 24")
    page.js("""[...document.querySelectorAll('#main p')].find(el =>
        el.innerText.includes('volume protegido 2')).scrollIntoView({block:'center',behavior:'instant'})""")
    page.capture("protegida-parcial")
    page.restart_api()
    page.click("Boleta de simulação")
    page.text("Stop 95 · alvo 105 · volume protegido 2")
    edit("Cotação fictícia de SIM", 94)
    page.click("Marcar posições abertas")
    page.text("Cancelamento do saldo por proteção")
    page.text("Saída por stop")
    page.text("líquido -16,00")
    page.text("reservado 0 · exposição 0")
    page.js("""[...document.querySelectorAll('#main td')].find(el =>
        el.innerText.includes('Cancelamento do saldo por proteção')).scrollIntoView({block:'center',behavior:'instant'})""")
    page.capture("stop-parcial")
    page.click("Abrir dossiê desta revisão")
    page.text("Revisão congelada 6")
    page.text("Cancelamento do saldo por proteção")
    page.text("95 / 105")
    page.text("Realizado -16,00 · flutuante 0,00")
    state = simulation.run(ctx.config_path)
    assert state["seq"] == 6 and state["balance"] == 9984 and len(state["deals"]) == 2


def test_simulated_partial_targets_after_restart(chrome_plus):
    from mt5_extracao.api import simulation
    page, ctx = chrome_plus

    def edit(label, value):
        wait_for(label, lambda: page.js(f"""(() => {{
          const input = [...document.querySelectorAll('#main label')].find(
            el => el.innerText.trim() === '{label}' && !el.closest('[inert]'))?.querySelector('input');
          if (!input) return false;
          input.value = '{value}';
          input.dispatchEvent(new Event('input', {{bubbles: true}}));
          return true;
        }})()"""))

    page.click("Boleta de simulação")
    edit("Volume", 3)
    page.click("Reservar na simulação")
    page.click("Simular aceite")
    edit("Quantidade", 3)
    page.click("Simular execução")
    page.click("Planejar saídas parciais")
    edit("Percentual 1", 25)
    edit("Percentual 2", 75)
    page.click("Prévia das saídas")
    page.text("mínimo 4 e máximo 5")
    edit("Percentual 1", 50)
    edit("Percentual 2", 50)
    page.click("Prévia das saídas")
    page.text("Alvo 1 · preço 104 · volume 1 (50%)")
    page.text("Alvo 2 · preço 108 · volume 2 (50%)")
    edit("Preço do alvo 2", 107)
    assert page.js("""[...document.querySelectorAll('button')].some(
      b => b.innerText === 'Ativar saídas simuladas' && b.disabled)""")
    page.click("Prévia das saídas")
    page.click("Ativar saídas simuladas")
    page.text("posição 1 · volume 3 · stop 95")
    page.click("Cancelar")
    assert simulation.run(ctx.config_path)["seq"] == 3
    page.click("Ativar saídas simuladas")
    page.click("Confirmar")
    page.text("Alvo 2 · preço 107 · volume 2 (50%) · restante 2")
    edit("Cotação fictícia de SIM", 105)
    page.click("Marcar posições abertas")
    page.text("Saída por alvo 1")
    page.text("reservado 0 · exposição 24")
    page.restart_api()
    page.click("Boleta de simulação")
    page.text("SAÍDA PARCIAL · PENDENTE 0 · POSIÇÃO ABERTA 2")
    page.text("Alvo 1 · preço 104 · volume 1 (50%) · restante 0")
    page.text("Alvo 2 · preço 107 · volume 2 (50%) · restante 2")
    page.js("""[...document.querySelectorAll('#main li')].find(el =>
        el.innerText.includes('restante 2')).scrollIntoView({block:'center',behavior:'instant'})""")
    page.capture("alvo-parcial")
    edit("Cotação fictícia de SIM", 94)
    page.click("Marcar posições abertas")
    page.text("Saída por stop")
    page.text("líquido -13,00")
    page.text("reservado 0 · exposição 0")
    page.click("Abrir dossiê desta revisão")
    page.text("Revisão congelada 8")
    page.text("Realizado -13,00 · flutuante 0,00")
    page.text("Alvo 2 · preço 107 · volume 2 (50%)")
    state = simulation.run(ctx.config_path)
    assert [d["volume"] for d in state["deals"]] == [3, 1, 2]
    assert state["balance"] == 9987 and state["daily_loss"] == 16
    assert state["performance"]["summary"]["net"] == state["calendar"]["days"][0]["net"] == -13
    assert not page.errors


def _two_stops(page):
    def edit(label, value):
        wait_for(label, lambda: page.js(f"""(() => {{
          const input = [...document.querySelectorAll('#main label')].find(
            el => el.getClientRects().length && el.innerText.trim() === '{label}' && !el.closest('[inert]'))?.querySelector('input');
          if (!input) return false;
          input.value = '{value}';
          input.dispatchEvent(new Event('input', {{bubbles: true}}));
          return true;
        }})()"""))

    page.click("Boleta de simulação")
    edit("Volume", 3)
    page.click("Reservar na simulação")
    page.click("Simular aceite")
    edit("Quantidade", 3)
    page.click("Simular execução")
    page.click("Planejar saídas parciais")
    page.click("Usar um stop por alvo")
    edit("Stop do alvo 1", 93)
    edit("Stop do alvo 2", 98)
    page.click("Prévia das saídas")
    page.text("Alvo 2 · preço 108 · volume 2 (50%) · stop 98")
    page.text("Líquido estimado para 3 · nos stops -17,00 · nos alvos +14,00")
    page.text("Inclui comissão de 6,00. Risco mantido 36,00.")
    page.click("Ativar saídas simuladas")
    page.text("posição 1 · volume 3 · stops individuais")
    page.click("Confirmar")
    page.text("Stops individuais · volume protegido 3")
    return edit


def test_individual_stops_survive_restart_without_double_exit(chrome_plus):
    from mt5_extracao.api import simulation
    page, ctx = chrome_plus

    edit = _two_stops(page)
    edit("Cotação fictícia de SIM", 97)
    page.click("Marcar posições abertas")
    page.text("Saída por stop 2")
    page.text("reservado 0 · exposição 12")
    page.restart_api()
    page.click("Boleta de simulação")
    page.text("Alvo 1 · preço 104 · volume 1 (50%) · stop 93 · restante 1")
    page.text("Alvo 2 · preço 108 · volume 2 (50%) · stop 98 · restante 0")
    page.js("""[...document.querySelectorAll('#main li')].find(el =>
        el.innerText.includes('stop 98')).scrollIntoView({block:'center',behavior:'instant'})""")
    page.capture("stop-individual")
    edit("Cotação fictícia de SIM", 109)
    page.click("Marcar posições abertas")
    page.text("Saída por alvo 1")
    page.text("reservado 0 · exposição 0")
    page.text("líquido -3,00")
    page.click("Abrir dossiê desta revisão")
    page.text("Realizado -3,00 · flutuante 0,00")
    page.text("Alvo 2 · preço 108 · volume 2 (50%) · stop 98")
    page.text("Líquido estimado para 3 · nos stops -17,00 · nos alvos +14,00")
    page.text("Inclui comissão de 6,00. Risco mantido 36,00.")
    state = simulation.run(ctx.config_path)
    assert [d["volume"] for d in state["deals"]] == [3, 2, 1]
    page.js("""document.querySelector('[aria-label="Estimativas dos planos confirmados"]')
        .scrollIntoView({block:'center',behavior:'instant'})""")
    page.capture("plano-realizado")
    assert state["balance"] == 9997 and state["daily_loss"] == 10
    assert not page.errors


@pytest.mark.parametrize("side", ["compra", "venda"])
def test_plan_chart_shows_ordered_levels_risk_and_remaining_on_reload(chrome_plus, side):
    page, _ = chrome_plus

    def update(label, value):
        wait_for(label, lambda: page.js(f"""(() => {{
          const root = [...document.querySelectorAll('#main label')].find(el =>
            el.firstChild?.textContent.trim() === '{label}' && el.getClientRects().length && !el.closest('[inert]'));
          const control = root?.querySelector('input,select');
          if (!control) return false;
          control.value = '{value}';
          control.dispatchEvent(new Event('input', {{bubbles:true}}));
          control.dispatchEvent(new Event('change', {{bubbles:true}}));
          return control.value === '{value}';
        }})()"""))

    def check_graph(stage, remaining):
        selector = f'figure[aria-label="{stage}"]'
        wait_for(stage, lambda: page.js(f"""document.querySelector('{selector}')?.getClientRects().length"""))
        graph = page.js(f"""(() => {{
          const chart = document.querySelector('{selector}');
          chart.scrollIntoView({{block:'center',behavior:'instant'}});
          const center = el => el.getBoundingClientRect().x + el.getBoundingClientRect().width / 2;
          return {{text:chart.innerText, fits:chart.scrollWidth <= chart.clientWidth + 1,
            positions:[...chart.querySelectorAll('.sim-level:not(.sim-head)')].map(row =>
              ['stop','entry','target'].map(name => center(row.querySelector('.sim-' + name))))}};
        }})()""")
        assert graph["fits"] and len(graph["positions"]) == 5
        assert f"Volume restante {remaining}" in graph["text"]
        assert "Risco inicial 60,00" in graph["text"]
        assert "Alvo -1,00 · stop -7,00" in graph["text"]
        assert "Alvo 0,00 · stop -7,00" in graph["text"]
        assert "Alvo +3,00 · stop -7,00" in graph["text"]
        for stop, entry, target in graph["positions"]:
            assert stop < entry < target if side == "compra" else target < entry < stop
        return graph["text"]

    if side == "venda":
        page.js("localStorage.setItem('mt5p.theme','claro')")
        before = page.js("performance.timeOrigin")
        page.call("Page.reload", ignoreCache=True)
        wait_for("novo documento no tema claro", lambda: page.js(f"""
          performance.timeOrigin !== {before} && document.readyState === "complete" &&
            document.documentElement?.dataset.theme === "light"
        """))
    page.click("Boleta de simulação")
    update("Lado", side)
    update("Volume", 5)
    page.click("Reservar na simulação")
    page.click("Simular aceite")
    update("Quantidade", 5)
    page.click("Simular execução")
    page.click("Planejar saídas parciais")
    update("Total de alvos", 5)
    page.click("Prévia das saídas")
    page.text("Risco mantido 60,00")
    check_graph("Prévia de preços do plano", 5)
    page.capture("grafico-previa-" + side)
    try:
        for width, height in [(900, 720), (1280, 800), (1920, 1080)]:
            page.call("Emulation.setDeviceMetricsOverride", width=width, height=height,
                      deviceScaleFactor=1, mobile=False)
            check_graph("Prévia de preços do plano", 5)
            assert page.js("""(() => {
              const b = document.querySelector('figure.sim-plan').getBoundingClientRect();
              return b.left >= 0 && b.right <= innerWidth;
            })()""")
            if width == 900:
                page.capture("grafico-compacto-" + side)
    finally:
        page.call("Emulation.clearDeviceMetricsOverride")
    page.click("Ativar saídas simuladas")
    page.click("Confirmar")
    check_graph("Níveis da posição 1", 5)
    update("Cotação fictícia de SIM", 102 if side == "compra" else 98)
    page.click("Marcar posições abertas")
    page.text("Saída por alvo 2")
    page.text("reservado 0 · exposição 36")
    page.restart_api()
    page.click("Boleta de simulação")
    assert check_graph("Níveis da posição 1", 3).count("Sem saldo") == 2
    page.capture("grafico-saldo-" + side)
    page.click("Abrir dossiê desta revisão")
    page.click("Ver níveis confirmados na revisão 4")
    check_graph("Preços confirmados na revisão 4", 5)
    assert not page.errors


def test_wallet_rules_are_confirmed_scoped_and_active_after_restart(chrome_plus):
    from mt5_extracao.api import simulation
    page, ctx = chrome_plus

    def edit(label, value):
        wait_for(label, lambda: page.js(f"""(() => {{
          const input = [...document.querySelectorAll('#main label')].find(
            el => el.innerText.trim() === '{label}' && !el.closest('[inert]'))?.querySelector('input');
          if (!input) return false;
          input.value = '{value}';
          input.dispatchEvent(new Event('input', {{bubbles: true}}));
          return true;
        }})()"""))

    page.click("Boleta de simulação")
    page.click("Regras de volume e proteção")
    edit("Volume máximo", 2)
    page.click("Exigir stop desde a entrada")
    page.click("Revisar regras")
    page.text("Volume máximo de 5 para 2. Stop de opcional para obrigatório.")
    page.click("Cancelar")
    assert simulation.run(ctx.config_path)["seq"] == 0
    page.click("Revisar regras")
    page.click("Confirmar")
    page.text("Revisão 1 · Carteira 1 · Regras atualizadas")
    page.restart_api()
    page.click("Boleta de simulação")
    page.text("Volume comprometido 0 de 2 · stop obrigatório")
    page.text("Stop obrigatório. Marque Proteger desde a primeira execução.")

    def blocked():
        return page.js("""[...document.querySelectorAll('button')].find(
          b => b.innerText === 'Reservar na simulação')?.disabled""")

    assert blocked()
    page.click("Proteger desde a primeira execução")
    page.text("Líquido estimado nos níveis")
    edit("Volume", 3)
    page.text("Volume acima do máximo da carteira.")
    assert blocked()
    edit("Volume", 2)
    page.click("Reservar na simulação")
    page.click("Simular aceite")
    edit("Quantidade", 1)
    page.click("Simular execução")
    page.text("Volume comprometido 2 de 2 · stop obrigatório")
    assert not page.js("document.body.innerText.includes('A proteção é opcional')")
    page.text("reservado 12 · exposição 12")
    assert blocked()
    page.js("""[...document.querySelectorAll('#main p')].find(el =>
        el.innerText.includes('Volume comprometido 2')).scrollIntoView({block:'center',behavior:'instant'})""")
    page.capture("regras-carteira")
    page.js("""(() => {
        const el = document.querySelector('[aria-label="Carteira simulada"]');
        el.value='2'; el.dispatchEvent(new Event('change'));
    })()""")
    page.text("Volume comprometido 0 de 5 · stop opcional")
    assert not blocked()
    page.click("Reservar na simulação")
    page.text("Carteira 2 · reservado 12 · exposição 0")
    assert simulation.run(ctx.config_path)["reserved"] == 24
    page.click("Abrir dossiê desta revisão")
    page.text("Volume máximo 2 · stop obrigatório")
    assert not page.errors


def test_wallet_stop_cannot_be_changed_with_an_obsolete_dialog(chrome_plus):
    from mt5_extracao.api import simulation
    page, ctx = chrome_plus
    page.click("Boleta de simulação")
    page.click("Regras de volume e proteção")
    page.click("Exigir stop desde a entrada")
    page.click("Revisar regras")
    page.text("Stop de opcional para obrigatório.")
    peer = page.another_tab()
    peer.route("operar")
    peer.click("Boleta de simulação")
    peer.click("Reservar na simulação")
    peer.text("Conta simulada · reservado 12")
    page.call("Page.bringToFront")
    page.text("Conta simulada · reservado 12")
    page.click("Confirmar")
    page.text("Confira novamente as regras.")
    state = simulation.run(ctx.config_path)
    assert state["seq"] == 1 and "protection" not in state["intents"][0]
    assert "portfolios" not in state


def test_exit_selected_leg_and_recover_remaining_after_restart(chrome_plus):
    from mt5_extracao.api import simulation
    page, ctx = chrome_plus

    edit = _two_stops(page)
    edit("Cotação fictícia de SIM", 103)
    page.click("Marcar posições abertas")
    page.text("Cotação atualizada")
    page.click("Encerrar saída 2")
    page.text("posição 1 · saída 2 · volume 2 · preço 103")
    page.click("Cancelar")
    assert simulation.run(ctx.config_path)["seq"] == 5
    page.click("Encerrar saída 2")
    page.click("Confirmar")
    page.text("Encerramento manual da saída 2")
    page.text("reservado 0 · exposição 12")
    page.restart_api()
    page.click("Boleta de simulação")
    page.text("Alvo 1 · preço 104 · volume 1 (50%) · stop 93 · restante 1")
    page.text("Alvo 2 · preço 108 · volume 2 (50%) · stop 98 · restante 0")
    assert page.js("""[...document.querySelectorAll('#main button')].filter(b =>
        b.innerText.startsWith('Encerrar saída')).map(b => b.innerText)""") == ["Encerrar saída 1"]
    page.js("""[...document.querySelectorAll('#main button')].find(el =>
        el.innerText === 'Encerrar saída 1').scrollIntoView({block:'center',behavior:'instant'})""")
    page.capture("saida-escolhida")
    edit("Cotação fictícia de SIM", 93)
    page.click("Marcar posições abertas")
    page.text("Saída por stop 1")
    page.text("líquido -7,00")
    page.click("Abrir dossiê desta revisão")
    page.text("Realizado -7,00 · flutuante 0,00")
    page.text("Encerramento manual da saída 2")
    state = simulation.run(ctx.config_path)
    assert [d["volume"] for d in state["deals"]] == [3, 2, 1]
    assert state["balance"] == 9993 and state["exposure"] == 0
    assert not page.errors


def test_moving_stop_on_second_leg_after_restart(chrome_plus):
    from mt5_extracao.api import simulation
    page, ctx = chrome_plus
    edit = _two_stops(page)
    page.click("Gerir stop da saída 2")
    assert page.js("""[...document.querySelectorAll('#main details[open] label')].filter(el =>
        el.innerText.trim().startsWith('Gatilho do') && el.getClientRects().length).length""") == 0
    page.click("Ativar breakeven")
    edit("Gatilho do breakeven", 3)
    edit("Trava sobre a entrada", 1)
    page.click("Ativar trailing")
    edit("Gatilho do trailing", 4)
    edit("Distância do trailing", 2)
    edit("Passo do trailing", 2)
    page.click("Conferir gestão da saída 2")
    page.text("posição 1 · saída 2 · volume 2 · stop 98")
    page.click("Cancelar")
    assert simulation.run(ctx.config_path)["seq"] == 4
    page.click("Conferir gestão da saída 2")
    page.click("Confirmar")
    page.text("Gestão ativada na saída 2")
    edit("Cotação fictícia de SIM", 103)
    page.click("Marcar posições abertas")
    page.text("Saída 2 · breakeven · stop 98 → 101")
    edit("Cotação fictícia de SIM", 106)
    page.click("Marcar posições abertas")
    page.text("Saída 2 · trailing · stop 101 → 104")
    page.restart_api()
    page.click("Boleta de simulação")
    page.text("Alvo 2 · preço 108 · volume 2 (50%) · stop 104 · restante 2")
    page.js("""[...document.querySelectorAll('#main li')].find(el =>
        el.innerText.includes('stop 104')).scrollIntoView({block:'center',behavior:'instant'})""")
    wait_for("gestão reaberta", lambda: page.js("""(() => {
      const track = document.querySelector('.sim-level:not(.done) .sim-track');
      if (!track || track.closest('[inert]')) return false;
      const stop = track.querySelector('.sim-stop').getBoundingClientRect();
      const line = track.querySelector('.sim-line.target').getBoundingClientRect();
      return line.left >= stop.left + stop.width / 2 - 1;
    })()"""))
    page.text("Breakeven no avanço de 3 · trava 1. Trailing no avanço de 4 · distância 2 · passo 2")
    page.capture("stop-movel")
    edit("Cotação fictícia de SIM", 103)
    page.click("Marcar posições abertas")
    page.text("Saída por stop 2")
    page.text("líquido 6,00")
    page.click("Abrir dossiê desta revisão")
    page.text("Realizado +6,00 · flutuante 0,00")
    page.text("Saída 2 · trailing · stop 101 → 104")
    end = simulation.run(ctx.config_path)
    assert end["balance"] == 10006 and end["exposure"] == 0
    assert not page.errors


def test_named_simulation_wallet_capital_magic_and_archived_receipts(chrome_plus):
    from mt5_extracao.api import simulation
    page, ctx = chrome_plus
    page.click("Boleta de simulação")
    page.click("Identificar carteira de simulação")

    def edit(label, value):
        wait_for(label, lambda: page.js(f"""(() => {{
          const field = document.querySelector('[aria-label="{label}"]');
          if (!field?.getClientRects().length || field.closest('[inert]')) return false;
          field.value = '{value}';
          field.dispatchEvent(new Event('input', {{bubbles: true}}));
          return true;
        }})()"""))

    edit("Nome da carteira", "Tendência")
    edit("Sigla da carteira", "TND")
    edit("Magic da carteira", 71)
    edit("Capital inicial da carteira", 4000)
    page.click("Conferir nova carteira")
    page.text("TND · Tendência · magic 71")
    page.click("Cancelar")
    assert simulation.run(ctx.config_path)["seq"] == 0
    page.click("Conferir nova carteira")
    page.click("Confirmar")
    page.text("Carteira 1 · TND · Tendência")
    page.click("Reservar na simulação")
    page.click("Simular aceite")
    page.click("Simular execução")
    page.text("POSIÇÃO ABERTA 1")
    assert page.js("""[...document.querySelectorAll('button')].find(b =>
        b.innerText === 'Arquivar carteira simulada').disabled""")
    page.js("""[...document.querySelectorAll('label')].find(el =>
        el.innerText.trim() === 'Preço de saída').querySelector('input').value = '110'""")
    page.click("Simular saída")
    page.text("Retorno realizado +0,20%")
    page.click("Arquivar carteira simulada")
    page.text("O histórico e o magic 71 serão mantidos")
    page.click("Confirmar")
    page.text("TND · arquivada")
    page.restart_api(archived=True)
    page.click("Boleta de simulação")
    page.text("TND · arquivada")
    page.capture("carteira-arquivada")
    assert not page.js("""[...document.querySelectorAll('button')].some(b =>
        b.innerText === 'Reservar na simulação' && !b.disabled)""")
    page.click("Abrir dossiê desta revisão")
    page.text("TND · Tendência")
    page.text("Retorno realizado +0,20%")
    end = simulation.run(ctx.config_path)
    assert end["balance"] == 10008 and [d["magic"] for d in end["deals"]] == [71, 71]
    assert not page.errors


def test_saved_plan_revision_reopens_in_simulation_and_reconciles_after_restart(chrome_plus):
    from mt5_extracao.api import simulation
    page, ctx = chrome_plus
    edit = _two_stops(page)
    page.click("Presets de saídas da carteira")
    edit("Nome do preset de saídas", "Duas")
    page.click("Salvar como revisão")
    page.text("Salvar Duas v1")
    page.click("Confirmar")
    page.text("Preset de saídas salvo")
    page.restart_api()
    page.click("Boleta de simulação")
    page.click("Presets de saídas da carteira")
    page.click("Conferir preset de saídas")
    page.text("Líquido estimado para 3 · nos stops -17,00 · nos alvos +14,00")
    page.click("Aplicar revisão simulada")
    page.text("Aplicar Duas v1 · plano 4 à posição 1")
    page.click("Confirmar")
    page.text("Preset aplicado · Duas v1 · plano 4")
    page.js("""[...document.querySelectorAll('#main p')].find(e =>
        e.innerText.includes('Preset aplicado')).scrollIntoView({block:'center',behavior:'instant'})""")
    page.capture("preset-de-saidas")
    edit("Cotação fictícia de SIM", 104)
    page.click("Marcar posições abertas")
    page.text("Saída por alvo 1")
    edit("Cotação fictícia de SIM", 98)
    page.click("Marcar posições abertas")
    page.text("Saída por stop 2")
    result = simulation.run(ctx.config_path)
    assert result["events"][5]["intent"]["protection"]["preset"]["revision"] == 1
    assert result["performance"]["summary"]["net"] == result["calendar"]["days"][0]["net"] == -6
    assert result["balance"] == 9994 and not result["exposure"] and not page.errors


def test_synthetic_expert_stop_keeps_manual_risk_and_recovers_after_restart(chrome_plus):
    from mt5_extracao.api import simulation
    page, ctx = chrome_plus
    page.click("Boleta de simulação")
    page.click("Reservar na simulação")
    page.click("Simular aceite")
    page.text("Revisão 2 · Carteira 1 · Intenção aceita")
    page.click("Experts simulados da carteira")
    page.click("Registrar Expert fictício")
    page.text("SIM Controle 101 · PARADO")
    page.text("Implantações em SIM · 0 de 10")
    page.click("Iniciar roteiro")
    page.click("Confirmar")
    page.text("SIM Controle 101 · INICIANDO")
    page.text("Implantações em SIM · 1 de 10")
    page.click("Simular recibo do Expert")
    page.text("SIM Controle 101 · ATIVO")
    page.click("Reservar pelo Expert")
    page.click("Confirmar")
    page.text("reservado 24 · exposição 0")
    page.click("Simular aceite")
    page.text("Revisão 7 · Carteira 1 · Intenção aceita")
    page.click("Pedir pausa")
    page.text("Entrada do Expert bloqueada")
    page.click("Simular recibo do Expert")
    page.text("SIM Controle 101 · PAUSADO")
    assert page.js("""(() => {
      const sections = [...document.querySelectorAll("main section")].filter(s =>
        s.querySelector(":scope > h3")?.textContent.includes("Intenção aceita"));
      return sections.length === 2 && sections.every(s => {
        const buttons = [...s.querySelectorAll("button")];
        return buttons.find(b => b.innerText === "Simular execução")?.disabled ===
          s.innerText.includes("Expert simulado · magic 101") &&
          buttons.some(b => b.innerText === "Cancelar saldo pendente" && !b.disabled);
      });
    })()""")
    page.click("Pedir retomada")
    page.click("Confirmar")
    page.text("SIM Controle 101 · RETOMANDO")
    page.click("Simular recibo do Expert")
    page.text("SIM Controle 101 · ATIVO")
    assert page.js("""(() => {
      const box = [...document.querySelectorAll("main section")].find(s =>
        s.querySelector(":scope > p") && s.innerText.includes("Expert simulado · magic 101") &&
        s.querySelector(":scope > h3")?.textContent.includes("Intenção aceita"));
      const button = [...(box?.querySelectorAll("button") || [])].find(b => b.innerText === "Simular execução");
      if (!button || button.disabled) return false;
      button.click();
      return true;
    })()""")
    page.text("reservado 12 · exposição 12")
    page.click("Pedir pausa")
    page.text("SIM Controle 101 · PAUSANDO")
    page.click("Simular recibo do Expert")
    page.text("SIM Controle 101 · PAUSADO")
    page.restart_api()
    page.click("Boleta de simulação")
    page.click("Experts simulados da carteira")
    page.text("SIM Controle 101 · PAUSADO")
    page.text("Origens registradas por magic · manual 0 · Expert 101")
    page.js("""document.querySelector('[aria-label="SIM Controle 101"]').scrollIntoView({block:"center"})""")
    page.capture("expert-simulado")
    assert page.js("""(() => {
      const field = [...document.querySelectorAll("main label")].find(
        e => e.innerText.trim() === "Cotação fictícia de SIM")?.querySelector("input");
      if (!field) return false;
      field.value = "105";
      field.dispatchEvent(new Event("input", {bubbles:true}));
      return true;
    })()""")
    page.click("Marcar posições abertas")
    page.text("reservado 12 · exposição 0")
    page.click("Pedir parada")
    page.text("SIM Controle 101 · PARANDO")
    page.text("Implantações em SIM · 1 de 10")
    page.click("Simular recibo do Expert")
    page.text("SIM Controle 101 · PARADO")
    page.text("Implantações em SIM · 0 de 10")
    page.click("Abrir dossiê desta revisão")
    page.click("Implantações no diário")
    page.text("SIM Controle 101 · carteira 1 · v1 · último registro PARADO")
    state = simulation.run(ctx.config_path)
    assert state["balance"] == 10003 and state["reserved"] == 12
    assert state["intents"][0]["state"] == "ACEITA"
    assert [d["magic"] for d in state["deals"]] == [101, 101]
    assert not page.errors


def test_new_expert_inputs_require_restart_and_new_receipt(chrome_plus):
    from mt5_extracao.api import simulation
    page, ctx = chrome_plus
    page.click("Boleta de simulação")
    page.click("Experts simulados da carteira")
    page.click("Registrar Expert fictício")
    page.text("SIM Controle 101 · PARADO · v1")
    page.click("Iniciar roteiro")
    page.click("Confirmar")
    page.click("Simular recibo do Expert")
    page.text("SIM Controle 101 · ATIVO · v1")
    assert page.js('!document.body.innerText.includes("Trocar para v2")')
    page.click("Pedir parada")
    page.text("SIM Controle 101 · PARANDO")
    page.click("Simular recibo do Expert")
    page.click("Trocar para v2")
    page.text("v2 · venda · stop 105 · alvo 95")
    page.click("Confirmar")
    page.text("SIM Controle 101 · PARADO · v2")
    page.restart_api()
    page.click("Boleta de simulação")
    page.click("Experts simulados da carteira")
    page.text("SIM Controle 101 · PARADO · v2")
    page.click("Iniciar roteiro")
    page.click("Confirmar")
    page.text("SIM Controle 101 · INICIANDO · v2")
    assert page.js('!document.body.innerText.includes("Reservar pelo Expert")')
    page.click("Simular recibo do Expert")
    page.click("Reservar pelo Expert")
    page.click("Confirmar")
    page.text("VENDA · INTENÇÃO GRAVADA")
    page.text("Origens registradas por magic · Expert 101")
    assert page.js('!document.body.innerText.includes("manual 0")')
    page.click("Simular aceite")
    page.click("Simular execução")
    page.text("reservado 0 · exposição 12")
    state = simulation.run(ctx.config_path)
    assert state["intents"][0]["side"] == "venda"
    assert state["deployments"][0]["inputs_sha"] == state["intents"][0]["inputs_sha"]
    assert not page.errors


def test_limit_projection_is_not_spent(chrome_plus):
    from mt5_extracao.api import simulation
    page, ctx = chrome_plus
    page.click("Boleta de simulação")
    page.text("disponível na carteira 60,00")
    page.text("limite após esta reserva 48,00")
    assert simulation.run(ctx.config_path)["reserved"] == 0
    page.click("Reservar na simulação")
    page.text("disponível na carteira 48,00")
    page.text("limite após esta reserva 36,00")
    assert simulation.run(ctx.config_path)["reserved"] == 12
    page.capture("previa-limite")
    assert not page.errors


def test_expert_start_waits_for_manual_budget_on_control_and_receipt(chrome_plus):
    from mt5_extracao.api import simulation
    page, ctx = chrome_plus
    page.click("Boleta de simulação")
    page.click("Experts simulados da carteira")
    page.click("Registrar Expert fictício")
    page.text("SIM Controle 101 · PARADO")
    assert page.js("""(() => {
      const input = [...document.querySelectorAll('#main label')].find(
        el => el.innerText.trim() === 'Limite da carteira')?.querySelector('input');
      if (!input) return false;
      input.value = '12';
      input.dispatchEvent(new Event('input', {bubbles:true}));
      return true;
    })()""")
    page.click("Revisar limite")
    page.click("Confirmar")
    page.text("Vigente 12")
    page.text("disponível na carteira 12,00")
    page.text("limite após esta reserva 0,00")
    assert not simulation.run(ctx.config_path)["reserved"]
    page.click("Reservar na simulação")
    page.text("Sem margem para a entrada do Expert")
    assert page.js("""[...document.querySelectorAll("button")].some(
      b => b.innerText === "Iniciar roteiro" && b.disabled)""")
    page.click("Cancelar saldo pendente")
    page.click("Iniciar roteiro")
    page.click("Confirmar")
    page.text("SIM Controle 101 · INICIANDO")
    page.click("Reservar na simulação")
    page.text("Sem margem para a entrada do Expert")
    assert page.js("""[...document.querySelectorAll("button")].some(
      b => b.innerText === "Simular recibo do Expert" && b.disabled)""")
    page.click("Cancelar saldo pendente")
    page.click("Simular recibo do Expert")
    page.text("SIM Controle 101 · ATIVO")
    state = simulation.run(ctx.config_path)
    assert state["reserved"] == state["exposure"] == 0 and not state["deals"]
    assert not page.errors


def test_isolated_halt_with_app_unloaded_preserves_expert_and_manual_commitments(chrome_plus):
    from uuid import uuid4
    from mt5_extracao.api import simulation
    page, ctx = chrome_plus
    page.click("Boleta de simulação")
    page.click("Experts simulados da carteira")
    page.click("Registrar Expert fictício")
    page.click("Iniciar roteiro")
    page.click("Confirmar")
    page.click("Simular recibo do Expert")
    page.click("Reservar pelo Expert")
    page.click("Confirmar")
    page.click("Simular aceite")
    page.click("Simular execução")
    page.text("reservado 0 · exposição 12")
    page.click("Reservar na simulação")
    page.text("reservado 12 · exposição 12")
    control = str(uuid4())

    def offline():
        # A API acabou de encerrar e o documento já foi descarregado.
        # Só se registra o bloqueio no diário do simulador, sem conexão externa.
        prior = simulation.run(ctx.config_path)
        halt = dict(action="halt", request_id=control, expected_seq=prior["seq"], scope=prior["scope"])
        halted = simulation.run(ctx.config_path, halt)
        assert halted["halted"] and halted["deployments"][0]["state"] == "TRAVADO"
        assert halted["reserved"] == halted["exposure"] == 12
        assert halted["deals"] == prior["deals"] and halted["intents"] == prior["intents"]
        assert simulation.run(ctx.config_path, halt) == halted

    page.restart_api(during_outage=offline)
    page.click("Boleta de simulação")
    page.text("Entradas bloqueadas")
    page.text("reservado 12 · exposição 12")
    page.click("Experts simulados da carteira")
    page.text("SIM Controle 101 · TRAVADO")
    assert page.js("""[...document.querySelectorAll("button")].some(
      b => b.innerText === "Reservar na simulação" && b.disabled)""")
    page.click("Cancelar pendências da carteira")
    page.click("Confirmar na carteira simulada")
    page.text("reservado 0 · exposição 12")
    page.click("Encerrar posições da carteira")
    page.click("Confirmar na carteira simulada")
    page.text("reservado 0 · exposição 0")
    page.click("Pedir parada")
    page.click("Simular recibo do Expert")
    page.text("SIM Controle 101 · PARADO")
    page.capture("parada-independente")
    page.click("Abrir dossiê desta revisão")
    page.text("Realizado -2,00")
    final = simulation.run(ctx.config_path)
    assert sum(event["command"]["request_id"] == control for event in final["events"]) == 1
    assert final["halted"] and final["balance"] == 9998 and len(final["deals"]) == 2
    assert all(deal["magic"] == 101 for deal in final["deals"])
    assert not page.errors


@pytest.mark.parametrize("newer", [False, True])
def test_pending_socket_event_reads_only_revisions_missing_from_post(chrome_plus, newer):
    from mt5_extracao.api import simulation
    page, ctx = chrome_plus
    page.click("Boleta de simulação")
    page.text("Comissão de ida e volta")
    page.js("""(() => {
      window.traceQA = {reads: 0, events: [], posted: false};
      const t = window.traceQA;
      const url = performance.getEntriesByType("resource").find(r => r.name.endsWith("/ws.js")).name;
      import(url).then(ws => {
        ws.subscribe("intents:simulacao", m => {
          if (m.type === "event") t.events.push(m.seq);
        });
        const normal = window.fetch;
        window.fetch = async (path, args) => {
          if (path !== "/api/simulation") return normal(path, args);
          if (args.method === "GET") t.reads++;
          const response = await normal(path, args);
          if (args.method === "POST") await new Promise(finish => {
            t.posted = true; t.release = finish;
          });
          return response;
        };
        t.ready = true;
      });
    })()""")
    wait_for("assinatura antes da reserva", lambda: page.js("traceQA.ready"))
    page.click("Reservar na simulação")
    wait_for("evento antes da resposta", lambda: page.js("traceQA.posted && traceQA.events.includes(1)"))
    assert page.js("!!document.querySelector('.simulation-content[inert]')")
    if newer:
        peer = page.another_tab()
        peer.route("operar")
        peer.click("Boleta de simulação")
        peer.click("Cancelar saldo pendente")
        peer.text("Revisão 2 · Carteira 1 · Saldo cancelado")
        wait_for("segunda revisão recebida", lambda: page.js("traceQA.events.includes(2)"))
    page.js("traceQA.release()")
    page.text("Revisão 2 · Carteira 1 · Saldo cancelado" if newer else "Simular aceite")
    wait_for("resposta estável", lambda: page.js("!!document.querySelector('.simulation-content:not([inert]) form')"))
    assert page.js("traceQA.reads") == int(newer)
    result = simulation.run(ctx.config_path)
    assert result["seq"] == (2 if newer else 1)
    assert result["reserved"] == (0 if newer else 12)
    assert not page.errors


def test_robot_cards_show_only_simulated_history_and_resume_after_navigation(chrome_plus):
    page, _ = chrome_plus
    page.route("robos")
    page.click("Implantações simuladas")
    page.text("Nenhum Expert registrado na simulação")
    page.route("operar")
    page.click("Boleta de simulação")
    page.click("Experts simulados da carteira")
    page.click("Registrar Expert fictício")
    page.text("SIM Controle 101 · PARADO")
    page.click("Iniciar roteiro")
    page.click("Confirmar")
    page.text("SIM Controle 101 · INICIANDO")
    page.click("Simular recibo do Expert")
    page.text("SIM Controle 101 · ATIVO")
    page.click("Reservar pelo Expert")
    page.click("Confirmar")
    page.text("reservado 12 · exposição 0")
    page.click("Simular aceite")
    page.click("Simular execução")
    page.text("reservado 0 · exposição 12")
    page.click("Pedir pausa")
    page.text("SIM Controle 101 · PAUSANDO")
    page.click("Simular recibo do Expert")
    page.text("SIM Controle 101 · PAUSADO")
    page.route("visao-geral")
    page.click("Resumo dos Experts simulados")
    page.text("SIM Controle 101 · PAUSADO")
    page.click("Ver implantações em Robôs")
    page.click("Implantações simuladas")
    page.text("SIM Controle 101 · PAUSADO")
    page.text("Posição 1 · pendente 0 · exposição 12 · reserva 0")
    page.text("Caixa do dia UTC -1,00")
    page.click("Histórico de SIM Controle 101")
    page.text("Recibo simulado · PAUSADO")
    page.text("Negócio 1")
    page.js("""document.querySelector('[aria-label="Painel de SIM Controle 101"]').scrollIntoView({block:"center"})""")
    page.capture("monitor-robot")
    assert not page.js("""document.querySelector('[aria-label="Painel de SIM Controle 101"] button') !== null""")
    peer = page.another_tab()
    peer.route("operar")
    peer.click("Boleta de simulação")
    peer.text("reservado 0 · exposição 12")
    assert peer.js("""(() => {
      const field = [...document.querySelectorAll("main label")].find(
        e => e.innerText.trim() === "Cotação fictícia de SIM")?.querySelector("input");
      if (!field) return false;
      field.value = "105";
      field.dispatchEvent(new Event("input", {bubbles:true}));
      return true;
    })()""")
    peer.click("Marcar posições abertas")
    peer.text("reservado 0 · exposição 0")
    page.call("Page.bringToFront")
    page.text("Caixa do dia UTC 3,00")
    page.text("Negócio 2")
    page.text("Posição 0 · pendente 0 · exposição 0 · reserva 0")
    page.text("SIM Controle 101 · PAUSADO")
    page.click("Abrir dossiê desta revisão")
    page.text("Revisão congelada 10")
    assert not peer.errors and not page.errors


def test_sim_robot_decision_has_no_money_effect_before_separate_reservation(chrome_plus):
    from mt5_extracao.api import simulation
    page, ctx = chrome_plus
    page.click("Boleta de simulação")
    page.click("Experts simulados da carteira")
    page.click("Registrar Expert fictício")
    page.text("SIM Controle 101 · PARADO")
    page.click("Avaliar roteiro de SIM")
    page.text("Avaliação bloqueada · PARADO")
    page.click("Iniciar roteiro")
    page.click("Confirmar")
    page.text("SIM Controle 101 · INICIANDO")
    page.click("Simular recibo do Expert")
    page.text("SIM Controle 101 · ATIVO")
    page.click("Avaliar roteiro de SIM")
    page.text("Avaliação elegível · ATIVO")
    page.text("reservado 0 · exposição 0")
    page.click("Reservar pelo Expert")
    page.click("Confirmar")
    page.text("reservado 12 · exposição 0")
    page.click("Simular aceite")
    page.click("Simular execução")
    page.text("reservado 0 · exposição 12")
    page.route("robos")
    page.click("Implantações simuladas")
    page.click("Histórico de SIM Controle 101")
    page.text("Avaliação bloqueada · PARADO")
    page.text("Avaliação elegível · ATIVO")
    page.text("Pedido vinculado à avaliação")
    page.text("Negócio 1")
    page.click("Abrir dossiê desta revisão")
    page.text("Filtrar diário por intenção")
    data = simulation.run(ctx.config_path)
    assert page.js("""(() => {
      const select = document.querySelector('[aria-label="Filtrar diário por intenção"]');
      select.selectedIndex = 1;
      select.dispatchEvent(new Event("change"));
      return select.value;
    })()""") == data["intents"][0]["intent_id"]
    detail = page.js("""document.querySelector('[aria-label="Eventos da intenção"]').innerText""")
    assert data["intents"][0]["decision_id"] in detail
    assert "Avaliação elegível" in detail and "Avaliação bloqueada" not in detail
    assert "robot.reserve" in detail and "Aceite" in detail and "Execução" in detail
    assert not page.errors


def test_expert_calendar_blocks_new_entries_in_visible_simulation(chrome_plus):
    from datetime import datetime, timezone
    from mt5_extracao.api import simulation
    page, ctx = chrome_plus
    page.click("Boleta de simulação")
    page.click("Experts simulados da carteira")
    assert page.js("""(() => {
      const s = document.querySelector('select[aria-label="Roteiro do Expert simulado"]');
      s.value="3"; return s.selectedOptions[0]?.innerText.includes("sexta");
    })()""")
    page.click("Registrar Expert fictício")
    page.text("SIM Controle 101 · PARADO · v3")
    page.text("sexta 22:00 até sábado 02:00 UTC")
    page.click("Iniciar roteiro")
    page.click("Confirmar")
    page.text("SIM Controle 101 · INICIANDO")
    page.click("Simular recibo do Expert")
    page.text("Conferir identidade do roteiro")
    page.text("Simular sinal de vida")
    row = simulation.run(ctx.config_path)["deployments"][0]
    stamp = datetime.fromtimestamp(row["observed_at"]/1000, timezone.utc)
    allowed = stamp.weekday() == 4 and stamp.hour >= 22 or stamp.weekday() == 5 and stamp.hour < 2
    page.text("SIM Controle 101 · " + ("ATIVO" if allowed else "FORA_DA_JANELA"))
    page.text("Dentro da janela" if allowed else "Fora da janela")
    assert page.js("""[...document.querySelectorAll("main button")].find(
        b => b.innerText === "Reservar pelo Expert").disabled""") == (not allowed)
    page.capture("janela-expert-sim")
    assert not page.errors


def test_stop_policy_shows_own_volume_and_waits_for_receipt(chrome_plus):
    from mt5_extracao.api import simulation
    page, ctx = chrome_plus
    page.click("Boleta de simulação")
    page.click("Experts simulados da carteira")
    page.click("Registrar Expert fictício")
    page.click("Iniciar roteiro")
    page.click("Confirmar")
    page.click("Simular recibo do Expert")
    page.click("Reservar pelo Expert")
    page.click("Confirmar")
    page.click("Simular aceite")
    page.click("Simular execução")
    page.text("reservado 0 · exposição 12")
    page.click("Zerar e parar este Expert")
    page.text("Magic 101 · pendente 0 · posição aberta 1 · preço 100")
    page.capture("confirmar-parada-expert")
    page.click("Cancelar")
    assert simulation.run(ctx.config_path)["exposure"] == 12
    page.click("Zerar e parar este Expert")
    page.click("Confirmar")
    page.text("SIM Controle 101 · PARANDO")
    page.text("reservado 0 · exposição 0")
    page.click("Simular recibo do Expert")
    page.text("SIM Controle 101 · PARADO")
    result = simulation.run(ctx.config_path)
    assert len(result["deals"]) == 2 and result["balance"] == 9998 and not page.errors


def test_pause_all_simulated_experts_requires_named_confirmation_and_individual_receipts(chrome_plus):
    from mt5_extracao.api import simulation
    page, ctx = chrome_plus
    page.click("Boleta de simulação")
    page.click("Experts simulados da carteira")
    for magic in (101, 102):
        page.click("Registrar Expert fictício")
        page.text(f"SIM Controle {magic} · PARADO")
        page.click("Iniciar roteiro")
        page.click("Confirmar")
        page.click("Simular recibo do Expert")
        page.text(f"SIM Controle {magic} · ATIVO")
    page.click("Pedir pausa de todos os Experts ativos")
    page.text("Carteira 1 · SIM Controle 101 · v1")
    page.text("Carteira 1 · SIM Controle 102 · v1")
    page.click("Cancelar")
    assert simulation.run(ctx.config_path)["seq"] == 6
    page.click("Pedir pausa de todos os Experts ativos")
    page.click("Confirmar")
    page.text("SIM Controle 102 · PAUSANDO")
    page.click("Simular recibo do Expert")
    page.text("SIM Controle 101 · PAUSADO")
    page.text("SIM Controle 102 · PAUSANDO")
    page.capture("pausa-parcial-experts")
    page.click("Simular recibo do Expert")
    page.text("SIM Controle 102 · PAUSADO")
    state = simulation.run(ctx.config_path)
    assert state["seq"] == 11 and not state["intents"] and not state["deals"] and not page.errors


def test_start_and_reserve_expert_is_one_confirmed_request_without_implicit_fill(chrome_plus):
    from mt5_extracao.api import simulation
    page, ctx = chrome_plus
    page.click("Boleta de simulação")
    page.click("Experts simulados da carteira")
    page.click("Registrar Expert fictício")
    page.text("SIM Controle 101 · PARADO")
    page.click("Iniciar com reserva")
    page.text("Aceite em até 5 segundos")
    page.click("Cancelar")
    assert simulation.run(ctx.config_path)["seq"] == 1
    page.click("Iniciar com reserva")
    page.click("Confirmar")
    page.text("SIM Controle 101 · INICIANDO")
    page.text("reservado 12 · exposição 0")
    assert page.js("[...document.querySelectorAll('button')].find(b=>b.textContent==='Simular aceite').disabled")
    page.click("Simular recibo do Expert")
    page.text("SIM Controle 101 · ATIVO")
    page.click("Simular aceite")
    page.click("Simular execução")
    page.text("reservado 0 · exposição 12")
    current = simulation.run(ctx.config_path)
    assert current["seq"] == 5 and len(current["deals"]) == 1
    assert current["deals"][0]["magic"] == 101
    assert not page.errors


def test_restart_host_preserves_paused_position_across_api_restart_in_browser(chrome_plus):
    from mt5_extracao.api import simulation
    page, ctx = chrome_plus
    page.click("Boleta de simulação")
    page.click("Experts simulados da carteira")
    page.click("Registrar Expert fictício")
    page.click("Iniciar roteiro")
    page.click("Confirmar")
    page.click("Simular recibo do Expert")
    page.click("Reservar pelo Expert")
    page.click("Confirmar")
    page.click("Simular aceite")
    page.click("Simular execução")
    page.text("reservado 0 · exposição 12")
    page.click("Pedir pausa")
    page.click("Simular recibo do Expert")
    page.text("SIM Controle 101 · PAUSADO")
    page.click("Simular reinício do anfitrião")
    page.text("SIM Controle 101 · PAUSADO · v1")
    page.click("Confirmar")
    page.text("SIM Controle 101 · RECONCILIANDO")
    page.restart_api()
    page.click("Boleta de simulação")
    page.click("Experts simulados da carteira")
    page.text("SIM Controle 101 · RECONCILIANDO")
    page.text("reservado 0 · exposição 12")
    page.click("Simular recibo de posse")
    page.text("Magic 101 · posição 1 · pendente 0")
    page.click("Confirmar")
    page.text("SIM Controle 101 · PAUSADO")
    assert not page.js('document.body.innerText.includes("Reservar pelo Expert")')
    state = simulation.run(ctx.config_path)
    assert state["exposure"] == 12 and len(state["deals"]) == 1
    assert state["events"][-1]["command"]["action"] == "robot.restore"
    assert not page.errors


def test_expert_from_lost_confirmation_to_frozen_dossier(chrome_plus):
    from mt5_extracao.api import simulation
    page, ctx = chrome_plus
    page.click("Boleta de simulação")
    page.click("Experts simulados da carteira")
    page.click("Registrar Expert fictício")
    page.text("SIM Controle 101 · PARADO")
    page.click("Iniciar com reserva")
    page.click("Confirmar")
    page.click("Simular recibo do Expert")
    page.click("Simular aceite")
    page.click("Simular perda de confirmação")
    page.text("Execução incerta")
    pending = simulation.run(ctx.config_path)
    assert not pending["deals"] and pending["reserved"] == 12
    uid = pending["intents"][0]["intent_id"]
    page.restart_api()
    page.click("Boleta de simulação")
    page.click("Conferir recibo")
    page.text("reservado 0 · exposição 12")
    page.click("Experts simulados da carteira")
    page.click("Pedir pausa")
    page.click("Simular recibo do Expert")
    page.text("SIM Controle 101 · PAUSADO")
    page.click("Simular reinício do anfitrião")
    page.click("Confirmar")
    page.text("SIM Controle 101 · RECONCILIANDO")
    page.text("Entradas suspensas na conta")
    assert page.js("[...document.querySelectorAll('button')].some(b => b.innerText === 'Reservar na simulação' && b.disabled)")
    page.capture("posse-pendente")
    page.click("Simular recibo de posse")
    page.click("Confirmar")
    page.text("SIM Controle 101 · PAUSADO")
    assert page.js("""(() => {
      const input = document.querySelector('[aria-label="Cotação fictícia de SIM"]');
      input.value = "105";
      input.dispatchEvent(new Event("input", {bubbles: true}));
      return true;
    })()""")
    page.click("Marcar posições abertas")
    page.text("líquido 3,00")
    page.click("Abrir simulação em Performance")
    page.text("Realizado +3,00 · flutuante 0,00")
    page.route("calendario")
    page.click("Calendário da simulação")
    page.text("líquido 3,00")
    page.click("Abrir dossiê desta revisão")
    state = simulation.run(ctx.config_path)
    page.text(f"Revisão congelada {state['seq']}")
    page.text(state["digest"][:12])
    assert [item["intent_id"] for item in state["intents"]] == [uid]
    assert [(d["magic"], d["profit"], d["commission"]) for d in state["deals"]] == [(101, 0, -1), (101, 5, -1)]
    assert state["balance"] == 10003 and state["exposure"] == state["reserved"] == 0
    assert state["deployments"][0]["state"] == "PAUSADO"
    assert page.js("""(() => {
      const select = document.querySelector('[aria-label="Filtrar diário por intenção"]');
      select.selectedIndex = 1;
      select.dispatchEvent(new Event("change"));
      return select.value;
    })()""") == uid
    trace = page.js("""document.querySelector('[aria-label="Eventos da intenção"]').innerText""")
    for label in ("Início com reserva", "Interrupção simulada", "Reinício do anfitrião simulado", "Recibo de posse"):
        assert label in trace
    page.capture("ciclo-conciliado")
    assert not page.errors


def test_sim_emergency_from_another_view_preserves_other_wallet_until_confirmed(chrome_plus):
    from mt5_extracao.api import simulation
    page, ctx = chrome_plus
    page.click("Boleta de simulação")
    page.click("Reservar na simulação")
    page.click("Simular aceite")
    page.click("Simular execução")
    page.text("POSIÇÃO ABERTA 1")
    page.click("Reservar na simulação")
    page.text("reservado 12 · exposição 12")
    wait_for("segunda carteira", lambda: page.js("""(() => {
      const field = document.querySelector('select[aria-label="Carteira simulada"]');
      if (!field || field.closest('[inert]')) return false;
      field.value = '2';
      field.dispatchEvent(new Event('change'));
      return true;
    })()"""))
    page.text("Carteira 2 · reservado 0")
    page.click("Reservar na simulação")
    page.text("Conta simulada · reservado 24 · exposição 12")
    page.route("configuracoes")
    page.click("Emergência SIM")
    page.text("Somente simulação")
    page.text("Nenhuma ação aqui alcança o terminal MT5, DEMO ou REAL")
    page.text("Carteira 2 · pendente 1 · posição 0")
    assert not simulation.run(ctx.config_path)["halted"]
    page.click("Bloquear novas entradas nas duas carteiras de SIM")
    page.text("Bloqueio confirmado nas duas carteiras")
    assert page.js("""[...document.querySelectorAll('dialog button')].some(b =>
        b.innerText === 'Encerrar posições da carteira' && b.disabled)""")
    page.click("Cancelar pendências da carteira")
    page.text("Cancelar apenas o volume pendente")
    page.click("Confirmar na carteira simulada")
    page.text("Carteira 1 · pendente 0 · posição 1")
    page.click("Encerrar posições da carteira")
    page.text("Preço simulado de saída 100,00")
    page.click("Confirmar na carteira simulada")
    page.text("Carteira 1 · pendente 0 · posição 0")
    page.text("Carteira 2 · pendente 1 · posição 0")
    page.capture("emergencia-sim")
    page.click("Fechar emergência")
    wait_for("volta à tela original", lambda: page.js("!document.querySelector('dialog[open]') && location.hash === '#/configuracoes'"))
    page.route("operar")
    page.click("Boleta de simulação")
    page.text("Entradas bloqueadas")
    page.restart_api()
    page.click("Emergência SIM")
    page.text("Bloqueio confirmado nas duas carteiras")
    page.text("Carteira 2 · pendente 1 · posição 0")
    status = simulation.run(ctx.config_path)
    assert status["halted"] and status["exposure"] == 0 and status["reserved"] == 12
    assert status["balance"] == 9998 and len(status["deals"]) == 2
    assert [e["command"]["action"] for e in status["events"]][-5:] == [
        "halt", "cancel", "cancel_scope", "exit", "exit_scope"]
    assert not page.errors


def test_sim_emergency_keeps_uncertain_receipt_blocked_across_tabs(chrome_plus):
    from mt5_extracao.api import simulation
    page, ctx = chrome_plus
    page.click("Boleta de simulação")
    page.click("Reservar na simulação")
    page.click("Simular aceite")
    page.click("Simular perda de confirmação")
    page.text("Execução incerta")
    peer = page.another_tab()
    peer.click("Emergência SIM")
    peer.click("Bloquear novas entradas nas duas carteiras de SIM")
    peer.text("Bloqueio confirmado nas duas carteiras")
    peer.text("Resultado incerto")
    assert peer.js("""[...document.querySelectorAll("dialog[open] button")].filter(b =>
      ["Cancelar pendências da carteira", "Encerrar posições da carteira"].includes(b.innerText) && b.disabled).length""") == 2
    page.call("Page.bringToFront")
    page.text("Entradas bloqueadas")
    page.click("Conferir recibo")
    page.text("POSIÇÃO ABERTA 1")
    peer.call("Page.bringToFront")
    peer.text("Carteira 1 · pendente 0 · posição 1")
    assert not peer.js("document.querySelector('dialog[open]').innerText.includes('Resultado incerto')")
    status = simulation.run(ctx.config_path)
    assert status["halted"] and len(status["deals"]) == 1 and status["exposure"] == 12
    assert not peer.errors and not page.errors


def _open_order_chart(page):
    page.click("Boleta de simulação")
    page.click("Negociar no gráfico SIM")
    page.text("Conferir ordem SIM")


def _chart_input(page, name, value):
    wait_for(name, lambda: page.js("""(() => {
      const input = document.querySelector('.sim-desk [aria-label="' + %s + '"]');
      if (!input || input.disabled || input.closest('[inert]')) return false;
      input.value = %s;
      input.dispatchEvent(new Event('change', {bubbles:true}));
      return input.value === %s;
    })()""" % (json.dumps(name), json.dumps(str(value)), json.dumps(str(value)))))


def _chart_pointer(page, price, label=None):
    box = page.js("""(() => {
      const plot = document.querySelector('.order-plot');
      plot.scrollIntoView({block:'center'});
      const rect = plot.getBoundingClientRect();
      const handle = [...plot.querySelectorAll('button')].find(b => b.innerText.includes(%s));
      const target = handle?.getBoundingClientRect();
      return [rect.x + rect.width * 0.38, rect.y + rect.height * (111 - %d) / 22,
        target ? target.x + target.width / 2 : null, target ? target.y + target.height / 2 : null];
    })()""" % (json.dumps(label or "nenhum"), price))
    x, y, start_x, start_y = box
    if label:
        assert start_x is not None
    page.call("Input.dispatchMouseEvent", type="mousePressed", x=start_x if label else x,
              y=start_y if label else y, button="left", buttons=1, clickCount=1, modifiers=0 if label else 8)
    if label:
        page.call("Input.dispatchMouseEvent", type="mouseMoved", x=start_x, y=y, button="left", buttons=1)
    page.call("Input.dispatchMouseEvent", type="mouseReleased", x=start_x if label else x, y=y,
              button="left", buttons=0, clickCount=1, modifiers=0 if label else 8)


def test_chart_shift_drag_and_protect_reconcile_in_dossier(chrome_plus):
    from mt5_extracao.api import simulation
    page, ctx = chrome_plus
    _open_order_chart(page)
    _chart_pointer(page, 98)
    page.text("Rascunho · compra Limit a 98")
    assert simulation.run(ctx.config_path)["seq"] == 0
    page.click("Conferir ordem SIM")
    page.click("Confirmar")
    page.text("Pendente · 98")
    _chart_pointer(page, 97, "Pendente")
    page.text("Entrada 98 → 97")
    page.js("""document.querySelector('dialog[open] button[value="cancel"]').click()""")
    assert simulation.run(ctx.config_path)["reserved"] == 10
    _chart_pointer(page, 97, "Pendente")
    page.click("Confirmar")
    page.text("Pendente · 97")
    page.capture("grafico-pendente")
    _chart_input(page, "Nova cotação no gráfico", 97)
    page.click("Avançar um tick SIM")
    page.text("Posição 1 · 97")
    _chart_pointer(page, 94, "Posição 1")
    page.click("Confirmar")
    page.text("Stop · 94")
    _chart_pointer(page, 103, "Posição 1")
    page.click("Confirmar")
    page.text("Alvo · 103")
    page.capture("grafico-oco")
    _chart_input(page, "Nova cotação no gráfico", 103)
    page.click("Avançar um tick SIM")
    page.text("líquido 4,00")
    page.click("Abrir simulação em Performance")
    page.text("Realizado +4,00 · flutuante 0,00")
    page.click("Abrir dossiê desta revisão")
    state = simulation.run(ctx.config_path)
    page.text(state["digest"][:12])
    assert [d["price"] for d in state["deals"]] == [97, 103]
    assert state["balance"] == 10004 and not state["exposure"]
    assert not page.errors


def test_chart_stop_limit_resumes_and_cancels_only_own_pending(chrome_plus):
    from mt5_extracao.api import simulation
    page, ctx = chrome_plus
    _open_order_chart(page)
    _chart_input(page, "Lado do gráfico", "venda")
    _chart_input(page, "Ordem do gráfico", "stop_limit")
    _chart_input(page, "Entrada no gráfico", 98)
    _chart_input(page, "Retorno Stop Limit", 99)
    page.click("Conferir ordem SIM")
    page.click("Confirmar")
    page.text("Pendente · 98")
    _chart_input(page, "Nova cotação no gráfico", 96)
    page.click("Avançar um tick SIM")
    page.text("Disparada · 98")
    page.restart_api()
    _open_order_chart(page)
    page.text("Limite · 99")
    _chart_input(page, "Novo volume da pendente", 2)
    page.click("Conferir volume")
    page.text("volume 1 → 2")
    page.click("Confirmar")
    page.text("Novo volume · 2")
    assert simulation.run(ctx.config_path)["intents"][0]["triggered"]
    page.click("Cancelar ordem SIM")
    page.click("Confirmar")
    page.text("reservado 0 · exposição 0")
    state = simulation.run(ctx.config_path)
    assert not state["deals"] and state["intents"][0]["state"] == "CANCELADA"
    assert not page.errors


def test_chart_obsolete_confirmation_after_another_tab_changes_mark(chrome_plus):
    from mt5_extracao.api import simulation
    page, ctx = chrome_plus
    _open_order_chart(page)
    peer = page.another_tab()
    peer.route("operar")
    _open_order_chart(peer)
    page.call("Page.bringToFront")
    page.click("Conferir ordem SIM")
    page.text("Apenas no diário fictício")
    peer.call("Page.bringToFront")
    _chart_input(peer, "Nova cotação no gráfico", 101)
    peer.click("Avançar um tick SIM")
    peer.text("SIM · 101 · carteira 1")
    page.call("Page.bringToFront")
    page.text("SIM · 101 · carteira 1")
    page.click("Confirmar")
    wait_for("diálogo obsoleto retirado", lambda: page.js("!document.querySelector('dialog[open]')"))
    page.click("Conferir ordem SIM")
    page.text("compra 1 · Mercado 101")
    page.click("Confirmar")
    page.text("Posição 1 · 101")
    state = simulation.run(ctx.config_path)
    assert len(state["intents"]) == len(state["deals"]) == 1 and state["balance"] == 9999
    assert not page.errors and not peer.errors


def test_chart_confirm_plan_and_reconcile_partial_cash(chrome_plus):
    from mt5_extracao.api import simulation
    page, ctx = chrome_plus
    _open_order_chart(page)
    _chart_input(page, "Modo de conta SIM", "exchange")
    _chart_input(page, "Volume no gráfico", 2)
    page.click("Planejar parciais")
    page.click("Stop por saída")
    for n, target, stop in ((1, 103, 96), (2, 106, 94)):
        _chart_input(page, f"Preço da saída {n}", target)
        _chart_input(page, f"Stop da saída {n}", stop)
    page.click("Conferir ordem SIM")
    page.text("Saída 2 · volume 1 · stop 94 · alvo 106")
    assert simulation.run(ctx.config_path)["seq"] == 0
    page.click("Confirmar")
    page.text("Exchange · posição da conta · compra 2")
    page.text("Alvo 2 · 106")
    _chart_input(page, "Nova cotação no gráfico", 103)
    page.click("Avançar um tick SIM")
    page.text("Exchange · posição da conta · compra 1")
    assert simulation.run(ctx.config_path)["net_position"]["volume"] == 1
    _chart_input(page, "Nova cotação no gráfico", 94)
    page.click("Avançar um tick SIM")
    page.text("reservado 0 · exposição 0")
    state = simulation.run(ctx.config_path)
    assert state["balance"] == 9993 and state["performance"]["summary"]["net"] == -7
    assert state["net_position"] is None and not page.errors


def test_chart_ladder_and_keyboard_place_then_refuse_crossing(chrome_plus):
    from mt5_extracao.api import simulation
    page, ctx = chrome_plus
    _open_order_chart(page)
    page.click("Escada de preços SIM")
    page.js("""document.querySelector('[aria-label="Vender no nível 103"]').click()""")
    page.text("Rascunho · venda Limit a 103")
    page.click("Conferir ordem SIM")
    page.click("Confirmar")
    page.text("Pendente · 103")
    snapshot = simulation.run(ctx.config_path)
    page.call("Page.bringToFront")
    wait_for("foco no nível da pendente", lambda: page.js("""(() => {
        const button = document.querySelector('button[aria-label="Pendente · 103"]');
        if (!button || button.disabled || button.closest("[inert]")) return false;
        button.focus();
        return document.activeElement === button;
    })()"""))
    for event in ("keyDown", "keyUp"):
        page.call("Input.dispatchKeyEvent", type=event, code="Enter", key="Enter", windowsVirtualKeyCode=13)
    _chart_input(page, "Novo preço do nível", 99)
    page.click("Conferir alteração")
    page.text("Limite já negociável")
    page.text("Pendente · 103")
    assert simulation.run(ctx.config_path) == snapshot
    _chart_input(page, "Novo preço do nível", 102)
    page.click("Conferir alteração")
    page.click("Confirmar")
    page.text("Pendente · 102")
    assert simulation.run(ctx.config_path)["reserved"] == 10
    assert not page.errors


def _desk_input(page, label, value):
    wait_for(label, lambda: page.js("""(() => {
      const el = document.querySelector('.market-desk [aria-label="' + %s + '"]');
      if (!el || el.disabled || el.closest("fieldset:disabled")) return false;
      el.value = %s;
      el.dispatchEvent(new Event('input', {bubbles:true}));
      el.dispatchEvent(new Event('change', {bubbles:true}));
      return el.value === %s;
    })()""" % (json.dumps(label), json.dumps(str(value)), json.dumps(str(value)))))


def _open_market(page, ctx, data):
    assert ctx.db.save_ohlcv_data("EURUSD", "1 minuto", data)
    assert ctx.inventory(fresh=True)["items"]
    page.route("performance")
    page.text("Performance")
    page.route("operar")
    page.click("Simular neste gráfico")
    page.text("Reprodução · ")
    page.text("faltam 30")


def test_market_chart_grid_preset_partial_and_reload(chrome_plus, tmp_path):
    from tests.test_mt5_plus_chart_trading import _replay_context
    from mt5_extracao.api import simulation
    page, ctx = chrome_plus
    folder = tmp_path / "fixture"
    folder.mkdir()
    source = _replay_context(folder)
    _open_market(page, ctx, source.db.load_ohlcv("EURUSD", "1 minuto"))
    page.click("Gradiente harmônico")
    _desk_input(page, "Intervalos harmônicos", "three")
    page.text("Faixa insuficiente")
    assert page.js("document.querySelector('.market-actions > .primary').disabled")
    _desk_input(page, "Intervalos harmônicos", "off")
    assert not page.js("document.querySelector('.market-actions > .primary').disabled")
    page.click("Gradiente harmônico")
    page.click("Pré-configurar saídas")
    _desk_input(page, "Alvo em ticks", 10)
    _desk_input(page, "Nome da saída", "Controle")
    page.click("Salvar saída")
    page.text("Pré-configuração salva no diário SIM · v1")
    _desk_input(page, "Alvo em ticks", 14)
    page.click("Salvar saída")
    page.text("Pré-configuração salva no diário SIM · v2")
    _desk_input(page, "Pré-configurações salvas", 0)
    page.click("Grades · pesquisa")
    _desk_input(page, "Grade de pesquisa", "gradiente_dinamico")
    page.click("Conferir no gráfico")
    page.text("Risco conjunto estimado 24")
    page.text("Saída Controle · v1")
    assert page.js("""document.querySelectorAll('.market-handle[data-stage="preview"]').length === 9 &&
        !document.querySelector('.market-order') &&
        [...document.querySelectorAll('.market-desk button')].some(b => b.textContent === 'Próximo fechamento' && b.disabled)""")
    page.text("1.0910")
    page.click("Confirmar")
    page.text("Posição 1")
    wait_for("grade confirmada no painel de preço", lambda: page.js(
        """document.querySelectorAll('.market-order').length === 3 &&
        document.querySelectorAll('.operate-chart-frame .market-handle[data-stage="confirmed"]').length === 9"""))
    page.capture("grade-atr")
    page.click("Próximo fechamento")
    page.text("faltam 29")
    page.click("Próximo fechamento")
    page.text("faltam 28")
    wait_for("três entradas", lambda: page.js(
        "document.querySelectorAll('.market-order').length===3 && !document.querySelector('.market-order')?.parentNode.innerText.includes('Pendente')"))
    page.click("Próximo fechamento")
    page.text("realizado 30 · flutuante 0 · risco 0")
    page.call("Page.reload", ignoreCache=True)
    page.click("Simular neste gráfico")
    page.text("realizado 30 · flutuante 0 · risco 0")
    page.click("Recibos e negócios SIM")
    page.text("Saída Controle · v1")
    page.click("Pré-configurar saídas")
    _desk_input(page, "Pré-configurações salvas", 1)
    assert page.js("""document.querySelector('[aria-label="Alvo em ticks"]').value""") == "14"
    assert not simulation.run(ctx.config_path)["events"] and not page.errors


def test_market_chart_sampled_terminal_slippage_and_disconnect(chrome_plus):
    from types import SimpleNamespace
    from tests.fakes import FakeMT5
    from mt5_extracao.api.terminal import TerminalGateway

    class Feed(FakeMT5):
        bid, ask, offline = 12000, 12002, False

        def symbol_info(self, symbol):
            return SimpleNamespace(name=symbol, custom=False, visible=True, trade_tick_size=.01, digits=2,
                                   description="Teste", path="QA")

        def copy_rates_from_pos(self, symbol, timeframe, start_pos, count):
            minute = int(time.time()) // 60 * 60
            rows = self._rates(range(minute - 60 * (count - 1), minute + 1, 60))
            for field in ("open", "close", "low", "high"):
                rows[field] = self.bid / 100
            return rows

        def symbol_info_tick(self, symbol):
            if self.offline:
                return None
            return SimpleNamespace(bid=self.bid / 100, ask=self.ask / 100, time_msc=int(time.time() * 1000))

    page, ctx = chrome_plus
    feed = Feed(symbols=("QA",))
    ctx.gateway = TerminalGateway(ctx.config_path, provider=lambda: feed, cache_seconds=0)
    page.route("performance")
    page.text("Performance")
    page.route("operar")
    page.click("Simular neste gráfico")
    page.text("Terminal · Bid 120.00 / Ask 120.02")
    page.text("No tick ·")
    page.click("Tempo e % da vela")
    assert page.js("document.querySelector('.candle-clock').hidden")
    page.click("Tempo e % da vela")
    page.click("Conferir no gráfico")
    page.text("Simular entrada")
    page.click("Confirmar")
    page.text("Posição 1")
    page.text("realizado -1 · flutuante -2")
    feed.bid, feed.ask = 12015, 12017
    page.text("realizado 11 · flutuante 0")
    feed.offline = True
    page.text("Simulação suspensa")
    assert page.js("document.querySelector('.market-actions').disabled")
    feed.offline = False
    page.click("Reler mercado SIM")
    page.text("Terminal · Bid 120.15 / Ask 120.17")
    assert not page.errors


def test_ultra_receipt_select_seek_and_reject(chrome_plus, tmp_path):
    from tests.test_mt5_plus_ultra_replay import example
    page, ctx = chrome_plus
    page.click("Ultra · Reproduzir carteira")
    node = page.call("DOM.getDocument")["root"]["nodeId"]
    field = page.call("DOM.querySelector", nodeId=node, selector=".ultra-history input[type=file]")["nodeId"]
    data = example()
    valid = tmp_path / "receipt.json"
    valid.write_text(json.dumps(data))
    page.call("DOM.setFileInputFiles", nodeId=field, files=[str(valid)])
    page.text(data["preset_sha256"][:12])
    page.click("Ver simultaneidade máxima")
    page.text("2 / 5")
    assert page.js("document.querySelectorAll('.ultra-lanes .holding').length") == 2
    page.click("Conferir encerramento")
    page.text("5 / 5")
    assert not page.js("document.querySelector('.ultra-lanes .holding') !== null")
    data["comparison"]["deals"].pop()
    invalid = tmp_path / "incomplete.json"
    invalid.write_text(json.dumps(data))
    page.call("DOM.setFileInputFiles", nodeId=field, files=[str(invalid)])
    page.text("Recibo Ultra incompatível")
    assert not page.js("document.querySelector('.ultra-lanes') !== null")
    assert not page.errors


def test_harmonic_cash_on_chart_resume_and_liquidate(chrome_plus, tmp_path):
    from tests.test_mt5_plus_gradients import tape
    page, _ = chrome_plus
    page.click("Harmônico à vista")
    node = page.call("DOM.getDocument")["root"]["nodeId"]
    field = page.call("DOM.querySelector", nodeId=node, selector=".harmonic-replay input[type=file]")["nodeId"]
    archive = tmp_path / "synthetic.zip"
    archive.write_bytes(base64.b64decode(tape()))
    page.call("DOM.setFileInputFiles", nodeId=field, files=[str(archive)])
    page.click("Abrir fita")
    page.text("1 / 5")
    page.js("""document.querySelector('[aria-label="Piso em reais"]').value="40.88" """)
    page.click("Armar grade SIM")
    page.click("Confirmar")
    page.text("Pendentes 200")
    page.click("Reproduzir até execução")
    page.text("Compra SIM 100")
    page.call("Page.reload", ignoreCache=True)
    page.click("Harmônico à vista")
    page.click("Retomar sessão")
    page.text("100 ações")
    page.click("Cancelar e liquidar SIM")
    page.click("Confirmar")
    page.text("Venda SIM aguardando volume")
    page.click("Próximo negócio")
    page.text("Estoque zerado")
    assert page.js("document.querySelectorAll('.cash-log > div').length") == 2
    assert not page.errors


def test_cash_live_chart_uses_confirmed_last_not_bid(chrome_plus):
    from types import SimpleNamespace
    from tests.fakes import FakeMT5
    from mt5_extracao.api.terminal import TerminalGateway

    class Tape(FakeMT5):
        price, flags = 4100, 8

        def symbol_info(self, symbol):
            return SimpleNamespace(name=symbol, visible=True, custom=False, digits=2, trade_tick_size=.01,
                                   currency_profit="BRL", exchange="B3", volume_min=100, volume_step=100,
                                   trade_contract_size=1, path="QA", description="Sintético")

        def symbol_info_tick(self, symbol):
            return SimpleNamespace(time_msc=self.stamp, flags=self.flags, volume_real=100, last=self.price/100,
                                   bid=(self.price-1)/100, ask=(self.price+1)/100)

        def copy_rates_from_pos(self, symbol, timeframe, start_pos, count):
            t = self.stamp // 60000 * 60
            rows = self._rates(range(t - 60 * (count - 1), t + 1, 60))
            for field in ("open", "close", "low", "high"):
                rows[field] = self.price/100
            return rows

    page, ctx = chrome_plus
    tape = Tape(symbols=("PETR4",))
    tape.stamp = int(time.time()*1000)
    ctx.gateway = TerminalGateway(ctx.config_path, provider=lambda: tape, cache_seconds=0)
    page.route("performance")
    page.text("Performance")
    page.route("operar")
    page.click("Simular neste gráfico")
    page.text("Terminal · Bid")
    page.click("Harmônico · ação B3")
    page.text("Último negócio amostrado")
    _desk_input(page, "Piso em centavos", 4088)
    page.click("Armar harmônico SIM")
    page.click("Confirmar")
    page.text("pendentes 200")
    tape.price, tape.flags, tape.stamp = 4095, 2, int(time.time()*1000)
    page.text("Bid 40.94")
    assert "Compra SIM 100" not in page.js("document.querySelector('.market-desk').innerText")
    tape.flags, tape.stamp = 8, int(time.time()*1000)
    page.text("Compra SIM 100")
    page.text("Estoque 100")
    tape.price, tape.stamp = 4101, int(time.time()*1000)
    page.text("Venda SIM 100")
    page.text("Estoque 0")
    assert not page.errors


def test_terminal_chart_all_periods_by_name_and_keyboard(chrome_plus):
    from tests.fakes import FakeMT5
    from mt5_extracao.timeframes import Timeframe

    class Periods(FakeMT5):
        def copy_rates_from_pos(self, symbol, timeframe, start_pos, count):
            self.last_period = timeframe
            self.last_count = count
            return self._rates(range(1700000000, 1700000000 + count * 60, 60))

    page, ctx = chrome_plus
    feed = Periods(symbols=("QA",))
    ctx.gateway = TerminalGateway(ctx.config_path, provider=lambda: feed, cache_seconds=0)
    page.route("performance")
    page.text("Performance")
    page.route("operar")
    page.text("QA · M5 ·")
    assert page.js("""[...document.querySelector('[aria-label="Timeframe"]').options].map(o => o.value)""") == [
        tf.name for tf in Timeframe]
    for tf in Timeframe:
        page.js("""(() => {
          const box = document.querySelector('.chart-box');
          for (const key of [...'%s', 'Enter']) box.dispatchEvent(new KeyboardEvent('keydown', {key}));
        })()""" % tf.name)
        page.text(f"QA · {tf.name} ·")
        assert feed.last_period == tf.mt5
        if tf.name in ("W1", "MN1"):
            page.text("janela SIM parcial")
            assert feed.last_count == 180
            page.click("Solicitar 1000 barras")
            page.text(f"QA · {tf.name} · Terminal · 1.000 de 1.000 barras")
            assert feed.last_count == 1000
        assert page.js(f"""!!document.querySelector('[data-loaded="QA|{tf.name}"] canvas')""")
    assert not page.errors


def test_ultra_audit_keeps_alternative_and_rejects_stale_file(chrome_plus, tmp_path):
    from tests.test_mt5_plus_ultra_audit import report, seal
    page, _ = chrome_plus
    page.route("laboratorio")
    page.click("Validar e comparar")
    page.click("Ultra · Conferir")
    root = page.call("DOM.getDocument")["root"]["nodeId"]
    field = page.call("DOM.querySelector", nodeId=root, selector=".ultra-review input[type=file]")["nodeId"]
    data = seal(report())
    for name in ["valid", "invalid"]:
        path = tmp_path / (name + ".json")
        path.write_text(json.dumps(data))
        page.call("DOM.setFileInputFiles", nodeId=field, files=[str(path)])
        if name == "valid":
            page.text("alternativa")
            page.js("""const f=document.querySelector('.ultra-review select[aria-label="Critério da carteira"]');
                f.value='alternativa'; f.dispatchEvent(new Event("change"))""")
            page.click("robot · M1")
            page.text("execução small")
            data["planned"] = 7
    page.text("Confira a assinatura")
    assert not page.js("!!document.querySelector('.ultra-review table')")


def test_ultra_audit_receipt_position_summary(chrome_plus, tmp_path):
    from tests.test_mt5_plus_ultra_replay import example
    page, _ = chrome_plus
    page.click("Ultra · Reproduzir carteira")
    root = page.call("DOM.getDocument")["root"]["nodeId"]
    field = page.call("DOM.querySelector", nodeId=root, selector=".ultra-history input[type=file]")["nodeId"]
    path = tmp_path / "test.json"
    path.write_text(json.dumps(example()))
    page.call("DOM.setFileInputFiles", nodeId=field, files=[str(path)])
    page.click("Conferir módulos")
    page.text("Sem perdas")
    page.text("Sem prova completa")
    assert page.js("!!document.querySelector('.ultra-history button[disabled]')")


def test_monitor_across_views_with_partial_and_recovered_rows(chrome_plus):
    from mt5_extracao.backtest_progress import current
    from types import SimpleNamespace
    page, ctx = chrome_plus
    page.route("backtests")
    a, b, c = [("Teste", "EURUSD", tf) for tf in ("M1", "M5", "M15")]
    watch = ctx.backtest_monitor.add("Campanha", [a, b, c])
    watch.finish(a, {"metrics": {"trades": 1, "net_profit": 3, "initial_equity": 100, "win_rate": 1,
                                 "profit_factor_status": "no_losses"}}, reused=True)
    with watch.track(b):
        current().begin(100, 200)
        current().opened(2)
        current().closed(SimpleNamespace(pnl=-5, exit_time="2026-01-01 10:00:00"))
        current().advance(50)
        page.text("1 em curso · 1 na fila")
        page.click("Backtests ▾")
        page.text("Sem perdas")
        page.text("25%")
        page.text("2026-01-01 10:00")
        assert page.js("document.querySelectorAll('#bt-details tbody tr').length") == 3
        page.route("laboratorio")
        current().advance(130)
        page.text("65%")
        page.click("Recolher ao terminar")
    watch.finish(b, None)
    watch.end()
    page.text("Interrompidos 1")
    assert page.js("document.querySelector('#bt-details').hidden")
    page.click("Backtests ▾")
    page.text("falhou")
    page.text("interrompido")
    page.js("document.querySelector('#backtest-monitor [aria-label=\"Dispensar monitor\"]').click()")
    assert page.js("document.querySelector('#backtest-monitor').hidden")


def test_ultra_portfolio_monitor_reconciles_same_campaign(chrome_plus, tmp_path):
    from tests.test_mt5_plus_ultra_audit import portfolio_fixture, seal
    page, _ = chrome_plus
    page.route("laboratorio")
    page.click("Validar e comparar")
    page.click("Ultra · Conferir")
    src, extra = portfolio_fixture()
    path = tmp_path / "books.json"
    path.write_text(json.dumps(dict(campaign=seal(src), comparison=seal(extra))))
    root = page.call("DOM.getDocument")["root"]["nodeId"]
    field = page.call("DOM.querySelector", nodeId=root, selector=".ultra-review input[type=file]")["nodeId"]
    page.call("DOM.setFileInputFiles", nodeId=field, files=[str(path)])
    page.click("Capital compartilhado")
    page.text("EFEITO DE INCLUIR AS ALTERNATIVAS")
    page.text("PILAR OPERACIONAL · OCORRÊNCIAS")
    assert page.js("document.querySelectorAll('.ultra-books table').length") == 3
    assert page.js("document.querySelectorAll('.ultra-books table')[1].tBodies[0].rows.length") == 2
    assert page.js("document.querySelectorAll('.ultra-books table')[2].tBodies[0].rows[0].cells[5].innerText") == "3"


def test_monitor_scoped_and_global_controls(chrome_plus):
    page, ctx = chrome_plus
    page.route("backtests")
    keys = [("Teste", "EURUSD", "H1"), ("Teste", "GBPUSD", "M5")]
    watch = ctx.backtest_monitor.add("Lote", keys)
    page.click("Backtests ▾")
    page.text("Teste · EURUSD · H1")
    page.js("document.querySelector('.bt-scroll button[title^=Pausar]').click()")
    page.text("Pausas 1")
    assert ctx.backtest_monitor.snapshot()["rows"][0]["paused"]
    assert not ctx.backtest_monitor.snapshot()["rows"][1]["paused"]
    page.click("Pausar")
    page.text("Pausas 2")
    page.click("Retomar")
    wait_for("retomada", lambda: ctx.backtest_monitor.snapshot()["paused"] == 0)
    page.click("Parar")
    page.click("Cancelar")
    assert ctx.backtest_monitor.snapshot()["controllable"] == 2
    page.click("Parar")
    page.click("Confirmar")
    wait_for("parada", lambda: ctx.backtest_monitor.snapshot()["controllable"] == 0)
    watch.end()
    page.text("Interrompidos 2")


@pytest.mark.parametrize("chrome_plus", ["serie_sintetica_utc"], indirect=True)
def test_individual_backtest_disconnect_and_reopen(chrome_plus, monkeypatch):
    """O cálculo local termina sem rede. A tela consulta o mesmo resultado sem reenviar."""
    from mt5_extracao import timeframes
    from mt5_extracao.api.individual import history, read
    from mt5_extracao.strategies import backtester
    from tests.test_mt5_plus_studies import _bars

    page, ctx = chrome_plus
    engine = backtester.run_backtest
    release = threading.Event()
    calls = []

    def controlled(*args, **kwargs):
        calls.append(1)
        assert release.wait(30)
        return engine(*args, **kwargs)

    def network(offline):
        page.call("Network.emulateNetworkConditions", offline=offline, latency=0,
                  downloadThroughput=-1, uploadThroughput=-1)

    monkeypatch.setattr(backtester, "run_backtest", controlled)
    ctx.db.save_ohlcv_data("X", timeframes.parse("M5").label, _bars(800))
    ctx.db.save_symbol_spec("X", dict(point=.01, digits=2, tick_size=.01, tick_value=1., volume_min=1.,
                                      volume_step=1., volume_max=100., contract_size=100., spread=1.,
                                      currency_profit="BRL"), source="synthetic_test")
    page.route("backtests")
    page.text("Rodar backtest")
    page.js("""const strategy = document.querySelector('select[aria-label="Estratégia"]');
        strategy.value = 'ema_atr'; strategy.dispatchEvent(new Event('change'))""")
    page.call("Network.enable")
    try:
        page.click("Rodar backtest")
        wait_for("cálculo iniciado", lambda: len(calls) == 1)
        page.text("Em execução")
        network(True)
        page.text("Desatualizado")
        release.set()
        saved, = wait_for("resultado persistido sem rede", lambda: history(ctx.db)["items"])
        before = read(ctx.db, saved["id"])
        assert before["bars"] == 800 and before["strategy"] == "ema_atr"
    finally:
        release.set()
        network(False)
    page.text("Baixar operações (CSV)")
    page.text("Abrir resultado")
    page.call("Page.reload", ignoreCache=True)
    page.route("backtests")
    page.click("Abrir resultado")
    page.text("Baixar operações (CSV)")
    page.text(saved["id"])
    assert history(ctx.db)["items"] == [saved]
    assert read(ctx.db, saved["id"]) == before and calls == [1]
    assert not page.errors
