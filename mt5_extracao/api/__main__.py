"""Launcher do MT5 Plus: sobe a API em 127.0.0.1 e abre o navegador do sistema com a chave da sessão.

    python -m mt5_extracao.api                    # porta livre, abre o navegador
    python -m mt5_extracao.api --no-browser       # imprime o endereço de entrada (contém a chave)
    python -m mt5_extracao.api --idle-exit 900    # encerra após 15 min sem janela aberta

Se já houver um MT5 Plus deste usuário respondendo, o launcher só reabre a janela dele (uma API por usuário).
O estado da sessão fica num arquivo 0600 na pasta de runtime do usuário; a chave nunca vai para o log.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import socket
import sys
import tempfile
import threading
import time
import urllib.request
import webbrowser
from pathlib import Path

log = logging.getLogger("mt5_extracao.api")

def state_path(config: str) -> Path:
    from mt5_extracao.bootstrap import paths
    from mt5_extracao.services import resolve_config_path

    base = os.environ.get("XDG_RUNTIME_DIR") or tempfile.gettempdir()
    installation = os.path.normcase(str(paths.PROJECT_ROOT.resolve()))
    config_path = os.path.normcase(str(Path(resolve_config_path(config)).resolve()))
    key = hashlib.sha256(os.fsencode(installation) + b"\0" + os.fsencode(config_path)).hexdigest()[:20]
    return Path(base) / f"mt5-plus-session-{key}.json"


def _alive(state: dict) -> bool:
    try:
        request = urllib.request.Request(f"http://127.0.0.1:{int(state['port'])}/api/health",
                                         headers={"X-MT5P-Key": state["key"]})
        with urllib.request.urlopen(request, timeout=2) as response:
            return json.load(response).get("product") == "MT5 Plus"
    except Exception:
        return False


def _read_state(path: Path):
    try:
        state = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return state if isinstance(state, dict) else None


def _write_state(path: Path, port: int, key: str):
    handle = tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False)
    candidate = Path(handle.name)
    try:
        with handle:
            json.dump({"port": port, "key": key, "pid": os.getpid()}, handle)
        os.replace(candidate, path)
    finally:
        candidate.unlink(missing_ok=True)


def _clear_state(path: Path):
    state = _read_state(path)
    if state and state.get("pid") == os.getpid():
        try:
            path.unlink()
        except OSError:
            pass


def _open(url: str, browser: bool):
    if browser:
        if not webbrowser.open(url):
            print("Não foi possível abrir o navegador. Abra manualmente:", url)
    else:
        print("MT5 Plus pronto. Abra no navegador (a chave vale só para esta sessão):", url, flush=True)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="mt5-plus", description="MT5 Plus: centro de controle (sem negociação).")
    # run.bat repassa a linha original (%* inclui o seletor mesmo após SHIFT).
    parser.add_argument("--plus", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--config", default=os.path.join("config", "config.ini"))
    parser.add_argument("--port", type=int, default=0, help="porta em 127.0.0.1 (0 = livre)")
    parser.add_argument("--no-browser", action="store_true", help="não abre o navegador; imprime o endereço")
    parser.add_argument("--idle-exit", type=int, default=1800,
                        help="segundos sem janela aberta até encerrar (0 = nunca)")
    parser.add_argument("--new", action="store_true", help="sobe outra API mesmo com uma já respondendo")
    parser.add_argument("--mesa", action="store_true", help="abre Operar ampliado, sem iniciar uma simulação")
    parser.add_argument("--treino-b3", action="store_true", help="abre a demonstração local com WIN e WDO fictícios")
    args = parser.parse_args(argv)
    destination = "&treino=b3" if args.treino_b3 else "&mesa=1" if args.mesa else ""

    from mt5_extracao.logging_setup import setup_logging
    setup_logging(filename="mt5_plus.log", console_level=logging.WARNING)

    session_file = state_path(args.config)
    previous = _read_state(session_file)
    if previous and not args.new and _alive(previous):
        url = f"http://127.0.0.1:{int(previous['port'])}/entrar#k={previous['key']}"
        log.info("MT5 Plus já em execução (pid %s); reabrindo a janela.", previous.get("pid"))
        _open(url + destination, not args.no_browser)
        return 0

    import uvicorn
    from mt5_extracao.api import session as session_mod
    from mt5_extracao.api.context import ApiContext
    from mt5_extracao.api.server import create_app

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind((session_mod.HOST, args.port))
    port = sock.getsockname()[1]
    guard = session_mod.SessionGuard(port=port)
    ctx = ApiContext(args.config)
    holder = {}
    app = create_app(ctx, guard, shutdown=lambda: setattr(holder["server"], "should_exit", True))
    app = session_mod.GuardMiddleware(app, guard, session_mod.content_security_policy(guard.origins()))
    config = uvicorn.Config(app, log_level="warning", access_log=False, lifespan="off", ws="auto")
    server = uvicorn.Server(config)
    holder["server"] = server

    def after_start():
        while not server.started and not server.should_exit:
            time.sleep(0.05)
        if server.should_exit:
            return
        _write_state(session_file, port, guard.key)
        ctx.events.add("sessão", f"API do MT5 Plus em 127.0.0.1:{port} (sem negociação).")
        _open(guard.entry_url() + destination, not args.no_browser)

    def idle_watch():
        while not server.should_exit:
            time.sleep(15)
            idle = app_hub.idle_for()
            if args.idle_exit and idle > args.idle_exit and not sampler.status()["active"]:
                ctx.events.add("sessão", f"Sem janela aberta há {int(idle)} s; encerrando a API.")
                server.should_exit = True

    sampler = app.app.state.sampler
    app_hub = app.app.state.hub
    threading.Thread(target=after_start, daemon=True, name="mt5plus-open").start()
    threading.Thread(target=idle_watch, daemon=True, name="mt5plus-idle").start()
    try:
        server.run(sockets=[sock])
    finally:
        try:
            sampler.close()
        finally:
            _clear_state(session_file)
    return 0


if __name__ == "__main__":
    sys.exit(main())
