"""MT5 sob demanda. Isolamento de tela e sessão, sem canal de negociação."""
from __future__ import annotations

import os
import secrets
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path, PureWindowsPath

from mt5_extracao.bootstrap import paths
from mt5_extracao.robots import mt5_tools

LOCK = threading.Lock()
PRIVATE = "MT5X_PLUS_VIRTUAL"
NO_TRADING = "[Experts]\nEnabled=0\nAllowLiveTrading=0\nAllowDllImport=0\n"


def _wrapper(command, folder):
    if shutil.which("Xvfb") and shutil.which("xvfb-run") and shutil.which("xauth"):
        return ["xvfb-run", "-a", "-s", "-screen 0 1280x800x24 -nolisten tcp", *command]
    if all(shutil.which(name) for name in ("kwin_wayland", "Xwayland", "dbus-run-session")):
        import shlex
        # Uma sessão D-Bus sem ativação de serviços da área de trabalho do usuário.
        bus = folder / "session.conf"
        bus.write_text('<busconfig><type>session</type><listen>unix:tmpdir=/tmp</listen>'
                       '<policy context="default"><allow own="*"/><allow send_destination="*"/>'
                       '<allow receive_sender="*"/></policy></busconfig>', encoding="utf-8")
        return ["dbus-run-session", "--config-file=" + str(bus), "--", "kwin_wayland", "--virtual",
                "--socket", "plus-" + secrets.token_hex(8), "--xwayland", "--width", "1280", "--height", "800",
                "--no-lockscreen", "--no-global-shortcuts", "--no-kactivities",
                "--exit-with-session", shlex.join(command)]
    raise RuntimeError("Tela privada indisponível. Confira Xvfb e xvfb-run ou KWin e Xwayland.")


def _verified(ctx):
    info = ctx.gateway.status(fresh=True)
    return bool(info.get("account") and info.get("terminal") and info["terminal"].get("connected")
                and info["terminal"].get("trade_allowed") is False)


def _initialize(config_file, executable, portable, process):
    from mt5_extracao import mt5_backend
    from .terminal import TerminalGateway
    backend = mt5_backend.get_mt5(config_file)
    if not backend or process.poll() is not None:
        raise RuntimeError("Terminal indisponível.")
    if not backend.initialize(path=executable, portable=portable, timeout=15000):
        raise RuntimeError("IPC do terminal indisponível.")
    gateway = TerminalGateway(config_file, provider=lambda: backend)
    deadline = time.monotonic() + 25
    while process.poll() is None and time.monotonic() < deadline:
        status = gateway.status_for_directory(str(PureWindowsPath(executable).parent))
        if status.get("account") and status.get("terminal", {}).get("trade_allowed") is False:
            return
        time.sleep(.3)
    raise RuntimeError("Confira a sessão do terminal e mantenha AutoTrading desligado.")


def _in_use(bridge):
    # A ponte distingue um PID extinto de um processo ativo ou ilegível.
    return bridge.port_open() or (bridge.pid_file.exists() and bridge._pid_file_alive())


def _linux_worker(root, folder):
    from mt5_extracao.bootstrap.bridge import Bridge
    if not os.environ.get("DISPLAY") or os.environ["DISPLAY"] == os.environ.get("MT5X_ORIGINAL_X"):
        raise RuntimeError("Tela virtual não confirmada.")
    os.environ.pop("WAYLAND_DISPLAY", None)
    os.environ["MT5X_HIDDEN"] = "0"  # a tela desta sessão já é privada
    os.environ[PRIVATE] = "1"
    bridge = Bridge(root)
    cfg = bridge.config
    prefix = mt5_tools.wine_prefix(cfg)
    exe = mt5_tools.install_dir(cfg) / paths.MT5_TERMINAL_EXE
    win_exe = paths.linux_to_wine_path(exe, prefix)
    if not exe.is_file() or not bridge.config.getboolean("BRIDGE", "enabled") or bridge.host != "127.0.0.1":
        raise RuntimeError("Instalação Wine incompatível.")
    env = dict(os.environ, WINEPREFIX=str(prefix), WINEDEBUG="-all")
    process = record = None
    try:
        with mt5_tools.tester_lease(), bridge.locked():
            if mt5_tools.terminal_running(cfg) or _in_use(bridge):
                raise RuntimeError("Instância já ocupada.")
            subprocess.run(["wineboot", "-i"], env=env, check=True, timeout=60)
            bridge.start()
            record = bridge.record()
            if not bridge.owned(record):
                raise RuntimeError("Ponte sem identidade confirmada.")
            ini = folder / "readonly.ini"
            ini.write_text(NO_TRADING, encoding="ascii")
            win_ini = subprocess.run(["winepath", "-w", str(ini)], env=env, capture_output=True,
                                     check=True, text=True, timeout=15).stdout.strip()
            process = subprocess.Popen(["wine", str(exe), "/portable", "/config:" + win_ini],
                                       cwd=exe.parent, env=env)
            # Evitar disputar a partida do terminal com o initialize do adaptador.
            if shutil.which("xdotool"):
                subprocess.run(["xdotool", "search", "--sync", "--onlyvisible", "--class", "terminal64"],
                               env=env, check=True, timeout=20, stdout=subprocess.DEVNULL)
            _initialize(str(root / "config/config.ini"), win_exe, True, process)
            (folder / "ready").touch()
        process.wait()
    finally:
        if process and process.poll() is None:
            process.terminate()
        if record and bridge.owned(record):
            with bridge.locked():
                if bridge.owned(record) and bridge.record() == record:
                    bridge.stop()


def _linux_start(ctx, root):
    from mt5_extracao.bootstrap.bridge import Bridge
    if (root / "config/config.ini").resolve() != Path(ctx.config_path).resolve():
        raise RuntimeError("A configuração da ponte precisa corresponder à instância principal.")
    bridge = Bridge(root)
    if _in_use(bridge):
        raise RuntimeError("Ponte já em uso. A sessão existente foi preservada.")
    with tempfile.TemporaryDirectory(prefix="mt5p-screen-") as d:
        folder = Path(d)
        cmd = _wrapper([sys.executable, "-B", "-m", "mt5_extracao.api.backstage", str(root), d], folder)
        env = dict(os.environ, MT5X_ORIGINAL_X=os.getenv("DISPLAY", ""),
                   XDG_CONFIG_HOME=d, XDG_CACHE_HOME=d, PYTHONPATH=str(paths.PROJECT_ROOT))
        child = subprocess.Popen(cmd, cwd=paths.PROJECT_ROOT, env=env, start_new_session=True,
                                 stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        deadline = time.monotonic() + 110
        while child.poll() is None and time.monotonic() < deadline:
            if (folder / "ready").exists():
                ctx.plus_screen = child
                return
            time.sleep(.2)
        failure = folder / "failure"
        if failure.is_file():
            raise RuntimeError("Tela privada indisponível. " + failure.read_text(encoding="utf-8"))
        raise RuntimeError("Tela privada não confirmada. Confira Wine, a ponte e o login do terminal.")


def _windows_show(process, show):
    import ctypes
    from ctypes import wintypes as wt
    if not process or process.poll() is not None:
        raise RuntimeError("Sem terminal próprio nesta sessão.")
    user = ctypes.windll.user32
    handles = []
    @ctypes.WINFUNCTYPE(wt.BOOL, wt.HWND, wt.LPARAM)
    def each(hwnd, _):
        pid = wt.DWORD()
        user.GetWindowThreadProcessId(wt.HWND(hwnd), ctypes.byref(pid))
        if pid.value == process.pid and user.GetWindowTextLengthW(wt.HWND(hwnd)):
            handles.append(hwnd)
        return True
    user.EnumWindows(each, 0)
    if not handles:
        raise RuntimeError("Janela própria indisponível.")
    for handle in handles:
        if process.poll() is None:
            user.ShowWindow(wt.HWND(handle), 9 if show else 0)


def _windows_start(ctx):
    exe = mt5_tools.install_dir(ctx.config) / paths.MT5_TERMINAL_EXE
    if not exe.is_file():
        raise RuntimeError("Confira a instalação do MT5.")
    with mt5_tools.tester_lease(), tempfile.TemporaryDirectory(prefix="mt5p-") as d:
        if mt5_tools.terminal_running(ctx.config):
            raise RuntimeError("Terminal em uso. Nenhuma janela foi alterada.")
        ini = Path(d) / "readonly.ini"
        ini.write_text(NO_TRADING, encoding="ascii")
        startup = subprocess.STARTUPINFO()
        startup.dwFlags |= subprocess.STARTF_USESHOWWINDOW
        startup.wShowWindow = 0
        process = subprocess.Popen([str(exe), "/config:" + str(ini)], cwd=exe.parent, startupinfo=startup)
        try:
            _initialize(ctx.config_path, str(exe), False, process)
            _windows_show(process, False)
            ctx.plus_screen = process
        except Exception:
            if process.poll() is None:
                process.terminate()
            raise


def _view(ctx, root):
    from mt5_extracao.bootstrap.bridge import Bridge
    bridge = Bridge(root)
    record = bridge.record()
    if not bridge.owned(record):
        raise RuntimeError("Sem tela privada com posse confirmada.")
    data = Path("/proc", str(record["identity"]["pid"]), "environ").read_bytes().split(b"\0")
    env = dict(os.fsdecode(x).split("=", 1) for x in data if b"=" in x)
    display = env.get("DISPLAY", "")
    if env.get(PRIVATE) != "1" or not display.startswith(":") or display == os.getenv("DISPLAY"):
        raise RuntimeError("A ponte não pertence a uma tela privada do Plus.")
    if any(not shutil.which(cmd) for cmd in ("ffmpeg", "ffplay", "xdotool")):
        raise RuntimeError("A visualização requer ffmpeg, ffplay e xdotool.")
    source = dict(os.environ, DISPLAY=display, XAUTHORITY=env.get("XAUTHORITY", ""))
    ids = subprocess.run(["xdotool", "search", "--onlyvisible", "--class", "terminal64"],
                         env=source, capture_output=True, text=True, timeout=5).stdout.split()
    if not ids or not ids[0].isdigit():
        raise RuntimeError("Janela MT5 não localizada na tela privada.")
    reader = subprocess.Popen(["ffmpeg", "-nostdin", "-threads", "1", "-filter_threads", "1", "-f", "x11grab",
                               "-framerate", "5", "-window_id", ids[0], "-i", display, "-pix_fmt", "yuv420p",
                               "-f", "yuv4mpegpipe", "pipe:1"], env=source, stdin=subprocess.DEVNULL,
                              stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    try:
        viewer = subprocess.Popen(["ffplay", "-autoexit", "-probesize", "32", "-analyzeduration", "0", "-threads", "1", "-window_title",
                                   "MT5 · somente visualização", "-i", "pipe:0"], stdin=reader.stdout,
                                  stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    finally:
        reader.stdout.close()
    ctx.plus_viewer = viewer
    def reap():
        viewer.wait()
        if reader.poll() is None:
            reader.terminate()
        reader.wait()
    threading.Thread(target=reap, daemon=True).start()


def control(ctx, action, root=None):
    root = Path(root or paths.PROJECT_ROOT)
    with LOCK:
        if action == "background":
            if not _verified(ctx):
                if ctx.gateway.status(fresh=True).get("terminal"):
                    raise RuntimeError("Terminal ativo sem confirmação de AutoTrading desligado. Sessão preservada.")
                if paths.is_windows():
                    _windows_start(ctx)
                else:
                    _linux_start(ctx, root)
            return {"connected": _verified(ctx), "mode": "Somente leitura · sem mover sessões anteriores"}
        if action not in ("show", "hide"):
            raise ValueError("Modo de janela inválido.")
        if paths.is_windows():
            _windows_show(getattr(ctx, "plus_screen", None), action == "show")
        else:
            viewer = getattr(ctx, "plus_viewer", None)
            if action == "hide":
                if viewer and viewer.poll() is None:
                    viewer.terminate()
            elif not viewer or viewer.poll() is not None:
                _view(ctx, root)
        return {"requested": action}


if __name__ == "__main__":
    work = Path(sys.argv[2])
    try:
        _linux_worker(Path(sys.argv[1]), work)
    except Exception as exc:
        detail = str(exc) if type(exc) is RuntimeError else type(exc).__name__
        (work / "failure").write_text(detail, encoding="utf-8")
        sys.exit(1)
