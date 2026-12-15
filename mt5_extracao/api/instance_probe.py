"""Leitura pontual de uma instância previamente cadastrada. Não abre uma sessão MT5."""
from datetime import datetime, timezone
import multiprocessing
import os
from pathlib import Path, PureWindowsPath
import tempfile

import psutil

from mt5_extracao.bootstrap import paths
from mt5_extracao.collector.equity import identity
from . import instances
from .terminal import TerminalGateway


def _owner(row):
    """A porta sozinha não prova qual prefixo Wine fornece a leitura."""
    prefix = row["wine_prefix"]
    port = row["bridge"]["port"]
    if not prefix or not port or paths.is_windows():
        return None
    for process in psutil.process_iter():
        try:
            if process.uids().real != os.getuid():
                continue
            args = process.cmdline()
            if not any(PureWindowsPath(a).name == "mt5_bridge_server.py" for a in args):
                continue
            if not any(args[i:i+2] == ["--port", str(port)] for i in range(len(args))):
                continue
            if paths.terminal_owner(process, wine_prefix=prefix) != paths.OURS:
                continue
            actual = process.environ().get("WINEPREFIX")
            if not actual or Path(actual).resolve() != Path(prefix):
                continue
            connections = getattr(process, "net_connections", None) or process.connections
            if any(c.status == psutil.CONN_LISTEN and c.laddr.ip == "127.0.0.1" and c.laddr.port == port
                   for c in connections(kind="tcp")):
                return process.pid, process.create_time()
        except (psutil.Error, OSError, ValueError, RuntimeError):
            continue
    return None


def _snapshot(gateway, expected):
    status = gateway.status_for_directory(expected)
    account = status.get("account") or {}
    scope = identity(account)
    terminal = status["terminal"]
    if account["trade_mode"] not in ("DEMO", "REAL") or account["margin_mode"] not in ("hedging", "exchange", "netting"):
        raise ValueError
    return dict(login=scope["login"], server=scope["server"], currency=scope["currency"],
                trade_mode=account["trade_mode"], margin_mode=account["margin_mode"],
                build=terminal["build"], company=account.get("company"))


def _probe(channel, row, config, source):
    try:
        expected = paths.linux_to_wine_path(Path(row["terminal_path"]), Path(row["wine_prefix"]))
        owner = _owner(row) if not source else None
        if not source and not owner:
            channel.send({"available": False, "message": "Ponte local e prefixo não confirmados para esta porta."})
            return
        if source is not None:
            backend = source(row)
            gateway = TerminalGateway(config, provider=lambda: backend)
        else:
            gateway = TerminalGateway(config)
        first = _snapshot(gateway, expected)
        second = _snapshot(gateway, expected)
        if first != second or (owner and _owner(row) != owner):
            raise ValueError
        channel.send(dict(available=True, checked_at=datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"), **first))
    except Exception:
        channel.send({"available": False, "message": "Terminal, conta ou modo indisponível ou divergente. Confira a instalação."})
    finally:
        channel.close()


def _read(row, source):
    context = multiprocessing.get_context("spawn")
    # Um processo novo para cada consulta. O cache do backend principal nunca é reutilizado.
    work = paths.state_dir() / "tmp"
    if source is not None:
        work = Path(row["wine_prefix"])
    work.mkdir(mode=0o700, parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="mt5p-verificar-", dir=work) as folder:
        config = Path(folder) / "leitura.ini"
        config.write_text("[BRIDGE]\nenabled=true\nhost=127.0.0.1\nport=" + str(row["bridge"]["port"]) + "\n", encoding="utf-8")
        receiver, sender = context.Pipe(duplex=False)
        process = context.Process(target=_probe, args=(sender, row, str(config), source), daemon=True)
        try:
            process.start()
            sender.close()
            if receiver.poll(8):
                return receiver.recv()
        except (OSError, EOFError):
            pass
        finally:
            sender.close()
            receiver.close()
            if process.pid:
                process.join(1)
                if process.is_alive():
                    process.terminate()
                    process.join(1)
                if process.is_alive():
                    process.kill()
                    process.join()
                process.close()
    return {"available": False, "message": "A consulta terminou sem prova de identidade."}


def check(ctx, uid, revision):
    def lookup():
        return next((r for r in instances.registered(ctx.db) if r["id"] == uid), None)

    row = lookup()
    if not row or row["revision"] != revision:
        raise instances.Conflict("O cadastro mudou. Releia as instâncias.")
    source = getattr(ctx, "instance_source", None)
    if not row["wine_prefix"]:
        return dict(available=False, message="Verificação independente no Windows ainda indisponível.")
    if source is None and (type(ctx.gateway) is not TerminalGateway or ctx.gateway._provider is not None):
        return dict(available=False, message="Fonte isolada sem adaptador de teste.")
    try:
        instances._terminal(row["terminal_path"], row["wine_prefix"])
    except (OSError, ValueError):
        return dict(available=False, message="Instalação não localizada. Confira o cadastro.")
    if not ctx.instance_probes.acquire(blocking=False):
        raise instances.Conflict("Há duas consultas de instalação em andamento. Aguarde a conclusão.")
    try:
        result = _read(row, source)
    finally:
        ctx.instance_probes.release()
    if row != lookup():
        raise instances.Conflict("O cadastro mudou durante a leitura. Releia as instâncias.")
    return dict(result, id=uid, revision=revision)
