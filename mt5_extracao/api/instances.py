"""Cadastro local de terminais. Nunca inicia a ponte ou associa uma conta por suposição."""
import hashlib
import os
from pathlib import Path
import re
import uuid

from sqlalchemy import Column, Integer, MetaData, String, Table, Text, inspect, select

from mt5_extracao.bootstrap import mt5_locator
from mt5_extracao.collector.account_facts import _write_transaction

metadata = MetaData()
entries = Table(
    "_mt5p_instances", metadata,
    Column("id", String(36), primary_key=True),
    Column("revision", Integer, nullable=False),
    Column("name", String(80), nullable=False),
    Column("color", String(7), nullable=False),
    Column("terminal_path", Text, nullable=False),
    Column("terminal_key", String(64), nullable=False, unique=True),
    Column("wine_prefix", Text),
    Column("port", Integer, unique=True),
)


class Conflict(ValueError):
    pass


def _path(raw):
    if not isinstance(raw, str) or not raw or len(raw) > 4096 or any(ord(c) < 32 for c in raw):
        raise ValueError("Caminho local inválido.")
    if raw.startswith(("//", "\\\\")) or not Path(raw).is_absolute():
        raise ValueError("Use um caminho absoluto local.")
    try:
        result = Path(raw).resolve(strict=True)
    except (OSError, RuntimeError, ValueError):
        raise ValueError("Caminho local não encontrado.") from None
    if str(result).startswith(("//", "\\\\")):
        raise ValueError("Use um caminho absoluto local.")
    return result


def _terminal(path, prefix):
    directory = _path(path)
    if directory.name.lower() == "terminal64.exe":
        directory = directory.parent
    if not mt5_locator.has_terminal(directory):
        raise ValueError("Não foi encontrado terminal64.exe na pasta.")
    if mt5_locator.paths.is_windows():
        if prefix:
            raise ValueError("Prefixo Wine não se aplica ao Windows.")
        return str(directory), None
    root = _path(prefix)
    executable = (directory / "terminal64.exe").resolve()
    if not executable.is_relative_to(root / "drive_c"):
        raise ValueError("O terminal não pertence ao prefixo Wine informado.")
    return str(directory), str(root)


def discover():
    rows = []
    for installation in mt5_locator.find_installations():
        try:
            directory, prefix = _terminal(str(installation.directory), str(installation.wine_prefix or ""))
        except (OSError, ValueError):
            continue
        rows.append(dict(terminal_path=directory, wine_prefix=prefix, source=installation.source))
    return dict(items=rows, windows=mt5_locator.paths.is_windows())


def _public(row):
    return dict(id=row["id"], revision=row["revision"], name=row["name"], color=row["color"],
                terminal_path=row["terminal_path"], wine_prefix=row["wine_prefix"],
                bridge=dict(enabled=False, port=row["port"]), login=None, server=None, trade_mode=None,
                margin_mode=None, state="cadastrada", message="Cadastro local sem conexão verificada.")


def registered(db):
    if db is None or not inspect(db.engine).has_table(entries.name):
        return []
    with db.engine.connect() as conn:
        return [_public(row) for row in conn.execute(select(entries).order_by(entries.c.name)).mappings()]


def _key(path):
    return hashlib.sha256(os.path.normcase(path).encode("utf-8")).hexdigest()


def save(ctx, body):
    required = {"name", "terminal_path", "wine_prefix", "color", "port", "confirm"}
    if set(body) not in (required, required | {"id", "revision"}) or body["confirm"] is not True:
        raise ValueError("Confira os campos do cadastro.")
    editing = "id" in body
    if editing and (not isinstance(body["id"], str) or not re.fullmatch(r"[a-f0-9-]{36}", body["id"])
                    or type(body["revision"]) is not int or body["revision"] < 1):
        raise ValueError("Identidade ou revisão inválida.")
    name, color, port = body["name"], body["color"], body["port"]
    if (not isinstance(name, str) or not 1 <= len(name.strip()) <= 80 or any(ord(c) < 32 for c in name)
            or not isinstance(color, str) or not re.fullmatch("#[0-9a-fA-F]{6}", color)):
        raise ValueError("Informe nome e cor válidos.")
    path, prefix = _terminal(body["terminal_path"], body["wine_prefix"])
    if name.strip().casefold() in ("principal", "instância principal", "instância principal (config.ini)"):
        raise Conflict("Nome da instância principal reservado.")
    if prefix:
        configured = ctx.config.get("MT5", "wine_prefix", fallback="")
        if configured and _key(str(Path(configured).expanduser().resolve())) == _key(prefix):
            raise Conflict("Prefixo reservado à instância principal.")
        if type(port) is not int or not 1 <= port <= 65535:
            raise ValueError("Porta da ponte inválida.")
        if port == ctx.config.getint("BRIDGE", "port", fallback=18812):
            raise Conflict("Porta reservada à instância principal.")
    elif port is not None:
        raise ValueError("Não há porta de ponte no modo nativo do Windows.")
    principal = ctx.config.get("MT5", "path", fallback="")
    if principal:
        base = Path(principal).expanduser()
        if base.name.lower() == "terminal64.exe":
            base = base.parent
        if prefix and base.resolve().is_relative_to(Path(prefix) / "drive_c"):
            raise Conflict("Prefixo do terminal principal.")
        if _key(str(base.resolve())) == _key(path):
            raise Conflict("Terminal da instância principal.")
    if ctx.db is None:
        raise Conflict("Base de dados indisponível.")
    engine = ctx.db.engine
    row = dict(id=body["id"] if editing else str(uuid.uuid4()), revision=body.get("revision", 0) + 1,
               name=name.strip(), color=color.lower(), terminal_path=path, terminal_key=_key(path),
               wine_prefix=prefix, port=port)
    with _write_transaction(engine, ("instances",)) as conn:
        metadata.create_all(conn)
        current = None
        for other in conn.execute(select(entries)).mappings():
            if row["id"] == other["id"]:
                current = other
                continue
            if other["name"].casefold() == row["name"].casefold() or other["terminal_key"] == row["terminal_key"]:
                raise Conflict("Nome ou terminal já cadastrado.")
            if prefix and (other["port"] == port or other["wine_prefix"] == prefix):
                raise Conflict("Porta ou prefixo já utilizado por outra instância.")
        if editing:
            if not current or current["revision"] != body["revision"]:
                raise Conflict("Cadastro alterado. Releia as instâncias antes de editar.")
            if row["terminal_key"] != current["terminal_key"] or prefix != current["wine_prefix"]:
                raise Conflict("Outra instalação exige um cadastro separado para preservar o histórico.")
            conn.execute(entries.update().where(entries.c.id == row["id"]).values(**row))
        else:
            conn.execute(entries.insert().values(**row))
    return _public(row)
