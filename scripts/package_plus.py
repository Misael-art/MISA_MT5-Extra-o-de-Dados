"""Gera a prévia instalável do commit atual, sem ler dados da instalação local."""
import argparse
import hashlib
import io
import json
import subprocess
import tarfile
import zipfile
from pathlib import Path, PurePosixPath

ROOT = Path(__file__).resolve().parents[1]
FILES = (
    "LEIA-ME-PLUS.md", "LICENSE", "app.py", "config/config.ini.example",
    "docs/BACKTEST_MULTIEXPERT.md", "instalar-plus.bat", "instalar-plus.sh",
    "install.bat", "install.sh", "requirements.txt", "requirements-optional.txt",
    "run.bat", "run.sh", "scripts/install/linux.sh", "scripts/install/windows.ps1",
    "scripts/mt5-bridge.sh", "scripts/mt5_bridge_server.py",
)
REQUIRED = set(FILES) | {"mt5_extracao/api/__main__.py", "mt5_extracao/api/web/index.html",
                         "mt5_extracao/api/web/js/ultra_grid.js", "mt5_extracao/assets/icon.ico",
                         "mt5_extracao/assets/icon.png"}


def git(*args):
    return subprocess.check_output(["git", *args], cwd=ROOT)


def validate(path):
    name = PurePosixPath(path)
    if (not path or path != name.as_posix() or name.is_absolute() or "\\" in path or ":" in path
            or any(part.startswith(".") for part in name.parts)
            or (path not in FILES and name.parts[0] != "mt5_extracao")
            or name.name.lower() in {"config.ini", "default_symbols.json"}
            or name.suffix.lower() in {".env", ".db", ".sqlite", ".sqlite3", ".log", ".pem",
                                       ".key", ".pfx", ".pyc", ".ex5", ".zip"}):
        raise ValueError(f"Arquivo indevido na prévia: {path}")


def pack(out, revision="HEAD"):
    sha = git("rev-parse", "--verify", "--end-of-options", revision + "^{commit}").decode().strip()
    prefix = "MT5-Plus-previa-" + sha[:12]
    source = git("archive", "--format=tar", sha, "--", *FILES, "mt5_extracao/")
    hashes, seen = {}, set()
    out.mkdir(parents=True, exist_ok=True)
    target = out / (prefix + ".zip")

    def write(path, content, executable=False):
        item = zipfile.ZipInfo(prefix + "/" + path)
        item.create_system = 3
        item.external_attr = (0o100755 if executable else 0o100644) << 16
        archive.writestr(item, content, compress_type=zipfile.ZIP_DEFLATED)

    buffer = io.BytesIO()
    with tarfile.open(fileobj=io.BytesIO(source)) as tree, zipfile.ZipFile(buffer, "w") as archive:
        for entry in tree:
            if entry.isdir():
                continue
            name = entry.name
            validate(name)
            if not entry.isfile() or name.casefold() in seen:
                raise ValueError(f"Link ou nome repetido: {name}")
            seen.add(name.casefold())
            content = tree.extractfile(entry).read()
            if name.endswith((".ps1", ".bat")):
                content = content.replace(b"\r\n", b"\n").replace(b"\n", b"\r\n")
            write(name, content, entry.mode & 0o111)
            hashes[name] = hashlib.sha256(content).hexdigest()
        missing = REQUIRED.difference(hashes)
        if missing:
            raise ValueError(f"Pacote incompleto: {sorted(missing)}")
        manifest = dict(product="MT5 Plus", mode="development_preview", app=sha, files=hashes)
        write("mt5x-release.json", (json.dumps(manifest, sort_keys=True, indent=2) + "\n").encode())
    with zipfile.ZipFile(buffer) as result:
        for name, expected in hashes.items():
            if hashlib.sha256(result.read(prefix + "/" + name)).hexdigest() != expected:
                raise ValueError(f"Falha na verificação: {name}")
    target.write_bytes(buffer.getvalue())
    digest = hashlib.sha256(target.read_bytes()).hexdigest()
    target.with_suffix(".zip.sha256").write_text(f"{digest}  {target.name}\n", encoding="ascii")
    return target


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("destination", type=Path)
    parser.add_argument("--commit", default="HEAD", help="Revisão publicada a empacotar")
    args = parser.parse_args()
    print(pack(args.destination, args.commit))
