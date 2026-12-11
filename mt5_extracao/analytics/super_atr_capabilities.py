"""Leitura de capacidades do Super ATR pelos objetos locais do commit fixado."""
import hashlib
from pathlib import Path
import shutil
import subprocess

from scripts.setup_development import MANIFEST, load_manifest, same_origin

from .super_atr import ADAPTER, HEADER, MAX_BARS, OUTPUTS, _normalized


def _git(root, *args):
    return subprocess.run(
        ["git", "--no-replace-objects", "--no-lazy-fetch", "-C", str(root), *args],
        capture_output=True, check=True, timeout=10,
    ).stdout


def _framework(roots, url):
    for path in roots:
        root = Path(path).expanduser().resolve()
        if not (root / ".git").exists():
            continue
        try:
            canonical = Path(_git(root, "rev-parse", "--show-toplevel").decode().strip())
            origin = _git(root, "remote", "get-url", "origin").decode().strip()
        except subprocess.CalledProcessError:
            continue
        if canonical.resolve() == root and same_origin(origin, url):
            return root
    raise ValueError("Framework HADOUKEN ausente. Confira as bibliotecas do servidor ([ROBOTS] library_dirs).")


def pinned_capabilities(roots, manifest_path=None):
    """Inspeciona os blobs do pin sem depender do HEAD nem executar o adaptador."""
    manifest = Path(manifest_path).expanduser() if manifest_path is not None else MANIFEST
    try:
        spec = load_manifest(manifest)["repositories"]["hadouken"]
    except (OSError, ValueError, KeyError, TypeError):
        raise ValueError("Manifesto da composição do Super ATR indisponível ou inválido.") from None
    commit = spec["commit"]
    try:
        root = _framework(roots, spec["url"])
        if _git(root, "cat-file", "-t", commit).strip() != b"commit":
            raise ValueError(f"A revisão {commit[:12]} precisa identificar um commit do HADOUKEN.")
        hashes = {
            path: hashlib.sha256(_normalized(_git(root, "cat-file", "blob", f"{commit}:{path}"))).hexdigest()
            for path in (HEADER, ADAPTER)
        }
    except FileNotFoundError:
        raise ValueError("Git indisponível para inspecionar o HADOUKEN.") from None
    except (subprocess.SubprocessError, UnicodeError):
        raise ValueError(f"Objetos da revisão {commit[:12]} indisponíveis ou ilegíveis no Git local do HADOUKEN.") from None

    compiler = shutil.which("g++") or shutil.which("clang++")
    version = None
    if compiler:
        try:
            version = subprocess.run(
                [compiler, "--version"], capture_output=True, text=True, check=True, timeout=5,
            ).stdout.partition("\n")[0].strip() or None
        except (OSError, subprocess.SubprocessError, UnicodeError):
            pass
    return dict(
        framework_commit=commit, header_sha256=hashes[HEADER], adapter_sha256=hashes[ADAPTER],
        compiler=version, available=version is not None, qualification="PINNED_HEADER_CPP_ADAPTER",
        synthetic_fixture=False, native_mt5_qualified=False,
        outputs=[dict(feature_id=key, name=name, value_type=kind, unit=unit) for key, name, kind, unit in OUTPUTS.values()],
        initial_side="up", means={"0": "SMA", "1": "EMA seeded by first complete SMA"},
        availability="local_materialization_receipt", max_bars=MAX_BARS,
        notes=[
            "Compilador C++ do ambiente existente necessário; não instala dependências.",
            "Header/adaptador fixados; compilação C++ não certifica MT5, Expert, conta ou desempenho.",
        ],
    )
