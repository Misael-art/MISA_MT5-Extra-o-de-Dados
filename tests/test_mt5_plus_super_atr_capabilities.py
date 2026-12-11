"""A UI lê o pin local mesmo quando o checkout está em outra revisão."""
import json
from pathlib import Path
import shutil
import subprocess

import pytest

pytest.importorskip("fastapi")
from fastapi.testclient import TestClient

from mt5_extracao import cli, sdk
from mt5_extracao.analytics import super_atr, super_atr_capabilities as reader
from mt5_extracao.api import session
from mt5_extracao.api.context import ApiContext
from mt5_extracao.api.server import create_app
from mt5_extracao.api.terminal import TerminalGateway

ORIGIN = "https://github.com/Misael-art/projeto-indicadores-mt5.git"


def _git(path, *args):
    return subprocess.check_output(["git", "-C", str(path), *args], stderr=subprocess.PIPE)


@pytest.fixture
def local_framework(tmp_path, monkeypatch):
    if not shutil.which("git"):
        pytest.skip("Git é necessário para a inspeção da revisão")
    framework = tmp_path / "framework"
    framework.mkdir()
    _git(framework, "init", "--quiet")
    _git(framework, "remote", "add", "origin", ORIGIN)
    _git(framework, "config", "user.name", "QA")
    _git(framework, "config", "user.email", "qa@example.test")
    _git(framework, "config", "commit.gpgSign", "false")
    _git(framework, "config", "core.autocrlf", "false")
    for relative, content in (
        (super_atr.HEADER, b"// Header de teste\r\n"),
        (super_atr.ADAPTER, b"class RealModel:\n    pass\n"),
    ):
        path = framework / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
    _git(framework, "add", "--", super_atr.HEADER, super_atr.ADAPTER)
    _git(framework, "commit", "--quiet", "-m", "Revisão fixada")
    pin = _git(framework, "rev-parse", "HEAD").decode().strip()
    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps({"schema_version": 1, "repositories": {
        name: {"url": ORIGIN, "commit": pin} for name in ("app", "hadouken", "safety")
    }}), encoding="utf-8")
    monkeypatch.setattr(reader, "MANIFEST", manifest)
    real_which = shutil.which

    def without_compilers(name, *args, **kwargs):
        return None if name in ("g++", "clang++") else real_which(name, *args, **kwargs)

    monkeypatch.setattr(shutil, "which", without_compilers)
    return framework, manifest, pin


def _client(tmp_path, library, monkeypatch):
    config = tmp_path / "config.ini"
    database = tmp_path / "qa.sqlite"
    config.write_text(f"[DATABASE]\ntype = sqlite\npath = {database}\n[ROBOTS]\nlibrary_dirs = {library}\n",
                      encoding="utf-8")
    gateway = TerminalGateway(str(config), provider=lambda: None)
    ctx = ApiContext(str(config), gateway=gateway, log_dir=tmp_path)
    monkeypatch.setattr(ApiContext, "db", property(lambda _: pytest.fail("O leitor não abre a base")))
    guard = session.SessionGuard(key="chave", port=18769)
    app = session.GuardMiddleware(create_app(ctx, guard), guard)
    client = TestClient(app, base_url="http://127.0.0.1:18769", headers={session.KEY_HEADER: guard.key})
    return client, config, database


def test_pinned_reader_and_cli_agree_with_clean_checkout_dto(local_framework, tmp_path, capsys, monkeypatch):
    root, manifest, pin = local_framework
    expected = sdk.super_atr_capabilities(root, manifest)
    _git(root, "commit", "--quiet", "--allow-empty", "-m", "HEAD de outra tarefa")
    adapter = root / super_atr.ADAPTER
    dirty = b"raise AssertionError('O adaptador do checkout nao pode ser executado')\n"
    adapter.write_bytes(dirty)
    head, status = _git(root, "rev-parse", "HEAD"), _git(root, "status", "--porcelain")
    assert head.decode().strip() != pin and status
    client, config, database = _client(tmp_path, root, monkeypatch)
    response = client.get("/api/features/super-atr-capabilities")
    assert response.status_code == 200, response.text
    assert response.json() == {"capabilities": expected}
    assert expected["framework_commit"] == pin
    assert expected["available"] is False and expected["compiler"] is None
    assert len(expected["outputs"]) == 4 and not expected["native_mt5_qualified"]
    capsys.readouterr()
    args = ["--config", str(config), "--json", "analytics", "features", "super-atr-capabilities",
            "--framework", str(root), "--composition-manifest", str(manifest), "--pinned-revision"]
    assert cli.main(args) == 0
    assert json.loads(capsys.readouterr().out)["data"] == response.json()
    assert _git(root, "rev-parse", "HEAD") == head and _git(root, "status", "--porcelain") == status
    assert adapter.read_bytes() == dirty and not database.exists()


def test_missing_pin_and_unconfigured_library_explain_unavailability(local_framework, tmp_path, monkeypatch):
    root, manifest, _ = local_framework
    data = json.loads(manifest.read_text(encoding="utf-8"))
    data["repositories"]["hadouken"]["commit"] = "f" * 40
    manifest.write_text(json.dumps(data), encoding="utf-8")
    client, _, database = _client(tmp_path, root, monkeypatch)
    response = client.get("/api/features/super-atr-capabilities")
    assert response.status_code == 400 and "Objetos da revisão ffffffffffff" in response.json()["message"]
    unavailable, _, _ = _client(tmp_path, tmp_path / "missing", monkeypatch)
    response = unavailable.get("/api/features/super-atr-capabilities")
    assert response.status_code == 400 and "Framework HADOUKEN ausente" in response.json()["message"]
    assert not database.exists()
