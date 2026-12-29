"""Prévia portátil, acesso local e coexistência com o aplicativo clássico."""
import io
import json
import tarfile
import zipfile
from pathlib import Path

import pytest

from mt5_extracao.bootstrap import shortcuts
from mt5_extracao.bootstrap.__main__ import main
from scripts import package_plus


def test_plus_shortcuts_are_separate(tmp_path, monkeypatch):
    monkeypatch.setattr(shortcuts.paths, "is_windows", lambda: False)
    monkeypatch.setattr(shortcuts, "desktop_dir", lambda env: tmp_path / "Área de trabalho")
    monkeypatch.setenv("XDG_DATA_HOME", str(tmp_path / "dados"))
    monkeypatch.setattr(shortcuts.subprocess, "run", lambda *args, **kwargs: None)
    root = tmp_path / "Aplicativo de teste"
    assert main(["--root", str(root), "shortcuts"]) == 0
    classic = {p: p.read_bytes() for p in shortcuts.targets()}
    for _ in range(2):
        assert main(["--root", str(root), "shortcuts", "--plus"]) == 0
        files = shortcuts.targets(plus=True)
        assert len(files) == 2
        for file in files:
            assert f'Exec="{root / "run.sh"}" --plus' in file.read_text(encoding="utf-8")
    assert main(["shortcuts", "--plus", "--remove"]) == 0
    assert all(not p.exists() for p in files)
    assert {p: p.read_bytes() for p in shortcuts.targets()} == classic


def test_windows_shortcut_uses_local_plus_and_redirected_desktop(tmp_path, monkeypatch):
    sent = []
    monkeypatch.setattr(shortcuts.paths, "is_windows", lambda: True)
    monkeypatch.setattr(shortcuts.subprocess, "check_output", lambda *a, **k: str(tmp_path / "Área"))
    monkeypatch.setattr(shortcuts.subprocess, "run", lambda *a, **k: sent.append(k["env"]))
    assert main(["--root", str(tmp_path), "shortcuts", "--plus", "--no-menu"]) == 0
    assert len(sent) == 1
    assert Path(sent[0]["MT5X_LNK"]).parent == tmp_path / "Área"
    assert sent[0]["MT5X_TARGET"] == str(tmp_path / "run.bat")
    assert sent[0]["MT5X_ARGS"] == "--plus"


@pytest.mark.parametrize("path", ["config/config.ini", "database/a.db", "mt5_extracao/.env",
                                  "mt5_extracao/../a", "mt5_extracao/backup.sqlite", "/app.py"])
def test_refuse_private_or_unexpected_content(path):
    with pytest.raises(ValueError):
        package_plus.validate(path)


def test_pack_only_committed_files(tmp_path, monkeypatch):
    stream = io.BytesIO()
    with tarfile.open(fileobj=stream, mode="w") as tree:
        for name in sorted(package_plus.REQUIRED):
            item = tarfile.TarInfo(name)
            item.size, item.mode = 2, 0o755 if name.endswith(".sh") else 0o644
            tree.addfile(item, io.BytesIO(b"x\n"))
    monkeypatch.setattr(package_plus, "git", lambda cmd, *args:
                        b"a" * 40 if cmd == "rev-parse" else stream.getvalue())
    target = package_plus.pack(tmp_path)
    root = target.stem + "/"
    with zipfile.ZipFile(target) as z:
        doc = json.loads(z.read(root + "mt5x-release.json"))
        assert doc["app"] == "a" * 40 and set(doc["files"]) == package_plus.REQUIRED
        assert z.read(root + "instalar-plus.bat") == b"x\r\n"
        assert z.getinfo(root + "instalar-plus.sh").external_attr >> 16 & 0o111
        assert z.read(root + "instalar-plus.sh") == b"x\n"
    assert target.with_suffix(".zip.sha256").read_text().endswith("  " + target.name + "\n")


def test_configure_plus_does_not_rewrite_user_data(tmp_path, monkeypatch):
    from mt5_extracao.bootstrap import config_builder, mt5_locator

    def unexpected(*args, **kwargs):
        pytest.fail("A prévia não deve procurar terminais nem gravar credenciais")

    monkeypatch.setattr(mt5_locator, "find_installations", unexpected)
    monkeypatch.setattr(config_builder, "write_env_credentials", unexpected)
    args = ["--root", str(tmp_path), "configure-plus"]
    assert main(args) == 0
    cfg = tmp_path / "config/config.ini"
    symbols = tmp_path / "config/default_symbols.json"
    env = tmp_path / ".env"
    assert (tmp_path / "database").is_dir() and symbols.is_file() and not env.exists()
    initial = config_builder.load_config(cfg)
    assert initial["MT5"]["path"] == "" and not initial.getboolean("BRIDGE", "enabled")
    cfg.write_bytes(b"# manter\r\n[BRIDGE]\r\nport = 52091\r\n[APP]\r\nidioma = pt\r\n")
    symbols.write_bytes(b'["EURUSD"]\n')
    env.write_bytes(b"# ambiente particular\n")
    expected = {f: f.read_bytes() for f in (cfg, symbols, env)}
    assert main(args) == 0
    assert all(f.read_bytes() == value for f, value in expected.items())
    symbols.unlink()
    assert main(args) == 0 and symbols.is_file()
    assert cfg.read_bytes() == expected[cfg] and env.read_bytes() == expected[env]
