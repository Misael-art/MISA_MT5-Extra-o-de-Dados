"""Launcher do MT5 Plus: `run.sh --plus` sobe a API sem iniciar a ponte nem o terminal."""
import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest


@pytest.mark.skipif(os.name == "nt" or shutil.which("bash") is None, reason="launcher POSIX")
def test_run_sh_plus_starts_api_without_bridge(tmp_path):
    source = Path(__file__).resolve().parents[1]
    shutil.copyfile(source / "run.sh", tmp_path / "run.sh")
    python = tmp_path / ".venv/bin/python"
    python.parent.mkdir(parents=True)
    python.write_text("#!/usr/bin/env python3\nimport json,sys\nprint(json.dumps(sys.argv[1:]))\n")
    python.chmod(0o700)
    (tmp_path / "config").mkdir()
    (tmp_path / "config/config.ini").write_text("[BRIDGE]\nenabled = true\n")
    script = tmp_path / "scripts/mt5-bridge.sh"
    script.parent.mkdir()
    script.write_text("#!/bin/sh\ntouch bridge-called\n")
    script.chmod(0o700)
    result = subprocess.run(["bash", str(tmp_path / "run.sh"), "--plus", "--idle-exit", "60"],
                            capture_output=True, text=True, timeout=10)
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) == ["-m", "mt5_extracao.api", "--idle-exit", "60"]
    assert not (tmp_path / "bridge-called").exists()


def test_session_state_file_is_private(tmp_path, monkeypatch):
    from mt5_extracao.api import __main__ as launcher
    monkeypatch.setenv("XDG_RUNTIME_DIR", str(tmp_path))
    path = launcher.state_path("config/config.ini")
    launcher._write_state(path, 12345, "chave")
    assert path.parent == tmp_path
    if os.name != "nt":
        assert (path.stat().st_mode & 0o777) == 0o600
    assert launcher._read_state(path)["port"] == 12345
    assert launcher._alive({"port": 1, "key": "x"}) is False


@pytest.mark.parametrize("flags,suffix", [([], ""), (["--mesa"], "&mesa=1"), (["--treino-b3"], "&treino=b3")])
def test_desk_shortcut_reuses_session_and_keeps_key_in_fragment(monkeypatch, tmp_path, flags, suffix):
    from mt5_extracao.api import __main__ as launcher
    from mt5_extracao import logging_setup
    monkeypatch.setenv("XDG_RUNTIME_DIR", str(tmp_path))
    monkeypatch.setattr(logging_setup, "setup_logging", lambda **kwargs: None)
    monkeypatch.setattr(launcher, "_alive", lambda previous: True)
    calls = []
    monkeypatch.setattr(launcher, "_open", lambda *args: calls.append(args))
    config = str(tmp_path / "qa.ini")
    launcher._write_state(launcher.state_path(config), 18765, "teste")
    assert launcher.main(["--config", config, *flags]) == 0
    assert calls == [("http://127.0.0.1:18765/entrar#k=teste" + suffix, True)]



def test_launcher_reuses_sessions_only_from_the_same_installation_and_config(tmp_path, monkeypatch):
    from mt5_extracao.api import __main__ as launcher
    from mt5_extracao.bootstrap import paths

    monkeypatch.setenv("XDG_RUNTIME_DIR", str(tmp_path))
    monkeypatch.setattr(paths, "PROJECT_ROOT", tmp_path / "plus-anterior")
    habitual = str(tmp_path / "config.ini")
    qa = str(tmp_path / "qa.ini")
    older = launcher.state_path(habitual)
    launcher._write_state(older, 12345, "anterior")
    assert launcher.state_path(habitual) == older
    assert launcher.state_path(qa) != older

    monkeypatch.setattr(paths, "PROJECT_ROOT", tmp_path / "plus-novo")
    newer = launcher.state_path(habitual)
    assert newer != older and launcher._read_state(newer) is None
    launcher._write_state(newer, 23456, "nova")
    launcher._clear_state(newer)
    assert launcher._read_state(older)["port"] == 12345
    assert launcher._read_state(newer) is None
