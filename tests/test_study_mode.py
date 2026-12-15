"""Modo estudo (atalho "MT5X Estudo"): lê a base, mas nunca abre Wine, terminal, MetaEditor, Tester ou a ponte."""
from pathlib import Path

import pytest

from mt5_extracao import launch_policy
from mt5_extracao.robots import mt5_tools


@pytest.fixture
def study(monkeypatch):
    monkeypatch.setenv(launch_policy.LOCAL_ENV, "1")
    calls = []
    monkeypatch.setattr(mt5_tools.subprocess, "run", lambda *a, **k: calls.append(a) or None)
    monkeypatch.setattr(mt5_tools.subprocess, "Popen", lambda *a, **k: calls.append(a) or None)
    return calls


def test_study_mode_refuses_every_action_that_touches_mt5(study, tmp_path):
    for action in (lambda: mt5_tools.run_windows_command("x", tmp_path, tmp_path),
                   lambda: mt5_tools.spawn_windows_command("x", tmp_path, tmp_path),
                   lambda: mt5_tools.close_terminal(config=None),
                   lambda: mt5_tools._bridge("stop"),
                   lambda: mt5_tools._bridge("start")):
        with pytest.raises(RuntimeError, match="Modo estudo"):
            action()
    assert study == []                       # nada chegou a ser executado


def test_normal_mode_is_unchanged(monkeypatch):
    monkeypatch.delenv(launch_policy.LOCAL_ENV, raising=False)
    assert launch_policy.local_only() is False
    launch_policy.require_mt5("qualquer coisa")          # não recusa fora do modo estudo


def test_session_and_bridge_start_are_guarded():
    root = Path(mt5_tools.__file__).parents[1]
    assert 'require_mt5("rodar uma sessão do MetaTrader 5")' in (root / "robots" / "sessions.py").read_text(encoding="utf-8")
    assert 'require_mt5("iniciar a ponte do MT5")' in (root / "bootstrap" / "bridge.py").read_text(encoding="utf-8")
