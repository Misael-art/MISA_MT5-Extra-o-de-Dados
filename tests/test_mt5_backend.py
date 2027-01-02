import datetime as dt
import os
import socket
import subprocess
import sys
import textwrap
import time
from pathlib import Path

import pandas as pd
import pytest

from mt5_extracao import mt5_backend

REPO = Path(__file__).resolve().parents[1]

FAKE_MT5_SOURCE = textwrap.dedent('''
    import collections
    import numpy as np
    __version__ = "5.0.teste"
    TIMEFRAME_M1 = 1
    TIMEFRAME_H1 = 16385
    SymbolInfo = collections.namedtuple("SymbolInfo", "name spread")
    DT = [("time", "<i8"), ("open", "<f8"), ("high", "<f8"), ("low", "<f8"), ("close", "<f8"),
          ("tick_volume", "<u8"), ("spread", "<i4"), ("real_volume", "<u8")]
    def initialize(path=None, **kw):
        return True
    def copy_rates_range(symbol, tf, a, b):
        assert isinstance(a, int) and isinstance(b, int), (type(a), type(b))
        return np.array([(a, 1.0, 2.0, 0.5, 1.5, 10, 1, 100), (a + 60, 1.5, 2.5, 1.0, 2.0, 11, 2, 90)], dtype=DT)
    def copy_rates_from_pos(symbol, tf, pos, count):
        return None
    def symbol_info(s):
        return SymbolInfo(s, 5)
    def symbols_get(group="*"):
        return (SymbolInfo("A", 1), SymbolInfo("B", 2))
    def last_error():
        return (1, "Success")
''')


def _free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture
def bridge(tmp_path):
    """Sobe scripts/mt5_bridge_server.py com um MetaTrader5 falso e devolve a porta."""
    pytest.importorskip("rpyc")
    fake_dir = tmp_path / "fake"
    fake_dir.mkdir()
    (fake_dir / "MetaTrader5.py").write_text(FAKE_MT5_SOURCE, encoding="utf-8")
    port = _free_port()
    proc = subprocess.Popen([sys.executable, str(REPO / "scripts" / "mt5_bridge_server.py"), "--port", str(port)],
                            env=dict(os.environ, PYTHONPATH=str(fake_dir)),
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    deadline = time.time() + 20
    while True:
        try:
            socket.create_connection(("127.0.0.1", port), 0.5).close()
            break
        except OSError:
            assert proc.poll() is None, proc.stdout.read().decode(errors="replace")
            assert time.time() < deadline, "ponte não iniciou"
            time.sleep(0.2)
    yield port
    proc.terminate()
    proc.wait(timeout=10)


@pytest.fixture(autouse=True)
def reset_backend():
    mt5_backend.reset()
    yield
    mt5_backend.reset()


def test_to_epoch():
    assert mt5_backend._to_epoch(dt.datetime(1970, 1, 1, 0, 1)) == 60
    aware = dt.datetime(1970, 1, 1, 0, 1, tzinfo=dt.timezone(dt.timedelta(hours=-3)))
    assert mt5_backend._to_epoch(aware) == 60 + 3 * 3600
    assert mt5_backend._to_epoch("x") == "x"


def test_remote_mt5_api(bridge):
    m = mt5_backend.RemoteMT5("127.0.0.1", bridge)
    assert m.__version__ == "5.0.teste"
    assert m.TIMEFRAME_H1 == 16385
    assert m.initialize(path=r"C:\Program Files\MetaTrader 5") is True
    rates = m.copy_rates_range("WIN$N", m.TIMEFRAME_M1, dt.datetime(2024, 1, 2, 9), dt.datetime(2024, 1, 2, 18))
    df = pd.DataFrame(rates)
    assert list(df.columns) == ["time", "open", "high", "low", "close", "tick_volume", "spread", "real_volume"]
    assert str(df["tick_volume"].dtype) == "uint64" and str(df["spread"].dtype) == "int32"
    assert df["time"].iloc[0] == mt5_backend._to_epoch(dt.datetime(2024, 1, 2, 9))
    info = m.symbol_info("PETR4")
    assert info.spread == 5 and info._asdict() == {"name": "PETR4", "spread": 5}
    assert [s.name for s in m.symbols_get()] == ["A", "B"]
    assert m.last_error() == (1, "Success")
    assert m.copy_rates_from_pos("A", 1, 0, 10) is None
    assert not hasattr(m, "_privado")


def test_get_mt5_uses_bridge_when_enabled(bridge, tmp_path):
    cfg = tmp_path / "config.ini"
    cfg.write_text(f"[BRIDGE]\nenabled = true\nhost = 127.0.0.1\nport = {bridge}\n", encoding="utf-8")
    m = mt5_backend.get_mt5(str(cfg))
    assert isinstance(m, mt5_backend.RemoteMT5)
    assert mt5_backend.get_mt5(str(cfg)) is m  # instância única


def test_get_mt5_bridge_down_returns_none(tmp_path):
    pytest.importorskip("rpyc")
    cfg = tmp_path / "config.ini"
    cfg.write_text(f"[BRIDGE]\nenabled = true\nport = {_free_port()}\n", encoding="utf-8")
    assert mt5_backend.get_mt5(str(cfg)) is None


def test_gateway_probes_only_on_connect_and_never_inherits_another_config(bridge, tmp_path, monkeypatch):
    from mt5_extracao.api.terminal import TerminalGateway

    cfg = tmp_path / "config.ini"
    cfg.write_text(f"[BRIDGE]\nenabled=true\nport={bridge}\n", encoding="utf-8")
    probes = []
    gateway = TerminalGateway(str(cfg))
    monkeypatch.setattr(gateway, "_backend_reachable", lambda: probes.append(True) or True)
    first = gateway._mt5()
    assert isinstance(first, mt5_backend.RemoteMT5)
    assert gateway._mt5() is first and probes == [True]
    assert TerminalGateway(str(tmp_path / "outra.ini"))._mt5() is None
    assert gateway._mt5() is first
    first._conn.close()
    mt5_backend.reset()
    second = gateway._mt5()
    assert second is not first and probes == [True, True]
    second._conn.close()


# --- T9.3: a ponte é restrita (somente leitura, sem execução de código) ---------------

def test_bridge_refuses_order_functions_and_unknown_names(bridge):
    m = mt5_backend.RemoteMT5("127.0.0.1", bridge)
    for name in ("order_" + "send", "order_" + "check", "order_calc_unknown", "eval", "__import__"):
        if name.startswith("_"):
            with pytest.raises(AttributeError):
                getattr(m, name)
            continue
        with pytest.raises(Exception, match="não permitida"):
            getattr(m, name)({"action": 1})
    with pytest.raises(Exception, match="constantes"):
        m._conn.root.const("initialize")
    assert m.last_error() == (1, "Success")                    # a conexão segue utilizável depois das recusas


def test_bridge_does_not_execute_code_or_expose_modules(bridge):
    import rpyc
    conn = rpyc.connect("127.0.0.1", bridge)
    try:
        for attribute in ("execute", "eval", "getmodule", "modules", "namespace", "builtins"):
            with pytest.raises(AttributeError):
                getattr(conn.root, attribute)
        with pytest.raises(Exception):                         # argumentos só em JSON: nada de objetos remotos
            conn.root.call("symbol_info", object())
        with pytest.raises(Exception):
            conn.root.call("symbol_info", "isto não é JSON")
        assert conn.root.info() == mt5_backend.BRIDGE_PROTOCOL
    finally:
        conn.close()
    with pytest.raises(Exception):                             # o modo aberto ("classic") não existe mais
        legacy = rpyc.classic.connect("127.0.0.1", bridge)
        try:
            legacy.modules["os"].getcwd()
        finally:
            legacy.close()


@pytest.mark.parametrize("name", ("order_send", "order_check", "order_calc_unknown"))
def test_server_refuses_to_allow_order_functions(tmp_path, name):
    pytest.importorskip("rpyc")
    (tmp_path / "MetaTrader5.py").write_text(FAKE_MT5_SOURCE, encoding="utf-8")
    result = subprocess.run([sys.executable, str(REPO / "scripts" / "mt5_bridge_server.py"), "--port", str(_free_port()),
                             "--allow", name], env=dict(os.environ, PYTHONPATH=str(tmp_path), PYTHONIOENCODING="utf-8"),
                            capture_output=True, text=True, encoding="utf-8", timeout=10)
    assert result.returncode == 1
    assert "Funções de ordem não podem ser liberadas" in result.stderr
    assert name in result.stderr


def test_allow_list_only_has_readonly_order_calculations():
    import importlib.util
    spec = importlib.util.spec_from_file_location("bridge_server", REPO / "scripts" / "mt5_bridge_server.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    assert {name for name in module.ALLOWED if name.startswith("order_")} == {"order_calc_profit", "order_calc_margin"}
    assert {"copy_rates_range", "symbol_info", "account_info", "positions_get"} <= module.ALLOWED
    assert module.PROTOCOL == mt5_backend.BRIDGE_PROTOCOL


def test_old_open_bridge_is_reported_with_the_fix(tmp_path):
    """Cliente novo + ponte antiga (ainda em execução): erro claro pedindo para reiniciar a ponte."""
    rpyc = pytest.importorskip("rpyc")
    from rpyc.utils.server import ThreadedServer
    import threading
    server = ThreadedServer(rpyc.SlaveService, hostname="127.0.0.1", port=0, reuse_addr=True)
    thread = threading.Thread(target=server.start, daemon=True)
    thread.start()
    deadline = time.time() + 10
    while True:
        try:
            socket.create_connection(("127.0.0.1", server.port), 0.5).close()
            break
        except OSError:
            assert time.time() < deadline, "servidor antigo de teste não iniciou"
            time.sleep(0.05)
    try:
        with pytest.raises(RuntimeError, match="mt5-bridge.sh restart"):
            mt5_backend.RemoteMT5("127.0.0.1", server.port)
        from mt5_extracao.bootstrap import doctor
        check = doctor.probe_bridge("127.0.0.1", server.port)
        assert check.status == doctor.FAIL and "versão antiga" in check.detail
    finally:
        server.close()
