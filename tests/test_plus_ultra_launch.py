"""O mesmo lançador e o mesmo conjunto de arquivos, sem criar um processo externo."""
from hashlib import sha256
from types import SimpleNamespace

import pytest

from mt5_extracao.experiments.schema import digest, encoded
from mt5_extracao.robots import mt5_tools as mt5, sessions, ultra_attempts, ultra_market_runner as runner
from tests.test_mt5_plus_studies import env  # noqa: F401


def test_private_portfolio_launch_and_post_cleanup_recovery_use_exact_same_ini(env, tmp_path, monkeypatch):
    _, ctx = env()
    sessions_dir = tmp_path / "profiles"
    ctx.config["MT5"]["path"] = str(tmp_path / "outside" / "terminal64.exe")
    common = tmp_path / "Common"
    ident = "a"*32
    data = sessions_dir / ident
    key = "mt5x_ultra_"+ident
    common.mkdir()
    (data / "MQL5").mkdir(parents=True)
    (data / mt5.METAEDITOR_EXE).write_bytes(b"fake editor")
    (data / "terminal64.exe").write_bytes(b"fake terminal")
    monkeypatch.setattr(sessions, "session_root", lambda cfg: sessions_dir)
    monkeypatch.setattr(sessions, "owned_processes", lambda *a, **k: [])
    monkeypatch.setattr(mt5, "common_files_dir", lambda cfg: common)
    monkeypatch.setattr(mt5, "wine_prefix", lambda cfg: None)
    monkeypatch.setattr(mt5, "_appdata_roots", lambda cfg: [])
    monkeypatch.setattr(mt5, "run_windows_command", lambda *a, **k: pytest.fail("Processo não simulado"))
    observed = dict(contract={}, source={}, account={})
    monkeypatch.setattr(ctx.gateway, "portfolio_observation", lambda *a, **kw: (1, observed))
    plan = dict(symbol="X", timeframe="M5", leverage=100, deposit_cents=1234500, start_msc=0, end_msc=86400000,
                basis=dict(terms={}, currency="USD"))
    preset = {"name": "Confirmação"}
    raw = encoded(preset).encode("utf-8")
    src = {"UltraPlus.mq5": b"strategy", "sub/owner.mqh": b"inputs"}
    bundle = dict(package_name="package.json", tape="market.bin", binding="c"*64, preset=preset,
                  package_sha256=digest(preset), package_size=len(raw),
                  source_files={path: sha256(value).hexdigest() for path, value in src.items()})
    ready = ultra_attempts.move(ctx.db, ultra_attempts.create(ctx.db, digest(plan)), "ready",
                                package=digest(preset), bytes=72)
    progress = []
    root = ultra_attempts.folder(ctx.db, ctx.config, ready)
    (root / "package" / "sub").mkdir(parents=True)
    for name, body in src.items():
        (root / "package" / name).write_bytes(body)
    task = runner.PortfolioPass(ctx, [], plan, root, observed, bundle, 1, progress.append)
    task.state = ultra_attempts.move(ctx.db, ready, "reserved", session=ident)
    launched = []

    def simulate(cmd, directory, prefix, timeout, *, compiling=False):
        assert directory.resolve() == data.resolve()
        if compiling:
            assert not launched and task.state["state"] == "compiling" and "/compile:" in cmd
            assert cmd.endswith(' /include:"'+str(data / "MQL5")+'"')
            path = data / "MQL5" / "Experts" / "MT5XUltra" / "UltraPlus"
            path.with_suffix(".log").write_text("Result: 0 errors, 0 warnings, 11 msec elapsed", encoding="utf-16")
            path.with_suffix(".ex5").write_bytes(b"compiled")
            return 0
        assert task.state["state"] == "testing" and "/portable" in cmd and "/config:" in cmd
        assert (common / "package.json").read_bytes() == raw
        actual = (data / (key+".ini")).read_bytes()
        lines = actual.decode("utf-16").splitlines()
        assert {"Model=4", "Optimization=0", "UseRemote=0", "UseCloud=0", "Visual=0", "Currency=USD",
                "Leverage=1:100", "UseLocal=1", "ShutdownTerminal=1", "FromDate=1970.01.01",
                "ToDate=1970.01.02", "Deposit=12345.00", "ExecutionMode=0"}.issubset(lines)
        launched.append(actual)
        (data / (key+".htm")).write_bytes(b"result")
        logs = data / "Tester" / ("Agent-127.0.0.1-"+str(task.state["port"])) / "logs"
        logs.mkdir(parents=True)
        (logs / "19700101.log").write_text("journal", encoding="utf-16")
        (common / "market.bin").write_bytes(b"test")
        return 0

    session = SimpleNamespace(directory=data, id=ident, mode="backtest", db=ctx.db,
                              child_config=sessions._private_config(ctx.config, data),
                              _check_cancel=lambda **kwargs: None, _run_command=simulate)
    record = task.run(session)
    assert len(launched) == 1 and not (data / (key+".ini")).exists() and not record["activation_authorized"]
    state = ultra_attempts.interrupted(ctx.db, task.state)
    def replay():
        return runner._artifacts(ctx, state, root, bundle, lambda: None)
    session_dir, shared, journal, html, binary, fingerprint = replay()
    assert session_dir == data and shared == common and journal.unchanged()
    assert binary.read_bytes() == b"test" and html.read_bytes() == b"result"
    assert fingerprint == record["report_sha256"]
    with pytest.raises(ValueError):
        task.run(session)
    archived = root / "Tester.request"
    assert archived.read_bytes() == launched[0]
    archived.write_bytes(launched[0].replace("Model=4".encode("utf-16-le"), "Model=0".encode("utf-16-le")))
    with pytest.raises(ValueError):
        replay()
    assert len(launched) == 1

def test_explicit_postgresql_socket_has_unambiguous_owner(tmp_path):
    from sqlalchemy.engine import URL
    from mt5_extracao.resources.files import session_owner_key
    directory = str(tmp_path / "local")
    options = {"host": directory, "port": "55483", "options": "-csearch_path=qa"}
    url = URL.create("postgresql+psycopg", username="research", database="fx", query=options)
    def key(value):
        return session_owner_key(SimpleNamespace(engine=SimpleNamespace(url=value)))
    expected = key(url)
    assert expected and expected == key(url.set(host=directory, port=55483, query={"options": options["options"]}))
    assert expected != key(url.update_query_dict({"options": "-csearch_path=other"}))
    assert expected != key(url.update_query_dict({"port": "5440"}))
    for invalid in (dict(host=""), dict(host="relative"), dict(host=directory+",another"),
                    dict(host=(directory, directory)), dict(port="0"), dict(port=""), dict(service="other")):
        assert key(url.update_query_dict(invalid)) is None
    assert key(url.set(host="localhost")) is None
