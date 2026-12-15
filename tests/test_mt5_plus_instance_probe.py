"""Verificação manual de dois terminais sintéticos, sem usar a fonte principal."""
from concurrent.futures import ThreadPoolExecutor
from functools import partial

from mt5_extracao.bootstrap import mt5_locator
from tests.test_mt5_plus_api import LiveFake, authed, make_client  # noqa: F401
from tests.test_mt5_plus_instances import terminal, instance


class ProbeFake(LiveFake):
    def __init__(self, login, change):
        super().__init__()
        self.login = login
        self.change = change
        self.calls = 0

    def terminal_info(self):
        info = super().terminal_info()
        info.path = r"C:\Program Files\Terminal QA" if self.change != "path" else r"C:\Outra"
        return info

    def account_info(self):
        account = super().account_info()
        self.calls += 1
        account.login = self.login
        account.server = f"Servidor-{self.login}"
        if self.calls > 1 and self.change == "account":
            account.login += 1
        if self.change == "mode":
            account.trade_mode = 55
        return account


def _source(row, change=None):
    return ProbeFake(row["bridge"]["port"] + 2**53, change)


def test_isolated_probes_keep_identity_and_reject_changed_registration(make_client, tmp_path, monkeypatch):
    monkeypatch.setattr(mt5_locator.paths, "is_windows", lambda: False)
    client = authed(*make_client(backend=LiveFake()))
    ctx = client.app.app.state.ctx
    ctx.instance_source = _source
    inputs = [instance(terminal(tmp_path, name), name, 19201+i) for i, name in enumerate(("A","B"))]
    rows = [client.post("/api/instances/registry", json=data).json() for data in inputs]

    def probe(row):
        return client.get(f"/api/instances/{row['id']}/probe", params={"revision": row["revision"]})

    with ThreadPoolExecutor(2) as pool:
        responses = list(pool.map(probe, rows))
    for result, row in zip(responses, rows):
        assert result.status_code == 200
        data = result.json()
        login = str(2**53 + row["bridge"]["port"])
        assert data["available"] and data["id"] == row["id"] and data["login"] == login
        assert data["trade_mode"] == "DEMO" and data["margin_mode"] == "hedging"
        assert data["server"] == "Servidor-" + login and data["build"] == 5000
        assert "Teste" not in result.text and "balance" not in result.text
    original = client.get("/api/instances").json()["instances"]
    assert original[0]["login"] == 123456 and not any(i["login"] for i in original[1:])
    updated = client.post("/api/instances/registry", json=dict(inputs[0], id=rows[0]["id"], revision=1, name="Nova"))
    assert updated.status_code == 200
    assert probe(rows[0]).status_code == 409


def test_probe_refuses_account_switch_path_and_unknown_mode(make_client, tmp_path, monkeypatch):
    monkeypatch.setattr(mt5_locator.paths, "is_windows", lambda: False)
    client = authed(*make_client(backend=LiveFake()))
    ctx = client.app.app.state.ctx
    row = client.post("/api/instances/registry", json=instance(terminal(tmp_path, "origem"))).json()
    url = f"/api/instances/{row['id']}/probe?revision=1"
    for change in ("path", "account", "mode"):
        ctx.instance_source = partial(_source, change=change)
        result = client.get(url)
        assert result.status_code == 200 and not result.json()["available"]
        assert "login" not in result.json() and "Servidor-" not in result.text
    ctx.instance_source = None
    assert not client.get(url).json()["available"]


def test_wine_probe_requires_a_local_listener_owned_by_this_prefix(monkeypatch, tmp_path):
    from types import SimpleNamespace
    from mt5_extracao.api import instance_probe as probe

    prefix = tmp_path / "Prefixo"
    prefix.mkdir()
    row = dict(wine_prefix=str(prefix), bridge={"port": 19201})
    monkeypatch.setattr(probe.paths, "is_windows", lambda: False)
    monkeypatch.setattr(probe.os, "getuid", lambda: 1000, raising=False)
    env = {"WINEPREFIX": str(prefix)}
    addr = SimpleNamespace(ip="127.0.0.1", port=19201)
    owner = SimpleNamespace(pid=43, uids=lambda: SimpleNamespace(real=1000),
                            cmdline=lambda: ["python", "mt5_bridge_server.py", "--port", "19201"],
                            environ=lambda: env, create_time=lambda: 111,
                            net_connections=lambda kind: [SimpleNamespace(status=probe.psutil.CONN_LISTEN, laddr=addr)])
    monkeypatch.setattr(probe.psutil, "process_iter", lambda: [owner])
    assert probe._owner(row) == (43, 111)
    addr.ip = "0.0.0.0"
    assert probe._owner(row) is None
    addr.ip, env["WINEPREFIX"] = "127.0.0.1", str(tmp_path / "Outro")
    assert probe._owner(row) is None


def test_probe_discards_previous_identity_after_edit_and_limits_processes(make_client, tmp_path, monkeypatch):
    from mt5_extracao.api import instance_probe
    monkeypatch.setattr(mt5_locator.paths, "is_windows", lambda: False)
    client = authed(*make_client(backend=LiveFake()))
    ctx = client.app.app.state.ctx
    ctx.instance_source = _source
    data = instance(terminal(tmp_path, "origem"))
    row = client.post("/api/instances/registry", json=data).json()
    endpoint = f"/api/instances/{row['id']}/probe?revision=1"

    def edited(*_):
        instance_probe.instances.save(ctx, dict(data, id=row["id"], revision=1, name="Outra"))
        return {"available": True, "login": "prova-obsoleta"}

    monkeypatch.setattr(instance_probe, "_read", edited)
    with ctx.instance_probes, ctx.instance_probes:
        result = client.get(endpoint)
        assert result.status_code == 409 and "duas consultas" in result.text
    result = client.get(endpoint)
    assert result.status_code == 409 and "prova-obsoleta" not in result.text
