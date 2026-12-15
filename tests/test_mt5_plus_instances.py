"""Cadastro sem inicialização de terminais ou pontes, em banco privativo."""
from concurrent.futures import ThreadPoolExecutor
import threading

from sqlalchemy import inspect

from mt5_extracao.bootstrap import mt5_locator
from tests.test_mt5_plus_api import LiveFake, authed, make_client  # noqa: F401


def terminal(root, name):
    directory = root / name / "drive_c" / "Program Files" / "Terminal QA"
    directory.mkdir(parents=True)
    (directory / "terminal64.exe").write_bytes(b"fixture")
    return directory


def instance(path, name="Secundária", port=19200):
    return dict(name=name, color="#0088cc", terminal_path=str(path),
                wine_prefix=str(path.parents[2]), port=port, confirm=True)


def test_registration_never_opens_a_terminal_or_assigns_the_principal_account(make_client, tmp_path, monkeypatch):
    path = terminal(tmp_path, "qa")
    monkeypatch.setattr(mt5_locator.paths, "is_windows", lambda: False)
    monkeypatch.setattr(mt5_locator, "find_installations",
                        lambda: mt5_locator.find_wine_installations([path.parents[2]]))
    client, guard = make_client(backend=LiveFake())
    assert client.get("/api/instances/discovery").status_code == 403
    assert client.post("/api/instances/registry", json={}).status_code == 403
    authed(client, guard)
    ctx = client.app.app.state.ctx
    original = ctx.gateway
    source = client.get("/api/instances/discovery").json()["items"]
    assert len(source) == 1 and source[0]["terminal_path"] == str(path.resolve())
    assert len(client.get("/api/instances").json()["instances"]) == 1
    body = instance(path)

    def post(data):
        return client.post("/api/instances/registry", json=data)

    assert post(dict(body, confirm=False)).status_code == 428
    assert post(dict(body, confirm=1)).status_code == 428
    for invalid in (dict(login=11), dict(port=True), dict(port=0), dict(port=65536), dict(name=" "),
                    dict(color="red"), dict(wine_prefix=str(tmp_path)), dict(terminal_path=str(tmp_path))):
        assert post(dict(body, **invalid)).status_code == 400
    assert not inspect(ctx.db.engine).has_table("_mt5p_instances")
    assert post(dict(body, port=18812)).status_code == 409
    created = post(body)
    assert created.status_code == 200
    initial = created.json()
    assert initial["revision"] == 1 and initial["id"] != "principal"
    assert post(body).status_code == 409
    both = client.get("/api/instances").json()["instances"]
    assert both[0]["login"] == 123456 and both[1]["login"] is None and both[1]["server"] is None
    assert both[1]["state"] == "cadastrada" and not both[1]["bridge"]["enabled"]
    edited = dict(body, id=initial["id"], revision=1, name="Mesa B", port=19201)
    assert post(edited).json()["revision"] == 2
    assert post(dict(edited, color="#336699")).status_code == 409
    assert post(dict(edited, revision=2, id="principal")).status_code == 400
    assert ctx.gateway is original
    reopened = authed(*make_client(backend=LiveFake())).get("/api/instances").json()["instances"]
    assert reopened[1]["id"] == initial["id"] and reopened[1]["name"] == "Mesa B"
    assert reopened[1]["bridge"]["port"] == 19201


def test_instance_port_race_is_serialized(make_client, tmp_path, monkeypatch):
    monkeypatch.setattr(mt5_locator.paths, "is_windows", lambda: False)
    left, right = terminal(tmp_path, "esquerda"), terminal(tmp_path, "direita")
    clients = [authed(*make_client()), authed(*make_client())]
    barrier = threading.Barrier(2)

    def register(index):
        data = instance([left, right][index], name=f"Mesa {index}")
        barrier.wait()
        return clients[index].post("/api/instances/registry", json=data)

    with ThreadPoolExecutor(2) as pool:
        replies = list(pool.map(register, range(2)))
    assert sorted(r.status_code for r in replies) == [200, 409]
    assert "Porta ou prefixo" in next(r for r in replies if r.status_code == 409).json()["error"]
    created = next(r for r in replies if r.status_code == 200).json()
    for client in clients:
        state = client.get("/api/instances").json()
        assert state["registry_available"] and len(state["instances"]) == 2
        assert state["instances"][1] == created


def test_registration_for_windows_uses_native_path_and_no_bridge(make_client, tmp_path, monkeypatch):
    path = terminal(tmp_path, "nativa")
    monkeypatch.setattr(mt5_locator.paths, "is_windows", lambda: True)
    client = authed(*make_client())
    ctx = client.app.app.state.ctx
    body = dict(instance(path), terminal_path=str(path / "terminal64.exe"), wine_prefix=None, port=None)
    ctx.config["MT5"]["path"] = str(path)
    endpoint = "/api/instances/registry"
    assert client.post(endpoint, json=body).status_code == 409
    ctx.config["MT5"]["path"] = ""
    assert client.post(endpoint, json=dict(body, port=19201)).status_code == 400
    created = client.post(endpoint, json=body).json()
    assert not created["bridge"]["enabled"] and created["bridge"]["port"] is None
    assert created["terminal_path"] == str(path.resolve()) and created["wine_prefix"] is None
    other = terminal(tmp_path, "outra")
    replacement = dict(body, id=created["id"], revision=1, terminal_path=str(other))
    assert client.post(endpoint, json=replacement).status_code == 409


def test_prefix_and_terminal_cannot_overlap_the_principal(make_client, tmp_path, monkeypatch):
    path = terminal(tmp_path, "ensaio")
    monkeypatch.setattr(mt5_locator.paths, "is_windows", lambda: False)
    client = authed(*make_client())
    config = client.app.app.state.ctx.config
    config["MT5"]["wine_prefix"] = str(path.parents[2])
    assert client.post("/api/instances/registry", json=instance(path)).status_code == 409
    assert len(client.get("/api/instances").json()["instances"]) == 1


def test_registry_preserves_the_exact_login_if_javascript_would_round_it(make_client):
    fake = LiveFake()
    original = fake.account_info

    def account():
        item = original()
        item.login = 2**53 + 1
        return item

    fake.account_info = account
    response = authed(*make_client(backend=fake)).get("/api/instances")
    assert response.json()["instances"][0]["login_text"] == "9007199254740993"



def test_only_manual_registry_refresh_reopens_a_failed_database(make_client):
    client = authed(*make_client())
    ctx = client.app.app.state.ctx
    ctx._db_error = "Abertura interrompida"
    initial = client.get("/api/instances").json()
    assert not initial["registry_available"] and initial["instances"][0]["id"] == "principal"
    assert client.get("/api/instances?retry=true").json()["registry_available"]
    current = ctx.db
    assert current is not None and ctx.db_error is None
    assert client.get("/api/instances?retry=true").json()["registry_available"]
    assert ctx.db is current
