"""API do MT5 Plus (F0/F1): sessão local, Host/Origin, leitura do terminal com FakeMT5, WebSocket e tópicos."""
import types

import pytest

pytest.importorskip("fastapi")
from fastapi.testclient import TestClient  # noqa: E402

from fakes import FakeMT5  # noqa: E402
from mt5_extracao.api import session as session_mod  # noqa: E402
from mt5_extracao.api import topics  # noqa: E402
from mt5_extracao.api.context import ApiContext  # noqa: E402
from mt5_extracao.api.server import create_app  # noqa: E402
from mt5_extracao.api.terminal import TerminalGateway  # noqa: E402

PORT = 18765
BASE = f"http://127.0.0.1:{PORT}"


class LiveFake(FakeMT5):
    """FakeMT5 com conta, posições, ordens e deals (somente leitura)."""

    def account_info(self):
        return types.SimpleNamespace(login=123456, server="Fake-Demo", name="Teste", company="Fake", currency="BRL",
                                     leverage=100, balance=10000.0, equity=10150.0, margin=500.0, margin_free=9650.0,
                                     margin_level=2030.0, profit=150.0, credit=0.0, trade_mode=0, margin_mode=2,
                                     trade_allowed=True)

    def terminal_info(self):
        return types.SimpleNamespace(connected=True, name="FakeMT5", company="Fake", trade_allowed=True, build=5000,
                                     ping_last=1000, community_account=False)

    def positions_get(self):
        return (types.SimpleNamespace(ticket=1, time=1719400000, time_msc=1719400000000, type=0, magic=0, identifier=1,
                                      volume=1.0, price_open=100.0, sl=0.0, tp=0.0, price_current=101.0, swap=0.0,
                                      profit=150.0, symbol="WIN$N", comment=""),)

    def orders_get(self):
        return ()

    def history_deals_get(self, date_from, date_to):
        return (types.SimpleNamespace(ticket=10, order=20, time=1719400000, time_msc=1719400000000, type=0, entry=0,
                                      magic=7, position_id=30, reason=0, volume=1.0, price=100.0, commission=-1.0,
                                      swap=0.0, profit=0.0, fee=0.0, symbol="WIN$N", comment="", external_id=""),
                types.SimpleNamespace(ticket=11, order=21, time=1719403600, time_msc=1719403600000, type=1, entry=1,
                                      magic=7, position_id=30, reason=0, volume=1.0, price=101.0, commission=-1.0,
                                      swap=0.0, profit=50.0, fee=0.0, symbol="WIN$N", comment="", external_id=""))


@pytest.fixture
def make_client(tmp_path):
    config = tmp_path / "config.ini"
    config.write_text("[DATABASE]\ntype = sqlite\npath = %s\n[BRIDGE]\nenabled = false\n[MT5]\npath = \n"
                      "[ACCOUNT]\npassword = segredo\n" % (tmp_path / "base.db"))

    def build(backend=None):
        gateway = TerminalGateway(str(config), provider=lambda: backend, cache_seconds=0)
        ctx = ApiContext(str(config), gateway=gateway, log_dir=tmp_path)
        guard = session_mod.SessionGuard(key="chave-de-teste", port=PORT)
        app = session_mod.GuardMiddleware(create_app(ctx, guard), guard,
                                          session_mod.content_security_policy(guard.origins()))
        return TestClient(app, base_url=BASE), guard
    return build


def authed(client, guard):
    client.headers[session_mod.KEY_HEADER] = guard.key
    return client


def test_requests_without_key_wrong_host_or_origin_are_refused(make_client):
    client, guard = make_client()
    assert client.get("/api/health").status_code == 403
    assert client.get("/api/health", headers={session_mod.KEY_HEADER: "errada"}).status_code == 403
    assert client.get("/api/health", headers={session_mod.KEY_HEADER: guard.key}).status_code == 200
    other_host = TestClient(client.app, base_url=f"http://192.168.0.10:{PORT}")
    assert other_host.get("/api/health", headers={session_mod.KEY_HEADER: guard.key}).status_code == 403
    wrong_port = TestClient(client.app, base_url="http://127.0.0.1:1")
    assert wrong_port.get("/api/health", headers={session_mod.KEY_HEADER: guard.key}).status_code == 403
    origin = client.get("/api/health", headers={session_mod.KEY_HEADER: guard.key, "Origin": "http://evil.example"})
    assert origin.status_code == 403
    same = client.get("/api/health", headers={session_mod.KEY_HEADER: guard.key, "Origin": f"http://localhost:{PORT}"})
    assert same.status_code == 200
    assert "default-src 'self'" in same.headers["content-security-policy"]


def test_entry_page_exchanges_key_for_http_only_cookie(make_client):
    client, guard = make_client()
    assert client.get("/entrar").status_code == 200
    assert client.get("/").status_code == 403
    assert client.post("/api/session", json={"key": "errada"}).status_code == 403
    response = client.post("/api/session", json={"key": guard.key})
    assert response.status_code == 200
    cookie = response.headers["set-cookie"]
    assert "HttpOnly" in cookie and "samesite=strict" in cookie.lower()
    assert client.get("/").status_code == 200
    assert client.get("/api/health").json()["readonly"] is True


def test_terminal_unavailable_is_a_state_not_an_error(make_client):
    client, guard = authed(*make_client(backend=None)), None
    data = client.get("/api/terminal").json()
    assert data["state"] == "backend_ausente"
    assert data["message"].startswith("Terminal indisponível")
    assert client.get("/api/positions").json() == {"available": False, "items": []}
    assert client.get("/api/instances").json()["instances"][0]["state"] == "backend_ausente"


def test_terminal_without_session_in_bridge_is_disconnected(make_client):
    fake = FakeMT5()
    fake.terminal_info = lambda: None
    client = authed(*make_client(backend=fake))
    assert client.get("/api/terminal").json()["state"] == "terminal_desconectado"


def test_connected_terminal_is_read_only(make_client):
    client = authed(*make_client(backend=LiveFake()))
    status = client.get("/api/terminal").json()
    assert status["state"] == "conectado"
    assert status["account"]["trade_mode"] == "DEMO" and status["account"]["margin_mode"] == "hedging"
    positions = client.get("/api/positions").json()
    assert positions["available"] and positions["items"][0]["symbol"] == "WIN$N"


def test_connect_requires_explicit_confirmation(make_client):
    client = authed(*make_client(backend=None))
    response = client.post("/api/terminal/connect", json={})
    assert response.status_code == 428
    assert "nenhuma ordem" in response.json()["error"]
    assert client.post("/api/shutdown", json={}).status_code == 428


def test_settings_hide_secrets(make_client):
    client = authed(*make_client())
    sections = {s["name"]: {i["key"]: i["value"] for i in s["items"]} for s in client.get("/api/settings").json()["sections"]}
    assert sections["ACCOUNT"]["password"] != "segredo"


def test_routes_are_read_only_except_declared_actions(make_client):
    client, _ = make_client()
    routes = client.app.app.routes
    writes = sorted(r.path for r in routes if getattr(r, "methods", None) and set(r.methods) - {"GET", "HEAD"})
    assert writes == ["/api/facts/sync", "/api/session", "/api/shutdown", "/api/terminal/connect"]
    verbs = ("send", "envi", "kill", "flatten", "zerar", "close", "fechar", "modify", "cancel", "start", "stop_all")
    assert not any(word in r.path for r in routes for word in verbs)


def test_chart_uses_python_registry_and_blocks_cci(make_client):
    client = authed(*make_client(backend=LiveFake()))
    catalog = client.get("/api/chart/catalog").json()
    by_id = {i["id"]: i for i in catalog["indicators"]}
    has_cci = "momentum.cci_20" in by_id          # o CCI só existe no registro da composição com IND-CCI-01
    if has_cci:
        assert by_id["momentum.cci_20"]["plot"] is None and "IND-CCI-01" in by_id["momentum.cci_20"]["reason"]
    assert by_id["channel.donchian_20_current_upper"]["plot"] == "overlay"
    assert by_id["momentum.rsi_14"]["plot"] == "pane"
    data = client.get("/api/chart/bars", params={"symbol": "WIN$N", "timeframe": "M5", "count": 200,
                                                  "indicators": "momentum.rsi_14,trend.alligator_jaw_13"}).json()
    assert data["source"] == "terminal" and len(data["bars"]) == 200
    rsi = next(i for i in data["indicators"] if i["id"] == "momentum.rsi_14")
    assert rsi["points"] and rsi["states"]["WARMUP"] > 0
    jaw = next(i for i in data["indicators"] if i["id"] == "trend.alligator_jaw_13")
    assert jaw["dropped_by_shift"] == 8                     # deslocamento declarado, sem horário inventado
    blocked = client.get("/api/chart/bars", params={"symbol": "WIN$N", "timeframe": "M5", "indicators": "momentum.cci_20"})
    assert blocked.status_code == 400
    assert ("IND-CCI-01" if has_cci else "fora do registro") in blocked.json()["detail"]


def test_facts_sync_and_performance_from_terminal(make_client):
    client = authed(*make_client(backend=LiveFake()))
    first = client.post("/api/facts/sync", json={"days": 30}).json()
    again = client.post("/api/facts/sync", json={"days": 30}).json()
    assert first["added"] == 2 and again["added"] == 0
    perf = client.get("/api/performance").json()
    assert perf["summary"]["n"] == 1 and perf["summary"]["net"] == pytest.approx(48.0)
    assert perf["summary"]["metric_version"] >= 1
    assert perf["ranking"][0]["magic"] == 7
    calendar = client.get("/api/calendar").json()
    assert calendar["days"][0]["date"] == "2024-06-26" and calendar["grouping"] == "saída"


def test_websocket_requires_key_and_streams_topics(make_client):
    client, guard = make_client(backend=None)
    with pytest.raises(Exception):
        with client.websocket_connect(f"ws://127.0.0.1:{PORT}/api/ws") as socket:
            socket.receive_json()
    with client.websocket_connect(f"ws://127.0.0.1:{PORT}/api/ws", headers={session_mod.KEY_HEADER: guard.key}) as socket:
        socket.send_json({"op": "subscribe", "topics": ["terminal", "ticks:principal:WIN$N", "nada", "activity"]})
        seen = {}
        for _ in range(6):
            message = socket.receive_json()
            seen.setdefault(message["type"], []).append(message)
            if "state" in seen and "unavailable" in seen and "error" in seen:
                break
        assert seen["state"][0]["topic"] == "terminal" and seen["state"][0]["data"]["state"] == "backend_ausente"
        assert seen["unavailable"][0]["phase"] == "F5"
        assert "desconhecido" in seen["error"][0]["message"]


def test_topic_registry_classes():
    assert {t.topic_class for t in topics.TOPICS.values()} == set(topics.CLASSES)
    topic, params = topics.resolve("account:principal")
    assert params == {"instance": "principal"} and topics.may_drop(topic)
    assert not topics.may_drop(topics.TOPICS["intents"]) and not topics.may_drop(topics.TOPICS["ticks"])
    with pytest.raises(topics.UnknownTopic):
        topics.resolve("account")
    with pytest.raises(topics.UnknownTopic):
        topics.resolve("orders:principal:extra")


def test_stopped_bridge_is_detected_without_calling_the_backend(tmp_path, monkeypatch):
    import socket
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        free = probe.getsockname()[1]
    config = tmp_path / "c.ini"
    config.write_text(f"[BRIDGE]\nenabled = true\nhost = 127.0.0.1\nport = {free}\n")
    from mt5_extracao import mt5_backend
    monkeypatch.setattr(mt5_backend, "get_mt5", lambda *a, **k: pytest.fail("backend chamado com a ponte parada"))
    assert TerminalGateway(str(config)).status()["state"] == "backend_ausente"
