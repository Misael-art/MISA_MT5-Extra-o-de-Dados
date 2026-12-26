"""Amostras de patrimônio de leitura, sempre em banco de teste."""
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest
from sqlalchemy import create_engine, inspect

from tests.test_mt5_plus_api import LiveFake, make_client, authed, PORT  # noqa: F401


def test_equity_read_does_not_write_and_requires_confirmed_live_identity(make_client):
    client = authed(*make_client(backend=LiveFake()))
    engine = client.app.app.state.ctx.db.engine
    response = client.get("/api/equity")
    assert response.status_code == 200
    empty = response.json()
    assert empty["items"] == [] and empty["scope"] == {
        "login": "123456", "server": "Fake-Demo", "currency": "BRL", "instance": "principal"}
    assert not inspect(engine).has_table("_mt5p_equity_samples")
    for key, wrong in [("instance", "secundaria"), ("server", "outro"), ("currency", "USD"), ("login", "1")]:
        assert client.post("/api/equity/samples", json={**empty["scope"], key: wrong}).status_code == 409
    assert client.post("/api/equity/samples", json=dict(empty["scope"], equity=600)).status_code == 400
    assert not inspect(engine).has_table("_mt5p_equity_samples")
    result = client.post("/api/equity/samples", json=empty["scope"])
    assert result.status_code == 200
    points = result.json()["items"]
    assert len(points) == 1 and points[0]["equity"] == 10150 and points[0]["server_ms"] is None
    assert points[0]["profit"] == 150 and points[0]["margin_free"] == 9650
    assert "Teste" not in result.text
    assert client.get("/api/equity").json()["items"] == points
    with client.websocket_connect(f"ws://127.0.0.1:{PORT}/api/ws") as socket:
        socket.send_json({"op":"subscribe","topics":["equity:principal"]})
        packet = socket.receive_json()
        assert packet["type"] == "state" and packet["snapshot"]
        assert packet["data"]["latest"] == points[0]
        assert packet["data"]["scope"] == empty["scope"]


def test_intraday_preserves_instance_clock_gaps_and_identity(make_client, monkeypatch):
    from types import SimpleNamespace
    from mt5_extracao.api import equity as service
    from mt5_extracao.collector import equity

    backend = LiveFake()
    client = authed(*make_client(backend))
    engine = client.app.app.state.ctx.db.engine
    end = 1720000000
    monkeypatch.setattr(service, "time", SimpleNamespace(time_ns=lambda: end * 10**9))
    assert client.get("/api/equity?hour=24").status_code == 422
    assert client.get(f"/api/equity?hour=0&asof={end+1}").json()["available"] is False
    assert client.get("/api/equity?hour=23").json()["missing_seconds"] == 3600
    assert not inspect(engine).has_table("_mt5p_equity_samples")
    raw = vars(backend.account_info())
    scope = equity.identity(raw)
    for offset in [3600, 3599, 3596, 4]:
        assert equity.record(engine, scope, raw, (end-offset)*1000)
    assert equity.record(engine, dict(scope, instance="outro"), raw, (end-3598)*1000)
    current = client.get("/api/equity?hour=0").json()
    assert current["asof"] == end and current["start"] == end-3599
    assert current["missing_seconds"] == 3597 and len(current["items"]) == 3
    assert current["items"][1]["gap_before"] == 2
    assert client.get("/api/equity").json()["age_ms"] == 4000
    previous = client.get(f"/api/equity?hour=1&asof={end}").json()
    assert previous["latest"]["slot"] == end-3600
    replies = iter((SimpleNamespace(**raw), SimpleNamespace(**dict(raw, currency="USD"))))
    backend.account_info = lambda: next(replies)
    assert client.get("/api/equity?hour=0").json()["available"] is False


def test_equity_observation_is_single_writer_per_account_second_and_keeps_gaps(tmp_path):
    from mt5_extracao.collector import equity
    db = tmp_path / "fixture.sqlite"
    engine = create_engine("sqlite:///" + str(db))
    raw = vars(LiveFake().account_info())
    raw["login"] = 2**53 + 97
    scope = equity.identity(raw)
    assert scope["login"] == str(2**53 + 97)
    barrier = threading.Barrier(2)

    def save(i):
        barrier.wait()
        return equity.record(engine, dict(scope, instance=f"inst-{i}"), raw, 1000 + i)

    with ThreadPoolExecutor(2) as pool:
        assert sorted(pool.map(save, [1, 2])) == [False, True]
    same = equity.history(engine, scope)
    assert len(same["items"]) == 1
    assert same["items"][0]["instance"] in ("inst-1", "inst-2")
    assert not equity.record(engine, scope, raw, 1001)
    assert equity.record(engine, scope, dict(raw, equity=10149, profit=149), 4054)
    assert equity.record(engine, scope, raw, 2077)
    for values in (dict(raw, server="Outro"), dict(raw, login=2**53 + 96)):
        assert equity.record(engine, equity.identity(values), values, 3000)
    with pytest.raises(ValueError):
        equity.record(engine, scope, dict(raw, margin=None), 5000)
    with pytest.raises(ValueError):
        equity.record(engine, scope, dict(raw, equity=float("nan")), 5000)
    with pytest.raises(ValueError):
        equity.record(engine, scope, dict(raw, server="Outro"), 5000)
    engine.dispose()
    other = create_engine("sqlite:///" + str(db))
    try:
        result = equity.history(other, scope)
        assert [row["slot"] for row in result["items"]] == [1, 2, 4]
        assert result["missing_seconds"] == 1 and result["items"][-1]["gap_before"] == 1
        assert result["items"][-1]["equity"] == 10149
    finally:
        other.dispose()


def test_equity_second_observation_keeps_first_receipt_and_reports_conflict(tmp_path):
    from mt5_extracao.collector import equity
    engine = create_engine("sqlite:///" + str(tmp_path / "qa.db"))
    try:
        raw = vars(LiveFake().account_info())
        scope = equity.identity(raw)
        assert equity.record(engine, scope, raw, 1202)
        with pytest.raises(ValueError, match="segundo"):
            equity.record(engine, scope, dict(raw, equity=9999), 1780)
        assert equity.history(engine, scope)["items"][0]["equity"] == 10150
        with pytest.raises(ValueError, match="moeda"):
            equity.record(engine, dict(scope, currency="USD"), dict(raw, currency="USD"), 2202)
    finally:
        engine.dispose()


def test_equity_rechecks_identity_between_observation_and_write(make_client):
    backend = LiveFake()
    client = authed(*make_client(backend=backend))
    scope = client.get("/api/equity").json()["scope"]
    first, other = backend.account_info(), backend.account_info()
    other.login += 1
    replies = iter([first, other])
    backend.account_info = lambda: next(replies)
    assert client.post("/api/equity/samples", json=scope).status_code == 409
    assert not inspect(client.app.app.state.ctx.db.engine).has_table("_mt5p_equity_samples")


def test_session_equity_collector_survives_page_close_and_blocks_another_writer(make_client):
    from mt5_extracao.api.sampler import Supervisor
    from mt5_extracao.collector import equity
    client = authed(*make_client(backend=LiveFake()))
    app = client.app.app
    ctx = app.state.ctx
    scope = client.get("/api/equity").json()["scope"]
    assert not client.get("/api/equity/collector").json()["active"]
    service = app.state.sampler
    service.factory = LiveFake
    other = Supervisor(ctx, factory=LiveFake)
    start = {"scope": scope, "interval": 1}
    for bad in (True, 0, 61, 1.2):
        assert client.post("/api/equity/collector", json=dict(start, interval=bad)).status_code == 400
    try:
        with client.websocket_connect(f"ws://127.0.0.1:{PORT}/api/ws") as socket:
            socket.send_json({"op": "subscribe", "topics": ["equity:principal"]})
            assert socket.receive_json()["data"]["latest"] is None
            opened = client.post("/api/equity/collector", json=start)
            assert opened.status_code == 200 and opened.json()["active"]
            assert client.post("/api/equity/collector", json=start).status_code == 409
        with pytest.raises(ValueError, match="escritor"):
            other.start(scope, 1)
        assert service.wait_samples(2, timeout=10)
        actual = client.get("/api/equity/collector").json()
        assert actual["count"] >= 2 and actual["effective_ms"] > 0
        assert client.post("/api/equity/samples", json=scope).status_code == 409
        assert client.post("/api/equity/collector/stop", json={"generation": "antiga"}).status_code == 409
        assert service.status()["active"]
        stop = client.post("/api/equity/collector/stop", json={"generation": opened.json()["generation"]})
        assert stop.status_code == 200 and not stop.json()["active"]
        assert len(equity.history(ctx.db.engine, scope)["items"]) == stop.json()["count"]
        other.start(scope, 1)
        assert other.wait_samples(1, timeout=10)
    finally:
        service.close()
        other.close()


def test_session_collector_fences_stale_writer_and_simultaneous_manual_sample(tmp_path, monkeypatch):
    from mt5_extracao.collector import equity
    engine = create_engine("sqlite:///" + str(tmp_path / "lease.db"))
    raw = vars(LiveFake().account_info())
    scope = equity.identity(raw)
    clock = [1000]
    monkeypatch.setattr(equity, "_now", lambda: clock[0])
    try:
        equity.claim(engine, scope, "first", 1)
        with pytest.raises(ValueError, match="escritor"):
            equity.record(engine, scope, raw, 2000)
        clock[0] += 90000
        equity.claim(engine, scope, "second", 1)
        equity.release(engine, scope, "first")
        with pytest.raises(ValueError, match="escritor"):
            equity.record(engine, scope, raw, clock[0], owner="first")
        assert equity.record(engine, scope, raw, clock[0], owner="second")
    finally:
        engine.dispose()


class ChangedAccount(LiveFake):
    def account_info(self):
        account = super().account_info()
        if getattr(self, "seen", False):
            account.server = "Outra"
        self.seen = True
        return account


def test_collector_stops_on_mid_read_switch_and_never_uses_default_adapter(make_client):
    client = authed(*make_client(backend=LiveFake()))
    service = client.app.app.state.sampler
    scope = client.get("/api/equity").json()["scope"]
    with pytest.raises(ValueError, match="adaptador"):
        service.start(scope, 1)
    service.factory = ChangedAccount
    try:
        service.start(scope, 1)
        assert not service.wait_samples(1, timeout=10)
        result = service.status()
        assert not result["active"] and "mudou" in result["error"]
        assert not client.get("/api/equity").json()["items"]
    finally:
        service.close()


def _interrupted_source(marker):
    if not marker.exists():
        marker.touch()
        raise SystemExit(2)
    return LiveFake()


def test_collector_worker_recovery_preserves_single_writer(make_client, tmp_path):
    from functools import partial
    client = authed(*make_client(backend=LiveFake()))
    service = client.app.app.state.sampler
    scope = client.get("/api/equity").json()["scope"]
    service.factory = partial(_interrupted_source, tmp_path / "worker-exited")
    try:
        start = service.start(scope, 1)
        assert service.wait_samples(1, timeout=10)
        result = service.stop(start["generation"])
        assert result["restarts"] == 1 and result["count"] >= 1
        assert len(client.get("/api/equity").json()["items"]) == result["count"]
    finally:
        service.close()
