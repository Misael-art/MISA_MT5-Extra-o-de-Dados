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
