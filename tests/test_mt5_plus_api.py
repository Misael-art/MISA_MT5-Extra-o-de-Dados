"""API do MT5 Plus (F0/F1): sessão local, Host/Origin, leitura do terminal com FakeMT5, WebSocket e tópicos."""
import datetime as dt
import time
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
    assert client.post("/api/equity/samples", json={}).status_code == 403
    assert client.post("/api/equity/collector", json={}).status_code == 403
    assert client.post("/api/equity/collector/stop", json={}).status_code == 403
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


def test_health_identifies_the_installed_release_without_disclosing_manifest(make_client, tmp_path, monkeypatch):
    import json

    from mt5_extracao.bootstrap import paths

    monkeypatch.setattr(paths, "PROJECT_ROOT", tmp_path)
    manifest = tmp_path / "mt5x-release.json"
    sha = "1234567890abcdef" * 2 + "12345678"
    manifest.write_text(json.dumps({"app": sha, "other": "metadado privado"}), encoding="utf-8")
    response = authed(*make_client()).get("/api/health")
    assert response.json()["app_sha"] == sha and "metadado privado" not in response.text
    manifest.write_text('{"app":"desconhecido"}', encoding="utf-8")
    assert authed(*make_client()).get("/api/health").json()["app_sha"] is None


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


@pytest.mark.parametrize("count", [1, 2])
def test_super_atr_retries_partial_or_older_terminal_history(make_client, count):
    fake = LiveFake()
    bars = [{"time": 1719400020 + 60 * i, "open": 1.0, "high": 1.1,
             "low": 0.9, "close": 1.0} for i in range(181)]

    def read_rates(_symbol, _tf, _start, size):
        if size == 3:
            return bars[-3:]
        return bars[-1:] if count == 1 else bars[:-1]

    fake.copy_rates_from_pos = read_rates
    client = authed(*make_client(backend=fake))
    path = "/api/robots/super-atr/signals?symbol=WIN%24N"
    report = client.get(path)
    assert report.status_code == 200
    assert report.json()["state"] == "aguardando_dados"
    assert "events" not in report.json()

    fake.copy_rates_from_pos = lambda *_: bars
    recovered = client.get(path).json()
    assert recovered["state"] == "ok", recovered
    assert recovered["events"] == []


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
    assert writes == ["/api/activity/jobs/{kind}/{job_id}", "/api/backtests/batches", "/api/backtests/batches/{batch_id}/resume", "/api/backtests/batches/{job_id}", "/api/backtests/monitor", "/api/backtests/review", "/api/backtests/strategy", "/api/backtests/tester", "/api/campaigns/preview", "/api/campaigns/runs", "/api/campaigns/runs/{job_id}",
                      "/api/chart/drawings", "/api/chart/estimate", "/api/chart/indicators", "/api/chart/layouts",
                      "/api/data/battery", "/api/data/battery-review", "/api/data/battery/{batch_id}/resume", "/api/data/battery/{job_id}", "/api/data/benchmark", "/api/data/contracts", "/api/data/contracts/history", "/api/data/favorites", "/api/data/incremental", "/api/data/resample", "/api/dossier",
                      "/api/equity/collector", "/api/equity/collector/stop", "/api/equity/samples", "/api/experiments", "/api/experiments/protocol-draft", "/api/experiments/requests/{request_id}/evaluate",
                      "/api/experiments/{protocol_id}/access", "/api/experiments/{protocol_id}/requests",
                      "/api/facts/magics", "/api/facts/revisions/{revision_id}/resolve", "/api/facts/sync", "/api/features/materialize", "/api/features/materialize/{job_id}", "/api/instances/registry", "/api/laboratory/ultra-audit", "/api/patterns/attempts/{request_id}/evaluate", "/api/patterns/campaigns",
                      "/api/patterns/campaigns/{protocol_id}/attempts", "/api/patterns/freeze", "/api/presets/check", "/api/presets/import", "/api/presets/open",
                      "/api/presets/{preset_id}/manual", "/api/presets/{preset_id}/rename", "/api/presets/{preset_id}/revision",
                      "/api/resources/archive", "/api/resources/automation", "/api/resources/backup", "/api/resources/cycle", "/api/resources/files", "/api/resources/limits", "/api/resources/orphans", "/api/resources/restore", "/api/resources/restore-backup", "/api/resources/trim", "/api/resources/vacuum",
                      "/api/robots/import", "/api/robots/{key}/backtest", "/api/robots/{key}/battery", "/api/session", "/api/shutdown", "/api/simulation",
                      "/api/simulation/chart/preview", "/api/simulation/harmonic", "/api/simulation/market", "/api/simulation/partials/preview", "/api/simulation/ultra-replay", "/api/studies", "/api/studies/import",
                      "/api/studies/jobs", "/api/studies/jobs/{job_id}", "/api/studies/link-snapshot",
                      "/api/studies/{study_id}/annotations", "/api/studies/{study_id}/protocols",
                      "/api/studies/{study_id}/protocols/{protocol_id}/evaluate",
                      "/api/studies/{study_id}/verify", "/api/terminal/connect", "/api/trades/calendar/import", "/api/trades/compare",
                      "/api/trades/import", "/api/trades/insights", "/api/trades/report", "/api/trades/simulate", "/api/trades/trajectory",
                      "/api/validation/jobs",
                      "/api/validation/jobs/{job_id}"]
    verbs = ("send", "envi", "kill", "flatten", "zerar", "close", "fechar", "modify", "cancel", "start", "stop_all")
    assert not any(word in r.path for r in routes for word in verbs)


@pytest.mark.parametrize("path,limit", [
    ("drawings?source=base&symbol=QA&timeframe=M1", 256*1024),
    ("estimate", 4096),
    ("indicators", 32*1024),
    ("layouts", 32*1024),
])
def test_chart_tools_require_session_and_reject_oversized_and_duplicate_fields(make_client, path, limit):
    client, guard = make_client()
    url = "/api/chart/" + path
    assert client.post(url, json={}).status_code == 403
    client = authed(client, guard)
    assert client.post(url, json={}, headers={"Origin": "http://evil.example"}).status_code == 403
    assert client.post(url, content=b" " * (limit + 1)).status_code == 413
    assert client.post(url, content=b'{"symbol":"QA","symbol":"AUX"}').status_code == 422


def test_recorded_book_requires_session_and_never_probes_the_terminal(make_client):
    client, guard = make_client()
    path = "/api/chart/book"
    assert client.get(path, params={"symbol": "QA"}).status_code == 403
    authed(client, guard)
    assert client.get(path, params={"symbol": "QA"}).status_code == 404
    for bad in (dict(before=-1), dict(before="abc"), dict(symbol="A"*65), dict(symbol="   ")):
        assert client.get(path, params=dict({"symbol": "QA"}, **bad)).status_code == 422


def test_chart_layouts_are_explicit_versioned_and_cannot_arm_the_ticket(make_client):
    client = authed(*make_client())
    url = "/api/chart/layouts"
    items = client.get(url).json()
    assert len(items) == 8 and not any(s["version"] or s["settings"] for s in items)
    settings = dict(name="Mesa de índices", source="terminal", symbol="WIN$N", timeframe="M5",
                    count=300, chart_type="velas", grouped=True, expanded=True, sizes={"side": 350},
                    indicators=["momentum.rsi_14"], watch=["WIN$N", "EURUSD"], tool="depth", combined=True,
                    seconds=30, date_from=None, date_to=None)
    first = dict(slot=2, version=0, settings=settings)
    for extra in (dict(slot=0), dict(version=True), dict(slot=9), dict(settings=None), dict(account=123)):
        assert client.post(url, json=dict(first, **extra)).status_code == 422
    for bad in (dict(source="auto"), dict(one_click=True), dict(account=456), dict(sizes={"side": True}),
                dict(tool="orders"), dict(tool="watch"), dict(seconds=60.5), dict(count=5001), dict(name=" "),
                dict(indicators=["x,y"]), dict(watch=["A", "A"]), dict(watch=["MT5:QA"]), dict(watch=[{}]),
                dict(date_from="2026-02-12"), dict(timeframe="N1"), dict(symbol="T\n")):
        assert client.post(url, json=dict(first, settings=dict(settings, **bad))).status_code == 422
    assert client.get(url).json() == items
    saved = client.post(url, json=first).json()
    assert saved == dict(first, version=1)
    assert client.get(url).json()[1] == saved
    assert client.post(url, json=first).status_code == 409
    cleared = client.post(url, json=dict(saved, settings=None)).json()
    assert cleared == dict(slot=2, version=2, settings=None)
    base = dict(settings, source="base", date_from="2026-03-01", date_to="2026-03-06", tool="", combined=False)
    assert client.post(url, json=dict(cleared, settings=dict(base, date_to="2026-02-31"))).status_code == 422
    assert client.post(url, json=dict(cleared, settings=base)).json()["version"] == 3
    assert client.post(url, json=saved).status_code == 409
    assert client.get(url).json()[1] == dict(slot=2, version=3, settings=base)
    reading = dict(levels=5, cumulative=True, profile=True, bid_ask=False, aggressor="sell",
                   minimum=.5, highlight=20, watch_sort="spread")
    change = dict(slot=2, version=3)
    for bad in (dict(one_click=True), dict(levels=True), dict(cumulative=1), dict(minimum=-1),
                dict(highlight="2"), dict(aggressor="x"), dict(watch_sort="x")):
        assert client.post(url, json=dict(change, settings=dict(settings, reading=dict(reading, **bad)))).status_code == 422
    assert client.post(url, json=dict(change, settings=dict(base, reading=reading))).status_code == 422
    final = dict(settings, reading=reading)
    assert client.post(url, json=dict(change, settings=final)).json()["version"] == 4
    assert client.get(url).json()[1] == dict(slot=2, version=4, settings=final)


def test_chart_delta_requires_the_same_closed_input_and_a_new_terminal_read(make_client, monkeypatch):
    from tests.test_plus_market_flow import MarketFeed

    feed = MarketFeed()
    client = authed(*make_client(feed))
    url = "/api/chart/bars"
    params = dict(source="terminal", symbol="QA", timeframe="M1", count=300, closed_only=True,
                  indicators="momentum.rsi_14,momentum.cci_20")

    def read(**options):
        response = client.get(url, params=dict(params, **options))
        assert response.status_code == 200
        return response.json()

    full = read(closed_revision="")
    revision = full.pop("closed_revision")
    assert len(revision) == 32 and read() == full
    feed.bid += 3
    delta = read(closed_revision=revision)
    assert feed.counts == [300] * 3
    assert "bars" not in delta and "indicators" not in delta and delta["count"] == 300
    assert delta["current_bar"]["close"] == feed.bid / 100 != full["bars"][-1]["close"]
    assert delta["closed_through"] == full["bars"][-2]["time"]
    assert delta["closed_revision"] == revision
    assert {**full, "bars": full["bars"][:-1] + [delta["current_bar"]]} == read()
    assert "closed_revision" not in read(closed_revision=revision, closed_only=False)
    assert "closed_revision" not in read(closed_revision=revision, indicators="")
    assert "bars" in read(closed_revision="x" * 32)
    assert client.get(url, params=dict(params, closed_revision="x" * 33)).status_code == 422
    history = feed.copy_rates_from_pos

    def corrected(*args):
        result = history(*args)
        result["close"][-9] += .01
        return result

    monkeypatch.setattr(feed, "copy_rates_from_pos", corrected)
    revised = read(closed_revision=revision)
    assert revised["closed_revision"] != revision and revised["indicators"] != full["indicators"]
    assert revised["closed_through"] == full["closed_through"]
    for change in (dict(symbol="AUX"), dict(timeframe="M5"), dict(count=299), dict(indicators="momentum.rsi_14")):
        assert "bars" in read(**change, closed_revision=revised["closed_revision"])
    feed.stamp += 60_000
    assert "bars" in read(closed_revision=revised["closed_revision"])
    monkeypatch.setattr(feed, "copy_rates_from_pos", lambda *args: None)
    assert client.get(url, params=dict(params, closed_revision=revision)).status_code == 404
    assert not feed.calls


def test_chart_uses_python_registry_and_the_versioned_cci(make_client):
    client = authed(*make_client(backend=LiveFake()))
    catalog = client.get("/api/chart/catalog").json()
    by_id = {i["id"]: i for i in catalog["indicators"]}
    assert by_id["momentum.cci_20"]["plot"] == "pane"
    assert by_id["momentum.cci_20"]["unit"] == "cci_points"
    assert by_id["channel.donchian_20_current_upper"]["plot"] == "overlay"
    assert by_id["momentum.rsi_14"]["plot"] == "pane"
    data = client.get("/api/chart/bars", params={"symbol": "WIN$N", "timeframe": "M5", "count": 200,
                                                  "indicators": "momentum.rsi_14,trend.alligator_jaw_13,momentum.cci_20"}).json()
    assert data["source"] == "terminal" and len(data["bars"]) == 200
    rsi = next(i for i in data["indicators"] if i["id"] == "momentum.rsi_14")
    assert rsi["points"] and rsi["states"]["WARMUP"] > 0
    jaw = next(i for i in data["indicators"] if i["id"] == "trend.alligator_jaw_13")
    assert jaw["dropped_by_shift"] == 8                     # deslocamento declarado, sem horário inventado

    from statistics import fmean
    cci = next(i for i in data["indicators"] if i["id"] == "momentum.cci_20")
    assert cci["algorithm_version"] == "2.0" and cci["states"]["WARMUP"] == 19
    assert len(cci["points"]) == 181
    assert cci["points"][0]["time"] == data["bars"][19]["time"]
    for end, point in enumerate(cci["points"], 20):
        window = [fmean([bar["high"], bar["low"], bar["close"]]) for bar in data["bars"][end-20:end]]
        mean = fmean(window)
        deviation = fmean(abs(value - mean) for value in window)
        assert point["value"] == pytest.approx((window[-1] - mean) / (.015 * deviation) if deviation else 0.0)


def test_chart_can_load_the_entire_plottable_catalog(make_client):
    client = authed(*make_client(backend=LiveFake()))
    catalog = client.get("/api/chart/catalog").json()["indicators"]
    ids = [item["id"] for item in catalog if item["plot"]]
    assert len(ids) > 12
    query = {"symbol": "WIN$N", "timeframe": "M5", "count": 200}
    response = client.get("/api/chart/bars", params={**query, "indicators": ",".join([*ids, ids[0]])})
    assert response.status_code == 200
    assert [item["id"] for item in response.json()["indicators"]] == ids
    single = client.get("/api/chart/bars", params={**query, "indicators": ids[-1]})
    assert response.json()["indicators"][-1] == single.json()["indicators"][0]


def _seed_eurusd(ctx, mt5, *, server="Fake-Demo"):
    import pandas as pd

    bars = mt5.copy_rates_from_pos("EURUSD", 1, 5, 15)
    frame = pd.DataFrame(bars)
    frame["time"] = pd.to_datetime(frame["time"], unit="s")
    assert ctx.db.save_ohlcv_data("EURUSD", "1 minuto", frame, source={"provider": "mt5", "server": server})
    return frame


def test_chart_distinguishes_explicit_terminal_and_auto(make_client):
    client = authed(*make_client())
    ctx = client.app.app.state.ctx
    seed = _seed_eurusd(ctx, FakeMT5(symbols=["EURUSD"]))
    query = "/api/chart/bars?symbol=EURUSD&timeframe=M1&count=10&source="
    assert client.get(query + "terminal").status_code == 404
    automatic = client.get(query + "auto").json()
    assert automatic == client.get(query + "base").json()
    assert automatic["source"] == "base"
    assert [row["close"] for row in automatic["bars"]] == seed.close.tail(10).tolist()


def _wait_for_extraction(client):
    deadline = time.monotonic() + 12
    while time.monotonic() < deadline:
        job = client.get("/api/data/incremental").json()["job"]
        if job["state"] != "executando":
            return job
        time.sleep(.03)
    pytest.fail("A extração não terminou")


@pytest.mark.parametrize("mode", ["stable", "different_server", "account_switch"])
def test_incremental_keeps_native_origin_and_closed_bars(make_client, monkeypatch, mode):
    class EuroMT5(LiveFake):
        current_login = 1

        def symbol_info(self, symbol):
            return types.SimpleNamespace(custom=False, name=symbol) if symbol == "EURUSD" else None

        def account_info(self):
            return types.SimpleNamespace(login=self.current_login, server="Fake-Demo")

        def copy_rates_range(self, *args):
            if mode == "account_switch":
                self.current_login = 2
            return super().copy_rates_range(*args)

    import mt5_extracao.historical_extractor as historical
    # Do not delay the account-switch test by the extractor backoff.
    monkeypatch.setattr(historical, "time", types.SimpleNamespace(sleep=lambda seconds: None))
    mt5 = EuroMT5(symbols=["EURUSD"])
    client = authed(*make_client(backend=mt5))
    ctx = client.app.app.state.ctx
    seed = _seed_eurusd(ctx, mt5, server="Other-Demo" if mode == "different_server" else "Fake-Demo")
    assert ctx.inventory()["items"][0]["rows"] == 15

    def update():
        response = client.post("/api/data/incremental")
        assert response.status_code == 202, response.text
        return _wait_for_extraction(client)

    if mode == "different_server":
        response = client.post("/api/data/incremental")
        assert response.status_code == 409 and response.json()["state"] == "origem_divergente"
        assert not any(call[0] == "copy_rates_range" for call in mt5.calls)
    elif mode == "account_switch":
        job = update()
        assert job["state"] == "erro" and job["result"]["rows_added"] == 0
        assert "mudou de conta" in job["error"]["message"]
    else:
        job = update()
        assert job["state"] == "concluido", job
        assert job["result"]["rows_added"] == 4
        assert job["source"] == {"provider": "mt5", "server": "Fake-Demo"}
        assert job["result"]["last"] == job["result"]["closed_through"]
        assert dt.datetime.fromisoformat(job["result"]["last"]) < dt.datetime(2024, 6, 28, 17, 59)
        assert ctx.inventory()["items"][0]["rows"] == 19
        job = update()
        assert job["state"] == "concluido" and job["result"]["rows_added"] == 0
        assert any(row["kind"] == "extracao" for row in client.get("/api/activity/jobs").json()["items"])
        return
    assert ctx.db.load_ohlcv("EURUSD", "1 minuto").time.tolist() == seed.time.tolist()


def test_cancel_extraction_preserves_inflight_block_and_can_resume(make_client, monkeypatch):
    from threading import Event

    from mt5_extracao.historical_extractor import HistoricalExtractor

    entered = Event()
    release = Event()
    cancellations = []
    original_cancel = HistoricalExtractor.cancel_extraction

    def cancel_once(extractor):
        cancellations.append(extractor)
        original_cancel(extractor)

    monkeypatch.setattr(HistoricalExtractor, "cancel_extraction", cancel_once)

    class DelayedMT5(LiveFake):
        def symbol_info(self, symbol):
            return types.SimpleNamespace(custom=False, name=symbol)

        def copy_rates_range(self, *args):
            entered.set()
            assert release.wait(8), "test must release the in-flight terminal read"
            return super().copy_rates_range(*args)

    mt5 = DelayedMT5(symbols=["EURUSD"])
    client = authed(*make_client(backend=mt5))
    ctx = client.app.app.state.ctx
    seed = _seed_eurusd(ctx, mt5)
    selector = {"symbol": "EURUSD", "timeframe": "M1"}
    response = client.post("/api/data/incremental", json=selector)
    assert response.status_code == 202, response.text
    job_id = response.json()["job_id"]
    try:
        assert entered.wait(3)
        for _ in range(2):
            canceled = client.delete(f"/api/activity/jobs/extracao/{job_id}").json()
            assert canceled["state"] == "executando" and canceled["cancel_requested"]
        latest = client.get("/api/data/incremental").json()["job"]
        assert latest["cancel_requested"]
        assert len(cancellations) == 1
    finally:
        release.set()

    stopped = _wait_for_extraction(client)
    assert stopped["state"] == "cancelado" and stopped["result"]["rows_added"] == 4
    saved = ctx.db.load_ohlcv("EURUSD", "1 minuto")
    assert saved.time.head(len(seed)).tolist() == seed.time.tolist()
    assert saved.time.is_unique
    assert client.post("/api/data/incremental", json=selector).status_code == 202
    resumed = _wait_for_extraction(client)
    assert resumed["state"] == "concluido" and resumed["result"]["rows_added"] == 0
    assert ctx.db.load_ohlcv("EURUSD", "1 minuto").time.tolist() == saved.time.tolist()


@pytest.mark.parametrize("behavior", ["complete", "cancel", "partial"])
def test_historical_extraction_batches_keep_results_and_cancellation_per_series(make_client, monkeypatch, behavior):
    from threading import Event

    from mt5_extracao import historical_extractor

    started, release = Event(), Event()
    monkeypatch.setattr(historical_extractor, "time", types.SimpleNamespace(sleep=lambda seconds: None))

    class BatchMT5(LiveFake):
        def symbol_info(self, symbol):
            return types.SimpleNamespace(custom=False, name=symbol) if symbol in self.symbols else None

        def copy_rates_from_pos(self, symbol, timeframe, start_pos, count):
            bars = super().copy_rates_from_pos(symbol, timeframe, start_pos, count)
            if symbol == "GBPUSD":
                bars["time"] -= 15 * 60
            return bars

        def copy_rates_range(self, symbol, *args):
            if behavior == "cancel" and symbol == "EURUSD":
                started.set()
                assert release.wait(8)
            if behavior == "partial" and symbol == "GBPUSD":
                return None
            return super().copy_rates_range(symbol, *args)

    mt5 = BatchMT5(symbols=["EURUSD", "GBPUSD", "USDJPY"])
    client = authed(*make_client(backend=mt5))
    db = client.app.app.state.ctx.db
    selector = {"symbols": ["EURUSD", "GBPUSD", "USDJPY"], "timeframe": "M15",
                "period": {"start": "2024-06-27", "end": "2024-06-27"}}
    invalid = client.post("/api/data/incremental", json={**selector, "symbols": ["EURUSD", "INCORRETO"]})
    assert invalid.status_code == 409 and invalid.json()["state"] == "simbolo_indisponivel"
    assert all(name != "copy_rates_range" for name, _, _ in mt5.calls)
    response = client.post("/api/data/incremental", json=selector)
    assert response.status_code == 202, response.json()
    job = response.json()
    assert job["request"] == selector and job["total"] == 3
    if behavior == "cancel":
        try:
            assert started.wait(4)
            row = next(row for row in client.get("/api/activity/jobs").json()["items"] if row["job_id"] == job["job_id"])
            assert "3 ativos" in row["title"] and row["current"] == 0
            assert client.post("/api/data/incremental", json=selector).status_code == 409
            assert client.delete(f"/api/activity/jobs/extracao/{job['job_id']}").json()["cancel_requested"]
        finally:
            release.set()

    finished = _wait_for_extraction(client)
    assert finished["state"] == {"complete": "concluido", "cancel": "cancelado", "partial": "erro"}[behavior]
    rows = finished["result"]["series"]
    assert [row["symbol"] for row in rows] == selector["symbols"]
    assert rows[0]["result"]["rows_added"] == 36
    expected = {"complete": ["concluido"] * 3, "partial": ["concluido", "erro", "concluido"],
                "cancel": ["cancelado", "nao_iniciada", "nao_iniciada"]}[behavior]
    assert [row["state"] for row in rows] == expected
    assert len(db.load_ohlcv("GBPUSD", "15 minutos")) == (36 if behavior == "complete" else 0)
    assert len(db.load_ohlcv("USDJPY", "15 minutos")) == (0 if behavior == "cancel" else 36)
    if behavior != "partial":
        assert client.post("/api/data/incremental", json=selector).status_code == 202
        resumed = _wait_for_extraction(client)
        assert resumed["state"] == "concluido"
        assert [row["result"]["rows_added"] for row in resumed["result"]["series"]] == (
            [0, 36, 36] if behavior == "cancel" else [0, 0, 0])
    if behavior == "complete":
        incremental = {key: value for key, value in selector.items() if key != "period"}
        assert client.post("/api/data/incremental", json=incremental).status_code == 202
        updated = _wait_for_extraction(client)
        assert updated["state"] == "concluido"
        current = [row["result"] for row in updated["result"]["series"]]
        assert all(row["last"] == row["closed_through"] and row["rows_added"] > 0 for row in current)
        assert current[0]["last"] == current[2]["last"] == "2024-06-28T17:30:00"
        assert current[1]["last"] == "2024-06-28T17:15:00"


def test_explicit_extraction_period_limits_writes_and_reports_empty_period(make_client):
    import pandas as pd

    from mt5_extracao.timeframes import Timeframe

    class NativeMT5(LiveFake):
        def symbol_info(self, symbol):
            return types.SimpleNamespace(custom=False, name=symbol) if symbol in self.symbols else None

    mt5 = NativeMT5(symbols=["EURUSD"])
    client = authed(*make_client(backend=mt5))
    ctx = client.app.app.state.ctx
    _seed_eurusd(ctx, mt5)
    original = ctx.db.load_ohlcv("EURUSD", Timeframe.M1.label)
    selector = {"symbol": "EURUSD", "timeframe": "M1"}

    def extract(start, end):
        response = client.post("/api/data/incremental",
                               json={**selector, "period": {"start": start, "end": end}})
        assert response.status_code == 202, response.json()
        return _wait_for_extraction(client)

    for invalid in (None, {"start": "20240627", "end": "2024-06-27"},
                    {"start": "2024-06-28", "end": "2024-06-27"}):
        response = client.post("/api/data/incremental", json={**selector, "period": invalid})
        assert response.status_code == 422 and response.json()["state"] == "periodo_invalido"
    too_late = client.post("/api/data/incremental",
                           json={**selector, "period": {"start": "2024-06-29", "end": "2024-06-30"}})
    assert too_late.status_code == 409 and too_late.json()["state"] == "periodo_sem_barras_fechadas"

    history = extract("2024-06-27", "2024-06-27")
    assert history["state"] == "concluido" and history["mode"] == "history"
    assert history["request"]["period"] == {"start": "2024-06-27", "end": "2024-06-27"}
    assert history["result"]["period_has_bars"] is True
    assert history["result"]["period_through"] == "2024-06-27T23:59:59"
    bars = ctx.db.load_ohlcv("EURUSD", Timeframe.M1.label)
    assert (bars["time"].dt.date == dt.date(2024, 6, 27)).sum() == 540
    pd.testing.assert_frame_equal(bars[bars["time"].dt.date != dt.date(2024, 6, 27)].reset_index(drop=True),
                                  original.reset_index(drop=True))
    assert extract("2024-06-27", "2024-06-27")["result"]["rows_added"] == 0
    empty = extract("2024-06-23", "2024-06-23")
    assert empty["state"] == "concluido" and empty["result"]["period_has_bars"] is False

    clipped = extract("2024-06-28", "2024-06-30")
    assert clipped["state"] == "concluido"
    assert clipped["result"]["period_through"] == clipped["result"]["closed_through"] == "2024-06-28T17:58:00"
    assert ctx.db.load_ohlcv("EURUSD", Timeframe.M1.label)["time"].max() == dt.datetime(2024, 6, 28, 17, 58)


def test_data_extraction_first_load_then_incremental_for_selected_series(make_client):
    from mt5_extracao import resample
    from mt5_extracao.timeframes import Timeframe

    class FxMT5(LiveFake):
        newer_bar = False

        def symbol_info(self, symbol):
            return types.SimpleNamespace(custom=False, name=symbol) if symbol in self.symbols else None

        def copy_rates_from_pos(self, symbol, timeframe, start_pos, count):
            bars = super().copy_rates_from_pos(symbol, timeframe, start_pos, count)
            if self.newer_bar and start_pos:
                bars["time"] += 5 * 60
            return bars

    mt5 = FxMT5(symbols=["EURUSD", "GBPUSD"])
    client = authed(*make_client(backend=mt5))
    db = client.app.app.state.ctx.db
    selector = {"symbol": "GBPUSD", "timeframe": "M5"}
    assert client.post("/api/data/incremental", json={**selector, "timeframe": "M7"}).status_code == 422
    assert client.post("/api/data/incremental", json=selector).status_code == 202
    first = _wait_for_extraction(client)
    assert first["state"] == "concluido" and first["mode"] == "initial"
    assert first["request"] == selector
    assert first["result"]["previous_last"] is None
    assert first["result"]["rows"] > 50
    assert db.load_ohlcv("EURUSD", Timeframe.M5.label).empty

    mt5.newer_bar = True
    assert client.post("/api/data/incremental", json=selector).status_code == 202
    second = _wait_for_extraction(client)
    assert second["state"] == "concluido" and second["mode"] == "incremental"
    assert second["result"]["rows_added"] == 1
    assert second["result"]["previous_last"] == first["result"]["last"]
    bars = client.get("/api/chart/bars", params={**selector, "count": 10, "source": "base"}).json()
    assert bars["symbol"] == "GBPUSD" and bars["timeframe"] == "M5"

    resample.resample_symbol(db, "GBPUSD", Timeframe.M5, [Timeframe.M15])
    calls = len(mt5.calls)
    response = client.post("/api/data/incremental", json={**selector, "timeframe": "M15"})
    assert response.status_code == 409 and response.json()["state"] == "serie_montada"
    assert len(mt5.calls) == calls


def test_facts_sync_and_performance_from_terminal(make_client):
    client = authed(*make_client(backend=LiveFake()))
    first = client.post("/api/facts/sync", json={"days": 30}).json()
    again = client.post("/api/facts/sync", json={"days": 30}).json()
    assert first["added"] == 2 and again["added"] == 0
    perf = client.get("/api/performance").json()
    assert perf["summary"]["n"] == 1 and perf["summary"]["net"] == pytest.approx(48.0)
    assert perf["summary"]["metric_version"] == 2
    assert perf["summary"]["win_rate"] == perf["summary"]["win_rate_decided"] == 1.0
    assert perf["ranking"][0]["magic"] == 7
    calendar = client.get("/api/calendar").json()
    assert calendar["days"][0]["date"] == "2024-06-26" and calendar["grouping"] == "saída"


class SwitchingFake(LiveFake):
    """Terminal cuja conta é trocável, com deals por conta, None do MT5 e campos nativos extras."""

    def __init__(self, login=123456, server="Fake-Demo"):
        super().__init__()
        self.login, self.server, self.deals_result, self.switch_during_read, self.raise_on_read = login, server, "default", None, False

    def account_info(self):
        base = super().account_info()
        base.login, base.server = self.login, self.server
        return base

    def last_error(self):
        return (-1, "Terminal: Call failed")

    def history_deals_get(self, date_from, date_to):
        if self.raise_on_read:
            raise ConnectionError("ponte caiu")
        if self.switch_during_read is not None:
            self.login, self.server = self.switch_during_read
        if self.deals_result != "default":
            return self.deals_result
        rows = super().history_deals_get(date_from, date_to)
        for row in rows:
            row.campo_nativo_novo = f"preservado-{self.login}"
        return rows


def _stored(client):
    return client.get("/api/facts/accounts").json()["accounts"]


class OrderHistoryFake(SwitchingFake):
    """Terminal com ``history_orders_get`` controlável (somente leitura)."""

    def __init__(self):
        super().__init__()
        self.order_result, self.switch_during_orders, self.order_reads = "default", None, 0

    def history_orders_get(self, date_from, date_to):
        self.order_reads += 1
        if self.switch_during_orders is not None:
            self.login, self.server = self.switch_during_orders
        if self.order_result != "default":
            return self.order_result
        return (types.SimpleNamespace(ticket=20, position_id=30, time_setup=1719399990, time_done=1719400000,
                                      time_done_msc=1719400000040, type=0, state=4, magic=7, symbol="WIN$N",
                                      volume_initial=1.0, volume_current=0.0, price_open=100.0,
                                      campo_nativo_novo=f"histórico-{self.server}"),)


def test_history_orders_are_idempotent_and_scoped_after_restart(make_client):
    fake = OrderHistoryFake()
    client = authed(*make_client(backend=fake))
    request = {"days": 30, "include_orders": True}
    before = client.get("/api/facts/orders").json()
    assert before["state"] in ("historico_ausente", "conta_indisponivel") and before["available"] is False

    plain = client.post("/api/facts/sync", json={"days": 30}).json()
    assert plain["orders"] == {"state": "nao_solicitado"} and fake.order_reads == 0
    assert client.get("/api/facts/orders").json()["state"] == "historico_ausente"

    first = client.post("/api/facts/sync", json=request).json()
    repeat = client.post("/api/facts/sync", json=request).json()
    assert first["orders"]["state"] == "ok" and first["orders"]["read"] == repeat["orders"]["read"] == 1
    assert (first["orders"]["added"], repeat["orders"]["added"], repeat["orders"]["divergent"]) == (1, 0, 0)

    fake.server = "Outra-Demo"
    assert client.post("/api/facts/sync", json=request).json()["orders"]["added"] == 1
    offline = authed(*make_client())
    assert offline.get("/api/facts/orders").json()["state"] == "conta_ambigua"
    for server in ("Fake-Demo", "Outra-Demo"):
        scope = {"login": fake.login, "server": server}
        history = offline.get("/api/facts/orders", params=scope).json()
        assert history["account"] == scope and history["total"] == 1 and history["next"] is None
        assert [order["ticket"] for order in history["items"]] == [20]
        assert history["items"][0]["campo_nativo_novo"] == f"histórico-{server}"
        assert history["items"][0]["provenance"]["instance"] == "principal"
        assert history["last_sync"]["account_currency"] == "BRL"


def test_order_history_distinguishes_empty_unavailable_divergent_and_identity_change(make_client):
    fake = OrderHistoryFake()
    client = authed(*make_client(backend=fake))
    request = {"days": 30, "include_orders": True}
    assert client.get("/api/facts/orders").json()["state"] == "historico_ausente"
    fake.switch_during_orders = (999, "Outra-Demo")
    changed = client.post("/api/facts/sync", json=request).json()
    assert changed["state"] == "identidade_alterada" and _stored(client) == []

    fake.switch_during_orders, fake.login, fake.server = None, 123456, "Fake-Demo"
    assert client.post("/api/facts/sync", json={"days": 30}).json()["orders"]["state"] == "nao_solicitado"
    assert client.get("/api/facts/orders").json()["state"] == "historico_ausente"
    fake.order_result = ()
    empty = client.post("/api/facts/sync", json=request).json()
    assert empty["orders"]["state"] == "vazio" and empty["orders"]["read"] == 0
    confirmed = client.get("/api/facts/orders").json()
    assert confirmed["available"] and confirmed["items"] == [] and confirmed["last_sync"]["state"] == "vazio"

    fake.order_result = None
    failed = client.post("/api/facts/sync", json=request).json()
    assert failed["ok"] and failed["orders"]["state"] == "indisponivel" and failed["orders"]["error"]
    assert "continua a da última leitura confirmada" in failed["message"]
    failed_history = client.get("/api/facts/orders").json()
    assert failed_history["last_sync"] == confirmed["last_sync"]
    assert failed_history["last_attempt"]["read"] is None and failed_history["state"] == "indisponivel"
    assert client.get("/api/performance").json()["last_sync"]["observed_at_utc"] == failed["observed_at_utc"]

    fake.order_result = "default"
    assert client.post("/api/facts/sync", json=request).json()["orders"]["added"] == 1
    before = client.get("/api/facts/orders").json()
    assert before["recovered"] and before["total"] == 1
    original = fake.history_orders_get(None, None)[0]
    fake.order_result = (original, types.SimpleNamespace(ticket=21, state=4))
    partial = client.post("/api/facts/sync", json=request).json()
    assert partial["ok"] and partial["orders"]["state"] == "parcial" and partial["orders"]["read"] == 2
    history = client.get("/api/facts/orders").json()
    assert history["state"] == "parcial" and history["last_sync"] == before["last_sync"] and history["total"] == 1
    fake.order_result = (types.SimpleNamespace(**{**vars(original), "state": 2}),)
    divergent = client.post("/api/facts/sync", json=request).json()
    assert (divergent["orders"]["added"], divergent["orders"]["divergent"]) == (0, 1)
    history = client.get("/api/facts/orders").json()
    assert history["state"] == "divergente" and history["items"][0]["state"] == 4
    assert history["last_sync"] == before["last_sync"] and history["last_attempt"]["divergent_tickets"] == [20]
    fake.order_result = "default"
    client.post("/api/facts/sync", json=request)
    assert client.get("/api/facts/orders").json()["recovered"]


def test_order_history_pages_without_gaps_or_repeats(make_client):
    fake = OrderHistoryFake()
    client = authed(*make_client(backend=fake))
    def order(ticket, time_done):
        return types.SimpleNamespace(ticket=ticket, time_done=time_done, type=0, state=4, symbol="WIN$N",
                                     magic=7, volume_initial=1.25, volume_current=0)

    fake.order_result = tuple(order(1000 + i, 1719400000 + i // 2) for i in range(260))
    request = {"days": 30, "include_orders": True}
    assert client.post("/api/facts/sync", json=request).json()["orders"]["added"] == 260
    first = client.get("/api/facts/orders").json()
    assert len(first["items"]) == 250 and first["total"] == 260 and first["next"]
    fake.order_result += (order(2001, 1719500000), order(2002, 1719400000))
    assert client.post("/api/facts/sync", json=request).json()["orders"]["added"] == 2
    second = client.get("/api/facts/orders", params={"cursor": first["next"]}).json()
    assert len(second["items"]) == 10 and second["total"] == 260 and second["next"] is None
    read = first["items"] + second["items"]
    assert [o["ticket"] for o in read] == list(range(1259, 999, -1))
    assert all(o["volume_initial"] > 0 and o["volume_current"] == 0 for o in read)
    assert client.get("/api/facts/orders").json()["total"] == 262
    assert client.get("/api/facts/orders", params={"cursor": "x"}).status_code == 422
    other = client.get("/api/facts/orders", params={"cursor": first["next"], "login": 123456, "server": "Outro"})
    assert other.status_code == 409


def test_recent_sync_limits_both_sources_and_rechecks_old_deals_after_a_week(make_client):
    import datetime as dt
    from mt5_extracao.collector import account_facts

    now = dt.datetime.now(dt.timezone.utc)
    old_time = int((now - dt.timedelta(days=40)).timestamp())

    class WindowedFake(OrderHistoryFake):
        exit_commission = -1

        def history_deals_get(self, date_from, date_to):
            start = int(date_from.replace(tzinfo=dt.timezone.utc).timestamp())
            if old_time < start:
                return ()
            entry, exit_ = super().history_deals_get(date_from, date_to)
            return (types.SimpleNamespace(**{**vars(entry), "time": old_time, "time_msc": old_time * 1000}),
                    types.SimpleNamespace(**{**vars(exit_), "time": old_time + 60, "time_msc": (old_time + 60) * 1000,
                                             "commission": self.exit_commission}))

    fake = WindowedFake()
    fake.order_result = None
    client = authed(*make_client(backend=fake))
    request = {"days": 90, "include_orders": True, "mode": "recente"}
    first = client.post("/api/facts/sync", json=request).json()
    assert first["ok"] and first["added"] == 2 and first["window"]["days"] == 90
    assert first["orders"]["state"] == "indisponivel"
    fake.order_result = "default"
    restart_orders = client.post("/api/facts/sync", json=request).json()
    assert restart_orders["window"]["days"] == 7 and restart_orders["added"] == 0
    assert restart_orders["orders"]["window"]["days"] == 90 and restart_orders["orders"]["added"] == 1

    fake.exit_commission = -3
    repeat = client.post("/api/facts/sync", json=request).json()
    assert repeat["window"]["days"] == repeat["orders"]["window"]["days"] == 7
    assert repeat["added"] == repeat["revisions"]["financial"] == 0
    db = client.app.app.state.ctx.db
    with db.engine.begin() as connection:
        for table in (account_facts.syncs, account_facts.order_syncs):
            connection.execute(table.update().where(table.c.days == 90).values(
                observed_at_utc=(now - dt.timedelta(days=8)).isoformat()))
    weekly = client.post("/api/facts/sync", json=request).json()
    assert weekly["window"]["days"] == weekly["orders"]["window"]["days"] == 90
    assert weekly["added"] == 0 and weekly["revisions"]["pending_total"] == 1
    assert [account["deals"] for account in _stored(client)] == [2]

    full = client.post("/api/facts/sync", json={**request, "mode": "integral"}).json()
    assert full["window"]["days"] == full["orders"]["window"]["days"] == 90
    assert full["revisions"]["known"] == 1 and full["revisions"]["pending_total"] == 1


def test_sync_refuses_to_write_when_the_account_changes_or_is_unknown(make_client):
    fake = SwitchingFake()
    client = authed(*make_client(backend=fake))
    fake.switch_during_read = (999, "Outro-Server")
    result = client.post("/api/facts/sync", json={"days": 30}).json()
    assert result["ok"] is False and result["state"] == "identidade_alterada" and result["added"] == 0
    assert _stored(client) == []
    fake.switch_during_read, fake.login = None, 0                     # conta indeterminada
    result = client.post("/api/facts/sync", json={"days": 30}).json()
    assert result["state"] == "indisponivel" and _stored(client) == []


def test_sync_distinguishes_failure_unavailable_empty_and_partial(make_client):
    fake = SwitchingFake()
    client = authed(*make_client(backend=fake))
    fake.deals_result = None
    result = client.post("/api/facts/sync", json={"days": 30}).json()
    assert (result["ok"], result["state"]) == (False, "indisponivel") and "last_error" in result["message"]
    fake.deals_result = ()
    result = client.post("/api/facts/sync", json={"days": 30}).json()
    assert (result["ok"], result["state"], result["read"]) == (True, "vazio", 0)
    fake.deals_result, fake.raise_on_read = "default", True
    result = client.post("/api/facts/sync", json={"days": 30}).json()
    assert (result["ok"], result["state"]) == (False, "falha") and "ponte caiu" in result["message"]
    fake.raise_on_read = False
    only_exit = SwitchingFake().history_deals_get(None, None)[1:]
    fake.deals_result = only_exit
    result = client.post("/api/facts/sync", json={"days": 30}).json()
    assert (result["ok"], result["state"], result["uncovered_positions"]) == (True, "parcial", [30])
    assert result["incomplete_count"] == 1
    assert result["incomplete_reasons"] == {"entrada_fora_da_janela": 1}
    perf = client.get("/api/performance").json()
    assert perf["summary"]["n"] == 0 and perf["incomplete_count"] == 1
    assert client.get("/api/positions").json()["available"] is True


def test_sync_receipt_survives_restart_and_keeps_empty_reading_distinct(make_client):
    fake = SwitchingFake(login=42)
    fake.deals_result = ()
    first = authed(*make_client(backend=fake))
    empty = first.post("/api/facts/sync", json={"days": 30}).json()
    assert empty["state"] == "vazio" and empty["read"] == 0

    offline = authed(*make_client())
    assert _stored(offline) == [{"login": 42, "server": "Fake-Demo", "deals": 0, "last_time": None}]
    performance = offline.get("/api/performance").json()
    calendar = offline.get("/api/calendar").json()
    assert performance["summary"]["n"] == 0 and performance["summary"].get("net") is None
    assert calendar["days"] == []
    receipt = performance["last_sync"]
    assert receipt == calendar["last_sync"]
    assert (receipt["state"], receipt["read"], receipt["added"]) == ("vazio", 0, 0)
    assert receipt["observed_at_utc"] == empty["observed_at_utc"]
    assert receipt["window"] == empty["window"] and receipt["instance"] == "principal"

    fake.deals_result = None
    failed = first.post("/api/facts/sync", json={"days": 7}).json()
    assert failed["state"] == "indisponivel"
    assert offline.get("/api/performance").json()["last_sync"] == receipt
    unknown = offline.get("/api/performance", params={"login": 42, "server": "Outro-Demo"}).json()
    assert unknown["state"] == "historico_ausente"


def test_sync_is_idempotent_concurrent_preserves_native_fields_and_isolates_accounts(make_client, tmp_path):
    import json
    from concurrent.futures import ThreadPoolExecutor
    fake = SwitchingFake()
    client = authed(*make_client(backend=fake))
    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(lambda _: client.post("/api/facts/sync", json={"days": 30}).json(), range(4)))
    assert sorted(r["added"] for r in results) == [0, 0, 0, 2] and all(r["ok"] for r in results)
    fake.login, fake.server = 777, "Outra-Demo"
    assert client.post("/api/facts/sync", json={"days": 30}).json()["added"] == 2
    assert {(a["login"], a["server"], a["deals"]) for a in _stored(client)} == {(123456, "Fake-Demo", 2), (777, "Outra-Demo", 2)}
    from sqlalchemy import create_engine
    from mt5_extracao.collector import account_facts
    engine = create_engine(f"sqlite:///{tmp_path / 'base.db'}")
    first = account_facts.load_deals(engine, 123456, "Fake-Demo")
    assert json.loads(first[0]["raw_json"])["campo_nativo_novo"] == "preservado-123456"
    assert json.loads(account_facts.load_deals(engine, 777, "Outra-Demo")[0]["raw_json"])["campo_nativo_novo"] == "preservado-777"
    perf = client.get("/api/performance", params={"login": 777, "server": "Outra-Demo"}).json()
    assert perf["account"] == {"login": 777, "server": "Outra-Demo"} and perf["summary"]["n"] == 1


@pytest.mark.parametrize(("path", "params"), [
    ("/api/performance", {}),
    ("/api/calendar", {}),
    ("/api/calendar/day", {"date": "2024-06-26"}),
    ("/api/operate/history", {}),
])
def test_account_history_never_falls_back_to_a_different_identity(make_client, path, params):
    from mt5_extracao.collector import account_facts

    fake = SwitchingFake(login=91001, server="Demo-A")
    client = authed(*make_client(backend=fake))
    db = client.app.app.state.ctx.db
    rows = [vars(row) for row in fake.history_deals_get(None, None)]
    account_facts.ingest_deals(db.engine, 91001, "Demo-A", rows)
    assert client.get(path, params=params).json()["account"] == {"login": 91001, "server": "Demo-A"}

    for incomplete in ({"login": 91002}, {"server": "Demo-B"}, {"login": 0, "server": "Demo-B"},
                       {"login": 2**63, "server": "Demo-B"}, {"login": 91002, "server": " "}):
        result = client.get(path, params={**params, **incomplete}).json()
        assert result["state"] == "conta_invalida" and result["available"] is False
        assert "account" not in result

    fake.server = "Demo-B"
    assert client.get(path, params=params).json()["state"] == "historico_ausente"
    fake.login = 0
    assert client.get(path, params=params).json()["account"] == {"login": 91001, "server": "Demo-A"}

    account_facts.ingest_deals(db.engine, 91001, "Demo-B", rows)
    assert client.get(path, params=params).json()["state"] == "conta_ambigua"
    explicit = client.get(path, params={**params, "login": 91001, "server": "Demo-B"}).json()
    assert explicit["account"] == {"login": 91001, "server": "Demo-B"}
    absent = client.get(path, params={**params, "login": 91001, "server": "Demo-C"}).json()
    assert absent["state"] == "historico_ausente" and absent["available"] is False


def test_corrected_deal_is_held_out_of_every_projection_until_decided(make_client):
    import types
    fake = SwitchingFake()
    client = authed(*make_client(backend=fake))
    assert client.post("/api/facts/sync", json={"days": 30}).json()["added"] == 2
    original = SwitchingFake().history_deals_get(None, None)
    corrected = (original[0], types.SimpleNamespace(**{**vars(original[1]), "commission": -3.0}))
    fake.deals_result = corrected
    result = client.post("/api/facts/sync", json={"days": 30}).json()
    assert result["ok"] and result["added"] == 0
    assert result["revisions"] == {"retransmitted": 1, "metadata": 0, "financial": 1, "known": 0, "pending_total": 1}
    assert "fora dos totais até a decisão" in result["message"]

    perf = client.get("/api/performance").json()
    assert perf["summary"]["n"] == 0 and perf["incomplete_reasons"] == {"fato_em_revisao": 1}
    assert perf["fact_revisions"]["pending"] == 1
    [pending] = perf["fact_revisions"]["pending_items"]
    assert pending["fields"] == [{"field": "commission", "current": -1.0, "observed": -3.0}]
    calendar = client.get("/api/calendar").json()
    assert calendar["days"] == [] and calendar["fact_revisions"]["pending"] == 1
    history = client.get("/api/operate/history").json()
    assert all(o["status"] == "incompleta" for o in history["operations"] if o["position_id"] == 30)

    preview_url = f"/api/facts/revisions/{pending['id']}"
    url = f"{preview_url}/resolve"
    account = {"login": 123456, "server": "Fake-Demo"}
    assert client.post(url, json={**account, "decision": "aplicar"}).status_code == 422
    assert client.post(url, json={"login": 123456, "decision": "aplicar", "reason": "ok ok"}).status_code == 422
    body = {**account, "decision": "aplicar", "reason": "relatório do MT5 conferido"}
    assert client.post(url, json=body).status_code == 428
    preview = client.get(preview_url, params={**account, "decision": "aplicar"}).json()
    body["expected_version"] = preview["version"]
    wrong = client.post(url, json={**body, "server": "Outro"})
    assert wrong.status_code == 404 and wrong.json()["state"] == "revisao_inexistente"
    assert client.post("/api/facts/revisions/999/resolve", json=body).status_code == 404
    done = client.post(url, json=body).json()
    assert done["ok"] and done["revision"]["state"] == "aplicada"
    assert client.post(url, json=body).status_code == 409

    perf = client.get("/api/performance").json()
    assert perf["summary"]["net"] == pytest.approx(46.0) and perf["fact_revisions"]["pending"] == 0
    assert perf["operations"][0]["revised_deals"] == [11]
    day = client.get("/api/calendar/day", params={"date": "2024-06-26"}).json()
    assert day["summary"]["net"] == pytest.approx(46.0)
    listed = client.get("/api/facts/revisions", params=account).json()
    assert listed["summary"]["applied"] == 1 and listed["revisions"][0]["history"][0]["actor"] == "operador"
    assert client.post("/api/facts/sync", json={"days": 30}).json()["revisions"]["retransmitted"] == 2
    events, _, _ = client.app.app.state.ctx.events.since(0)
    assert any(e["kind"] == "fatos da conta" and "aplicar → aplicada" in e["message"] for e in events)


def test_stale_deal_confirmation_refreshes_all_projections(make_client):
    from mt5_extracao.collector import account_facts
    from tests.test_mt5_plus_account_facts import _qa_pair

    client = authed(*make_client())
    engine = client.app.app.state.ctx.db.engine
    account = {"login": 11, "server": "QA"}
    for changes in ({}, {"commission": -3}, {"commission": -3, "profit": 16}):
        account_facts.ingest(engine, 11, "QA", _qa_pair(**changes), source="QA Fake")
    newer, older = account_facts.list_revisions(engine, 11, "QA", state="pendente")

    def preview(revision):
        response = client.get(f"/api/facts/revisions/{revision['id']}", params={**account, "decision": "aplicar"})
        assert response.status_code == 200
        return response.json()

    def apply(proposal):
        return client.post(f"/api/facts/revisions/{proposal['id']}/resolve", json={
            **account, "decision": "aplicar", "reason": "QA conferido", "expected_version": proposal["version"],
        })

    stale = preview(older)
    assert apply(preview(newer)).status_code == 200
    response = apply(stale)
    assert response.status_code == 409 and response.json()["state"] == "versao_desatualizada"
    perf = client.get("/api/performance", params=account).json()
    assert perf["summary"]["n"] == 0 and not perf["ranking"] and not perf["curve"]
    assert client.get("/api/calendar", params=account).json()["days"] == []
    [waiting] = perf["fact_revisions"]["pending_items"]
    current = preview(older)
    assert waiting["fields"] == current["fields"] == [{"field": "profit", "current": 16, "observed": 10}]
    assert current["history"] == [] and current["source"] == "QA Fake"
    assert apply(current).status_code == 200
    perf = client.get("/api/performance", params=account).json()
    cal = client.get("/api/calendar", params=account).json()
    assert perf["summary"]["n"] == 1
    assert perf["summary"]["net"] == perf["ranking"][0]["net"] == perf["curve"][0]["value"] == cal["days"][0]["net"] == 6


@pytest.mark.parametrize("body", [{"days": "abc"}, {"days": 0}, {"days": 99999}, {"days": True}, {"days": 1.5},
                                  {"include_orders": "true"}, {"mode": "outro"}, [1, 2]])
def test_sync_validates_its_parameters(make_client, body):
    client = authed(*make_client(backend=SwitchingFake()))
    response = client.post("/api/facts/sync", json=body)
    if isinstance(body, list):                      # corpo que não é objeto: usa o padrão documentado
        assert response.status_code == 200
    else:
        assert response.status_code == 422 and response.json()["state"] == "parametro_invalido"
    assert _stored(client) == [] or isinstance(body, list)


def test_missing_native_cost_field_stays_none_not_zero(make_client, tmp_path):
    fake = SwitchingFake()
    rows = SwitchingFake().history_deals_get(None, None)
    del rows[1].commission
    fake.deals_result = rows
    client = authed(*make_client(backend=fake))
    sync = client.post("/api/facts/sync", json={"days": 30}).json()
    assert sync["added"] == 2 and sync["ok"] is True and sync["state"] == "parcial"
    assert sync["incomplete_count"] == 1 and sync["incomplete_reasons"] == {"custo_ausente": 1}
    assert sync["uncovered_positions"] == []
    perf = client.get("/api/performance").json()
    assert perf["summary"]["n"] == 0 and perf["incomplete_reasons"] == {"custo_ausente": 1}
    assert perf["summary"].get("net") is None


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


def test_conflatable_topics_start_with_a_snapshot_and_reset_sequence_on_reconnect(make_client):
    fake = LiveFake()
    client, guard = make_client(backend=fake)
    headers = {session_mod.KEY_HEADER: guard.key}
    with client.websocket_connect(f"ws://127.0.0.1:{PORT}/api/ws", headers=headers) as socket:
        socket.send_json({"op": "subscribe", "topics": ["terminal"]})
        first = socket.receive_json()
        assert (first["seq"], first["snapshot"], first["data"]["state"]) == (1, True, "conectado")
        fake.terminal_info = lambda: None
        changed = socket.receive_json()
        assert (changed["seq"], changed["snapshot"], changed["data"]["state"]) == (2, False, "terminal_desconectado")

    with client.websocket_connect(f"ws://127.0.0.1:{PORT}/api/ws", headers=headers) as socket:
        socket.send_json({"op": "subscribe", "topics": ["terminal"], "since": {"terminal": 2}})
        snapshot = socket.receive_json()
        assert (snapshot["seq"], snapshot["snapshot"]) == (1, True)
        assert snapshot["data"]["state"] == "terminal_desconectado"


def test_live_jobs_follow_the_same_registry_as_cancel_and_reconnect(make_client):
    import time

    client, guard = make_client()
    client = authed(client, guard)
    state = client.app.app.state
    job = {"created": time.monotonic(), "job_id": "qa-job", "state": "executando", "current": 1, "total": 5,
           "request": {"symbol": "QA", "timeframe": "M1"}}

    def cancel(job_id):
        assert job_id == job["job_id"]
        job.update(state="cancelado", elapsed_s=0.5)
        return job.copy()

    state.incremental_jobs = types.SimpleNamespace(items=lambda: [job.copy()], cancel=cancel)
    url = f"ws://127.0.0.1:{PORT}/api/ws"
    with client.websocket_connect(url) as socket:
        socket.send_json({"op": "subscribe", "topics": ["jobs"]})
        snapshot = socket.receive_json()
        assert snapshot["class"] == topics.CONFLATABLE
        assert (snapshot["topic"], snapshot["snapshot"], snapshot["seq"]) == ("jobs", True, 1)
        assert snapshot["data"]["items"][0]["current"] == 1
        job["current"] = 2
        for _ in range(3):
            progress = socket.receive_json()
            if progress["data"]["items"][0]["current"] == 2:
                break
        assert progress["seq"] > snapshot["seq"] and progress["data"]["items"][0]["current"] == 2
        cancelled = client.delete("/api/activity/jobs/extracao/qa-job").json()
        assert cancelled["state"] == "cancelado" and not cancelled["active"]
        for _ in range(3):
            update = socket.receive_json()
            if update["data"] == {"items": [cancelled]}:
                break
        assert update["seq"] > progress["seq"] and update["data"] == {"items": [cancelled]}
    with client.websocket_connect(url) as socket:
        socket.send_json({"op": "subscribe", "topics": ["jobs"], "since": {"jobs": update["seq"]}})
        reconnected = socket.receive_json()
        assert (reconnected["seq"], reconnected["snapshot"]) == (1, True)
        assert reconnected["data"] == client.get("/api/activity/jobs").json()


def test_subscribed_unknown_instance_does_not_query_the_principal_terminal(make_client, monkeypatch):
    client, guard = make_client()
    ctx = client.app.app.state.ctx

    def unexpected():
        raise AssertionError("A instância desconhecida não pode usar a sessão principal.")

    monkeypatch.setattr(ctx.gateway, "status", unexpected)
    with client.websocket_connect(f"ws://127.0.0.1:{PORT}/api/ws",
                                  headers={session_mod.KEY_HEADER: guard.key}) as socket:
        socket.send_json({"op": "subscribe", "topics": ["account:other", "positions:other", "orders:other"]})
        for name in ("account:other", "positions:other", "orders:other"):
            message = socket.receive_json()
            assert message["topic"] == name and message["snapshot"]
            assert message["data"]["available"] is False


def test_account_change_during_exposure_discards_both_reads_and_carries_currency(make_client):
    class ChangingAccount(LiveFake):
        login, server, currency, switch = 2**53, "QA1", "BRL", True

        def account_info(self):
            return types.SimpleNamespace(**{
                **vars(super().account_info()), "login": self.login, "server": self.server, "currency": self.currency,
            })

        def positions_get(self):
            row, = super().positions_get()
            if self.switch:
                self.login, self.server, self.currency, self.switch = 2**53 + 1, "QA2", "USD", False
                return row,
            return types.SimpleNamespace(**{**vars(row), "ticket": 2, "symbol": "QA-USD"}),

    fake = ChangingAccount()
    client, guard = make_client(backend=fake)
    url = f"ws://127.0.0.1:{PORT}/api/ws"
    with client.websocket_connect(url, headers={session_mod.KEY_HEADER: guard.key}) as socket:
        socket.send_json({"op": "subscribe", "topics": ["positions:principal", "orders:principal"]})
        first, second = socket.receive_json(), socket.receive_json()
        assert {m["topic"] for m in (first, second)} == {"positions:principal", "orders:principal"}
        for message in (first, second):
            assert message["data"] == {"available": False, "items": [], "scope": None, "reason": "identidade_alterada"}
        current, orders = socket.receive_json(), socket.receive_json()
        assert current["topic"] == "positions:principal" and orders["topic"] == "orders:principal"
        scope = current["data"]["scope"]
        assert scope == orders["data"]["scope"]
        assert (scope["login_text"], scope["server"], scope["currency"]) == (str(2**53 + 1), "QA2", "USD")
        assert [item["ticket"] for item in current["data"]["items"]] == [2]
        assert [item["ticket_text"] for item in current["data"]["items"]] == ["2"]
        assert scope["ping_ms"] == 1.0
        assert orders["data"]["available"] and orders["data"]["items"] == []


def test_late_orders_subscription_refreshes_the_pair_in_the_same_read(make_client, monkeypatch):
    client, guard = make_client(backend=LiveFake())
    ctx = client.app.app.state.ctx
    seen = []

    def observe(name, ttl, read):
        assert name == "current_account_exposure"
        snapshot = read()
        seen.append(name)
        snapshot["scope"]["sample"] = len(seen)
        return snapshot

    monkeypatch.setattr(ctx, "cached", observe)
    with client.websocket_connect(f"ws://127.0.0.1:{PORT}/api/ws",
                                  headers={session_mod.KEY_HEADER: guard.key}) as socket:
        socket.send_json({"op": "subscribe", "topics": ["positions:principal"]})
        assert socket.receive_json()["data"]["scope"]["sample"] == 1
        socket.send_json({"op": "subscribe", "topics": ["orders:principal"]})
        pair = [socket.receive_json() for _ in range(2)]
        assert {data["topic"] for data in pair} == {"positions:principal", "orders:principal"}
        assert [data["data"]["scope"]["sample"] for data in pair] == [2, 2]


def test_activity_replays_the_retained_tail_after_a_gap(make_client):
    from mt5_extracao.api.context import Events

    client, guard = make_client()
    ctx = client.app.app.state.ctx
    ctx.events = Events(size=2)
    for index in range(4):
        ctx.events.add("teste", str(index))
    headers = {session_mod.KEY_HEADER: guard.key}
    with client.websocket_connect(f"ws://127.0.0.1:{PORT}/api/ws", headers=headers) as socket:
        socket.send_json({"op": "subscribe", "topics": ["activity"], "since": {"activity": 1}})
        first, second = socket.receive_json(), socket.receive_json()
        assert (first["seq"], first["gap"]) == (3, True)
        assert (second["seq"], second["gap"]) == (4, False)

        socket.send_json({"op": "subscribe", "topics": ["activity", "terminal"], "since": {"activity": 1}})
        assert socket.receive_json()["topic"] == "terminal"
        ctx.events.add("teste", "novo")
        assert socket.receive_json()["seq"] == 5

    with client.websocket_connect(f"ws://127.0.0.1:{PORT}/api/ws", headers=headers) as socket:
        socket.send_json({"op": "subscribe", "topics": ["activity"], "since": {"activity": 4}})
        resumed = socket.receive_json()
        assert (resumed["seq"], resumed["gap"]) == (5, False)


def test_activity_recovers_when_the_resume_cursor_is_ahead_of_an_empty_session(make_client):
    client, guard = make_client()
    ctx = client.app.app.state.ctx
    headers = {session_mod.KEY_HEADER: guard.key}
    with client.websocket_connect(f"ws://127.0.0.1:{PORT}/api/ws", headers=headers) as socket:
        socket.send_json({"op": "subscribe", "topics": ["activity", "terminal"], "since": {"activity": 50}})
        gap = socket.receive_json()
        assert (gap["topic"], gap["type"], gap["seq"]) == ("activity", "gap", 0)
        assert socket.receive_json()["topic"] == "terminal"
        ctx.events.add("sessão", "novo")
        resumed = socket.receive_json()
        assert (resumed["seq"], resumed["gap"]) == (1, False)


@pytest.mark.parametrize("cursor", [-1, True, 1.5, "3", {}])
def test_activity_rejects_invalid_cursors_without_stopping_other_topics(make_client, cursor):
    client, guard = make_client()
    with client.websocket_connect(f"ws://127.0.0.1:{PORT}/api/ws",
                                  headers={session_mod.KEY_HEADER: guard.key}) as socket:
        socket.send_json({"op": "subscribe", "topics": ["activity", "terminal"], "since": {"activity": cursor}})
        invalid = socket.receive_json()
        assert invalid["type"] == "error" and invalid["topic"] == "activity"
        assert socket.receive_json()["topic"] == "terminal"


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


def test_inventory_refresh_rereads_and_names_the_timeframe(tmp_path):
    class Db:
        time_basis = "broker"

        def __init__(self):
            self.calls = 0

        def data_inventory(self):
            self.calls += 1
            return [{"symbol": "SYN.A", "timeframe": "5 minutos", "rows": 10 * self.calls, "table": "syn_a_5_minutos"}]

    db = Db()
    ctx = ApiContext(str(tmp_path / "config.ini"), gateway=TerminalGateway(str(tmp_path / "x.ini"), provider=lambda: None),
                     db=db, log_dir=tmp_path)
    first = ctx.inventory()
    assert first["items"][0]["timeframe_name"] == "M5" and ctx.inventory()["items"][0]["rows"] == 10   # cache
    assert ctx.inventory(fresh=True)["items"][0]["rows"] == 20 and db.calls == 2
    assert ctx.chart_catalog()["base_series"] == [{"symbol": "SYN.A", "timeframe": "M5"}]
    assert db.calls == 2
    assert ctx.chart_catalog(fresh=True)["coverage"][0]["timeframe"] == "M5"
    assert db.calls == 3


def test_backend_absent_without_bridge_is_quiet(tmp_path, monkeypatch, caplog):
    import importlib.util
    from mt5_extracao import mt5_backend
    config = tmp_path / "config.ini"
    config.write_text("[BRIDGE]\nenabled = false\n")
    monkeypatch.setattr(importlib.util, "find_spec", lambda name, *a: None if name == "MetaTrader5" else object())
    monkeypatch.setattr(mt5_backend, "get_mt5", lambda *a, **k: pytest.fail("backend chamado sem o pacote"))
    gateway = TerminalGateway(str(config), cache_seconds=0)
    with caplog.at_level("WARNING"):
        assert all(gateway.status()["state"] == "backend_ausente" for _ in range(3))
    assert not [r for r in caplog.records if r.levelname in ("WARNING", "ERROR")]


@pytest.mark.parametrize("missing_bar", [True, False])
def test_quality_shows_source_duplicates_alongside_intraday_gaps(make_client, capsys, missing_bar):
    from mt5_extracao import cli

    class GappedMT5(LiveFake):
        cutoff = int(dt.datetime(2025, 1, 6, 10, 30, tzinfo=dt.timezone.utc).timestamp())

        def symbol_info(self, symbol):
            return types.SimpleNamespace(custom=False, name=symbol)

        def copy_rates_from_pos(self, symbol, timeframe, start_pos, count):
            return self.copy_rates_range(symbol, timeframe, self.cutoff, self.cutoff)

        def copy_rates_range(self, symbol, timeframe, begin, end):
            bars = [dict(time=self.cutoff - minute * 60, open=1., high=2., low=1., close=1.5,
                         tick_volume=10, real_volume=1, spread=1) for minute in (25, 20, 15, 15, *(() if missing_bar else (10,)), 5, 0)]
            return [row for row in bars if begin <= row["time"] <= end]

    client = authed(*make_client(backend=GappedMT5(symbols=["GBPUSD"])))
    ctx = client.app.app.state.ctx
    assert client.post("/api/data/incremental", json={"symbol": "GBPUSD", "timeframe": "M5"}).status_code == 202
    job = _wait_for_extraction(client)
    assert job["state"] == "concluido" and job["result"]["rows"] == (5 if missing_bar else 6)
    table = ctx.db.get_table_name_for_symbol("GBPUSD", "5 minutos")
    response = client.get("/api/data/quality", params={"table": table, "all": "true", "details": "true"})
    assert response.status_code == 200
    quality = response.json()
    block, = quality["blocks"]
    assert block["report"]["duplicate_time"]["count"] == 0
    assert block["report"]["gaps"]["count"] == int(missing_bar)
    assert block["examples"].get("gaps", []) == (
        ["2025-01-06 10:15:00 -> 2025-01-06 10:25:00"] if missing_bar else [])
    assert block["examples"]["duplicate_bar_times"] == ["2025-01-06T10:15:00"]
    assert "horários duplicados na origem: 1" in block["summary"]
    assert block["problems"]
    capsys.readouterr()
    assert cli.main(["--config", str(ctx.config_path), "quality", "--table", table, "--all", "--details"]) == 0
    assert capsys.readouterr().out.rstrip("\n") == "\n".join(quality["lines"])


def test_simulation_isolated_roundtrip_and_recovery(make_client, tmp_path):
    from uuid import uuid4

    client, guard = make_client()
    path = "/api/simulation"
    assert client.get(path).status_code == 403
    authed(client, guard)
    state = client.get(path).json()
    assert state["seq"] == 0 and state["environment"] == "SIMULACAO"
    assert not (tmp_path / "base.db").exists()
    uid = str(uuid4())

    def command(action, **params):
        return dict(request_id=str(uuid4()), scope=state["scope"], expected_seq=state["seq"],
                    action=action, intent_id=uid, **params)

    def step(action, **params):
        nonlocal state
        response = client.post(path, json=command(action, **params))
        assert response.status_code == 200, response.text
        state = response.json()

    original = command("reserve", side="compra", volume=2)
    for other in ({"server": "REAL"}, {"scope": "principal"}, {"volume": True}, {"volume": 1.2},
                  {"action": "send"}, {"volume": 6}):
        assert client.post(path, json={**original, **other}).status_code in (400, 409)
    state = client.post(path, json=original).json()
    assert state["reserved"] == 24 and not state["deals"]
    assert client.post(path, json=original).json() == state
    assert client.post(path, json={**original, "volume": 1}).status_code == 409
    stale = command("cancel")
    step("accept")
    assert client.post(path, json=stale).status_code == 409
    step("lose_ack", volume=2)
    assert state["intents"][0]["state"] == "INCERTA" and not state["deals"]
    client = authed(*make_client())
    assert client.get(path).json() == state
    assert client.post(path, json=command("cancel")).status_code == 409
    assert client.post(path, json=command("reserve", side="venda", volume=1,
                                         intent_id_other=str(uuid4()))).status_code == 400
    assert client.post(path, json={**command("reserve", side="venda", volume=1),
                                  "intent_id": str(uuid4())}).status_code == 409
    step("reconcile")
    assert state["performance"]["open"][0]["open_volume"] == 2
    assert state["deals"][0]["intent_id"] == uid
    assert state["reserved"] == 0 and state["exposure"] == 24
    step("exit", volume=1, price=110)
    assert state["performance"]["open"][0]["partial"]
    assert state["performance"]["summary"]["n"] == 0
    step("exit", volume=1, price=95)
    assert state["reserved"] == state["exposure"] == 0
    assert state["balance"] == 10001
    assert state["performance"]["summary"]["net"] == state["calendar"]["days"][0]["net"] == 1
    assert state["performance"]["operations"][0]["deals"] == [1, 2, 3]
    assert state["performance"]["ranking"][0]["net"] == 1
    assert client.post(path, json=original).json() == state
    assert client.post(path, json=command("exit", volume=1, price=95)).status_code == 409
    assert not (tmp_path / "base.db").exists()
    assert client.get("/api/facts/accounts").json()["accounts"] == []


def test_simulated_intents_replay_by_scope_independent_of_activity(make_client):
    from uuid import uuid4
    from mt5_extracao.api.simulation import SCOPE

    url = f"ws://127.0.0.1:{PORT}/api/ws"
    client, guard = make_client()
    authed(client, guard)
    name = "intents:simulacao"
    uid = str(uuid4())
    for seq, params in enumerate([dict(action="reserve", side="compra", volume=1), dict(action="cancel")]):
        command = dict(intent_id=uid, scope=SCOPE, expected_seq=seq, request_id=str(uuid4()), **params)
        assert client.post("/api/simulation", json=command).status_code == 200
    client.app.app.state.ctx.events.add("sessão", "teste")
    with client.websocket_connect(url) as socket:
        socket.send_json({"op": "subscribe", "topics": ["intents:principal", name, "activity"],
                          "since": {name: 1, "activity": 0}})
        assert socket.receive_json()["type"] == "unavailable"
        event = socket.receive_json()
        assert (event["topic"], event["seq"], event["data"]["state"]) == (name, 2, "CANCELADA")
        assert event["data"]["command"]["intent_id"] == uid
        activity = socket.receive_json()
        assert (activity["topic"], activity["seq"]) == ("activity", 1)
    reopened = authed(*make_client())
    with reopened.websocket_connect(url) as socket:
        socket.send_json({"op": "subscribe", "topics": [name], "since": {name: 99}})
        first = socket.receive_json()
        assert (first["seq"], first["gap"]) == (1, True)
        assert socket.receive_json()["seq"] == 2
        assert reopened.post("/api/simulation", json=dict(scope=SCOPE, request_id=str(uuid4()),
                                                          expected_seq=2, action="halt")).status_code == 200
        assert socket.receive_json()["data"]["state"] == "BLOQUEADA"


def test_financial_identity_survives_browser_number_limits(make_client):
    from mt5_extracao.collector import account_facts
    from tests.test_mt5_plus_account_facts import _qa_pair

    client = authed(*make_client())
    engine = client.app.app.state.ctx.db.engine
    base = 2**53
    for login, server in [(base, "QA"), (base + 1, "QA|A")]:
        for changes in [{}, {"commission": -3}]:
            pair = _qa_pair(**changes)
            pair[1]["ticket"] = base + 3
            account_facts.ingest(engine, login, server, pair, source="QA")
    accounts = _stored(client)
    assert [a["login_text"] for a in accounts] == [str(base), str(base + 1)]
    scope = dict(login=str(base + 1), server="QA|A")
    before = client.get("/api/performance", params=scope).json()
    assert before["account"]["login_text"] == scope["login"]
    [pending] = before["fact_revisions"]["pending_items"]
    url = f"/api/facts/revisions/{pending['id']}"
    preview = client.get(url, params={**scope, "decision": "aplicar"}).json()
    assert preview["login_text"] == scope["login"] and preview["ticket_text"] == str(base + 3)
    body = dict(**scope, decision="aplicar", reason="QA selecionada", expected_version=preview["version"])
    for bad in [True, "01", "+1", " ", "1e3", "11.0", "９", str(2**63)]:
        assert client.post(url + "/resolve", json={**body, "login": bad}).status_code == 422
    assert client.post(url + "/resolve", json={**body, "server": "QA", "login": str(base)}).status_code == 404
    assert client.post(url + "/resolve", json=body).status_code == 200
    current = client.get("/api/performance", params=scope).json()
    assert current["summary"]["net"] == 6 and current["operations"][0]["deals_text"][-1] == str(base + 3)
    assert client.get("/api/calendar", params=scope).json()["account"]["login_text"] == scope["login"]
    assert account_facts.revision_summary(engine, base, "QA")["pending"] == 1


def test_simulated_dossier_freezes_receipt_and_financial_result(make_client):
    from uuid import uuid4
    from mt5_extracao.api.simulation import SCOPE

    client, guard = make_client()
    path = "/api/simulation/dossier"
    assert client.get(path).status_code == 403
    authed(client, guard)
    uid = str(uuid4())

    def step(seq, action, **kwargs):
        result = client.post("/api/simulation", json=dict(action=action, intent_id=uid, scope=SCOPE,
                             expected_seq=seq, request_id=str(uuid4()), **kwargs))
        assert result.status_code == 200
        return result.json()

    step(0, "reserve", side="venda", volume=2)
    step(1, "accept")
    uncertain = step(2, "lose_ack", volume=2)
    step(3, "reconcile")
    partial = step(4, "exit", price=94, volume=1)
    final = step(5, "exit", price=99, volume=1)
    client = authed(*make_client())
    for expected in (uncertain, partial, final):
        response = client.get(path, params={"seq": expected["seq"], "digest": expected["digest"]})
        assert response.status_code == 200 and response.json() == expected
    assert uncertain["equity"] is None and not uncertain["deals"]
    assert partial["intents"][0]["open"] == 1
    assert final["calendar"]["days"][0]["net"] == 3 and final["balance"] == 10003
    for seq in (0, 3, 7):
        assert client.get(path, params={"seq": seq, "digest": final["digest"]}).status_code in (400, 409, 422)
    assert client.get("/api/simulation").json() == final


def test_sync_from_explicit_selection_requires_same_terminal_before_any_read(make_client):
    fake = OrderHistoryFake()
    fake.login, fake.server = 2**53 + 1, "QA|A"
    client = authed(*make_client(backend=fake))
    path = "/api/facts/sync"
    payload = {"days": 30, "include_orders": True, "login": str(fake.login), "server": fake.server}
    calls = []
    read = fake.history_deals_get

    def counted(*args):
        calls.append(args)
        return read(*args)

    fake.history_deals_get = counted
    for mismatch in ({"login": str(fake.login - 1)}, {"server": "QA|B"}):
        result = client.post(path, json={**payload, **mismatch})
        assert result.status_code == 409 and result.json()["state"] == "conta_divergente"
    for invalid in ({"login": "011"}, {"server": None}, {"login": True}, {"server": " "},
                    {"login": str(2**63)}, {"login": None}, {"login": "1e3"}):
        assert client.post(path, json={**payload, **invalid}).status_code == 422
    assert client.post(path, json={"server": fake.server}).status_code == 422
    assert client.post(path, json={"login": "11"}).status_code == 422
    assert not calls and not fake.order_reads and not _stored(client)
    assert client.post(path, json=payload).json()["ok"]
    assert len(calls) == fake.order_reads == 1
    assert [a["login_text"] for a in _stored(client)] == [str(fake.login)]


def test_performance_csv_all_filtered_rows_and_stale_snapshot(make_client):
    import csv
    import io
    from mt5_extracao.collector import account_facts
    from tests.test_mt5_plus_account_facts import _qa_pair

    client, guard = make_client()
    path = "/api/performance/operations.csv"
    assert client.get(path).status_code == 403
    authed(client, guard)
    engine = client.app.app.state.ctx.db.engine
    first = 2**53 + 1
    params = {"login": first, "server": "QA|A", "magic": "7", "days": 0}
    rows = [dict(row, ticket=first + 2*i + j, position_id=first+i,
                 magic=7 if i < 501 else 8, time=row["time"]+i*180)
            for i in range(502) for j, row in enumerate(_qa_pair())]
    for server in ("QA|A", "QA|B"):
        account_facts.ingest(engine, first, server, rows, source="QA")
    snapshot = client.get("/api/performance", params=params).json()
    assert snapshot["operations_total"] == 501 and len(snapshot["operations"]) == 500
    assert client.get(path, params=params).status_code == 422
    request = {**params, "digest": snapshot["operations_digest"]}
    response = client.get(path, params=request)
    assert response.status_code == 200 and response.headers["content-type"].startswith("text/csv")
    records = list(csv.DictReader(io.StringIO(response.content.decode("utf-8-sig")), delimiter=";"))
    assert [r["Posição"] for r in records] == [str(first+i) for i in reversed(range(501))]
    assert records[-1]["Deals"] == f"{first}, {first+1}"
    assert sum(float(r["Líquido"]) for r in records) == snapshot["summary"]["net"] == 4008
    assert client.get(path, params={**request, "server": "QA|B"}).status_code == 409
    assert client.get(path, params={**request, "magic": "8"}).status_code == 409
    account_facts.ingest(engine, first, "QA|A", [dict(rows[1], commission=-3)], source="QA")
    assert client.get(path, params=request).status_code == 409
    updated = client.get("/api/performance", params=params).json()
    export = client.get(path, params={**request, "digest": updated["operations_digest"]})
    changed = list(csv.DictReader(io.StringIO(export.content.decode("utf-8-sig")), delimiter=";"))
    assert changed[-1]["Estado"] == "incompleta" and changed[-1]["Líquido"] == ""


def test_performance_visual_curve_preserves_finances_and_last_exit_per_second(make_client):
    from mt5_extracao.collector import account_facts
    from tests.test_mt5_plus_account_facts import _qa_pair

    client, guard = make_client()
    authed(client, guard)
    engine = client.app.app.state.ctx.db.engine
    first = 2**53 + 1
    rows = [dict(row, ticket=first + 2*i + j, position_id=first+i, magic=first + i%2,
                 time=row["time"]+i//2*180, profit=profit if j else 0)
            for i in range(520) for j, row in enumerate(_qa_pair())
            for profit in [{92: 10000, 93: -9800, 177: -18000, 311: 17000}.get(i, 10)]]
    account_facts.ingest(engine, 11, "QA", rows, source="QA")
    path = "/api/performance"
    full = client.get(path).json()
    visual = client.get(path, params={"chart_points": 64}).json()
    assert len(full["curve"]) == 520
    assert visual["chart_reduced"] is True
    assert visual["chart_points"] == 64
    for key in full.keys() - {"curve", "curves_by_magic"}:
        assert visual[key] == full[key]
    assert len(full["curves_by_magic"]) == len(visual["curves_by_magic"]) == 2
    for a, b in zip([full["curve"]] + [c["points"] for c in full["curves_by_magic"]],
                    [visual["curve"]] + [c["points"] for c in visual["curves_by_magic"]], strict=True):
        visible = list({p["time"]: p for p in a}.values())
        assert 2 <= len(b) <= 64
        assert b[0] == visible[0] and b[-1] == visible[-1]
        assert b == [p for p in visible if p in b]
        for extreme in (min, max):
            assert extreme(visible, key=lambda p: p["value"]) in b
    assert client.get(path, params={"chart_points": 0}).status_code == 422
    assert client.get(path, params={"chart_points": 10001}).status_code == 422


def test_simulated_stream_reports_cursor_on_request_without_advancing_the_journal(make_client):
    from uuid import uuid4
    from mt5_extracao.api import simulation
    client, guard = make_client()
    authed(client, guard)
    name = "intents:simulacao"
    command = dict(scope=simulation.SCOPE, expected_seq=0, action="halt", request_id=str(uuid4()))
    assert client.post("/api/simulation", json=command).status_code == 200
    with client.websocket_connect(f"ws://127.0.0.1:{PORT}/api/ws") as socket:
        socket.send_json({"op": "subscribe", "topics": [name], "since": {name: 1}, "checkpoint": True})
        socket.send_json({"op": "subscribe", "topics": ["intents:principal"]})
        assert socket.receive_json() == {"type": "checkpoint", "topic": name, "seq": 1}
    assert client.get("/api/simulation").json()["seq"] == 1



def test_launch_policy_is_a_readonly_session_snapshot_without_secrets(make_client):
    client, guard = make_client()
    endpoint = "/api/robots/policy/launch"
    assert client.get(endpoint).status_code == 403
    authed(client, guard)
    missing = client.get(endpoint)
    assert missing.status_code == 200 and "segredo" not in missing.text
    assert not missing.json()["allow_real"] and not missing.json()["launch_available"]
    assert sorted(missing.json()["defaults"]) == ["allow_real", "max_real_risk_pct", "min_demo_days"]
    config = client.app.app.state.ctx.config
    config.read_dict({"ROBOTS": {"allow_real": "false", "max_real_risk_pct": "inf", "min_demo_days": "zero",
                                  "api_token": "nao-divulgar"}})
    response = client.get(endpoint)
    assert response.status_code == 200 and "nao-divulgar" not in response.text
    assert response.json()["max_real_risk_pct"] is None and response.json()["min_demo_days"] is None
    assert len(response.json()["issues"]) == 3
    assert client.post(endpoint, json={}).status_code == 405
    assert config.get("ROBOTS", "allow_real") == "false"


def test_simulation_preview_authorized_read_only_and_scoped(make_client):
    from uuid import uuid4
    from mt5_extracao.api.simulation import PORTFOLIOS
    client, guard = make_client()
    path = "/api/simulation"
    preview = path + "/partials/preview"
    assert client.post(preview, json={}).status_code == 403
    authed(client, guard)
    uid = str(uuid4())

    def command(action, seq, **params):
        return dict(request_id=str(uuid4()), scope=PORTFOLIOS[1], expected_seq=seq, action=action,
                    intent_id=uid, **params)

    for data in (command("reserve", 0, side="compra", volume=3), command("accept", 1),
                 command("fill", 2, volume=3)):
        assert client.post(path, json=data).status_code == 200
    before = client.get(path).json()
    proposal = command("plan_exits", 3, stop=95, targets=[dict(price=104, percent=50), dict(price=108, percent=50)])
    assert client.post(preview, json=command("exit", 3, volume=1, price=100)).status_code == 400
    assert client.post(preview, json=dict(proposal, scope=PORTFOLIOS[0])).status_code == 409
    result = client.post(preview, json=proposal).json()
    assert [leg["volume"] for leg in result["legs"]] == [1, 2]
    assert client.get(path).json() == before
    assert client.post(path, json=proposal).json()["intents"][0]["protection"] == result
    assert client.post(preview, json=proposal).status_code == 409
    assert client.post(path, json=dict(proposal, request_id=str(uuid4()))).status_code == 409


def test_simulated_wallet_protection_is_required_on_server_even_without_updated_ui(make_client):
    from uuid import uuid4
    from mt5_extracao.api.simulation import PORTFOLIOS
    client, guard = make_client()
    path = "/api/simulation"
    authed(client, guard)
    rules = dict(request_id=str(uuid4()), scope=PORTFOLIOS[0], expected_seq=0, action="wallet_rules",
                 require_stop=True, max_volume=2)
    state = client.post(path, json=rules).json()
    assert client.post(path, json=rules).json() == state
    assert state["portfolios"][0]["require_stop"]
    command = dict(request_id=str(uuid4()), scope=PORTFOLIOS[0], expected_seq=1, action="reserve",
                   intent_id=str(uuid4()), side="venda", volume=1)
    refusal = client.post(path, json=command)
    assert refusal.status_code == 409 and "stop obrigatório" in refusal.json()["error"]
    assert client.post(path, json=dict(command, volume=3, stop=105, target=95)).status_code == 409
    assert client.get(path).json() == state
    assert client.post(path, json=dict(command, stop=105, target=95)).json()["reserved"] == 12


def test_simulated_stop_management_rejects_other_wallet_and_external_adjustments(make_client):
    from uuid import uuid4
    from mt5_extracao.api.simulation import PORTFOLIOS
    client, guard = make_client()
    authed(client, guard)
    path = "/api/simulation"
    uid = str(uuid4())

    def post(seq, action, wallet=0, **fields):
        return client.post(path, json=dict(request_id=str(uuid4()), action=action, expected_seq=seq,
                           intent_id=uid, scope=PORTFOLIOS[wallet], **fields))

    assert post(0, "reserve", side="compra", volume=1).status_code == 200
    assert post(1, "accept").status_code == 200
    assert post(2, "fill", volume=1).status_code == 200
    armed = post(3, "plan_stops", targets=[dict(percent=100, price=109, stop=92)]).json()
    rules = dict(leg_number=1, breakeven=dict(trigger=2, lock=0), trailing=None)
    assert post(4, "manage_leg", wallet=1, **rules).status_code == 409
    assert post(3, "manage_leg", **rules).status_code == 409
    assert post(4, "tighten_stop", change=dict(stop=99, previous=92, reason="breakeven")).status_code == 400
    assert client.get(path).json() == armed
    assert post(4, "manage_leg", **rules).json()["events"][-1]["state"] == "GESTAO_ATIVA"
    quoted = client.post(path, json=dict(request_id=str(uuid4()), action="mark", expected_seq=5,
                                        scope=PORTFOLIOS[0], price=104)).json()
    assert quoted["events"][-1]["command"]["change"] == dict(stop=100, previous=92, reason="breakeven")
    assert client.get(path).json() == quoted


def test_simulation_named_exit_preset_requires_matching_revision_and_wallet(make_client):
    from uuid import uuid4
    from mt5_extracao.api.simulation import PORTFOLIOS
    client, guard = make_client()
    endpoint = "/api/simulation"
    preview = endpoint + "/partials/preview"
    authed(client, guard)
    uid = str(uuid4())

    def command(seq, action, **params):
        return dict(request_id=str(uuid4()), scope=PORTFOLIOS[1], expected_seq=seq, action=action,
                    intent_id=uid, **params)

    for payload in (command(0, "reserve", side="compra", volume=3), command(1, "accept"),
                    command(2, "fill", volume=3), command(3, "plan_exits", stop=95,
                    targets=[dict(price=104, percent=50), dict(price=108, percent=50)])):
        assert client.post(endpoint, json=payload).status_code == 200
    save = command(4, "save_exit_preset", name="Duas", revision=1, source_seq=4)
    assert client.post(preview, json=save).status_code == 400
    saved = client.post(endpoint, json=save).json()
    assert saved["seq"] == 5
    use = command(5, "apply_exit_preset", name="Duas", revision=1)
    for invalid in (dict(revision=2), dict(scope=PORTFOLIOS[0]), dict(expected_seq=4)):
        assert client.post(preview, json={**use, **invalid}).status_code == 409
        assert client.post(endpoint, json={**use, **invalid}).status_code == 409
    proposal = client.post(preview, json=use).json()
    assert proposal["estimate"]["at_targets"] == 14
    assert client.get(endpoint).json() == saved
    assert client.post(endpoint, json=use).json()["intents"][0]["protection"] == proposal


def test_mixed_position_visible_by_each_origin_but_never_ranked(make_client):
    import csv
    import io
    from mt5_extracao.collector import account_facts
    from tests.test_mt5_plus_account_facts import _qa_pair
    client, guard = make_client()
    authed(client, guard)
    engine = client.app.app.state.ctx.db.engine
    high = 2**53 + 71
    a, b = _qa_pair()
    rows = [dict(a, magic=0), dict(b, magic=high)]
    account_facts.ingest(engine, 11, "QA", rows, source="QA")
    account_facts.ingest(engine, 11, "QB", [a, b], source="QB")
    for magic, origin in ((high, "automático"), (0, "manual"), (f"0,{high}", "")):
        params = dict(login=11, server="QA", magic=str(magic), origin=origin)
        perf = client.get("/api/performance", params=params).json()
        cal = client.get("/api/calendar", params=params).json()
        assert perf["magics_text"] == cal["magics_text"] == ["0", str(high)]
        assert perf["incomplete_count"] == cal["excluded"]["incompleta"] == 1
        assert perf["operations_total"] == 1 and not perf["ranking"] and not cal["days"]
        response = client.get("/api/performance/operations.csv", params=dict(params, digest=perf["operations_digest"]))
        assert response.status_code == 200
        record, = csv.DictReader(io.StringIO(response.content.decode("utf-8-sig")), delimiter=";")
        assert record["Magic"] == f"0, {high}" and not record["Líquido"]
    contradictory = dict(login=11, server="QA", magic=str(high), origin="manual")
    assert client.get("/api/performance", params=contradictory).json()["operations_total"] == 0
    other = client.get("/api/performance", params=dict(login=11, server="QB")).json()
    assert other["magics"] == [7] and other["summary"]["net"] == 8


def test_malformed_magic_does_not_expand_financial_scope(make_client):
    from mt5_extracao.collector import account_facts
    from tests.test_mt5_plus_account_facts import _qa_pair
    client, guard = make_client()
    authed(client, guard)
    account_facts.ingest(client.app.app.state.ctx.db.engine, 11, "QA", _qa_pair(), source="QA")
    for raw in ("manual", "7,erro", "--7", "7,,8", "7.2", " ", "²"):
        params = dict(login=11, server="QA", magic=raw)
        for path in ("/api/performance", "/api/calendar"):
            response = client.get(path, params=params)
            assert response.status_code == 400 and "magic" in response.json()["message"].lower()


def test_magic_aliases_are_account_bound_never_reprice_and_detect_conflict(make_client):
    from mt5_extracao.collector import account_facts
    from tests.test_mt5_plus_account_facts import _qa_pair
    client, guard = make_client()
    path = "/api/facts/magics"
    assert client.post(path, json={}).status_code == 403
    authed(client, guard)
    engine = client.app.app.state.ctx.db.engine
    high = 2**53 + 71
    for server in ("QA", "QB"):
        account_facts.ingest(engine, 11, server, [dict(d, magic=high) for d in _qa_pair()], source="QA")
    account = dict(login=11, server="QA")
    before = client.get("/api/performance", params=account).json()
    new = dict(account, magic=str(high), label="Controle", color="#4488cc", notes="Amostra", expected_version=0)
    assert client.post(path, json=dict(new, server="Zero")).status_code == 404
    assert client.post(path, json=dict(new, magic="17")).status_code == 404
    for invalid in (dict(color="rgb(0,0,0)"), dict(label="=1+2"), dict(expected_version=False),
                    dict(magic=float(high)), dict(magic="01"), dict(notes="x" * 1001)):
        assert client.post(path, json={**new, **invalid}).status_code == 422
    assert client.post(path, json=new).json()["version"] == 1
    assert client.post(path, json=dict(new, label="Atrasado")).status_code == 409
    after = client.get("/api/performance", params=account).json()
    assert after["operations_digest"] == before["operations_digest"] and after["summary"] == before["summary"]
    assert after["ranking"][0]["label"] == f"Controle ({high})"
    assert after["magic_tags"][str(high)]["notes"] == "Amostra"
    peer = client.get("/api/performance", params=dict(account, server="QB")).json()
    assert peer["ranking"][0]["label"] == f"Magic {high}" and peer["magic_tags"] == {}
    cal = client.get("/api/calendar", params=account).json()
    assert cal["magic_tags"] == after["magic_tags"]
    day = client.get("/api/calendar/day", params=dict(account, date=cal["days"][0]["date"])).json()
    assert day["by_magic"][0]["label"] == f"Controle ({high})"
    clear = dict(new, label="", color="", notes="", expected_version=1)
    assert client.post(path, json=clear).json()["version"] == 2
    assert client.post(path, json=new).status_code == 409
    assert client.get("/api/performance", params=account).json()["ranking"][0]["label"] == f"Magic {high}"


def test_simulated_expert_requires_live_receipt_before_reserving(make_client, monkeypatch):
    from types import SimpleNamespace
    from uuid import uuid4
    from mt5_extracao.api import simulation
    client, guard = make_client()
    authed(client, guard)
    path = "/api/simulation"
    uid = str(uuid4())
    clock = SimpleNamespace(ms=1000000000)
    monkeypatch.setattr(simulation, "time", SimpleNamespace(time_ns=lambda: clock.ms * 1000000))

    def post(seq, action, **fields):
        body = dict(scope=simulation.SCOPE, expected_seq=seq, action="robot." + action,
                    deployment_id=uid, request_id=str(uuid4()), **fields)
        return client.post(path, json=body)

    assert post(0, "register", magic=True, preset_revision=1).status_code == 400
    assert post(0, "register", magic=71, preset_revision=5).status_code == 400
    row = post(0, "register", magic=71, preset_revision=1).json()["deployments"][0]
    pending = post(1, "start").json()
    assert pending["deployment_status"][uid] == "INICIANDO"
    receipt = {key: row[key] for key in ("inputs_sha", "fingerprint")}
    assert post(2, "ack", **receipt).status_code == 400
    receipt["control_id"] = pending["events"][-1]["command"]["request_id"]
    assert post(2, "ack", **receipt).json()["deployment_status"][uid] == "ATIVO"
    clock.ms += row["pulse_ms"]
    current = client.get(path).json()
    assert current["seq"] == 3 and current["deployment_status"][uid] == "DESCONHECIDO"
    assert current["deployment_summary"][uid]["exposure"] == 0
    assert post(3, "reserve", intent_id=str(uuid4())).status_code == 409
    assert post(3, "heartbeat", **receipt).json()["deployment_status"][uid] == "ATIVO"
    assert post(4, "reserve", intent_id=str(uuid4()), volume=2).status_code == 400
    assert post(4, "reserve", intent_id=str(uuid4())).json()["reserved"] == 12


@pytest.mark.parametrize("value", [1, "false", "true", ["sim"], {"sim": True}, False, None])
def test_shutdown_accepts_only_explicit_boolean_confirmation(make_client, value):
    client = authed(*make_client())
    reply = client.post("/api/shutdown", json={"confirm": value})
    assert reply.status_code == 428 and reply.json()["confirm"] == "shutdown"


def test_shutdown_requires_a_session_owner_and_only_schedules_once(make_client):
    client, guard = make_client()
    authed(client, guard)
    url = "/api/shutdown"
    assert client.post(url, json=["confirm"]).status_code == 428
    assert client.post(url, json={"confirm": True}).status_code == 503
    import threading
    called = threading.Event()
    requests = []

    def stop_own_session():
        requests.append(True)
        called.set()

    context = client.app.app.state.ctx
    app = session_mod.GuardMiddleware(create_app(context, guard, shutdown=stop_own_session),
                                       guard, session_mod.content_security_policy(guard.origins()))
    with TestClient(app, base_url=BASE) as owner:
        authed(owner, guard)
        assert owner.post(url, json={}).status_code == 428
        assert not requests
        for _ in range(2):
            response = owner.post(url, json={"confirm": True})
            assert response.status_code == 202
            assert response.json() == {"ok": True, "state": "encerramento_solicitado"}
        assert called.wait(2)
        assert requests == [True]


def test_chart_preview_rechecks_scope_and_preserves_receipt(make_client):
    from uuid import uuid4
    from mt5_extracao.api import simulation as sim
    client, guard = make_client()
    path = "/api/simulation"
    preview = path + "/chart/preview"
    order = dict(action="chart.place", side="venda", kind="market", level=100, volume=2, limit_price=None,
                 expected_seq=0, request_id=str(uuid4()), intent_id=str(uuid4()), scope=sim.SCOPE,
                 validity="gtc", method="alvo_r", parameter=2, stop=103, target=None, account_mode="netting")
    assert client.post(preview, json=order).status_code == 403
    authed(client, guard)
    catalog = client.get(path + "/levels?chart=true").json()
    assert set(catalog["kinds"]) == {"market", "market_next_open", "limit", "stop", "stop_limit"}
    assert "martingale" in catalog["research"] and "martingale" not in catalog["policies"]
    assert client.post(preview, json=order).json() == dict(price=100, risk=24, costs=4, available=36,
                                                           target=94, stop=103, net=dict(stop=-10, target=8),
                                                           manifest="sim.chart.v1", legs=[], stop_distance=3, risk_pct=None)
    for bad in (dict(order, account_mode="DEMO"), dict(order, symbol="EURUSD"), dict(order, method="martingale")):
        for route in (path, preview):
            assert client.post(route, json=bad).status_code in (400, 409)
    assert client.get(path).json()["seq"] == 0
    state = client.post(path, json=order).json()
    assert client.post(preview, json=order).status_code == 409
    assert state["net_position"]["volume"] == 2 and state["exposure"] == 24
    quote = dict(action="chart.quote", request_id=str(uuid4()), expected_seq=state["seq"], scope=sim.SCOPE, price=94)
    result = client.post(path, json=quote).json()
    assert result["performance"]["summary"]["net"] == 8 and result["net_position"] is None
    params = dict(seq=state["seq"], digest=state["digest"], day=state["risk_day"])
    assert client.get(path + "/dossier", params=params).json() == state


def test_market_chart_precision_diagnoses_only_observed_prefix(make_client, monkeypatch):
    import pandas as pd
    client = authed(*make_client())
    ctx = client.app.app.state.ctx
    bars = pd.DataFrame({"time": pd.date_range("2026-01-01", periods=64, freq="5min"),
                         "open": 1.1, "close": 1.2, "high": 1.3, "low": 1.0})
    bars.loc[7, "high"] = 1.312345678901
    monkeypatch.setattr(ctx, "bars", lambda *_: (bars, {}))
    query = dict(symbol="EURUSD", timeframe="M5", source="base", op="sync")
    response = client.post("/api/simulation/market", json=query)
    assert response.status_code == 409
    issue = response.json()["diagnostic"]
    assert issue == dict(symbol="EURUSD", timeframe="M5", code="precision", source="base",
                         field="high", observed="1.312345678901", at=1767227700, last_compatible=1767227400)
    assert not client.get("/api/simulation").json()["events"]
    bars.loc[7, "high"] = 1.3
    # A barra do futuro não participa da decisão nem do diagnóstico.
    bars.loc[55, "high"] = 1.312345678901
    snapshot = client.post("/api/simulation/market", json=query).json()
    assert len(snapshot["history"]) == 34 and not snapshot["deals"]
    assert snapshot["quote"]["step"] == pytest.approx(.1)


def test_market_chart_authoritative_bid_ask_and_stale_identity(make_client):
    from uuid import uuid4
    from mt5_extracao.api import simulation as sim

    class Feed(LiveFake):
        bid, ask, age, server = 10123, 10125, 0, "QA"

        def copy_rates_from_pos(self, symbol, timeframe, start_pos, count):
            end = int(time.time()) // 300 * 300
            return self._rates(range(end - 300 * 179, end + 1, 300))

        def account_info(self):
            account = super().account_info()
            account.server = self.server
            return account

        def symbol_info(self, symbol):
            return types.SimpleNamespace(name=symbol, custom=False, trade_tick_size=.01, digits=2, visible=True)

        def symbol_info_tick(self, symbol):
            return types.SimpleNamespace(bid=self.bid / 100, ask=self.ask / 100,
                                         time_msc=int(time.time()*1000) - self.age)

    feed = Feed()
    client, guard = make_client(feed)
    path = "/api/simulation/market"
    ctx = dict(source="terminal", symbol="PETR4", timeframe="M5")
    assert client.post(path, json=ctx).status_code == 403
    authed(client, guard)

    def call(op, **fields):
        return client.post(path, json=dict(ctx, op=op, **fields))

    snap = call("sync").json()
    assert snap["quote"]["ask"] == 10125 and snap["quote"]["bid"] == 10123
    ctx["book"] = snap["book"]
    order = dict(action="chart.place", side="compra", scope=sim.SCOPE, kind="market", level=10125,
                 limit_price=None, volume=1, stop=10115, target=10135, method="ponto_fixo", parameter=1,
                 validity="gtc", account_mode="hedging", request_id=str(uuid4()), intent_id=str(uuid4()),
                 expected_seq=snap["seq"])
    for forged in (dict(order, action="chart.quote"), dict(order, side="REAL"), dict(order, level=10123),
                   dict(order, scope="DEMO"), dict(order, price=1)):
        assert call("confirm", command=forged).status_code in (400, 409)
    assert call("preview", command=order).json()["reserved_plan"] == 12
    assert call("sync").json()["seq"] == snap["seq"]
    state = call("confirm", command=order).json()
    assert state["floating"] == -2 and state["deals"][0]["price"] == 10125
    assert len(call("confirm", command=order).json()["deals"]) == 1
    assert call("next").status_code == 409
    feed.bid, feed.ask = 10133, 10136
    assert len(call("sync").json()["deals"]) == 1
    feed.age = 60000
    assert call("sync").status_code == 409
    feed.age, feed.server = 0, "changed"
    assert call("sync").status_code == 409
    feed.server, feed.bid, feed.ask = "QA", 10136, 10138
    closed = call("sync").json()
    assert closed["realized"] == 9 and closed["net"] == 9
    assert not client.get("/api/simulation").json()["events"]
    assert not any("order_send" in call[0] for call in feed.calls)


def test_ultra_receipt_local_read_only(make_client):
    from tests.test_mt5_plus_ultra_replay import example
    client, guard = make_client()
    path = "/api/simulation/ultra-replay"
    source = example()
    assert client.post(path, json=source).status_code == 403
    authed(client, guard)
    source["receipt_path"] = "nao-abrir"
    response = client.post(path, json=source)
    assert response.status_code == 200 and "nao-abrir" not in response.text
    assert response.json()["frames"][-1]["net"] == -7
    source["comparison"]["deals"][1]["profit"] += 10
    assert client.post(path, json=source).status_code == 422
    assert client.post(path, content=b"0" * (4 * 1024 * 1024 + 1)).status_code == 413
    assert not client.get("/api/simulation").json()["events"]


def test_cash_replay_rejects_external_commands_and_unseen_prices(make_client):
    from tests.test_mt5_plus_gradients import tape
    client, guard = make_client()
    path = "/api/simulation/harmonic"
    load = dict(op="load", archive=tape(), start=1)
    assert client.post(path, json=load).status_code == 403
    authed(client, guard)
    assert client.post(path, content=b"0" * 5_601_025).status_code == 413
    state = client.post(path, json=load).json()
    assert state["history"] == [[1, 4100]]
    for body in (dict(op="send", run=state["run"]), dict(op="next", run=state["run"], seq=0, count=1, price=100),
                 dict(load, source="terminal"), dict(load, allow_real=True)):
        assert client.post(path, json=body).status_code == 409
    assert client.post(path, json={"op": "latest"}).json() == state
    assert not client.get("/api/simulation").json()["events"]


def test_plus_window_controls_are_closed_and_session_scoped(make_client, monkeypatch):
    from mt5_extracao.api import backstage
    from mt5_extracao.api.market_flow import feed_id
    client, guard = make_client(LiveFake())
    path = "/api/terminal/connect"
    assert client.post(path, json={"action": "show", "confirm": True}).status_code == 403
    authed(client, guard)
    calls = []
    def control(ctx, action):
        calls.append(action)
        return {"requested": action}
    monkeypatch.setattr(backstage, "control", control)
    for action in ("show", "hide", "background"):
        assert client.post(path, json=dict(action=action)).status_code == 428
        assert client.post(path, json=dict(action=action, confirm=True)).json()["requested"] == action
    for params in (dict(action="launch"), dict(action="background", command="arbitrary"),
                   dict(action="show", feed="abc"), dict(action="clock", offset=2, feed=None),
                   dict(action="clock", offset=30), dict(action="clock", offset=True)):
        assert client.post(path, json=dict(params, confirm=True)).status_code == 422
    assert client.post(path, json=dict(action="clock", offset=2, confirm=True)).json() == {"offset": 2}
    clock = dict(action="clock", offset=-3, feed=feed_id((123456, "Fake-Demo")))
    assert client.post(path, json=clock).status_code == 428
    assert client.post(path, json=dict(clock, confirm=True, feed=feed_id((123456, "Outra")))).status_code == 409
    assert client.post(path, json=dict(clock, confirm=True)).json() == {"offset": -3}
    assert calls == ["show", "hide", "background"]


def test_ultra_campaign_report_is_offline_and_guarded(make_client):
    from tests.test_mt5_plus_ultra_audit import report, seal
    client, guard = make_client()
    path = "/api/laboratory/ultra-audit"
    batch = seal(report())
    assert client.post(path, json=batch).status_code == 403
    authed(client, guard)
    data = client.post(path, json=batch).json()
    assert data["groups"][0]["retained"] == 2 and not data["activation_authorized"]
    assert client.post(path, content=b'{"a":1,"a":2}').status_code == 422
    assert client.post(path, json=dict(batch, planned=3)).status_code == 422


def test_backtest_monitor_local_worker_and_errors(make_client, monkeypatch):
    from mt5_extracao.api import backtests_view
    from mt5_extracao.backtest_progress import current

    def receipt(config, db, body):
        current().begin(100, 20)
        current().advance(10)
        current().closed(types.SimpleNamespace(pnl=2, exit_time="2026-01-01 10:00"))
        return dict(body, metrics={"trades": 1, "net_profit": 2, "profit_factor_status": "no_losses"})

    client, guard = make_client()
    path = "/api/backtests/monitor"
    assert client.get(path).status_code == 403
    authed(client, guard)
    assert client.get(path).json()["total"] == 0
    assert client.post("/api/backtests/strategy", json={}).status_code == 400
    assert client.get(path).json()["failed"] == 1
    monkeypatch.setattr(backtests_view, "strategy_backtest", receipt)
    response = client.post("/api/backtests/strategy", json=dict(strategy="QA", symbol="A", timeframe="M5"))
    assert response.status_code == 200
    data = client.get(path).json()
    assert not data["active"] and data["rows"][0]["balance"] == 102
    assert data["rows"][0]["pf"] is None and data["rows"][0]["best"] == 2
    assert client.get(path + "?details=false").json()["rows"] == []
    other, guard = make_client()
    assert authed(other, guard).get(path).json()["total"] == 0


def test_backtest_control_requires_session_and_current_scope(make_client):
    client, guard = make_client()
    path = "/api/backtests/monitor"
    assert client.post(path, json={"action": "recover"}).status_code == 403
    authed(client, guard)
    assert client.post(path, json={"action": "recover"}).json()["resumed"] == 0
    registry = client.app.app.state.ctx.backtest_monitor
    watch = registry.add("Lote", [("Teste", "A", "H1"), ("Teste", "B", "M1")])
    data = client.get(path).json()
    first = dict(action="pause", revision=data["revision"], target=data["rows"][0]["id"])
    assert client.post(path, json=first).json()["paused"] == 1
    assert client.post(path, json=first).status_code == 409
    assert client.post(path, json={"action": "stop"}).status_code == 400
    payload = dict(action="resume", revision=client.get(path).json()["revision"], target=None)
    assert client.post(path, json=payload).json()["paused"] == 0
    watch.end()


@pytest.mark.parametrize("basis", ["broker", "utc"])
def test_position_detail_checks_scope_receipts_and_price_units(make_client, tmp_path, basis):
    import pandas as pd

    from mt5_extracao.collector import account_facts
    from tests.test_mt5_plus_account_facts import _qa_pair

    with (tmp_path / "config.ini").open("a") as stream:
        stream.write(f"\n[APP]\nbroker_utc_offset = -3\ntime_basis = {basis}\n")
    client, guard = make_client()
    url = "/api/performance/position"
    assert client.get(url).status_code == 403
    authed(client, guard)
    db = client.app.app.state.ctx.db
    assert db.time_basis == basis
    first = 2**53 + 1
    rows = [dict(r, position_id=first) for r in _qa_pair(reason=0, price=21, time=180)]
    params = {"login": 42, "server": "QA", "period": "0", "magic": "7"}
    account_facts.ingest(db.engine, 42, "QA", rows, source="QA")
    perf = client.get("/api/performance", params=params).json()
    assert [(r["label"], r["n"], r["net"]) for r in perf["by_symbol"]] == [("QA", 1, 8)]
    req = dict(params, position_id=first, digest=perf["operations_digest"])
    assert client.get(url, params=dict(req, magic="8")).status_code == 409
    assert client.get(url, params=dict(req, position_id=22)).status_code == 404
    data = client.get(url, params=req).json()
    assert data["position_id_text"] == str(first) and data["exit_reason"] == 0
    assert data["mfe_observed"] is data["mae_observed"] is None
    bar = pd.DataFrame({"time": pd.to_datetime([60, 120, 180], unit="s"), "open": [20., 19., 22.],
                        "low": [18., 16., 1.], "high": [21., 23., 90.], "close": [19., 22., 88.],
                        "spread": 2, "tick_volume": 5, "real_volume": 0})
    assert db.save_ohlcv_data("QA", "1 minuto", bar, source={"provider": "mt5", "server": "QA"})
    data = client.get(url, params=req).json()
    assert data["status"] == "observed", data
    assert data["complete_bars"] == 2 and data["coverage_state"] == "observed_only"
    assert data["unit"] == "price" and data["mfe_observed"] == 3 and data["mae_observed"] == 4
    assert data["mfe_time"]["start_utc"].startswith("1970-01-01T03:02")
    assert db.save_ohlcv_data("QA", "1 minuto", bar.iloc[:1].assign(high=22.),
                              source={"provider": "extra", "derivation": "fallback_m1"})
    data = client.get(url, params=req).json()
    assert data["status"] == "unavailable" and "recibos" in data["message"]
    account_facts.ingest(db.engine, 42, "QA", [dict(rows[1], commission=-3)], source="QA")
    assert client.get(url, params=req).status_code == 409
