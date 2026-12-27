"""Histórico fechado, recuperação, atomicidade e origem. Somente respostas simuladas."""
import datetime as dt
from threading import Event
from types import SimpleNamespace

import pandas as pd
import pytest
from sqlalchemy import text

from tests.test_mt5_plus_api import LiveFake, authed, _seed_eurusd, make_client, _wait_for_extraction  # noqa: F401

PATH = "/api/data/incremental"
BODY = dict(symbol="EURUSD", timeframe="TICKS", acknowledge=True,
            period=dict(start="2024-06-27", end="2024-06-27"))


class Ticks(LiveFake):
    calls_tick = 0
    hook = None

    def symbol_info(self, symbol):
        return SimpleNamespace(name=symbol, custom=False)

    def copy_ticks_range(self, symbol, first, last, flags):
        assert symbol == "EURUSD" and flags == self.COPY_TICKS_ALL
        self.calls_tick += 1

        def item(ms, price):
            return dict(time_msc=ms, bid=price, ask=price+0.0001, volume=0, volume_real=0., flags=6, last=0.)

        # Duas mudanças simultâneas, uma no último milissegundo e duas na borda do bloco seguinte.
        rows = [item(first*1000, 1.10001), item(first*1000, 1.10002), item(last*1000-1, 1.10003),
                item(last*1000, 1.10001), item(last*1000, 1.10002)]
        return self.hook(rows) if self.hook else rows


def setup(make_client):
    feed = Ticks(symbols=["EURUSD"])
    client = authed(*make_client(backend=feed))
    ctx = client.app.app.state.ctx
    _seed_eurusd(ctx, feed)
    return feed, client, ctx.db


def run(client, **kwargs):
    response = client.post(PATH, json={**BODY, **kwargs})
    assert response.status_code == 202, response.text
    return _wait_for_extraction(client)


def read(db):
    with db.engine.connect() as conn:
        return [tuple(row) for row in conn.execute(text(
            "SELECT time_msc,seq,bid FROM eurusd_ticks ORDER BY time_msc,seq"))]


def test_full_request_idempotent_and_tamper_evident(make_client):
    feed, client, db = setup(make_client)
    job = run(client)
    assert job["state"] == "concluido", job
    assert job["result"] == dict(verified=72, rows_added=72, blocks=24, empty=0, reused=0,
                                through_exclusive="2024-06-28T00:00:00", clock="servidor", complete_market_coverage=None)
    rows = read(db)
    assert rows[0][0] == rows[1][0] and rows[0][1:] == (0, 1.10001) and rows[1][1:] == (1, 1.10002)
    assert rows[-1][0] == int(dt.datetime(2024, 6, 28, tzinfo=dt.timezone.utc).timestamp())*1000-1
    assert "123456" not in str(job)
    assert run(client)["result"]["reused"] == 24
    assert read(db) == rows and feed.calls_tick == 24
    with db.engine.begin() as conn:
        conn.execute(text("UPDATE eurusd_ticks SET bid=99 WHERE time_msc=:t"), dict(t=rows[0][0]))
    assert run(client)["state"] == "erro" and feed.calls_tick == 24
    assert read(db)[0][2] == 99


def test_closed_minute_and_empty_block_retried(make_client):
    feed, client, db = setup(make_client)
    feed.hook = lambda rows: [] if feed.calls_tick == 1 else rows
    period = dict(start="2024-06-28", end="2024-06-30")
    job = run(client, period=period)
    assert job["result"]["through_exclusive"] == "2024-06-28T17:59:00"
    assert job["result"]["empty"] == 1 and feed.calls_tick == 18
    result = run(client, period=period)["result"]
    assert result["reused"] == 17 and result["rows_added"] == 3 and feed.calls_tick == 19
    assert len(read(db)) == 54


@pytest.mark.parametrize("fault", ["login", "missing", "inverted", "malformed", "empty", "seconds", "boolean"])
def test_bad_frame_is_not_proof(make_client, fault):
    feed, client, db = setup(make_client)

    def alter(rows):
        if fault == "login":
            feed.account_info = lambda: SimpleNamespace(server="Fake-Demo", login=777)
        elif fault == "missing":
            return [{k:v for k,v in tick.items() if k != "ask"} for tick in rows]
        elif fault == "inverted":
            return rows[::-1]
        elif fault == "malformed":
            rows[0]["volume"] = 7.2
        elif fault == "seconds":
            return [dict(row, time=(row["time_msc"] // 1000)+1) for row in rows]
        elif fault == "boolean":
            return [dict(row, flags=True) for row in rows]
        elif fault == "empty":
            return []
        return rows

    feed.hook = alter
    assert run(client)["state"] == "erro"
    assert "eurusd_ticks" not in db.get_all_tables()


def test_confirmation_exclusion_and_resume(make_client):
    feed, client, db = setup(make_client)
    for patch in (dict(acknowledge=1), dict(period=None), dict(symbols=["EURUSD"]), dict(overwrite=True)):
        assert client.post(PATH, json={**BODY, **patch}).status_code == 422
    assert not feed.calls_tick
    notice, release = Event(), Event()

    def suspend(rows):
        if feed.calls_tick == 2:
            notice.set()
            assert release.wait(10)
        return rows

    feed.hook = suspend
    response = client.post(PATH, json=BODY)
    try:
        assert notice.wait(5)
        assert client.post(PATH, json=BODY).status_code == 409
        assert client.post(PATH, json={"symbol":"EURUSD", "timeframe":"M1"}).status_code == 409
        assert client.delete("/api/activity/jobs/extracao/"+response.json()["job_id"]).status_code in (200, 202)
    finally:
        release.set()
    assert _wait_for_extraction(client)["state"] == "cancelado"
    assert len(read(db)) == 3
    result = run(client)["result"]
    assert result["reused"] == 1 and result["rows_added"] == 69 and len(read(db)) == 72


def test_rollback_on_conflicting_legacy_ticks(make_client):
    feed, client, db = setup(make_client)
    t = int(dt.datetime(2024, 6, 27, tzinfo=dt.timezone.utc).timestamp())*1000
    table = db.get_table_name_for_symbol("EURUSD", "ticks")
    db.save_ticks(table, pd.DataFrame([dict(time_msc=t, bid=1., ask=2.)]))
    assert run(client)["state"] == "erro"
    assert read(db) == [(t, 0, 1.)]
    assert not db.quality_reports(table)


def test_structured_bridge_matches_native_and_proves_each_event(make_client):
    import json
    from mt5_extracao.mt5_backend import _decode
    from mt5_extracao.analytics import data_eligibility
    feed, client, db = setup(make_client)

    def through_bridge(rows):
        descr = [["time", "<i8"], ["bid", "<f8"], ["ask", "<f8"], ["last", "<f8"], ["volume", "<u8"],
                 ["time_msc", "<i8"], ["flags", "<u4"], ["volume_real", "<f8"]]
        packed = [[row["time_msc"] // 1000] + [row[name] for name, _ in descr[1:]] for row in rows]
        return _decode(json.loads(json.dumps(dict(__ndarray__=True, descr=descr, rows=packed))))

    feed.hook = through_bridge
    result = run(client)
    assert result["state"] == "concluido", result
    proofs = [payload for _, payload in db.quality_reports("eurusd_ticks")]
    with db.engine.connect() as conn:
        frame = pd.read_sql_query(text("SELECT * FROM eurusd_ticks ORDER BY time_msc,seq"), conn)
    assert len(proofs) == 24 and all(p["complete_market_coverage"] is None for p in proofs)
    assert data_eligibility.verified_origin(frame, "ticks", proofs) == "observed"
    frame.loc[[0, 1], "seq"] = [1, 0]
    measured = data_eligibility.origin_measurement(frame, "ticks", proofs)
    assert measured == {"origin":"unknown", "observed_rows":70, "unknown_rows":2, "generated_rows":0}


def test_checkpoint_from_another_server_is_not_authoritative(make_client):
    import json

    feed, client, db = setup(make_client)
    assert run(client)["result"]["verified"] == 72
    start, first = db.quality_reports("eurusd_ticks")[0]
    assert first["clock_basis"] == "mt5_raw_clock" and first["server"] == "Fake-Demo"
    assert "login" not in first
    prior = read(db)
    with db.engine.begin() as conn:
        conn.execute(text("UPDATE _extraction_log SET quality_json=:json WHERE table_name='eurusd_ticks' "
                          "AND block_start=:start"), dict(start=start,json=json.dumps(dict(first,server="Outra"))))
    job = run(client)
    assert job["state"] == "erro" and "Origem" in job["error"]["message"]
    assert read(db) == prior and feed.calls_tick == 24
