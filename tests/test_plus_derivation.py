"""O recibo sela o conteúdo de todas as barras contribuintes, até as que não alteram os extremos."""
import pandas as pd
import pytest
from sqlalchemy import text

from mt5_extracao.analytics import datasets, offline_derivation
from mt5_extracao import resample
from mt5_extracao.timeframes import Timeframe as TF
from tests.test_mt5_plus_studies import env, _bars
from tests.test_plus_batch_review import BODY, _review, _submit, wait

ASK = dict(BODY, symbols=["SYN"])


def prepare(db, rows=2010):
    assert db.save_ohlcv_data("SYN", TF.M1.label, _bars(rows, "min"))
    db.save_symbol_spec("SYN", dict(point=.01, digits=2, tick_size=.01, tick_value=1., volume_min=1.,
                                      volume_step=1., volume_max=100., contract_size=100., spread=1.,
                                      currency_profit="BRL"), source="synthetic_test")
    return build(db)


def build(db):
    return resample.resample_symbol(db,"SYN",TF.M1,[TF.M5], complete_only=True)[0]


def change(db, field="tick_volume", n=2):
    raw = db.load_ohlcv("SYN",TF.M1.label).iloc[[n]].copy()
    raw[field] += .01 if field=="open" else 1
    assert db.save_ohlcv_data("SYN", TF.M1.label, raw)


def verify_review(client, db):
    assert prepare(db)["bars"] == 402
    first = _review(client, ASK)
    assert first["eligible"] == first["exploratory"] == 1, first["details"]
    proof = first["details"][0]["offline_derivation"]
    assert proof["state"] == "verified" and proof["source"] == "M1" and proof["source_rows"] == 2010
    assert _review(client, dict(ASK, strict=True))["counts"] == {"evidence":1}
    change(db,"open")
    second = _review(client, ASK)
    regenerated = second["details"][0]["offline_derivation"]
    assert second["eligible"] == 1 and proof["bars_sha256"] == regenerated["bars_sha256"]
    assert proof["source_sha256"] != regenerated["source_sha256"]
    assert _submit(client, first).status_code == 409
    response = _submit(client, second)
    assert response.status_code == 202, response.text
    job = wait(client, response.json())
    assert job["state"] == "concluido", job
    run = job["result"]["batch"][0]["run"]
    url = "/api/backtests/book/" + run["run_id"]
    before = client.get(url).json()
    assert before["offline_derivation"] == regenerated, before.get("issues")
    change(db)
    assert _submit(client, second).status_code == 409
    stale = _review(client, ASK)
    assert stale["counts"] == {"derivation": 1}, stale["details"]
    assert stale["details"][0]["offline_derivation"]["state"] == "stale"
    assert _submit(client, stale).status_code == 422
    assert build(db)["bars"] == 402
    fixed = _review(client, ASK)
    assert fixed["eligible"] == 1 and fixed["review_id"] != second["review_id"]
    frozen = datasets.load(db, before["data_manifest_id"])
    assert frozen.quality["offline_derivation"] == regenerated
    assert client.get(url).json()["offline_derivation"] == regenerated
    assert fixed["details"][0]["offline_derivation"]["bars_sha256"] != regenerated["bars_sha256"]
    with pytest.raises(ValueError,match="contagem|Contagem"):
        offline_derivation.validate(dict(regenerated,source_rows=2009), frozen.bars, "SYN","M5")
    with pytest.raises(ValueError,match="comprovante"):
        offline_derivation.validate(dict(regenerated,bars_sha256="f"*64), frozen.bars, "SYN","M5")


def test_review_and_remount_preserve_history(env):
    client, ctx = env()
    verify_review(client, ctx.db)


def test_chain_and_cuts(env):
    client, ctx = env()
    db = ctx.db
    prepare(db, 4320)
    resample.resample_symbol(db, "SYN", TF.M5, [TF.M15], complete_only=True)
    large = dict(ASK,timeframes=["M15"])
    ok = _review(client, large)
    assert ok["eligible"] == 1, ok["details"]
    change(db)
    top = _review(client, large)
    assert top["counts"] == {"derivation":1}
    assert top["details"][0]["offline_derivation"]["state"] == "upstream"
    cut = _review(client, dict(ASK,period_mode="custom",date_from="2025-01-07",date_to="2025-01-08"))
    assert cut["eligible"] == 1
    build(db)
    assert _review(client, large)["details"][0]["offline_derivation"]["state"] == "stale"
    resample.resample_symbol(db, "SYN", TF.M5, [TF.M15], complete_only=True)
    assert _review(client, large)["eligible"] == 1


def test_legacy_partial_and_missing_source_block_the_series(env):
    client, ctx = env()
    db = ctx.db
    prepare(db, 2012)
    resample.resample_symbol(db, "SYN", TF.M1, [TF.M5])
    assert _review(client, ASK)["details"][0]["offline_derivation"]["state"] == "partial"
    table = db.find_table_for_symbol("SYN", TF.M1.label)
    with db.engine.begin() as conn:
        conn.execute(text(f'DELETE FROM "{table}"'))
    missing = _review(client, ASK)
    assert missing["counts"] == {"derivation":1}
    assert missing["details"][0]["offline_derivation"]["state"] == "missing"
    assert len(db.load_ohlcv("SYN",TF.M5.label)) == 403


def verify_rollback(db, monkeypatch):
    assert db.save_ohlcv_data("SYN", TF.M1.label, _bars(105,"min"))
    receipt = db._receive

    def stop(conn, *args, **kwargs):
        receipt(conn, *args, **kwargs)
        assert conn.execute(text("SELECT bars FROM _resampled WHERE symbol='SYN'")).scalar_one() == 21
        raise RuntimeError("interrupção de teste")

    with monkeypatch.context() as m:
        m.setattr(db, "_receive", stop)
        with pytest.raises(RuntimeError,match="gravar"):
            build(db)
    assert ("SYN","M5") not in resample.origins(db)
    assert db.load_ohlcv("SYN",TF.M5.label).empty
    assert build(db)["bars"] == 21
    assert resample.origins(db)[("SYN","M5")] == "M1"
    saved = db.load_ohlcv("SYN",TF.M5.label)
    assert not db.save_ohlcv_data("SYN",TF.M5.label, _bars(10, drift=200))
    pd.testing.assert_frame_equal(db.load_ohlcv("SYN",TF.M5.label), saved)
    assert db.save_ohlcv_data("SYN",TF.M15.label, _bars(10, freq="15min"))
    with pytest.raises(ValueError,match="outra origem"):
        resample.resample_symbol(db, "SYN", TF.M1, [TF.M10, TF.M15])
    assert not db.find_table_for_symbol("SYN", TF.M10.label)


def test_rollback_origin_and_prices(env, monkeypatch):
    _, ctx = env()
    verify_rollback(ctx.db, monkeypatch)

def test_only_new_series_wont_rewrite_a_series_created_by_another_user(env):
    client, ctx = env()
    db = ctx.db
    prepare(db)
    args = dict(symbols=["SYN"], base="M1", targets=["M10"], complete_only=True, new_only=True)
    endpoint = "/api/data/resample"
    for wrong in (dict(complete_only=False),dict(new_only="true"),dict(targets=["M1","M15"]),
                  dict(targets=1),dict(symbols="SYN"),dict(targets=["M10",None]),dict(symbols=["SYN",""])):
        error = client.post(endpoint,json={**args,**wrong})
        assert error.status_code == 422 and error.json()["state"] == "parametro_invalido"
    result = client.post(endpoint,json=args).json()
    assert result["resampled"][0]["bars"] == 201
    previous = db.load_ohlcv("SYN",TF.M10.label)
    change(db)
    result = client.post(endpoint,json=args).json()
    assert not result["resampled"] and "já existe" in result["failed"][0]["error"]
    assert previous.equals(db.load_ohlcv("SYN",TF.M10.label))
    assert client.post(endpoint,json=dict(args,new_only=False)).json()["resampled"]
    assert not previous.equals(db.load_ohlcv("SYN",TF.M10.label))

def test_restored_minute_in_internal_gap_requires_new_target_bar(env):
    client, ctx = env()
    db = ctx.db
    raw = _bars(2000, "min")
    assert db.save_ohlcv_data("SYN", TF.M1.label, raw.drop(index=19))
    db.save_symbol_spec("SYN", dict(point=.01, digits=2, tick_size=.01, tick_value=1., volume_min=1.,
                                      volume_step=1., volume_max=100., contract_size=100., spread=1.,
                                      currency_profit="BRL"), source="synthetic_test")
    assert build(db)["bars"] == 399
    before = _review(client, ASK)
    assert before["eligible"] == 1
    assert db.save_ohlcv_data("SYN", TF.M1.label, raw.iloc[[19]])
    assert _submit(client, before).status_code == 409
    plan = _review(client, ASK)
    assert plan["counts"] == {"derivation":1}
    proof = plan["details"][0]["offline_derivation"]
    assert proof["state"] == "omitted" and proof["first_problem"] == raw.time.iloc[15].isoformat()
    assert build(db)["bars"] == 400
    assert _review(client, ASK)["eligible"] == 1

def test_candidates_for_dates_always_have_the_same_finer_source_as_the_plan(env):
    client, _ = env()
    candidates = client.get("/api/backtests/options").json()["mountable"]
    pairs = {(p["symbol"],p["target"]):p["source"] for p in candidates}
    assert pairs["X","M10"] == pairs["Y","M15"] == "M5"
    assert ("X","M15") not in pairs
    assert not set(k[1] for k in pairs) & {"M1","M3","W1","MN1"}
    plan = _review(client, dict(BODY,symbols=["X","Y"], timeframes=["M10","M15"]))
    assert all(r["derive_from"] == pairs.get((r["symbol"],r["target"])) for r in plan["details"])

def test_incomplete_parent_block_does_not_invent_a_gap_in_the_intermediate_series(env):
    client, ctx = env()
    db = ctx.db
    raw = _bars(4500, "min")
    assert db.save_ohlcv_data("SYN", TF.M1.label, raw.drop(index=33))
    db.save_symbol_spec("SYN", dict(point=.01, digits=2, tick_size=.01, tick_value=1., volume_min=1.,
                                      volume_step=1., volume_max=100., contract_size=100., spread=1.,
                                      currency_profit="BRL"), source="synthetic_test")
    assert build(db)["bars"] == 899
    result = resample.resample_symbol(db, "SYN", TF.M5, [TF.M15], complete_only=True)
    assert result[0]["bars"] == 299
    body = dict(ASK, timeframes=["M15"])
    plan = _review(client, body)
    assert plan["eligible"] == 1, plan["details"]
    assert db.save_ohlcv_data("SYN", TF.M1.label, raw.iloc[[33]])
    assert _review(client, body)["details"][0]["offline_derivation"]["state"] == "upstream"
    assert build(db)["bars"] == 900
    assert _review(client, body)["details"][0]["offline_derivation"]["state"] == "omitted"
