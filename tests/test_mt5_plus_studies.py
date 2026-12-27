"""MT5 Plus: estudo do Laboratório (Analisar) calculado, salvo, reaberto e conferido pelo serviço canônico.

Base SQLite sintética com relógio declarado; terminal ausente. Nada é simulado no cálculo: a API chama
``laboratory.service.capture_selection`` e ``service.analyze``, os mesmos de Tkinter, CLI e SDK.
"""
import json
import threading
import time
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

pytest.importorskip("fastapi")
from fastapi.testclient import TestClient  # noqa: E402

from mt5_extracao import timeframes  # noqa: E402
from mt5_extracao.analytics import datasets  # noqa: E402
from mt5_extracao.api import session as session_mod  # noqa: E402
from mt5_extracao.api import studies  # noqa: E402
from mt5_extracao.api.context import ApiContext  # noqa: E402
from mt5_extracao.api.server import create_app  # noqa: E402
from mt5_extracao.api.terminal import TerminalGateway  # noqa: E402
from mt5_extracao.database_manager import DatabaseManager  # noqa: E402
from mt5_extracao.laboratory import service  # noqa: E402

PORT = 18766
FEATURES = ["momentum.rsi_14", "volatility.atr_pct_14"]


def _bars(count, freq="5min", start="2025-01-06", drift=0.0):
    t = np.arange(count)
    close = 100 + np.sin(t / 5) * 3 + t / 300 + drift
    return pd.DataFrame(dict(time=pd.date_range(start, periods=count, freq=freq), open=close - .1, high=close + .5,
                             low=close - .5, close=close, tick_volume=10 + t % 7, real_volume=0, spread=1))


@pytest.fixture
def env(tmp_path):
    path = tmp_path / "base.db"
    db = DatabaseManager(db_path=str(path), broker_utc_offset=0)
    db.save_ohlcv_data("X", timeframes.parse("M5").label, _bars(800))
    db.save_ohlcv_data("X", timeframes.parse("M15").label, _bars(12, "15min"))
    db.save_ohlcv_data("Y", timeframes.parse("M5").label, _bars(600, drift=5))
    db.save_ohlcv_data("Z", timeframes.parse("M5").label, _bars(900, drift=2))
    db.save_ohlcv_data("Z", timeframes.parse("M15").label, _bars(300, "15min", drift=2))
    # Os testes de execução usam contratos explícitos. Os casos sem contrato são cobertos separadamente.
    for name in ("X", "Y", "Z"):
        db.save_symbol_spec(name, dict(point=.01, digits=2, tick_size=.01, tick_value=1., volume_min=1.,
                                       volume_step=1., volume_max=100., contract_size=100., spread=1.,
                                       currency_profit="BRL"), source="synthetic_test")
    db.close()
    config = tmp_path / "config.ini"
    config.write_text("[DATABASE]\ntype = sqlite\npath = %s\n[APP]\nbroker_utc_offset = 0\n"
                      "[BRIDGE]\nenabled = false\n[MT5]\npath = \n" % path)

    def build():
        gateway = TerminalGateway(str(config), provider=lambda: None, cache_seconds=0)
        ctx = ApiContext(str(config), gateway=gateway, log_dir=tmp_path)
        guard = session_mod.SessionGuard(key="chave", port=PORT)
        app = session_mod.GuardMiddleware(create_app(ctx, guard), guard,
                                          session_mod.content_security_policy(guard.origins()))
        client = TestClient(app, base_url=f"http://127.0.0.1:{PORT}")
        client.headers[session_mod.KEY_HEADER] = guard.key
        return client, ctx
    return build


def _wait(client, job_id, timeout=60):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        job = client.get(f"/api/studies/jobs/{job_id}").json()
        if job["state"] not in ("na_fila", "executando"):
            return job
        time.sleep(0.05)
    raise AssertionError("cálculo não terminou")


def _compute(client, **overrides):
    body = {"symbol": "X", "timeframe": "M5", "bars": 300, "features": FEATURES,
            "as_of": "2025-02-01T00:00:00Z", **overrides}
    response = client.post("/api/studies/jobs", json=body)
    assert response.status_code == 202, response.text
    return _wait(client, response.json()["job_id"])


def test_versioned_cci_is_preserved_in_a_reopened_study(env):
    from mt5_extracao.strategies.indicators import cci

    client, ctx = env()
    feature = "momentum.cci_20"
    job = _compute(client, features=[feature])
    assert job["state"] == "concluido", job
    report = client.get(f"/api/studies/jobs/{job['job_id']}", params={"report": "true"}).json()["report"]
    channel, = report["channels"]
    assert channel["feature"] == feature and channel["algorithm_version"] == "2.0"
    assert channel["unit"] == "cci_points" and channel["values"][:19] == [None] * 19
    snapshot, = [datasets.load(ctx.db, m) for m in report["selection"]["manifests"]]
    assert channel["values"][19:] == pytest.approx(cci(snapshot.bars, 20).tolist()[19:])

    saved = client.post("/api/studies", json={"job_id": job["job_id"], "title": "CCI 2.0"}).json()
    assert saved["state"] == "criado"
    reopened = client.get(f"/api/studies/{saved['study_id']}").json()
    assert reopened["status"] == "integro" and reopened["report"] == report


def test_full_path_compute_save_reopen_after_restart_and_canonical_match(env):
    client, ctx = env()
    catalog = client.get("/api/studies/catalog").json()
    assert {"momentum.rsi_14", "volatility.atr_pct_14"} <= {i["id"] for i in catalog["indicators"]}
    rsi = next(i for i in catalog["indicators"] if i["id"] == "momentum.rsi_14")
    assert rsi["warmup"] == 15 and rsi["algorithm_version"] and rsi["parameters"]["period"] == 14

    job = _compute(client)
    assert job["state"] == "concluido", job
    assert job["window"]["requested_bars"] == 300 and not job["window"]["reduced"]
    full = client.get(f"/api/studies/jobs/{job['job_id']}", params={"report": "true"}).json()["report"]
    assert full["analysis_id"] == job["analysis_id"] and len(full["times"]) == 300
    channel = next(c for c in full["channels"] if c["feature"] == "momentum.rsi_14")
    assert channel["states"]["WARMUP"] > 0 and channel["values"][0] is None

    saved = client.post("/api/studies", json={"job_id": job["job_id"], "title": "RSI e ATR em X"}).json()
    assert saved["state"] == "criado" and saved["revision"] == 1
    again = client.post("/api/studies", json={"job_id": job["job_id"], "study_id": saved["study_id"]}).json()
    assert again["state"] == "sem_mudanca" and again["revision"] == 1

    # Reinício da prévia: novo contexto, nova app, mesma base.
    ctx.db.close()
    client, ctx = env()
    listed = client.get("/api/studies").json()["items"]
    assert [i["study_id"] for i in listed] == [saved["study_id"]] and listed[0]["title"] == "RSI e ATR em X"
    reopened = client.get(f"/api/studies/{saved['study_id']}").json()
    assert reopened["status"] == "integro", reopened["checks"]
    assert reopened["report"] == full                             # o mesmo relatório, sem recalcular
    assert reopened["request"]["window"]["start"] and reopened["request"]["features"] == FEATURES

    # Conferência 1: serviço canônico chamado diretamente com o mesmo insumo e corte.
    snapshots = [datasets.load(ctx.db, m) for m in full["selection"]["manifests"]]
    direct = service.analyze(snapshots, feature_ids=FEATURES, as_of="2025-02-01T00:00:00Z")
    assert direct == full
    # Conferência 2: pela rota da prévia.
    verified = client.post(f"/api/studies/{saved['study_id']}/verify").json()
    assert verified["match"] and verified["recomputed_analysis_id"] == full["analysis_id"]
    assert all(c["values_equal"] for c in verified["channels"])

    exported = client.get(f"/api/studies/{saved['study_id']}/report.json")
    assert exported.headers["content-disposition"].startswith("attachment")
    assert service.load_report(exported.text) == full          # mesmo formato de analyze --out


def test_parameter_change_is_a_distinguishable_revision(env):
    client, _ = env()
    first = _compute(client)
    saved = client.post("/api/studies", json={"job_id": first["job_id"]}).json()
    second = _compute(client, bars=200)
    assert second["analysis_id"] != first["analysis_id"]
    revised = client.post("/api/studies", json={"job_id": second["job_id"], "study_id": saved["study_id"]}).json()
    assert revised["state"] == "nova_revisao" and revised["revision"] == 2
    latest = client.get(f"/api/studies/{saved['study_id']}").json()
    assert latest["revision"] == 2 and [r["revision"] for r in latest["revisions"]] == [1, 2]
    assert latest["revisions"][0]["request"]["bars"] == 300 and latest["revisions"][1]["request"]["bars"] == 200
    older = client.get(f"/api/studies/{saved['study_id']}", params={"revision": 1}).json()
    assert older["report"]["analysis_id"] == first["analysis_id"]
    other = _compute(client, symbol="Y")
    refused = client.post("/api/studies", json={"job_id": other["job_id"], "study_id": saved["study_id"]})
    assert refused.status_code == 409 and refused.json()["state"] == "contexto_diferente"


def test_source_extended_revised_and_removed_are_explicit(env, tmp_path):
    client, ctx = env()
    job = _compute(client)
    study = client.post("/api/studies", json={"job_id": job["job_id"]}).json()["study_id"]
    db = ctx.db
    label = timeframes.parse("M5").label
    db.save_ohlcv_data("X", label, _bars(5, start="2025-01-08 18:40"))      # barras novas depois da janela
    state = client.get(f"/api/studies/{study}").json()
    assert state["status"] == "fonte_ampliada"
    assert next(c for c in state["checks"] if c["check"] == "base")["newer_rows"] == 5

    frame = db.load_ohlcv("X", label)
    frame.loc[len(frame) - 10, "close"] += 1.0                               # revisão dentro da janela congelada
    db.save_ohlcv_data("X", label, frame.iloc[[len(frame) - 10]])
    revised = client.get(f"/api/studies/{study}").json()
    assert revised["status"] == "fonte_revisada" and revised["report"]["analysis_id"] == job["analysis_id"]

    from sqlalchemy import text
    with db.engine.begin() as conn:
        conn.execute(text("DELETE FROM _dataset_manifests"))
    removed = client.get(f"/api/studies/{study}").json()
    assert removed["status"] == "fonte_removida" and removed["report"] is not None   # valores congelados legíveis


def test_tampered_report_is_incompatible(env):
    client, ctx = env()
    job = _compute(client)
    study = client.post("/api/studies", json={"job_id": job["job_id"]}).json()["study_id"]
    from sqlalchemy import text
    with ctx.db.engine.begin() as conn:
        raw = conn.execute(text("SELECT report_json FROM _mt5p_studies")).scalar()
        report = json.loads(raw)
        report["selection"]["as_of"] = "2025-01-31T00:00:00+00:00"
        conn.execute(text("UPDATE _mt5p_studies SET report_json=:r"), {"r": json.dumps(report)})
    state = client.get(f"/api/studies/{study}").json()
    assert state["status"] == "incompativel" and state["report"] is None


def test_missing_series_insufficient_coverage_and_invalid_requests(env):
    client, _ = env()
    absent = _compute(client, symbol="NAOEXISTE")
    assert absent["state"] == "erro" and absent["error"]["state"] == "serie_ausente"
    short = _compute(client, timeframe="M15", features=["momentum.rsi_14"])
    assert short["state"] == "erro" and short["error"]["state"] == "cobertura_insuficiente"
    assert short["error"]["rows"] == 12 and short["error"]["warmup"] == 15
    reduced = _compute(client, bars=5000)
    assert reduced["state"] == "concluido" and reduced["window"]["reduced"]
    for body in ({}, {"symbol": "X", "timeframe": "Z9", "features": FEATURES},
                 {"symbol": "X", "timeframe": "M5", "features": []},
                 {"symbol": "X", "timeframe": "M5", "features": ["nao.existe"]},
                 {"symbol": "X", "timeframe": "M5", "features": FEATURES, "bars": True}):
        response = client.post("/api/studies/jobs", json=body)
        assert response.status_code == 422 and response.json()["state"] == "parametro_invalido"
    unsaved = client.post("/api/studies", json={"job_id": absent["job_id"]})
    assert unsaved.status_code == 409 and unsaved.json()["state"] == "sem_resultado"
    assert client.get("/api/studies/est_inexistente").status_code == 404


def test_new_request_cancels_the_previous_one(env, monkeypatch):
    client, _ = env()
    real = studies.compute
    gate = {"first": True}

    def slow(db, request, *, cancel_check=None, stage=lambda name: None):
        if gate.pop("first", False):                      # o primeiro pedido espera até ser cancelado
            deadline = time.monotonic() + 10
            while not cancel_check() and time.monotonic() < deadline:
                time.sleep(0.01)
            from mt5_extracao.analytics.indicator_materializer import Cancelled
            raise Cancelled("cancelado pelo pedido seguinte")
        return real(db, request, cancel_check=cancel_check, stage=stage)

    monkeypatch.setattr(studies, "compute", slow)
    first = client.post("/api/studies/jobs", json={"symbol": "X", "timeframe": "M5", "features": FEATURES}).json()
    second = client.post("/api/studies/jobs", json={"symbol": "Y", "timeframe": "M5", "features": FEATURES}).json()
    assert _wait(client, first["job_id"])["state"] == "cancelado"
    done = _wait(client, second["job_id"])
    assert done["state"] == "concluido" and done["request"]["symbol"] == "Y"
    third = client.post("/api/studies/jobs", json={"symbol": "X", "timeframe": "M5", "features": FEATURES}).json()
    client.delete(f"/api/studies/jobs/{third['job_id']}")
    assert _wait(client, third["job_id"])["state"] in ("cancelado", "concluido")


def _strategy_key():
    return next(iter(service.REGISTRY))


def test_several_timeframes_and_a_strategy_match_the_canonical_service(env):
    client, ctx = env()
    catalog = client.get("/api/studies/catalog").json()
    key = _strategy_key()
    assert key in {item["key"] for item in catalog["strategies"]}
    job = _compute(client, symbol="Z", timeframes=["M15"], strategy={"key": key, "params": {}})
    assert job["state"] == "concluido", job
    assert job["request"]["timeframes"] == ["M5", "M15"] and job["window"]["grid_timeframe"] == "M5"
    report = client.get(f"/api/studies/jobs/{job['job_id']}", params={"report": "true"}).json()["report"]
    assert [p["timeframe"] for p in report["populations"]] == ["M5", "M15"]
    ids = {c["id"] for c in report["channels"]}
    assert {"M5:momentum.rsi_14", "M15:momentum.rsi_14", f"M5:strategy:{key}", f"M15:strategy:{key}"} <= ids
    snapshots = [datasets.load(ctx.db, m) for m in report["selection"]["manifests"]]
    direct = service.analyze(snapshots, feature_ids=FEATURES, as_of="2025-02-01T00:00:00Z", strategy_key=key)
    assert direct == report
    saved = client.post("/api/studies", json={"job_id": job["job_id"]}).json()
    assert key in client.get("/api/studies").json()["items"][0]["title"]
    assert client.post(f"/api/studies/{saved['study_id']}/verify").json()["match"]
    strategy_only = _compute(client, symbol="Z", features=[], strategy={"key": key})
    assert strategy_only["state"] == "concluido"
    too_many = client.post("/api/studies/jobs", json={"symbol": "Z", "timeframe": "M5", "features": FEATURES,
        "timeframes": ["M1", "M15", "M30", "H1", "H4", "D1", "W1", "MN1"]})
    assert too_many.status_code == 422
    missing_tf = _compute(client, symbol="Z", timeframes=["H1"])
    assert missing_tf["state"] == "erro" and missing_tf["error"]["state"] == "serie_ausente"
    assert missing_tf["error"]["timeframe"] == "H1"


def test_strategy_comparison_matches_cli_compare_and_reopens(env):
    """`compare` = `laboratory analyze --strategy K --params P --compare K2 ...`: mesma lista ao serviço canônico."""
    client, ctx = env()
    main = {"key": "ema_atr", "params": {"fast": 10}}
    job = _compute(client, symbol="Z", timeframes=["M5", "M15"], strategy=main, compare=["donchian", "ema_atr", "bb_rsi"])
    assert job["state"] == "concluido", job
    report = client.get(f"/api/studies/jobs/{job['job_id']}", params={"report": "true"}).json()["report"]
    snapshots = [datasets.load(ctx.db, m) for m in report["selection"]["manifests"]]
    # O que commands.py monta para --strategy ema_atr --params '{"fast":10}' --compare donchian --compare bb_rsi.
    cli = service.analyze(snapshots, feature_ids=FEATURES, as_of="2025-02-01T00:00:00Z",
                          strategies=[dict(key="ema_atr", params={"fast": 10}), "donchian", "bb_rsi"])
    assert cli == report
    listed = report["selection"]["strategies"]
    assert [item["key"] for item in listed] == ["ema_atr", "donchian", "bb_rsi"] and listed[0]["params"]["fast"] == 10
    assert report["selection"]["strategy"] is None and "não são trades" in report["selection"]["comparison"]["intention"]
    ids = {c["id"] for c in report["channels"]}
    assert {f"{tf}:strategy:{k}" for tf in ("M5", "M15") for k in ("ema_atr", "donchian", "bb_rsi")} <= ids
    screen = client.get(f"/api/studies/jobs/{job['job_id']}", params={"report": "true", "view": "tela"}).json()["report"]
    expected = [p for p in report["pairs"] if p["lag_bars"] == 0 and p["left"] != p["right"]
                and ":strategy:" in p["left"] and ":strategy:" in p["right"]
                and p["left"].split(":")[0] == p["right"].split(":")[0]]
    assert screen["strategy_pairs"] == expected and len(expected) == 6            # 3 pares por TF, valores inalterados
    saved = client.post("/api/studies", json={"job_id": job["job_id"]}).json()
    assert "comparação ema_atr × donchian × bb_rsi" in client.get("/api/studies").json()["items"][0]["title"]
    opened = client.get(f"/api/studies/{saved['study_id']}").json()
    assert opened["status"] == "integro" and opened["request"]["compare"] == ["donchian", "bb_rsi"]
    assert client.post(f"/api/studies/{saved['study_id']}/verify").json()["match"]
    # Outro parâmetro na principal é outra análise: revisão nova, distinguível.
    other = _compute(client, symbol="Z", timeframes=["M5", "M15"], strategy={"key": "ema_atr", "params": {"fast": 12}},
                     compare=["donchian", "bb_rsi"])
    again = client.post("/api/studies", json={"job_id": other["job_id"], "study_id": saved["study_id"]}).json()
    assert again["state"] == "nova_revisao" and again["analysis_id"] != saved["analysis_id"]
    # Só comparação (sem principal), como --compare sem --strategy.
    only = _compute(client, symbol="Z", features=[], compare=["donchian", "bb_rsi"])
    assert only["state"] == "concluido"
    # Exportado e reaberto por "Abrir análise…": mesma identidade, a lista vem do relatório.
    text = client.get(f"/api/studies/{saved['study_id']}/report.json", params={"revision": 1}).text
    imported = client.post("/api/studies/import", json={"report": text, "filename": "cli.json"}).json()
    assert imported["analysis_id"] == saved["analysis_id"]
    assert client.get(f"/api/studies/{imported['study_id']}").json()["request"]["strategies"] == listed
    # Recusas e falta de cobertura: a estratégia comparada também exige aquecimento.
    assert client.post("/api/studies/jobs", json={"symbol": "Z", "timeframe": "M5", "features": FEATURES,
                                                  "compare": ["nao_existe"]}).status_code == 422
    assert client.post("/api/studies/jobs", json={"symbol": "Z", "timeframe": "M5", "features": FEATURES,
                                                  "compare": "donchian"}).status_code == 422
    ctx.db.save_ohlcv_data("W", timeframes.parse("M5").label, _bars(200))
    short = _compute(client, symbol="W", features=["momentum.rsi_14"], compare=["donchian"], bars=150)
    assert short["state"] == "erro" and short["error"]["state"] == "cobertura_insuficiente"
    assert short["error"]["warmup"] == service.get_strategy("donchian").min_bars
    # Fonte revisada depois de salvar a comparação continua explícita.
    label = timeframes.parse("M5").label
    frame = ctx.db.load_ohlcv("Z", label)
    frame.loc[len(frame) - 10, "close"] += 1.0
    ctx.db.save_ohlcv_data("Z", label, frame.iloc[[len(frame) - 10]])
    assert client.get(f"/api/studies/{saved['study_id']}", params={"revision": 1}).json()["status"] == "fonte_revisada"


def test_stored_facts_freeze_with_their_version_and_match_the_service(env):
    """`stored_features` = `laboratory freeze/analyze --stored-feature ID VERSAO`: fato congelado, nada recalculado."""
    from mt5_extracao.analytics import feature_store
    client, ctx = env()
    db = ctx.db
    feature_store.register_definition(db, "qa.metric", "QA métrica", "v1", {"period": 2}, [],
                                      value_type="NUMBER", unit="ratio", family="qa")
    times = db.load_ohlcv("X", timeframes.parse("M5").label).time
    for i, at in enumerate(pd.to_datetime(times.iloc[400:], utc=True)):
        available = at + pd.Timedelta(minutes=5)
        feature_store.save_value(db, "X", "M5", "qa.metric", "v1", at, float(i % 7), available_at=available,
                                 observed_at=available)
    listed = client.get("/api/studies/stored-catalog").json()
    assert listed["available"] and ["qa.metric", "v1"] in [[i["feature_id"], i["algorithm_version"]] for i in listed["items"]]
    job = _compute(client, features=["momentum.rsi_14"], stored_features=[["qa.metric", "v1"]])
    assert job["state"] == "concluido", job
    report = client.get(f"/api/studies/jobs/{job['job_id']}", params={"report": "true"}).json()["report"]
    assert report["selection"]["stored_features"] == [["qa.metric", "v1"]]
    stored_channel = next(c for c in report["channels"] if c.get("source_kind") == "stored")
    assert stored_channel["available"] > 0
    snapshots = [datasets.load(db, m) for m in report["selection"]["manifests"]]
    direct = service.analyze(snapshots, feature_ids=["momentum.rsi_14"], stored_features=[("qa.metric", "v1")],
                             as_of="2025-02-01T00:00:00Z")
    assert direct == report
    saved = client.post("/api/studies", json={"job_id": job["job_id"]}).json()
    assert "fatos qa.metric@v1" in client.get("/api/studies").json()["items"][0]["title"]
    opened = client.get(f"/api/studies/{saved['study_id']}").json()
    assert opened["status"] == "integro" and opened["request"]["stored_features"] == [["qa.metric", "v1"]]
    assert client.post(f"/api/studies/{saved['study_id']}/verify").json()["match"]
    only = _compute(client, features=[], stored_features=[["qa.metric", "v1"]])
    assert only["state"] == "concluido"
    text = client.get(f"/api/studies/{saved['study_id']}/report.json").text
    imported = client.post("/api/studies/import", json={"report": text, "filename": "cli.json"}).json()
    assert client.get(f"/api/studies/{imported['study_id']}").json()["request"]["stored_features"] == [["qa.metric", "v1"]]
    for bad in ([["qa.metric"]], [["", "v1"]], "qa.metric", [[1, 2]]):
        assert client.post("/api/studies/jobs", json={"symbol": "X", "timeframe": "M5", "features": FEATURES,
                                                      "stored_features": bad}).status_code == 422
    missing = _compute(client, features=[], stored_features=[["qa.nao_existe", "v9"]])
    assert missing["state"] == "erro"


def test_linked_sources_freeze_and_reproduce_like_cli_links(env):
    """Fonte vinculada (Tk "Fontes", CLI --links): congelada com o estudo, conferida pelos manifests congelados."""
    from mt5_extracao.analytics import feature_store
    client, ctx = env()
    db = ctx.db
    feature_store.register_definition(db, "qa.macro", "QA macro", "v1", {"janela": 1}, [], value_type="NUMBER",
                                      unit="index", family="qa")
    times = pd.to_datetime(db.load_ohlcv("X", timeframes.parse("M5").label).time.iloc[450:], utc=True)
    for i, at in enumerate(times):
        if i % 3 == 0:                                         # fonte com frequência própria: pulso a cada 3 barras
            available = at + pd.Timedelta(minutes=5)
            feature_store.save_value(db, "MACRO:QA", "M5", "qa.macro", "v1", at, float(i), available_at=available,
                                     observed_at=available)
    found = client.get("/api/studies/link-sources", params={"q": "qa.macro"}).json()
    assert found["available"] and found["total"] == 1
    row = found["items"][0]
    assert (row["symbol"], row["timeframe"], row["facts"]) == ("MACRO:QA", "M5", 117) and row["window"]["end"]
    item = {"symbol": "MACRO:QA", "timeframe": "M5", "start": row["window"]["start"], "end": row["window"]["end"],
            "features": [["qa.macro", "v1"]], "relationship": "Associação explícita de QA, não equivalência"}
    job = _compute(client, linked_sources=[item])
    assert job["state"] == "concluido", job
    report = client.get(f"/api/studies/jobs/{job['job_id']}", params={"report": "true"}).json()["report"]
    frozen = report["selection"]["linked_sources"]
    assert len(frozen) == 1 and frozen[0]["target_symbol"] == "X" and report["selection"]["timeline_basis"] == "received"
    linked_channel = next(c for c in report["channels"] if c.get("linked_source"))
    assert linked_channel["available"] > 0
    # O que `laboratory analyze --links <arquivo>` faz: só manifest_id congelado, mesma perspectiva.
    snapshots = [datasets.load(db, m) for m in report["selection"]["manifests"]]
    linked = service.capture_linked_sources(db, target_symbol="X", frozen_only=True, selections=[
        {"manifest_id": frozen[0]["manifest_id"], "features": frozen[0]["features"], "relationship": frozen[0]["relationship"]}])
    assert service.analyze(snapshots, feature_ids=FEATURES, as_of="2025-02-01T00:00:00Z", linked_sources=linked,
                           timeline_basis="received") == report
    saved = client.post("/api/studies", json={"job_id": job["job_id"]}).json()
    assert "1 fonte(s) vinculada(s)" in client.get("/api/studies").json()["items"][0]["title"]
    opened = client.get(f"/api/studies/{saved['study_id']}").json()
    assert opened["status"] == "integro"
    verified = client.post(f"/api/studies/{saved['study_id']}/verify").json()
    assert verified["match"] and all(c["values_equal"] for c in verified["channels"])
    later = _compute(client, linked_sources=[item], timeline_basis="publication")
    later_report = client.get(f"/api/studies/jobs/{later['job_id']}", params={"report": "true"}).json()["report"]
    assert later_report["qualification"]["retrospective_publication"] is True
    assert later_report["analysis_id"] != report["analysis_id"]
    text = client.get(f"/api/studies/{saved['study_id']}/report.json").text
    imported = client.post("/api/studies/import", json={"report": text, "filename": "cli.json"}).json()
    assert imported["analysis_id"] == saved["analysis_id"]
    assert client.get(f"/api/studies/{imported['study_id']}").json()["request"]["linked_sources"] == frozen
    for bad in ({"linked_sources": "x"}, {"linked_sources": [{"features": [["qa.macro", "v1"]]}]},
                {"linked_sources": [item], "timeline_basis": "futuro"}):
        assert client.post("/api/studies/jobs", json={"symbol": "X", "timeframe": "M5", "features": FEATURES,
                                                      **bad}).status_code == 422
    # Processo da API já acima de 1 GiB (sessão longa): o teto acompanha o RSS, como no Tk, e o vínculo conclui.
    from mt5_extracao.analytics import producer_jobs
    real_rss = producer_jobs.current_rss_bytes
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(producer_jobs, "current_rss_bytes", lambda: 1536 * 1024 ** 2)
        heavy = _compute(client, linked_sources=[item])
        assert heavy["state"] == "concluido", heavy
        assert client.post(f"/api/studies/{saved['study_id']}/verify").json()["match"]
        with pytest.raises(MemoryError):                  # o teto fixo antigo recusaria o mesmo job
            service.analyze(snapshots, feature_ids=FEATURES, as_of="2025-02-01T00:00:00Z", linked_sources=linked)
    assert producer_jobs.current_rss_bytes is real_rss
    # Fonte sem fatos na janela: o serviço congela vazia e o canal diz isso (nada é inventado nem escondido).
    empty = _compute(client, linked_sources=[dict(item, symbol="NADA:QA")])
    assert empty["state"] == "concluido"
    empty_report = client.get(f"/api/studies/jobs/{empty['job_id']}", params={"report": "true"}).json()["report"]
    empty_channel = next(c for c in empty_report["channels"] if c.get("linked_source"))
    assert empty_channel["available"] == 0 and empty_channel["diagnosis"]
    # Versão que não existe na fonte: recusada pelo serviço, com estado próprio.
    refused = _compute(client, linked_sources=[dict(item, features=[["qa.nao_existe", "v9"]])])
    assert refused["state"] == "erro" and refused["error"]["state"] == "vinculo_recusado"


def test_crossings_report_html_and_snapshot_import_follow_the_cli(env, tmp_path):
    """Pares (`laboratory crossings`), relatório HTML (`laboratory report`) e "Importar e vincular snapshot…"."""
    from mt5_extracao import sdk
    from mt5_extracao.analytics import feature_store
    from mt5_extracao.laboratory import report as renderer
    client, ctx = env()
    job = _compute(client, symbol="Z", timeframes=["M5", "M15"], strategy={"key": "ema_atr"})
    assert job["state"] == "concluido", job
    study = client.post("/api/studies", json={"job_id": job["job_id"]}).json()["study_id"]
    stored = service.load_report(client.get(f"/api/studies/{study}/report.json").text)
    crossed = client.get(f"/api/studies/{study}/crossings").json()
    expected = json.loads(json.dumps(sdk.laboratory_crossings(stored), allow_nan=False))
    assert {k: v for k, v in crossed.items() if k not in ("study_id", "revision")} == expected
    assert crossed["price_cause"] == "UNKNOWN_NOT_INFERRED_FROM_CORRELATION" and crossed["matrices"][0]["lag_bars"] == 0
    html = client.get(f"/api/studies/{study}/report.html")
    assert html.status_code == 200 and "attachment" in html.headers["content-disposition"]
    assert html.text == renderer.render(stored)
    assert client.get("/api/studies/est_inexistente/crossings").status_code == 404
    # Snapshot de fonte exportado de outra base e importado aqui para vincular.
    other = DatabaseManager(db_path=str(tmp_path / "outra.db"), broker_utc_offset=0)
    feature_store.register_definition(other, "qa.macro", "QA macro", "v1", {"janela": 1}, [], value_type="NUMBER",
                                      unit="index", family="qa")
    times = pd.to_datetime(ctx.db.load_ohlcv("X", timeframes.parse("M5").label).time.iloc[450:], utc=True)
    for i, at in enumerate(times[::3]):
        available = at + pd.Timedelta(minutes=5)
        feature_store.save_value(other, "MACRO:QA", "M5", "qa.macro", "v1", at, float(i), available_at=available,
                                 observed_at=available)
    snap = datasets.capture(other, "MACRO:QA", "M5", str(times.iloc[0]), str(times.iloc[-1] + pd.Timedelta(minutes=5)),
                            stored_features=[("qa.macro", "v1")], feature_only=True)
    exported = tmp_path / "snapshot.json"
    datasets.export_snapshot(other, snap.manifest_id, exported)
    other.close()
    imported = client.post("/api/studies/link-snapshot", json={"snapshot": exported.read_text(encoding="utf-8")}).json()
    assert imported["manifest_id"] == snap.manifest_id and imported["features"] == [["qa.macro", "v1"]]
    linked = _compute(client, linked_sources=[{"manifest_id": imported["manifest_id"], "features": imported["features"],
                                               "relationship": "Snapshot importado de QA"}])
    assert linked["state"] == "concluido", linked
    bad = client.post("/api/studies/link-snapshot", json={"snapshot": '{"manifest": {}}'})
    assert bad.status_code == 422 and bad.json()["state"] == "snapshot_recusado"
    assert client.post("/api/studies/link-snapshot", json={}).status_code == 422


def test_protocol_register_evaluate_receipt_and_candle_follow_the_sdk(env):
    """Protocolo registrado/avaliado (CLI protocol-register/-evaluate), recibo no HTML e o candle do relatório."""
    from mt5_extracao import sdk
    from mt5_extracao.experiments import relations, store
    from mt5_extracao.laboratory import report as renderer
    client, ctx = env()
    job = _compute(client)
    study = client.post("/api/studies", json={"job_id": job["job_id"]}).json()["study_id"]
    report = service.load_report(client.get(f"/api/studies/{study}/report.json").text)
    spec = client.get(f"/api/studies/{study}/protocol-template").json()
    assert spec["session_basis"] == "utc_day_exploratory" and len(spec["channels"]) * len(spec["horizons"]) <= 24
    registered = client.post(f"/api/studies/{study}/protocols", json={"definition": spec}).json()
    assert registered["protocol_id"] == sdk.register_laboratory_protocol(ctx.db, report, spec)["protocol_id"]
    pid = registered["protocol_id"]
    result = client.post(f"/api/studies/{study}/protocols/{pid}/evaluate", json={"key": "plus-1"}).json()
    assert result["tests_counted"] == len(spec["channels"]) * len(spec["horizons"]) * 3
    assert not result["predictive_qualification"] and not result["qualified_final_holdout"]
    assert relations.validate_receipt(report, result) == result
    assert store.status(ctx.db, pid)["exposure"]["holdout"]["recorded_accesses"] == 1
    # Mesma chave: o recibo gravado, sem novo acesso; outra chave pelo SDK: mesmos resultados.
    again = client.post(f"/api/studies/{study}/protocols/{pid}/evaluate", json={"key": "plus-1"}).json()
    assert again == result and store.status(ctx.db, pid)["exposure"]["holdout"]["recorded_accesses"] == 1
    direct = sdk.evaluate_laboratory_protocol(ctx.db, report, pid, key="sdk-1")
    assert direct["results"] == result["results"] and direct["stability"] == result["stability"]
    receipt = client.get(f"/api/studies/{study}/protocols/{pid}/receipts/plus-1").json()["receipt"]
    assert receipt == result
    html = client.get(f"/api/studies/{study}/report.html", params={"protocol": pid, "key": "plus-1"}).text
    assert html == renderer.render(report, evaluation=result) and "evaluation-results" in html
    assert client.get(f"/api/studies/{study}/protocols/{pid}/receipts/nao-existe").status_code == 404
    bad = dict(spec, horizons=[2])
    refused = client.post(f"/api/studies/{study}/protocols", json={"definition": bad})
    assert refused.status_code == 422 and refused.json()["state"] == "protocolo_recusado"
    assert client.post(f"/api/studies/{study}/protocols/{pid}/evaluate", json={}).status_code == 422
    candle = client.get(f"/api/studies/{study}/candle/120").json()
    assert candle == json.loads(json.dumps(sdk.laboratory_candle(report, 120), allow_nan=False))
    assert candle["price_cause"] == "UNKNOWN_NOT_INFERRED_FROM_CORRELATION" and len(candle["channels"]) == 2
    assert client.get(f"/api/studies/{study}/candle/99999").status_code == 422


def test_run_snapshot_and_execution_link_follow_the_sdk(env, monkeypatch):
    """Snapshot da execução (`analyze --manifest`), execução vinculada (`execution-link`), candle e HTML com ela."""
    from mt5_extracao import sdk
    from mt5_extracao.laboratory import report as renderer
    from tests.test_laboratory_financial import prepare
    client, ctx = env()
    _cfg, runs = prepare(ctx.db, monkeypatch)
    listed = client.get("/api/studies/runs").json()
    assert listed["available"] and {r["run_id"] for r in runs} <= {r["run_id"] for r in listed["items"]}
    cut, features = "2026-10-29T00:00Z", ["price.return_1", "volume.ticks"]
    job = _compute(client, symbol="QA_X", timeframe="M1", features=features, as_of=cut, run_snapshot=runs[0]["run_id"])
    assert job["state"] == "concluido", job
    report = client.get(f"/api/studies/jobs/{job['job_id']}", params={"report": "true"}).json()["report"]
    assert report == service.analyze([datasets.load(ctx.db, runs[0]["data_manifest_id"])], feature_ids=features, as_of=cut)
    study = client.post("/api/studies", json={"job_id": job["job_id"]}).json()["study_id"]
    receipt = sdk.link_laboratory_execution(ctx.db, report, runs[0]["run_id"])
    summary = client.get(f"/api/studies/{study}/execution", params={"run": runs[0]["run_id"]}).json()
    assert summary["receipt_sha256"] == receipt["receipt_sha256"] and summary["events"] > 0
    assert not summary["operational_acceptance"] and not summary["historical_receipt_proven"]
    full = client.get(f"/api/studies/{study}/execution.json", params={"run": runs[0]["run_id"]})
    assert "attachment" in full.headers["content-disposition"] and full.json() == receipt
    candle = client.get(f"/api/studies/{study}/candle/300", params={"run": runs[0]["run_id"]}).json()
    assert candle == json.loads(json.dumps(sdk.laboratory_candle(report, 300, execution=receipt), allow_nan=False))
    assert any(e["fill_price"] == 100 for e in candle["execution"]["events"])
    html = client.get(f"/api/studies/{study}/report.html", params={"run": runs[0]["run_id"]}).text
    assert html == renderer.render(report, execution=receipt) and "execution-events" in html
    # Outro ativo, run inexistente e pedidos incoerentes são recusados com estado próprio.
    other = client.get(f"/api/studies/{study}/execution", params={"run": runs[1]["run_id"]})
    assert other.status_code == 422 and other.json()["state"] == "execucao_recusada"
    missing = _compute(client, symbol="QA_X", timeframe="M1", features=features, as_of=cut, run_snapshot="nao-existe")
    assert missing["state"] == "erro" and missing["error"]["state"] == "execucao_ausente"
    wrong = _compute(client, symbol="QA_Y", timeframe="M1", features=features, as_of=cut, run_snapshot=runs[0]["run_id"])
    assert wrong["state"] == "erro" and wrong["error"]["state"] == "contexto_diferente"
    assert client.post("/api/studies/jobs", json={"symbol": "QA_X", "timeframe": "M1", "timeframes": ["M5"],
                                                  "features": features, "run_snapshot": runs[0]["run_id"]}).status_code == 422


def test_compose_presets_open_detail_compare_and_package_like_the_tk(env, monkeypatch, tmp_path):
    """Compor: Default do perfil efetivo, Manual, comparação antes de aplicar e o pacote de "Exportar pacote"."""
    import io, zipfile
    from mt5_extracao.composition import native
    from mt5_extracao.presets import manual
    from mt5_extracao.presets.compiler import TestContext
    from mt5_extracao.robots import catalog, mql
    client, ctx = env()
    source = tmp_path / "HDK_S09_Referencia.mq5"
    source.write_text("// fonte pública fake para teste\n")
    robot = catalog.Robot(native.ROBOT_KEY, catalog.MQL5, "S09", version=native.ROBOT_VERSION, path=str(source),
                          files=[str(source)], inputs=[mql.MqlInput(n, k, "0") for n, k in native.INPUT_TYPES.items()])
    monkeypatch.setattr(native, "APPROVED_FINGERPRINT", catalog.fingerprint(robot))
    from mt5_extracao.api import presets as presets_mod
    monkeypatch.setattr(catalog, "load_catalog", lambda config=None, db=None, *, summary_runs=None: [robot])
    monkeypatch.setattr(presets_mod, "CATALOG_SECONDS", 0)       # o teste troca o catálogo entre chamadas
    listed = client.get("/api/presets/robots").json()["items"]
    assert listed == [{"key": robot.key, "name": "S09", "version": robot.version, "eligible": True, "reason": None,
                       "profile_level": 1, "hadouken_revision": native.HADOUKEN_REVISION, "fingerprint": catalog.fingerprint(robot)}]
    from sqlalchemy import inspect
    missing = client.get("/api/presets/list",params={"robot":robot.key,"symbol":"X","timeframe":"M5"}).json()
    assert missing["default_missing"] and not missing["items"]
    assert not inspect(ctx.db.engine).has_table("_preset_revisions")
    opened = client.post("/api/presets/open", json={"robot": robot.key, "symbol": "X", "timeframe": "M5"}).json()
    existing = client.get("/api/presets/list",params={"robot":robot.key,"symbol":"X","timeframe":"M5"}).json()
    assert not existing["default_missing"] and existing["items"]==opened["items"]
    assert [i["category"] for i in opened["items"]] == ["Default"] and opened["items"][0]["source_compatible"]
    default = opened["items"][0]
    changed = native.default_composition(robot, symbol="X", timeframe="M5").to_dict()
    changed["strategy"]["params"]["fast"] = 12
    from mt5_extracao.composition import Composition
    made = manual.save_as_manual(ctx.db, robot, default["preset_id"], "Rápido", composition=Composition(changed))
    again = client.post("/api/presets/open", json={"robot": robot.key, "symbol": "X", "timeframe": "M5"}).json()
    assert [i["category"] for i in again["items"]] == ["Default", "Manual"]
    detail = client.get(f"/api/presets/{default['preset_id']}", params={"robot": robot.key}).json()
    assert detail["composition"]["strategy"]["params"]["fast"] == 20 and "InpFastPeriod" in detail["set_text"]
    diff = client.get("/api/presets/compare", params={"robot": robot.key, "a": default["preset_id"],
                                                      "b": made.identity.id}).json()
    paths = {row["path"]: (row["left"], row["right"]) for row in diff["differences"]}
    assert not diff["same_configuration"] and paths["strategy.params.fast"] == (20, 12)
    assert paths["InpFastPeriod"] == ("20", "12")
    # Pacote: os mesmos bytes que "Exportar pacote" grava em pasta (manual.export_preset).
    params = {"robot": robot.key, "revision": made.identity.revision, "start": "2025-01-01", "end": "2025-02-01", "deposit": 10000}
    zipped = client.get(f"/api/presets/{made.identity.id}/package.zip", params=params)
    assert zipped.status_code == 200 and "attachment" in zipped.headers["content-disposition"]
    written = manual.export_preset(ctx.db, robot, made.identity.id, tmp_path / "pacotes", revision=made.identity.revision,
                                   test_context=TestContext("2025-01-01", "2025-02-01", deposit=10000.0, model="0"))
    archive = zipfile.ZipFile(io.BytesIO(zipped.content))
    names = {name.rsplit("/", 1)[-1]: archive.read(name) for name in archive.namelist()}
    assert names[written["set_path"].name] == written["set_path"].read_bytes()
    assert names[written["manifest_path"].name] == written["manifest_path"].read_bytes()
    assert client.get(f"/api/presets/{made.identity.id}/package.zip", params=dict(params, deposit=-1)).status_code == 422
    measured = dict(params, model="4")
    packet = manual.export_package(ctx.db, robot, made.identity.id, revision=made.identity.revision,
                                  test_context=TestContext("2025-01-01", "2025-02-01", deposit=10000.0, model="4"))
    with zipfile.ZipFile(io.BytesIO(client.get(f"/api/presets/{made.identity.id}/package.zip", params=measured).content)) as result:
        manifest = next(result.read(name) for name in result.namelist() if name.endswith(".manifest.json"))
        assert manifest == packet.to_json().encode("utf-8")
    evidence = client.get(f"/api/presets/{made.identity.id}/evidence", params=measured).json()
    assert packet.execution_hash[:16] in evidence["basis"]
    for route in ("evidence", "package.zip"):
        assert client.get(f"/api/presets/{made.identity.id}/{route}",params=dict(params,model="3")).status_code == 422
    assert client.get("/api/presets/nao-existe", params={"robot": robot.key}).status_code == 404
    assert client.get("/api/presets/robots").status_code == 200
    monkeypatch.setattr(catalog, "load_catalog", lambda config=None, db=None, *, summary_runs=None: [])
    assert client.post("/api/presets/open", json={"robot": robot.key, "symbol": "X", "timeframe": "M5"}).status_code == 404


def _cli_json(capsys, *argv):
    from mt5_extracao import cli
    capsys.readouterr()
    cli.main(["--json", *argv])
    return json.loads(capsys.readouterr().out)


def test_triage_screen_validate_and_report_match_the_cli(env, tmp_path, capsys):
    """Validar › Triagem A/B/C: mesmas linhas de `mt5x screen`, mesmos vereditos de `mt5x validate` e o relatório."""
    import re
    from mt5_extracao.strategies import research
    client, ctx = env()
    config = ["--config", str(tmp_path / "config.ini")]
    options = client.get("/api/validation/options", params={"timeframe": "M5"}).json()
    assert options["symbols"] == ["X", "Y", "Z"] and "ema_atr" in [s["key"] for s in options["strategies"]]
    screened = client.get("/api/validation/screen", params={"timeframe": "M5"}).json()
    cli_screen = _cli_json(capsys, *config, "screen", "--tf", "M5")
    assert screened == cli_screen["data"] and [r["symbol"] for r in screened["rows"]]
    only = client.get("/api/validation/screen", params={"timeframe": "M5", "symbols": "Z,X"}).json()
    assert sorted(r["symbol"] for r in only["rows"]) == ["X", "Z"]
    # Filtro C: trabalho em segundo plano que grava o veredito como `mt5x validate`.
    response = client.post("/api/validation/jobs", json={"timeframe": "M5", "symbols": ["X"], "strategies": ["ema_atr", "donchian"]})
    assert response.status_code == 202, response.text
    job = response.json()
    deadline = time.monotonic() + 120
    while job["state"] in ("na_fila", "executando") and time.monotonic() < deadline:
        time.sleep(0.05)
        job = client.get(f"/api/validation/jobs/{job['job_id']}").json()
    assert job["state"] == "concluido" and job["current"] == job["total"] == 2, job
    cli_validate = _cli_json(capsys, *config, "validate", "--symbols", "X", "--tf", "M5", "--strategies", "ema_atr,donchian")
    assert job["result"] == cli_validate["data"]
    assert all(v["scope"] == "walk_forward_screen" and v["activation_authorized"] is False
               for v in job["result"]["verdicts"])
    stored = client.get("/api/validation/verdicts", params={"timeframe": "M5"}).json()["items"]
    assert {(v["symbol"], v["strategy"]) for v in stored} == {("X", "ema_atr"), ("X", "donchian")}
    detail = client.get("/api/validation/verdicts/X/ema_atr", params={"timeframe": "M5"}).json()
    assert detail["result"]["checks"] == cli_validate["data"]["verdicts"][0]["checks"]
    assert client.get("/api/validation/verdicts/X/orb", params={"timeframe": "M5"}).status_code == 404
    # A triagem passa a citar o veredito gravado, como no Tk e na CLI.
    assert client.get("/api/validation/screen", params={"timeframe": "M5"}).json() == \
        _cli_json(capsys, *config, "screen", "--tf", "M5")["data"]
    # Relatório: o mesmo HTML de `mt5x report` (só o minuto de geração pode diferir).
    html = client.get("/api/validation/report.html", params={"timeframe": "M5"})
    assert html.status_code == 200 and "attachment" in html.headers["content-disposition"]
    out = tmp_path / "relatorio.html"
    _cli_json(capsys, *config, "report", "--tf", "M5", "--out", str(out))
    minute = re.compile(r"\d{2}/\d{2}/\d{4} \d{2}:\d{2}")
    assert minute.sub("", html.text) == minute.sub("", out.read_text(encoding="utf-8"))
    assert minute.sub("", html.text) == minute.sub("", research.report_html(ctx.db, ["X", "Y", "Z"], timeframes.parse("M5"), ctx.config)[0])
    assert client.get("/api/validation/screen", params={"timeframe": "XX"}).status_code == 422
    assert client.get("/api/validation/screen", params={"timeframe": "H4"}).json()["state"] == "sem_dados"
    bad = client.post("/api/validation/jobs", json={"timeframe": "M5", "strategies": ["martingale"]})
    assert bad.status_code == 422 and "martingale" in bad.json()["message"]


def test_validation_job_is_single_and_cancels_between_combinations(env, monkeypatch):
    from mt5_extracao.strategies import validation
    client, ctx = env()
    original = validation.validate

    def slow(*args, **kwargs):
        time.sleep(0.4)
        return original(*args, **kwargs)
    monkeypatch.setattr(validation, "validate", slow)
    job = client.post("/api/validation/jobs", json={"timeframe": "M5", "strategies": ["ema_atr", "donchian"]}).json()
    assert job["total"] == 6 and job["request"]["symbols"] == ["X", "Y", "Z"]
    busy = client.post("/api/validation/jobs", json={"timeframe": "M5"})
    assert busy.status_code == 409 and busy.json()["state"] == "validacao_em_andamento"
    while client.get(f"/api/validation/jobs/{job['job_id']}").json()["current"] < 1:
        time.sleep(0.02)
    client.delete(f"/api/validation/jobs/{job['job_id']}")
    deadline = time.monotonic() + 30
    while job["state"] in ("na_fila", "executando") and time.monotonic() < deadline:
        time.sleep(0.05)
        job = client.get(f"/api/validation/jobs/{job['job_id']}").json()
    assert job["state"] == "cancelado" and job["current"] < job["total"], job
    saved = len(validation.load_validations(ctx.db, timeframe="M5"))
    assert 1 <= saved < 6          # as combinações já validadas ficam gravadas, como na CLI interrompida
    after = client.post("/api/validation/jobs", json={"timeframe": "M5", "symbols": ["X"], "strategies": ["orb"]})
    assert after.status_code == 202          # terminada a anterior, outra pode começar
    client.delete(f"/api/validation/jobs/{after.json()['job_id']}")
    while client.get(f"/api/validation/jobs/{after.json()['job_id']}").json()["state"] in ("na_fila", "executando"):
        time.sleep(0.05)
    assert client.delete("/api/validation/jobs/nao-existe").status_code == 404


def test_experiments_draft_create_request_evaluate_access_and_status_follow_the_cli(env, tmp_path, capsys):
    """Validar › Experimentos: rascunho por `laboratory freeze`, `experiments create/request/evaluate/holdout_access`
    e a consulta do "Registro de estudos" (status + recibos de padrões), objeto a objeto iguais aos da CLI."""
    from mt5_extracao import sdk
    from mt5_extracao.composition import base_composition
    from mt5_extracao.experiments import store
    client, ctx = env()
    config = ["--config", str(tmp_path / "config.ini")]
    assert client.get("/api/experiments").json() == {"items": []}
    split = client.get("/api/experiments/split-suggestion", params={"symbol": "X", "timeframe": "M5"}).json()
    assert [r["role"] for r in split["roles"]] == ["train", "validation", "holdout"] and split["bars"] == 800
    assert split["roles"][0]["end"] < split["roles"][1]["evaluation_start"] <= split["roles"][1]["end"] < split["roles"][2]["evaluation_start"]
    draft = client.post("/api/experiments/protocol-draft", json={"symbol": "X", "timeframe": "M5", "name": "qa-plus", **split})
    assert draft.status_code == 200, draft.text
    definition = draft.json()["definition"]
    for item in split["roles"]:            # mesmo snapshot que `laboratory freeze` congela (identidade pelo conteúdo)
        frozen = _cli_json(capsys, *config, "laboratory", "freeze", "--symbol", "X", "--tf", "M5",
                            "--start", split["start"], "--end", item["end"])
        assert frozen["data"]["manifests"][0]["id"] == definition["roles"][item["role"]]["data_manifest_id"]
    created = client.post("/api/experiments", json=definition).json()
    protocol_file = tmp_path / "protocolo.json"
    protocol_file.write_text(json.dumps(definition), encoding="utf-8")
    assert _cli_json(capsys, *config, "experiments", "create", "--file", str(protocol_file))["data"] == created
    pid = created["protocol_id"]
    assert [p["protocol_id"] for p in client.get("/api/experiments").json()["items"]] == [pid]
    composition = client.get("/api/experiments/composition", params={"strategy": "ema_atr", "symbol": "X", "timeframe": "M5",
                                                                      "risk_fraction": 0.005}).json()
    assert composition == base_composition("ema_atr", symbol="X", timeframe="M5", risk_fraction=0.005).to_dict()
    asked = client.post(f"/api/experiments/{pid}/requests", json={"key": "manual-1", "composition": composition, "role": "train"}).json()
    composition_file = tmp_path / "composicao.json"
    composition_file.write_text(json.dumps(composition), encoding="utf-8")
    again = _cli_json(capsys, *config, "experiments", "request", "--protocol", pid, "--key", "manual-1",
                      "--composition", str(composition_file), "--role", "train")
    assert again["data"] == asked and asked["state"] == "requested"
    evaluated = client.post(f"/api/experiments/requests/{asked['request_id']}/evaluate").json()
    assert evaluated["request"]["state"] == "run_recorded" and not evaluated["qualified_final_holdout"], evaluated
    cli_eval = _cli_json(capsys, *config, "experiments", "evaluate", asked["request_id"])
    assert cli_eval["data"]["run"]["run_id"] == evaluated["run"]["run_id"]          # entrega o run gravado, sem recalcular
    wrong = dict(composition, context={"symbol": "Y", "timeframe": "M5"})
    rejected = client.post(f"/api/experiments/{pid}/requests", json={"key": "outro-ativo", "composition": wrong}).json()
    assert rejected["state"] == "rejected" and "ativo/timeframe" in rejected["error"]
    access = client.post(f"/api/experiments/{pid}/access", json={"key": "consulta-1", "purpose": "tuning"}).json()
    assert access == {"recorded": True, "qualified_final_holdout": False}
    shown = client.get(f"/api/experiments/{pid}").json()
    assert shown["status"] == _cli_json(capsys, *config, "experiments", "status", pid)["data"]
    assert shown["status"]["exposure"]["holdout"]["status"] == "used_for_tuning"
    assert shown["patterns"] == json.loads(json.dumps(sdk.pattern_evaluations(ctx.db, protocol_id=pid)))
    assert shown["status"] == json.loads(json.dumps(store.status(ctx.db, pid), default=str))
    assert client.get("/api/experiments/" + "0" * 64).status_code == 404
    bad = client.post("/api/experiments", json={**definition, "revision": 0})
    assert bad.status_code == 422 and "Revisão" in bad.json()["message"]
    assert client.post(f"/api/experiments/{pid}/access", json={"key": "x", "role": "inexistente"}).status_code == 422
    assert client.post("/api/experiments/protocol-draft", json={"symbol": "X", "timeframe": "M5", "roles": []}).status_code == 422


def _campaign_wait(client, job_id, timeout=180):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        job = client.get(f"/api/campaigns/runs/{job_id}").json()
        if job["state"] not in ("na_fila", "executando"):
            return job
        time.sleep(0.05)
    raise AssertionError("campanha não terminou")


def test_campaign_plan_preview_run_resume_and_compare_follow_the_cli(env, tmp_path, capsys, monkeypatch):
    """Validar › Campanhas: `robots backtest-plan/-show/-run/-compare` pelo plano de ativos × TFs com checkpoint."""
    from mt5_extracao.api import presets as presets_mod
    from mt5_extracao.laboratory.report import render_runs
    from mt5_extracao.robots import runner
    monkeypatch.setattr(presets_mod, "_CATALOG", {"key": None, "at": 0.0, "robots": []})
    client, ctx = env()
    ctx.config.read_dict({"ROBOTS": {"batch_max_workers": "1"}})     # um teste por vez: parar deixa pendentes
    config = ["--config", str(tmp_path / "config.ini")]
    robots = {r["key"]: r for r in client.get("/api/campaigns/robots").json()["items"]}
    assert robots["python:ema_atr"]["executable"] and robots["python:ema_atr"]["kind"] == "python"
    assert client.get("/api/campaigns").json() == {"items": []}
    body = {"robot": "python:ema_atr", "symbols": ["X", "Z"], "scope": "Todos", "start": "2025-01-06", "end": "2025-01-10"}
    plan = client.post("/api/campaigns/preview", json=body).json()["backtest_plan"]
    batch = plan["batch_id"]
    assert plan["eligible"] >= 2 and plan["status"] == "pending" and plan["executions"] == []
    reasons = {(r["symbol"], r["timeframe"]): r["reason"] for r in plan["rows"]}
    assert "Sem série local" in reasons[("X", "H1")] and reasons[("Z", "M5")] == ""
    shown = _cli_json(capsys, *config, "robots", "backtest-plan-show", "--batch-id", batch)["data"]
    assert client.get(f"/api/campaigns/{batch}").json() == shown
    assert [p["batch_id"] for p in client.get("/api/campaigns").json()["items"]] == [batch]
    # Executar exige a assinatura revisada (--confirm-plan); parar não começa novos testes e o checkpoint retoma.
    wrong = client.post("/api/campaigns/runs", json={"batch_id": batch, "confirm_plan": "outra"})
    assert wrong.status_code == 409 and wrong.json()["state"] == "assinatura_divergente"
    original = runner.run_job

    def slow(*args, **kwargs):
        time.sleep(0.5)
        return original(*args, **kwargs)
    monkeypatch.setattr(runner, "run_job", slow)
    job = client.post("/api/campaigns/runs", json={"batch_id": batch, "confirm_plan": plan["signature"]})
    assert job.status_code == 202, job.text
    busy = client.post("/api/campaigns/runs", json={"batch_id": batch, "confirm_plan": plan["signature"]})
    assert busy.status_code == 409
    client.delete(f"/api/campaigns/runs/{job.json()['job_id']}")
    stopped = _campaign_wait(client, job.json()["job_id"])
    assert stopped["state"] == "cancelado" and stopped["completed"] < plan["eligible"], stopped
    monkeypatch.setattr(runner, "run_job", original)
    resumed = _campaign_wait(client, client.post("/api/campaigns/runs", json={"batch_id": batch, "confirm_plan": plan["signature"]}).json()["job_id"])
    assert resumed["state"] == "concluido" and resumed["completed"] == plan["eligible"], resumed
    first = {r["run_id"] for r in (stopped["result"] or {}).get("results", []) if r["run_id"]}
    assert first <= {r["run_id"] for r in resumed["result"]["results"]}          # retomada não recalcula o já gravado
    cli_run = _cli_json(capsys, *config, "robots", "backtest-plan-run", "python:ema_atr", "--batch-id", batch,
                        "--confirm-plan", plan["signature"])["data"]
    assert sorted(r["run_id"] for r in cli_run["results"]) == sorted(r["run_id"] for r in resumed["result"]["results"])
    compared = client.get(f"/api/campaigns/{batch}/comparison").json()
    report = tmp_path / "lote.html"
    cli_compare = _cli_json(capsys, *config, "robots", "backtest-plan-compare", "--batch-id", batch, "--report", str(report))["data"]
    assert compared == cli_compare and compared["comparison"]["counts"].get("completed") == plan["eligible"]
    html = client.get(f"/api/campaigns/{batch}/comparison.html")
    assert html.status_code == 200 and "attachment" in html.headers["content-disposition"]
    assert html.text == report.read_text(encoding="utf-8") == render_runs(compared["comparison"])
    assert client.get("/api/campaigns/nao-existe").status_code == 404
    bad = client.post("/api/campaigns/preview", json={**body, "start": "2025-01-10", "end": "2025-01-06"})
    assert bad.status_code == 422 and "janela ISO" in bad.json()["message"]
    assert client.post("/api/campaigns/preview", json={**body, "robot": "python:nao"}).status_code == 404


def test_results_matrix_and_panel_follow_mt5x_panel(env, tmp_path, capsys):
    """Validar › Matriz de resultados: a matriz ativo × TF × robô de `mt5x panel` e a fotografia HTML."""
    import re
    from mt5_extracao.robots import matrix, panel
    client, ctx = env()
    config = ["--config", str(tmp_path / "config.ini")]
    empty = client.get("/api/results-matrix").json()
    assert empty["cells"] == [] and empty["symbols"] == ["X", "Y", "Z"] and empty["by_status"] == {}
    for symbol in ("X", "Z"):
        assert _cli_json(capsys, *config, "robots", "backtest", "python:ema_atr", "--symbol", symbol, "--tf", "M5")["ok"]
    _cli_json(capsys, *config, "validate", "--symbols", "X", "--tf", "M5", "--strategies", "ema_atr")
    shown = client.get("/api/results-matrix").json()
    expected = matrix.build(ctx.db, ctx.config)
    drop = lambda d: {k: v for k, v in d.items() if k not in ("generated_at", "by_status")}
    assert drop(shown) == json.loads(json.dumps(drop(expected), allow_nan=False))
    assert {(c["symbol"], c["timeframe"]) for c in shown["cells"]} == {("X", "M5"), ("Z", "M5")}
    assert "validação fora da amostra" in next(c for c in shown["cells"] if c["symbol"] == "X")["verdict"]
    out = tmp_path / "painel.html"
    cli_panel = _cli_json(capsys, *config, "panel", "--out", str(out))["data"]
    assert shown["by_status"] == cli_panel["by_status"] and len(shown["cells"]) == cli_panel["cells"]
    html = client.get("/api/results-matrix/panel.html")
    assert html.status_code == 200 and "attachment" in html.headers["content-disposition"]
    minute = re.compile(r'"generated_at":"[^"]*"')
    assert minute.sub("", html.text) == minute.sub("", out.read_text(encoding="utf-8"))
    assert minute.sub("", html.text) == minute.sub("", panel.render(expected))
    mine = client.get("/api/results-matrix/positives", params={"robot": "python:ema_atr"}).json()
    assert mine["items"] == json.loads(json.dumps(matrix.positives(expected, "python:ema_atr")))
    assert client.get("/api/results-matrix/positives", params={"robot": "python:nao"}).status_code == 404


def test_pattern_campaign_flow_follows_the_t134_cli(env, tmp_path, capsys):
    """Validar › Padrões: fontes, qualificar, congelar, campanha, tentativa, avaliação e recibos iguais à CLI T13.4."""
    from mt5_extracao.analytics.pattern_families import compile_family
    client, ctx = env()
    config = ["--config", str(tmp_path / "config.ini")]
    lab = lambda *a: _cli_json(capsys, *config, "laboratory", *a)["data"]
    exp = lambda *a: _cli_json(capsys, *config, "experiments", *a)["data"]
    assert client.get("/api/patterns/sources").json() == lab("pattern-sources")
    window = {"symbol": "X", "timeframe": "M5", "family": "reversal", "start": "2025-01-06T00:00:00", "end": "2025-01-08T00:00:00"}
    qualified = client.get("/api/patterns/qualify", params=window).json()
    assert qualified == lab("pattern-qualify", "--symbol", "X", "--tf", "M5", "--family", "reversal",
                            "--start", window["start"], "--end", window["end"])
    assert qualified["eligible"], qualified["reasons"]
    frozen = client.post("/api/patterns/freeze", json=window).json()
    assert frozen == lab("pattern-freeze", "--symbol", "X", "--tf", "M5", "--family", "reversal",
                         "--start", window["start"], "--end", window["end"])
    template = client.get("/api/patterns/campaign-template", params={"manifest": [frozen["manifest_id"]]}).json()["definition"]
    roles = template["roles"]
    assert roles["train"]["end_utc"] <= roles["validation"]["start_utc"] < roles["validation"]["end_utc"] <= roles["holdout"]["start_utc"]
    created = client.post("/api/patterns/campaigns", json=template).json()
    campaign_file = tmp_path / "campanha.json"
    campaign_file.write_text(json.dumps(template), encoding="utf-8")
    assert exp("pattern-create", "--file", str(campaign_file)) == created
    pid = created["protocol_id"]
    assert [c["protocol_id"] for c in client.get("/api/patterns/campaigns").json()["items"]] == [pid]
    versions = {"clock_version": "UTC_fixed_v1", "calendar_version": "synthetic_utc_day", "cost_model_id": "qa_cost"}
    compiled = client.get("/api/patterns/compile", params={"family": "reversal", "symbol": "X", "timeframe": "M5", "horizon_bars": 1,
                                                            "parameters": json.dumps({"drop_fraction": "0.001"}), **versions}).json()
    assert compiled == compile_family("reversal", {"drop_fraction": "0.001"}, symbol="X", timeframe="M5",
                                      horizon_bars=1, **versions).export()
    attempt = client.post(f"/api/patterns/campaigns/{pid}/attempts", json={"key": "primeira", "definition": compiled}).json()
    definition_file = tmp_path / "definicao.json"
    definition_file.write_text(json.dumps(compiled), encoding="utf-8")
    assert exp("pattern-request", "--protocol", pid, "--key", "primeira", "--definition", str(definition_file)) == attempt
    assert attempt["state"] == "requested"
    evaluated = client.post(f"/api/patterns/attempts/{attempt['request_id']}/evaluate",
                            json={"manifest": frozen["manifest_id"], "session_mode": "synthetic_utc_day"}).json()
    again = exp("pattern-evaluate", attempt["request_id"], "--manifest", frozen["manifest_id"], "--session-mode", "synthetic_utc_day")
    assert again["receipt"] == evaluated["receipt"] and not evaluated["receipt"]["statistical_approval"]
    assert client.get(f"/api/patterns/campaigns/{pid}").json() == exp("pattern-status", pid)
    listed = client.get("/api/patterns/evaluations", params={"protocol": pid}).json()
    html_file = tmp_path / "avaliacoes.html"
    assert listed == lab("pattern-evaluations", "--protocol", pid, "--html", str(html_file))
    assert client.get("/api/patterns/evaluations.html", params={"protocol": pid}).text == html_file.read_text(encoding="utf-8")
    query = {"protocol": pid, "request_id": attempt["request_id"], "manifest": frozen["manifest_id"], "facts": "true"}
    one_file = tmp_path / "recibo.html"
    assert client.get("/api/patterns/evaluation", params=query).json() == lab(
        "pattern-evaluation", "--protocol", pid, "--request", attempt["request_id"], "--manifest", frozen["manifest_id"],
        "--facts", "--html", str(one_file))
    assert client.get("/api/patterns/evaluation.html", params=query).text == one_file.read_text(encoding="utf-8")
    assert client.get("/api/patterns/qualify", params={**window, "family": "outra"}).status_code == 422
    assert client.get("/api/patterns/campaigns/" + "0" * 64).status_code == 404
    bad = client.post(f"/api/patterns/campaigns/{pid}/attempts", json={"key": "fora", "definition": {**compiled, "timeframe": "H1"}})
    assert bad.status_code == 422


def test_compose_edit_revision_manual_rename_import_and_evidence_like_the_tk(env, monkeypatch, tmp_path):
    """Compor completo: Salvar como Manual, editar e conferir, Salvar revisão (conflito e repetição), Renomear,
    Importar Manual em outra base e Consultar resultados salvos, pelos mesmos serviços do percurso do Tk."""
    import base64
    from mt5_extracao.composition import native
    from mt5_extracao.presets import manual
    from mt5_extracao.presets.compiler import PresetIdentity
    from mt5_extracao.presets.names import make_name
    from mt5_extracao.robots import catalog, mql
    from mt5_extracao.api import presets as presets_mod
    client, ctx = env()
    source = tmp_path / "HDK_S09_Referencia.mq5"
    source.write_text("// fonte pública fake para teste\n")
    robot = catalog.Robot(native.ROBOT_KEY, catalog.MQL5, "S09", version=native.ROBOT_VERSION, path=str(source),
                          files=[str(source)], inputs=[mql.MqlInput(n, k, "0") for n, k in native.INPUT_TYPES.items()])
    monkeypatch.setattr(native, "APPROVED_FINGERPRINT", catalog.fingerprint(robot))
    monkeypatch.setattr(catalog, "load_catalog", lambda config=None, db=None, *, summary_runs=None: [robot])
    monkeypatch.setattr(presets_mod, "CATALOG_SECONDS", 0)
    opened = client.post("/api/presets/open", json={"robot": robot.key, "symbol": "X", "timeframe": "M5"}).json()
    default = opened["items"][0]
    base = {"robot": robot.key}
    preview = client.get("/api/presets/name-preview", params={**base, "preset": default["preset_id"], "name": "Rápido"}).json()
    assert preview["filename"] == make_name(robot.key.split(":", 1)[-1], "X", "M5",
                                            PresetIdentity("preview", category="Manual", label="Rápido"), default["config_hash"]).filename
    made = client.post(f"/api/presets/{default['preset_id']}/manual", json={**base, "revision": 1, "name": "Rápido"}).json()
    assert made["item"]["category"] == "Manual" and made["item"]["revision"] == 1 and made["selected"] == made["item"]["preset_id"]
    pid = made["item"]["preset_id"]
    assert [i["label"] for i in made["items"]] == [default["label"], "Rápido"]
    twice = client.post(f"/api/presets/{default['preset_id']}/manual", json={**base, "revision": 1, "name": "Rápido"})
    assert twice.status_code == 409 and "Nome já usado" in twice.json()["message"]
    # Editar e conferir (como a prévia do Tk): composição + adaptador nativo, sem gravar.
    edited = client.get(f"/api/presets/{pid}", params=base).json()["composition"]
    edited["strategy"]["params"]["fast"] = 12
    checked = client.post("/api/presets/check", json={**base, "preset_id": pid, "revision": 1, "composition": edited}).json()
    assert {c["path"]: (c["before"], c["after"]) for c in checked["changes"]} == {"strategy.params.fast": (20, 12)}
    assert not checked["same_configuration"]
    # O navegador devolve 2.0 como 2: a mesma configuração continua igual (sem revisão espúria).
    plain = json.loads(json.dumps(client.get(f"/api/presets/{pid}", params=base).json()["composition"]).replace(".0,", ",").replace(".0}", "}"))
    same_cfg = client.post("/api/presets/check", json={**base, "preset_id": pid, "revision": 1, "composition": plain}).json()
    assert same_cfg["same_configuration"] and same_cfg["changes"] == []
    moved = dict(edited, context={"symbol": "Y", "timeframe": "M5"})
    assert client.post("/api/presets/check", json={**base, "preset_id": pid, "revision": 1, "composition": moved}).status_code == 422
    saved = client.post(f"/api/presets/{pid}/revision", json={**base, "composition": edited, "expected_revision": 1}).json()
    assert saved["item"]["revision"] == 2 and saved["selected"] == pid
    assert manual.get_manual(ctx.db, pid).composition.to_dict()["strategy"]["params"]["fast"] == 12
    stale = client.post(f"/api/presets/{pid}/revision", json={**base, "composition": dict(edited, strategy={**edited["strategy"], "params": {**edited["strategy"]["params"], "fast": 14}}), "expected_revision": 1})
    assert stale.status_code == 409 and "mudou desde a edição" in stale.json()["message"]
    same = client.post(f"/api/presets/{pid}/revision", json={**base, "composition": edited, "expected_revision": 1}).json()
    assert same["item"]["revision"] == 2                     # repetir Salvar não cria revisão
    default_revision = client.post(f"/api/presets/{default['preset_id']}/revision", json={**base, "composition": edited, "expected_revision": 1})
    assert default_revision.status_code == 409               # Default preservado
    renamed = client.post(f"/api/presets/{pid}/rename", json={**base, "name": "Rápido 12"}).json()
    assert renamed["item"]["label"] == "Rápido 12" and renamed["item"]["revision"] == 2
    assert client.get(f"/api/presets/{pid}", params={**base, "revision": 2}).json()["label"] == "Rápido 12"
    # Importar Manual em outra base com o pacote baixado = import_manual do Tk com o manifesto exportado.
    zipped = client.get(f"/api/presets/{pid}/package.zip", params={**base, "revision": 2}).content
    written = manual.export_preset(ctx.db, robot, pid, tmp_path / "pacotes", revision=2)
    other_client, other = env()
    imported = other_client.post("/api/presets/import", json={**base, "package": base64.b64encode(zipped).decode()}).json()
    from mt5_extracao.database_manager import DatabaseManager
    third = DatabaseManager(db_path=str(tmp_path / "terceira.db"), broker_utc_offset=0)
    via_tk = manual.import_manual(third, robot, written["manifest_path"])
    assert (imported["item"]["preset_id"], imported["item"]["revision"], imported["item"]["config_hash"], imported["item"]["label"]) == \
        (via_tk.identity.id, via_tk.identity.revision, via_tk.composition.config_hash, via_tk.identity.label)
    third.close()
    bad = other_client.post("/api/presets/import", json={**base, "package": base64.b64encode(b"nao e zip").decode()})
    assert bad.status_code == 422
    # Consultar resultados salvos: sem prova nativa gravada nesta base, diz isso (não executa nada).
    found = client.get(f"/api/presets/{pid}/evidence", params={**base, "revision": 2, "start": "2025-01-01", "end": "2025-02-01", "deposit": 10000}).json()
    assert found["found"] is False and found["basis"].startswith("execução ")
    assert client.get(f"/api/presets/{pid}/evidence", params={**base, "revision": 2}).status_code == 422


def test_data_tables_quality_resample_and_export_follow_the_cli(env, tmp_path, capsys):
    """Dados: `mt5x tables`, `quality`, `resample` offline e `export`/exportações do Tk como download."""
    import io, zipfile
    from mt5_extracao import cli, data_quality
    from mt5_extracao.bootstrap import paths
    from mt5_extracao.data_exporter import DataExporter
    client, ctx = env()
    config = ["--config", str(tmp_path / "config.ini")]
    assert client.get("/api/data/tables").json() == _cli_json(capsys, *config, "tables")["data"]
    table = ctx.db.find_table_for_symbol("X", timeframes.parse("M5").label)
    bars = ctx.db.load_ohlcv("X", timeframes.parse("M5").label)
    for chunk in (bars.iloc[:400], bars.iloc[400:].drop(bars.index[450:460])):      # segundo bloco com lacuna
        report = data_quality.check_quality(chunk.reset_index(drop=True), bar_minutes=5)
        ctx.db.record_block(table, chunk.time.iloc[0], chunk.time.iloc[-1], len(chunk), "ok", "qa", quality=report)
    shown = client.get("/api/data/quality", params={"table": table, "all": "true", "details": "true"}).json()
    capsys.readouterr()
    cli.main([*config, "quality", "--table", table, "--all", "--details"])
    assert "\n".join(shown["lines"]) == capsys.readouterr().out.rstrip("\n")
    assert shown["problems"] == sum(b["problems"] for b in shown["blocks"]) and len(shown["blocks"]) == 2
    # Resample offline: mesmo resultado de `mt5x resample` sem --session-aware.
    made = client.post("/api/data/resample", json={"symbols": ["X", "Z"], "base": "M5", "targets": ["M30", "H1"]}).json()
    again = _cli_json(capsys, *config, "resample", "--symbols", "X,Z", "--base", "M5", "--tf", "M30,H1")["data"]
    assert made == again and {(r["symbol"], r["timeframe"]) for r in made["resampled"]} == {("X", "M30"), ("X", "H1"), ("Z", "M30"), ("Z", "H1")}
    assert client.post("/api/data/resample", json={"symbols": ["X"], "base": "M30", "targets": ["M5"]}).status_code == 422
    # Exportar: CSV byte a byte igual ao `mt5x export`; os outros formatos com o mesmo conteúdo.
    out = tmp_path / "x.csv"
    _cli_json(capsys, *config, "export", "--table", table, "--format", "csv", "--out", str(out))
    got = client.get("/api/data/export", params={"table": table, "format": "csv"})
    assert got.status_code == 200 and got.content == out.read_bytes() and "attachment" in got.headers["content-disposition"]
    for fmt, reader in (("parquet", pd.read_parquet), ("excel", pd.read_excel)):
        ref = tmp_path / f"x.{'xlsx' if fmt == 'excel' else fmt}"
        _cli_json(capsys, *config, "export", "--table", table, "--format", fmt, "--out", str(ref))
        mine = tmp_path / f"api.{fmt}"
        mine.write_bytes(client.get("/api/data/export", params={"table": table, "format": fmt}).content)
        pd.testing.assert_frame_equal(reader(mine), reader(ref))
    import duckdb
    ddb = tmp_path / "api.duckdb"
    ddb.write_bytes(client.get("/api/data/export", params={"table": table, "format": "duckdb"}).content)
    with duckdb.connect(str(ddb)) as con:
        assert con.execute("SELECT count(*) FROM " + con.execute("SHOW TABLES").fetchall()[0][0]).fetchone()[0] == len(bars)
    # Intervalo de datas validado (o exemplo do diálogo do Tk), nunca SQL vindo do navegador.
    window = client.get("/api/data/export", params={"table": table, "format": "csv", "start": "2025-01-07", "end": "2025-01-07"})
    expected = tmp_path / "janela.csv"
    DataExporter(ctx.db).export_to_csv(table, caminho_arquivo=expected, adicionar_timestamp=False,
                                       filtros="time >= '2025-01-07 00:00:00' AND time <= '2025-01-07 23:59:59'")
    assert window.content == expected.read_bytes() and 0 < len(window.content) < len(got.content)
    assert client.get("/api/data/export", params={"table": table + "; DROP TABLE x", "format": "csv"}).status_code == 404
    assert client.get("/api/data/export", params={"table": table, "format": "csv", "start": "1=1"}).status_code == 422
    # Exportar múltiplas tabelas: .xlsx (uma aba por tabela) e CSV em .zip com index.json.
    names = [table, ctx.db.find_table_for_symbol("Z", timeframes.parse("M5").label)]
    xlsx = client.get("/api/data/export-many", params={"table": names, "format": "xlsx"})
    sheets = pd.read_excel(io.BytesIO(xlsx.content), sheet_name=None)
    assert len(sheets) == 2 and len(sheets[DataExporter(ctx.db)._limpar_nome_tabela(table)[:31]]) == len(bars)
    zipped = zipfile.ZipFile(io.BytesIO(client.get("/api/data/export-many", params={"table": names, "format": "csv"}).content))
    index = json.loads(zipped.read("index.json"))
    assert index["tabelas"] == names and sorted(zipped.namelist()) == sorted(["index.json", *index["arquivos"]])
    assert zipped.read(index["arquivos"][0]) == out.read_bytes()
    leftovers = list((paths.PROJECT_ROOT / "exports").glob(".mt5p-download-*"))
    assert leftovers == []                                   # a pasta temporária é apagada depois do envio


def test_resources_status_scan_backup_vacuum_archive_restore_follow_the_cli(env, tmp_path, capsys):
    """Configurações › Recursos: leituras iguais a `mt5x --json resources ...` e ações só com confirmação (o --yes)."""
    client, ctx = env()
    config = ["--config", str(tmp_path / "config.ini")]
    res = lambda *a: _cli_json(capsys, *config, "resources", *a)["data"]
    shown = client.get("/api/resources/status").json()
    cli_status = res("status")
    same = lambda rows: sorted((r["table"], r["rows"]) for r in rows if not r["table"].startswith("_"))   # a 1ª medição cria _resource_snapshots
    assert same(shown["tables"]) == same(cli_status["tables"]) and shown["dialect"] == cli_status["dialect"] == "sqlite"
    assert shown["disk"]["path"] == cli_status["disk"]["path"] and set(shown) >= {"growth", "alerts", "automation", "reclaimable_bytes"}
    scanned = client.get("/api/resources/scan").json()
    drop = lambda d: {k: v for k, v in d.items() if k not in ("labels", "scanned_at")}          # instante da varredura
    assert drop(scanned) == drop(res("scan"))
    # Ações exigem confirmação explícita (HTTP 428 com a pergunta), como o --yes da CLI.
    for path in ("backup", "vacuum", "archive", "restore"):
        refused = client.post(f"/api/resources/{path}", json={})
        assert refused.status_code == 428 and refused.json()["confirm"] == path
    copy = client.post("/api/resources/backup", json={"confirm": True}).json()
    assert copy["ok"] and Path(copy["path"]).exists()
    assert client.get("/api/resources/backups").json() == res("backups")
    optimized = client.post("/api/resources/vacuum", json={"confirm": True}).json()
    assert optimized["ok"] and optimized["bytes_after"] <= optimized["bytes_before"]
    table = ctx.db.find_table_for_symbol("Y", timeframes.parse("M5").label)
    rows = len(ctx.db.load_ohlcv("Y", timeframes.parse("M5").label))
    archived = client.post("/api/resources/archive", json={"confirm": True, "tables": [table]}).json()
    assert archived["results"][0]["ok"] and table not in ctx.db.get_all_tables()
    listed = client.get("/api/resources/archives").json()
    assert listed == res("archives") and listed["archives"][0]["table"] == table and listed["archives"][0]["rows"] == rows
    assert client.post("/api/resources/archive", json={"confirm": True, "tables": ["nao_existe"]}).status_code == 404
    assert client.post("/api/resources/restore", json={"confirm": True, "path": "/etc/passwd"}).status_code == 404
    back = client.post("/api/resources/restore", json={"confirm": True, "path": listed["archives"][0]["path"]}).json()
    assert back["ok"] and back["rows"] == rows and len(ctx.db.load_ohlcv("Y", timeframes.parse("M5").label)) == rows
    assert client.get("/api/resources/files").json() == res("files")
    hist = client.get("/api/resources/history").json()
    assert hist == res("history") and len({a["action"] for a in hist["actions"]}) == 4     # cópia, otimizar, arquivar, restaurar
    assert {a["origin"] for a in hist["actions"]} == {"plus"}


def test_robots_detail_backtest_reload_and_import_follow_the_cli(env, tmp_path, capsys):
    """Robôs: detalhe como o painel do Tk, backtest Python igual a `mt5x robots backtest`, Reler e Importar."""
    from mt5_extracao.robots import catalog
    client, ctx = env()
    config = ["--config", str(tmp_path / "config.ini")]
    shown = client.get("/api/robots/python:ema_atr").json()
    robot = catalog.get_robot(catalog.load_catalog(ctx.config, ctx.db), "python:ema_atr")
    assert shown["can_backtest_here"] and shown["runs"] == [] and [i["name"] for i in shown["inputs"]] == [i.name for i in robot.inputs]
    assert shown["risk"]["level"] == robot.risk.level and shown["periods"][-1] == "Tudo"
    made = client.post("/api/robots/python:ema_atr/backtest", json={"symbol": "X", "timeframe": "M5", "period": "Tudo"}).json()["run"]
    cli_run = _cli_json(capsys, *config, "robots", "backtest", "python:ema_atr", "--symbol", "X", "--tf", "M5")["data"]["run"]
    drop = lambda r: {k: v for k, v in r.items() if k not in ("run_id", "created_at", "notes", "batch_id")}
    assert drop(made) == drop(cli_run) and made["notes"]
    again = client.get("/api/robots/ema_atr").json()
    assert {r["run_id"] for r in again["runs"]} == {made["run_id"], cli_run["run_id"]}
    month = client.post("/api/robots/python:ema_atr/backtest", json={"symbol": "X", "timeframe": "M5", "period": "1 mês"}).json()["run"]
    frozen = lambda m: {k: m.get(k) for k in ("trades", "win_rate", "profit_factor", "net_profit", "return_pct", "max_drawdown_pct", "expectancy_r")}
    assert frozen(month["metrics"]) == frozen(made["metrics"])   # a série toda cabe em um mês; a janela congelada é outra
    assert client.post("/api/robots/python:ema_atr/backtest", json={"symbol": "X", "timeframe": "M5", "period": "2 dias"}).status_code == 422
    # Importar um arquivo .mq5 e uma pasta deste computador, como `mt5x robots import`.
    source = tmp_path / "QA_Robo.mq5"
    source.write_text("input double Risk=0.5;\nint OnInit(){return 0;}\nvoid OnTick(){}\n")
    imported = client.post("/api/robots/import", json={"path": str(source)}).json()
    key = imported["robots"][0]["key"]
    assert imported["folder"] is False and key.startswith("mql5:")
    assert key in [r["key"] for r in client.get("/api/robots", params={"fresh": "true"}).json()["items"]]
    assert client.post(f"/api/robots/{key}/backtest", json={"symbol": "X", "timeframe": "M5"}).status_code == 409
    mql5 = client.get(f"/api/robots/{key}").json()
    assert not mql5["can_backtest_here"] and [i["name"] for i in mql5["inputs"]] == ["Risk"]
    folder = tmp_path / "biblioteca"
    folder.mkdir()
    (folder / "QA_Pasta.mq5").write_text("int OnInit(){return 0;}\nvoid OnTick(){}\n")
    by_folder = client.post("/api/robots/import", json={"path": str(folder)}).json()
    via_cli = _cli_json(capsys, *config, "robots", "import", str(folder))["data"]["robots"]
    assert by_folder["folder"] and [r["key"] for r in by_folder["robots"]] == [r["key"] for r in via_cli]
    assert client.post("/api/robots/import", json={"path": str(tmp_path / "nao.mq5")}).status_code == 404
    assert client.post("/api/robots/import", json={"path": str(tmp_path / "config.ini")}).status_code == 404
    assert client.get("/api/robots/python:nao").status_code == 404
    assert client.get("/api/robots/python:ema_atr", params={"preset": "nao"}).status_code == 404


def test_comparison_job_can_be_cancelled(env, monkeypatch):
    from mt5_extracao.analytics.indicator_materializer import Cancelled
    client, _ = env()
    seen = {}

    def slow(db, request, *, cancel_check=None, stage=lambda name: None):
        seen["compare"] = request["compare"]
        deadline = time.monotonic() + 10
        while not cancel_check() and time.monotonic() < deadline:
            time.sleep(0.01)
        raise Cancelled("cancelado")
    monkeypatch.setattr(studies, "compute", slow)
    started = client.post("/api/studies/jobs", json={"symbol": "Z", "timeframe": "M5", "features": FEATURES,
                                                     "compare": ["donchian", "bb_rsi"]}).json()
    assert client.delete(f"/api/studies/jobs/{started['job_id']}").status_code == 200
    assert _wait(client, started["job_id"])["state"] == "cancelado" and seen["compare"] == ["donchian", "bb_rsi"]


def test_annotations_follow_the_lab08_model_and_the_revision(env):
    from mt5_extracao.laboratory.annotations import Study
    client, _ = env()
    job = _compute(client)
    study = client.post("/api/studies", json={"job_id": job["job_id"]}).json()["study_id"]
    opened = client.get(f"/api/studies/{study}").json()
    assert opened["annotations"]["state"] == "vazio"
    payload = opened["annotations"]["study"]
    t0 = pd.Timestamp(opened["report"]["times"][100]).timestamp() / 86400
    t1 = pd.Timestamp(opened["report"]["times"][150]).timestamp() / 86400
    payload["items"] = [{"id": 1, "kind": "hline", "y": 101.5, "text": "nível"},
                        {"id": 2, "kind": "region", "x0": t0, "x1": t1, "text": "faixa"},
                        {"id": 3, "kind": "note", "x": t0, "y": 100.0, "text": "olhar aqui"}]
    payload["hidden_series"] = ["M5:volatility.atr_pct_14"]
    saved = client.post(f"/api/studies/{study}/annotations", json={"study": payload}).json()
    assert saved["state"] == "gravadas" and saved["items"] == 3
    again = client.post(f"/api/studies/{study}/annotations", json={"study": payload}).json()
    assert again["state"] == "sem_mudanca"
    reopened = client.get(f"/api/studies/{study}").json()["annotations"]
    assert reopened["state"] == "gravadas" and [i["kind"] for i in reopened["study"]["items"]] == ["hline", "region", "note"]
    # O mesmo arquivo é aceito pelo modelo do Tk/CLI (laboratory study --analysis --study).
    loaded = Study.from_json(json.dumps(reopened["study"]), job["analysis_id"],
                             [c["id"] for c in client.get(f"/api/studies/{study}").json()["report"]["channels"]])
    assert loaded.hidden == {"M5:volatility.atr_pct_14"} and len(loaded.items) == 3
    wrong = dict(payload, analysis_id="0" * 64)
    refused = client.post(f"/api/studies/{study}/annotations", json={"study": wrong})
    assert refused.status_code == 422 and refused.json()["state"] == "anotacoes_invalidas"
    ghost = dict(payload, hidden_series=["H1:nao.existe"])
    assert client.post(f"/api/studies/{study}/annotations", json={"study": ghost}).status_code == 422
    bad = dict(payload, items=[{"id": 1, "kind": "note", "x": t0, "y": 1.0, "text": ""}])
    assert client.post(f"/api/studies/{study}/annotations", json={"study": bad}).status_code == 422
    # Revisão nova começa sem anotações: elas pertencem à análise congelada da revisão anterior.
    other = _compute(client, bars=200)
    client.post("/api/studies", json={"job_id": other["job_id"], "study_id": study})
    assert client.get(f"/api/studies/{study}").json()["annotations"]["state"] == "vazio"


def test_annotation_edits_view_and_export_survive_new_revisions(env):
    """Mover/redimensionar, remover série e vista (zoom) gravam no formato LAB-08; a revisão anterior reabre com as
    suas anotações e o arquivo exportado é o mesmo que `laboratory study` aceita."""
    from mt5_extracao.laboratory.annotations import Study
    client, _ = env()
    job = _compute(client)
    study = client.post("/api/studies", json={"job_id": job["job_id"]}).json()["study_id"]
    opened = client.get(f"/api/studies/{study}").json()
    assert client.get(f"/api/studies/{study}/study.json").status_code == 404
    times = [pd.Timestamp(t).timestamp() / 86400 for t in opened["report"]["times"]]
    payload = opened["annotations"]["study"]
    payload["items"] = [{"id": 1, "kind": "region", "x0": times[100], "x1": times[150], "text": "faixa"},
                        {"id": 2, "kind": "note", "x": times[120], "y": 100.0, "text": "olhar"}]
    payload["removed_series"] = ["M5:volatility.atr_pct_14"]
    payload["view"] = {"xlim": [times[80], times[200]]}
    first = client.post(f"/api/studies/{study}/annotations", json={"study": payload}).json()
    assert first["state"] == "gravadas" and first["study"]["view"] == {"xlim": [times[80], times[200]]}
    # O que a tela faz ao arrastar: região inteira 10 barras à direita, borda final mais 5, nota para cima.
    edited = first["study"]
    edited["items"][0].update(x0=times[110], x1=times[165])
    edited["items"][1]["y"] = 101.25
    moved = client.post(f"/api/studies/{study}/annotations", json={"study": edited}).json()
    assert moved["state"] == "gravadas" and moved["study"]["items"][0]["x1"] == times[165]
    exported = client.get(f"/api/studies/{study}/study.json")
    assert exported.status_code == 200 and "attachment" in exported.headers["content-disposition"]
    channels = [c["id"] for c in opened["report"]["channels"]]
    loaded = Study.from_json(exported.text, job["analysis_id"], channels)
    assert loaded.removed == {"M5:volatility.atr_pct_14"} and loaded.view == {"xlim": [times[80], times[200]]}
    assert [(i["kind"], i.get("x0"), i.get("y")) for i in loaded.items] == [("region", times[110], None), ("note", None, 101.25)]
    assert loaded.to_json() == exported.text
    # Nova revisão não leva as anotações; a anterior continua reabrindo com as suas, na mesma análise.
    other = _compute(client, bars=200)
    client.post("/api/studies", json={"job_id": other["job_id"], "study_id": study})
    assert client.get(f"/api/studies/{study}").json()["annotations"]["state"] == "vazio"
    old = client.get(f"/api/studies/{study}", params={"revision": 1}).json()
    assert old["revision"] == 1 and old["annotations"]["state"] == "gravadas"
    assert old["annotations"]["study"]["analysis_id"] == job["analysis_id"] == old["report"]["analysis_id"]
    assert client.get(f"/api/studies/{study}/study.json", params={"revision": 1}).text == exported.text
    # Arquivo de outra análise é recusado ao abrir na revisão nova.
    refused = client.post(f"/api/studies/{study}/annotations", json={"study": json.loads(exported.text)})
    assert refused.status_code == 422 and "outra análise" in refused.json()["message"]


def test_import_reopens_an_exported_analysis_and_states_missing_snapshots(env, tmp_path):
    client, _ = env()
    job = _compute(client)
    study = client.post("/api/studies", json={"job_id": job["job_id"]}).json()["study_id"]
    text = client.get(f"/api/studies/{study}/report.json").text
    imported = client.post("/api/studies/import", json={"report": text, "filename": "laboratorio.json"}).json()
    assert imported["state"] == "criado" and imported["analysis_id"] == job["analysis_id"]
    assert client.get(f"/api/studies/{imported['study_id']}").json()["status"] == "integro"
    tampered = json.loads(text)
    tampered["selection"]["feature_ids"] = ["momentum.rsi_14"]
    refused = client.post("/api/studies/import", json={"report": json.dumps(tampered)})
    assert refused.status_code == 422 and refused.json()["state"] == "incompativel"
    assert client.post("/api/studies/import", json={"report": "{"}).status_code == 422
    # Outra base, sem os snapshots: o estudo abre com os valores do arquivo e diz que a fonte não está aqui.
    other_root = tmp_path / "outra"
    other_root.mkdir()
    db = DatabaseManager(db_path=str(other_root / "base.db"), broker_utc_offset=0)
    db.close()
    config = other_root / "config.ini"
    config.write_text("[DATABASE]\ntype = sqlite\npath = %s\n[APP]\nbroker_utc_offset = 0\n[BRIDGE]\nenabled = false\n"
                      "[MT5]\npath = \n" % (other_root / "base.db"))
    gateway = TerminalGateway(str(config), provider=lambda: None, cache_seconds=0)
    ctx = ApiContext(str(config), gateway=gateway, log_dir=other_root)
    guard = session_mod.SessionGuard(key="chave", port=PORT)
    app = session_mod.GuardMiddleware(create_app(ctx, guard), guard, session_mod.content_security_policy(guard.origins()))
    other = TestClient(app, base_url=f"http://127.0.0.1:{PORT}")
    other.headers[session_mod.KEY_HEADER] = guard.key
    moved = other.post("/api/studies/import", json={"report": text, "filename": "laboratorio.json"}).json()
    state = other.get(f"/api/studies/{moved['study_id']}").json()
    assert state["status"] == "fonte_removida" and state["report"]["analysis_id"] == job["analysis_id"]
    blocked = other.post(f"/api/studies/{moved['study_id']}/verify")
    assert blocked.status_code == 409 and blocked.json()["state"] == "fonte_removida"


def test_web_modules_revalidate_so_a_new_preview_never_runs_stale_code(env):
    client, _ = env()
    for path in ("/assets/js/core.js", "/assets/js/views/study.js", "/assets/js/views/study_notes.js"):
        response = client.get(path)
        assert response.status_code == 200 and response.headers["cache-control"] == "no-cache"


def test_screen_view_only_drops_fields_the_screen_does_not_draw(env):
    client, _ = env()
    job = _compute(client)
    full = client.get(f"/api/studies/jobs/{job['job_id']}", params={"report": "true"}).json()["report"]
    screen = client.get(f"/api/studies/jobs/{job['job_id']}", params={"report": "true", "view": "tela"}).json()["report"]
    assert "pairs" in full and "pairs" not in screen
    assert screen["display_projection"]["pairs"] == len(full["pairs"])
    assert [c["values"] for c in screen["channels"]] == [c["values"] for c in full["channels"]]
    assert all("source_ends" not in c and "directions" not in c for c in screen["channels"])
    kept = {k: v for k, v in full.items() if k not in ("pairs", "channels")}
    assert {k: v for k, v in screen.items() if k not in ("channels", "display_projection", "strategy_pairs")} == kept
    assert screen["strategy_pairs"] == []                                      # sem estratégias, sem pares delas
    study = client.post("/api/studies", json={"job_id": job["job_id"]}).json()["study_id"]
    opened = client.get(f"/api/studies/{study}", params={"view": "tela"}).json()
    assert opened["status"] == "integro" and "pairs" not in opened["report"]
    assert client.get(f"/api/studies/{study}").json()["report"] == full          # padrão continua completo
    assert service.load_report(client.get(f"/api/studies/{study}/report.json").text) == full
    assert client.get(f"/api/studies/{study}", params={"view": "outra"}).status_code == 422


def test_compose_catalog_rereads_with_zero_ttl_even_with_a_coarse_clock(monkeypatch):
    """No Windows monotonic() anda em passos de ~15,6 ms: com prazo zero, duas chamadas no mesmo passo relêem."""
    from mt5_extracao.api import presets as presets_mod
    from mt5_extracao.robots import catalog
    calls = []
    monkeypatch.setattr(catalog, "load_catalog", lambda config=None, db=None, *, summary_runs=None: calls.append(1) or [])
    monkeypatch.setattr(presets_mod, "CATALOG_SECONDS", 0)
    monkeypatch.setattr(presets_mod, "_CATALOG", {"key": None, "at": 0.0, "robots": []})
    monkeypatch.setattr(time, "monotonic", lambda: 100.0)              # relógio parado no mesmo passo
    class Database:
        pass

    db = Database()
    presets_mod._catalog(None, db)
    presets_mod._catalog(None, db)
    assert len(calls) == 2


def test_activity_status_audit_and_commands_match_the_cli(env, tmp_path, capsys, monkeypatch):
    """Atividade: retrato igual a `mt5x status`, auditoria igual a `mt5x audit [--fail-on]` e catálogo de `mt5x commands`."""
    from mt5_extracao import audit
    from mt5_extracao.cli import PROJECT_ROOT
    client, ctx = env()
    config = ["--config", str(tmp_path / "config.ini")]
    assert client.get("/api/activity/status").json() == _cli_json(capsys, *config, "status")["data"]
    shown = client.get("/api/activity/audit", params={"fail_on": "médio"}).json()
    cli_audit = _cli_json(capsys, *config, "audit", "--fail-on", "médio")["data"]
    assert {k: shown[k] for k in cli_audit} == cli_audit and shown["fail_on"] == "médio" and shown["account_note"] is None
    assert client.get("/api/activity/audit", params={"fail_on": "nenhum"}).status_code == 400
    # --mt5 sem terminal: a conta fica sem consulta e a tela diz por quê (a CLI recebe None do conector).
    offline = client.get("/api/activity/audit", params={"mt5": "true"}).json()
    assert offline["account_note"] and offline["findings"] == client.get("/api/activity/audit").json()["findings"]
    # --mt5 com conta demo conectada: o achado da conta é o mesmo de run_audit com account_summary() da CLI.
    monkeypatch.setattr(ctx.gateway, "status", lambda fresh=False: {"state": "conectado", "account": {
        "login": 5, "server": "QA-Demo", "trade_mode": "DEMO"}})
    online = client.get("/api/activity/audit", params={"mt5": "true"}).json()
    expected = audit.run_audit(PROJECT_ROOT, ctx.config, ctx.db, {"login": 5, "server": "QA-Demo", "demo": True})
    account_ids = {f.id for f in audit.check_account({"login": 5, "server": "QA-Demo", "demo": True}, ctx.config)}
    pick = lambda items: [f for f in items if f["id"] in account_ids]
    assert pick(online["findings"]) == pick([f.to_dict() for f in expected]) and online["account_note"] is None
    assert client.get("/api/activity/commands").json() == _cli_json(capsys, "commands")["data"]


def test_activity_jobs_list_and_cancel_the_session_work(env, monkeypatch):
    """Atividade › Trabalhos: a fila reúne os trabalhos desta sessão e cancela pelo mesmo registro da tela de origem."""
    from mt5_extracao.strategies import validation
    client, ctx = env()
    assert client.get("/api/activity/jobs").json() == {"items": []}
    assert "jobs_note" not in client.get("/api/activity").json()
    original = validation.validate

    def slow(*args, **kwargs):
        time.sleep(0.4)
        return original(*args, **kwargs)
    monkeypatch.setattr(validation, "validate", slow)
    study = _compute(client)
    job = client.post("/api/validation/jobs", json={"timeframe": "M5", "strategies": ["ema_atr", "donchian"]}).json()
    items = client.get("/api/activity/jobs").json()["items"]
    assert [(i["kind"], i["job_id"]) for i in items] == [("validacao", job["job_id"]), ("estudo", study["job_id"])]
    running = items[0]
    assert running["active"] and running["total"] == 6 and running["title"] == "M5 · 3 ativo(s) × 2 estratégia(s)"
    assert items[1]["state"] == "concluido" and not items[1]["active"] and items[1]["title"] == "X M5"
    while client.get(f"/api/validation/jobs/{job['job_id']}").json()["current"] < 1:
        time.sleep(0.02)
    row = client.delete(f"/api/activity/jobs/validacao/{job['job_id']}").json()
    assert row["job_id"] == job["job_id"] and row["kind"] == "validacao"
    deadline = time.monotonic() + 30
    while client.get(f"/api/validation/jobs/{job['job_id']}").json()["state"] in ("na_fila", "executando"):
        assert time.monotonic() < deadline
        time.sleep(0.05)
    done = client.get("/api/activity/jobs").json()["items"][0]
    assert done["state"] == "cancelado" and not done["active"] and done["current"] < done["total"] and done["message"]
    assert client.get("/api/activity").json()["jobs"] == client.get("/api/activity/jobs").json()["items"]
    assert client.delete("/api/activity/jobs/outro/abc").status_code == 400
    assert client.delete("/api/activity/jobs/campanha/nao-existe").status_code == 404


def test_backtests_strategies_and_strategy_backtest_match_the_cli(env, tmp_path, capsys):
    """Backtests: o guia de `mt5x strategies` e `mt5x backtest` com parâmetros, período e o CSV de `--trades-out`."""
    from mt5_extracao.strategies import AVOID, BACKTEST_REGISTRY
    client, ctx = env()
    config = ["--config", str(tmp_path / "config.ini")]
    info = client.get("/api/backtests/strategies").json()
    assert [s["key"] for s in info["items"]] == list(BACKTEST_REGISTRY) and len(info["avoid"]) == len(AVOID)
    capsys.readouterr()
    from mt5_extracao import cli
    cli.main([*config, "strategies"])
    text = capsys.readouterr().out
    for s in info["items"]:
        assert s["name"] in text and s["summary"] in text and f"risco:retorno {s['reward_risk']}" in text
        assert s["params"] == BACKTEST_REGISTRY[s["key"]].default_params
    options = client.get("/api/backtests/options").json()
    assert {"symbol": "X", "timeframe": "M5", "rows": 800} in options["series"]
    body = {"strategy": "ema_atr", "symbol": "X", "timeframe": "M5", "params": {"stop_atr": "2.5"},
            "date_from": "2025-01-06", "date_to": "2025-01-07"}
    made = client.post("/api/backtests/strategy", json=body)
    assert made.status_code == 200, made.text
    made = made.json()
    out = tmp_path / "ops.csv"
    expected = _cli_json(capsys, *config, "backtest", "--symbol", "X", "--tf", "M5", "--strategy", "ema_atr", "--param",
                         "stop_atr=2.5", "--from", "2025-01-06", "--to", "2025-01-07", "--trades-out", str(out))["data"]
    view = made.pop("view")
    assert made == expected and made["params"]["stop_atr"] == 2.5
    assert view["trades_csv"] == out.read_bytes().decode("utf-8") and view["trades_total"] == made["metrics"]["trades"]
    assert len(view["equity"]) >= 2 and view["notes"][-1].startswith("Um backtest isolado")
    bad = client.post("/api/backtests/strategy", json={**body, "params": {"nao_existe": "1"}})
    assert bad.status_code == 400 and "nao_existe" in bad.json()["message"]
    assert client.post("/api/backtests/strategy", json={**body, "symbol": "NADA"}).status_code == 404
    assert client.post("/api/backtests/strategy", json={**body, "date_from": "01/01/2025"}).status_code == 400


def test_backtest_batch_matches_the_cli_and_cancels_from_the_queue(env, tmp_path, capsys, monkeypatch):
    """Lote robôs × ativos × TFs (diálogo do Tk, painel e `mt5x robots backtest r1,r2 --symbols --tfs`), cancelável."""
    from mt5_extracao.robots import backtest
    client, ctx = env()
    config = ["--config", str(tmp_path / "config.ini")]
    body = {"robots": ["python:ema_atr", "python:donchian"], "symbols": ["X", "Y"], "timeframes": ["M5"]}
    job = client.post("/api/backtests/batches", json=body)
    assert job.status_code == 202, job.text
    job = job.json()
    assert job["total"] == 4
    deadline = time.monotonic() + 120
    while job["state"] in ("na_fila", "executando"):
        assert time.monotonic() < deadline
        time.sleep(0.05)
        job = client.get(f"/api/backtests/batches/{job['job_id']}").json()
    assert job["state"] == "concluido" and len(job["lines"]) == 4
    cli_data = _cli_json(capsys, *config, "robots", "backtest", "python:ema_atr,python:donchian", "--symbols", "X,Y",
                         "--tfs", "M5")["data"]
    core = lambda d: [(b["robot"], b["symbol"], b["timeframe"], b["error"], b["skipped"],
                       b["run"] and {k: b["run"]["metrics"][k] for k in ("trades", "net_profit", "profit_factor")})
                      for b in d["batch"]]
    result = job["result"]
    assert core(result) == core(cli_data) and result["summary"] == cli_data["summary"]
    assert result["batch_status"] == cli_data["batch_status"] == "completed" and result["remaining"] == 0
    assert [i["kind"] for i in client.get("/api/activity/jobs").json()["items"]] == ["lote"]
    # Recusas: sem robô, robô ausente e lote acima do limite da tela.
    assert client.post("/api/backtests/batches", json={**body, "robots": []}).status_code == 400
    assert client.post("/api/backtests/batches", json={**body, "robots": ["python:nao_existe"]}).status_code == 404
    # Cancelar pela fila da Atividade para entre testes; o que já rodou fica gravado.
    original = backtest.run_python

    def slow(*args, **kwargs):
        time.sleep(0.4)
        return original(*args, **kwargs)
    monkeypatch.setattr(backtest, "run_python", slow)
    job = client.post("/api/backtests/batches", json={**body, "symbols": ["X", "Y", "Z"]}).json()
    assert client.post("/api/backtests/batches", json=body).status_code == 409
    while client.get(f"/api/backtests/batches/{job['job_id']}").json()["current"] < 1:
        time.sleep(0.02)
    assert client.delete(f"/api/activity/jobs/lote/{job['job_id']}").json()["kind"] == "lote"
    deadline = time.monotonic() + 60
    while job["state"] in ("na_fila", "executando"):
        assert time.monotonic() < deadline
        time.sleep(0.05)
        job = client.get(f"/api/backtests/batches/{job['job_id']}").json()
    assert job["state"] == "cancelado" and job["result"]["batch_status"] == "interrupted"
    assert 0 < job["result"]["remaining"] < 6 and job["error"]["message"]


def test_cockpit_portfolio_and_kill_switch_follow_the_cli(env, tmp_path, capsys, monkeypatch):
    """Visão geral: carteira igual a `mt5x portfolio` (ponte) e `--guardian` (retrato), e a trava PARAR TUDO lida."""
    from types import SimpleNamespace as NS
    from mt5_extracao import cli, mt5_connector
    from mt5_extracao.bootstrap import paths
    from mt5_extracao.robots import mt5_tools
    monkeypatch.setattr(paths, "is_windows", lambda: False)
    prefix = tmp_path / "wine"
    (prefix / "drive_c" / "Program Files" / "MetaTrader 5").mkdir(parents=True)
    path = tmp_path / "config.ini"
    path.write_text(path.read_text().replace("[MT5]\npath = \n", "[MT5]\npath = %s\nwine_prefix = %s\n" % (
        prefix / "drive_c" / "Program Files" / "MetaTrader 5", prefix)) + "[ROBOTS]\nmax_account_risk_pct = 1\n")
    client, ctx = env()
    config = ["--config", str(path)]
    # Sem terminal e sem retrato: indisponível, e a trava não tem pasta para ser conferida.
    empty = client.get("/api/cockpit").json()
    assert not empty["portfolio"]["available"] and "HDK_AccountGuardian" in empty["portfolio"]["message"]
    assert empty["kill_switch"]["known"] is False
    # Retrato do guardião: o mesmo objeto de `mt5x --json portfolio --guardian`.
    folder = prefix / "drive_c" / "users" / "qa" / "AppData" / "Roaming" / "MetaQuotes" / "Terminal" / "Common" / "Files"
    folder.mkdir(parents=True)
    (folder / "HDK_portfolio_42.json").write_text(json.dumps({
        "schema": 1, "login": 42, "updated": "2026.10.13 06:00:00", "state": "ALERTA", "reason": "1 posição sem stop",
        "balance": 1000.0, "equity": 990.0, "floating": -10.0, "risk_open": 20.0, "risk_pending": 5.0,
        "risk_complete": False, "positions": [{"ticket": 1}], "orders": []}), encoding="utf-8")
    shown = client.get("/api/cockpit").json()
    guardian = _cli_json(capsys, *config, "portfolio", "--guardian")["data"]
    assert shown["portfolio"]["source"] == guardian["source"] == "guardian"
    assert shown["portfolio"]["portfolio"] == guardian["portfolio"]
    assert shown["portfolio"]["risk_money"] is None and shown["checked_at"]
    assert shown["kill_switch"] == {"known": True, "active": False, "message": "Trava PARAR TUDO desligada."}
    (folder / mt5_tools.KILL_FILE).write_text("parar", encoding="utf-8")
    assert client.get("/api/cockpit").json()["kill_switch"]["active"] is True
    # Pela ponte (terminal conectado): o mesmo objeto de `mt5x --json portfolio`, sem enviar nada.
    symbol = NS(trade_tick_size=0.00001, trade_tick_value=1.0, point=0.00001, currency_base="EUR", currency_profit="USD")

    class Terminal:
        sent = []

        def terminal_info(self):
            return NS(name="MT5", company="QA", connected=True, trade_allowed=False, build=1, ping_last=0,
                      community_account=False)

        def account_info(self):
            return NS(login=42, server="QA-Demo", currency="USD", trade_mode=0, margin_mode=2, balance=100000.0,
                      equity=100000.0, margin=0.0, margin_free=100000.0, profit=0.0, margin_level=0.0, name="QA",
                      leverage=100, trade_allowed=False)

        def symbol_info(self, name):
            return symbol if name == "EURUSD" else None

        def positions_get(self):
            return (NS(ticket=1, symbol="EURUSD", magic=0, type=0, volume=2.0, price_open=1.1, sl=1.099, tp=0.0,
                       profit=-50.0, swap=0.0, time=0, price_current=1.0995),)

        def orders_get(self):
            return (NS(ticket=9, symbol="EURUSD", magic=777, type=2, volume_current=1.0, price_open=1.09, sl=1.089,
                       tp=0.0, time_setup=0, price_stoplimit=0.0),)

        def order_calc_profit(self, kind, name, volume, price, stop):
            return (stop - price) * (1 if kind == 0 else -1) / symbol.trade_tick_size * symbol.trade_tick_value * volume

        def order_send(self, *args, **kwargs):
            self.sent.append(args)

    fake = Terminal()
    ctx.gateway._provider = lambda: fake
    live = client.get("/api/cockpit").json()["portfolio"]
    monkeypatch.setattr(cli.Context, "connector", lambda self: object())
    monkeypatch.setattr(mt5_connector, "mt5", fake)
    bridge = _cli_json(capsys, *config, "portfolio")["data"]
    assert live["source"] == bridge["source"] == "bridge" and live["portfolio"] == bridge["portfolio"]
    assert live["login_text"] == "42" and live["limit_pct"] == 1
    assert live["risk_money"] == pytest.approx(300) and live["risk_pct"] == pytest.approx(.3)
    assert live["portfolio"]["totals"]["risk_open"] == pytest.approx(200.0)
    assert live["portfolio"]["totals"]["risk_pending"] == pytest.approx(100.0)
    assert fake.sent == []


def _dossier_snapshot(html):
    import base64
    import re
    raw = re.search(r'<script id="dashboard-data" type="application/json">(.*?)</script>', html, re.S).group(1)
    return json.loads(base64.b64decode(json.loads(raw)["content"]))


def test_dossier_matches_the_dashboard_cli_in_asset_and_robot_modes(env, tmp_path, capsys):
    """Dossiê: a mesma fotografia e o mesmo documento de `mt5x dashboard --html`, nos modos ativo e robô."""
    import socket
    from mt5_extracao.dashboard import generator
    client, ctx = env()
    config = ["--config", str(tmp_path / "config.ini")]
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = str(probe.getsockname()[1])
    drop = lambda s: {k: v for k, v in s.items() if k not in ("generated_at_utc",)}
    options = client.get("/api/dossier/options").json()
    assert {"symbol": "X", "timeframe": "M5"} in options["series"]
    coverage = next(row for row in options["coverage"] if row["symbol"] == "X" and row["timeframe"] == "M5")
    assert coverage["rows"] == 800 and coverage["start"] and coverage["end"]
    as_of = "2025-01-08T12:00:00+00:00"
    shown = client.post("/api/dossier", json={"mode": "asset", "symbol": "X", "timeframe": "M5", "as_of": as_of})
    assert shown.status_code == 200, shown.text
    shown = shown.json()
    assert shown["subject"]["symbol"] == "X" and shown["sections"]
    page = client.get(f"/api/dossier/{shown['snapshot_id']}.html")
    html, csp = page.text, page.headers["content-security-policy"]
    served = _dossier_snapshot(html)
    assert shown["selection"] == served["selection"]
    assert shown["fact_count"] == len(served["facts"])
    assert shown["latest_valid_observation_utc"] == max((row["observation_time"] for row in served["facts"] if row["display_state"] == "AVAILABLE"), default=None)
    assert csp.startswith("default-src 'none'") and csp.endswith("frame-ancestors 'none'") and "'self'" not in csp
    assert client.get("/api/health").headers["content-security-policy"].startswith("default-src 'self'")
    out = tmp_path / "exports" / "dossie.html"
    out.parent.mkdir()
    _cli_json(capsys, *config, "dashboard", "--symbol", "X", "--tf", "M5", "--as-of", as_of, "--html", str(out),
              "--no-browser", "--seconds", "0.05", "--port", port)
    exported = _dossier_snapshot(out.read_text(encoding="utf-8"))
    assert drop(served) == drop(exported)                       # só o instante de geração difere
    stored = generator.generate(ctx.db, symbol="X", timeframe="M5", as_of=as_of)
    assert {k: v for k, v in stored.items() if k not in ("generated_at_utc", "snapshot_id", "integrity")} == \
        {k: v for k, v in served.items() if k not in ("generated_at_utc", "snapshot_id", "integrity")}
    download = client.get(f"/api/dossier/{shown['snapshot_id']}.html", params={"download": "true"})
    assert download.text == html and 'filename="dossie_X_M5_2025-01-08T12_00.html"' in download.headers["content-disposition"]
    plus_view = client.get(f"/api/dossier/{shown['snapshot_id']}.html", params={"plus_layout": "true"})
    assert plus_view.status_code == 200
    assert ".plus-chart-primary" in plus_view.text and ".plus-chart-primary" not in html
    assert _dossier_snapshot(plus_view.text) == served
    assert "connect-src 'none'" in plus_view.headers["content-security-policy"]
    assert plus_view.headers["content-security-policy"] != csp
    plus_download = client.get(f"/api/dossier/{shown['snapshot_id']}.html",
                               params={"download": "true", "plus_layout": "true"})
    assert plus_download.content == download.content

    # Modo robô: a execução gravada mais recente até o corte, como `mt5x dashboard --robot --as-of`.
    run = client.post("/api/robots/python:ema_atr/backtest", json={"symbol": "X", "timeframe": "M5", "period": "Tudo"}).json()["run"]
    later = "2099-01-01T00:00:00+00:00"
    robot = client.post("/api/dossier", json={"mode": "robot", "robot": "python:ema_atr", "as_of": later}).json()
    assert robot["subject"]["run_id"] == run["run_id"] and robot["subject"]["mode"] == "robot"
    listed = client.get("/api/dossier/runs", params={"robot":"python:ema_atr", "as_of":later})
    assert listed.status_code == 200 and run["run_id"] in [r["run_id"] for r in listed.json()["runs"]]
    assert client.get("/api/dossier/runs", params={"robot":"python:ema_atr", "as_of":"2000-01-01T00:00:00+00:00"}).json()["runs"] == []
    assert client.get("/api/dossier/runs", params={"robot":"python:ema_atr", "as_of":"2000-01-01T00:00:00"}).status_code == 400
    robot_html = client.get(f"/api/dossier/{robot['snapshot_id']}.html").text
    out_robot = tmp_path / "exports" / "robo.html"
    _cli_json(capsys, *config, "dashboard", "--robot", "python:ema_atr", "--as-of", later, "--html", str(out_robot),
              "--no-browser", "--seconds", "0.05", "--port", port)
    assert drop(_dossier_snapshot(robot_html)) == drop(_dossier_snapshot(out_robot.read_text(encoding="utf-8")))
    # Recusas: corte sem fuso, modo ausente, fotografia desconhecida.
    assert client.post("/api/dossier", json={"mode": "asset", "symbol": "X", "timeframe": "M5",
                                             "as_of": "2025-01-08T12:00:00"}).status_code == 400
    assert client.post("/api/dossier", json={"symbol": "X"}).status_code == 400
    assert client.get("/api/dossier/nao-existe.html").status_code == 404


def test_resources_orphans_trim_files_restore_backup_and_doctor_follow_the_cli(env, tmp_path, capsys, monkeypatch):
    """Recursos de risco maior (órfãos, aparar, apagar arquivos, voltar a uma cópia) com confirmação e o `mt5x doctor`."""
    import os
    from sqlalchemy import text
    from mt5_extracao.bootstrap.__main__ import main as bootstrap_main
    from mt5_extracao.resources import storage
    monkeypatch.setattr(storage, "_project_root", lambda: tmp_path)          # logs/ e exports/ desta base de teste
    client, ctx = env()
    config = ["--config", str(tmp_path / "config.ini")]
    res = lambda *a: _cli_json(capsys, *config, "resources", *a)["data"]
    for path in ("orphans", "files", "restore-backup"):
        refused = client.post(f"/api/resources/{path}", json={})
        assert refused.status_code == 428 and refused.json()["confirm"] == path
    # Órfãos: registro de controle de uma tabela que não existe mais.
    with ctx.db.engine.begin() as conn:
        conn.execute(text("INSERT INTO _symbol_tables (symbol, timeframe, table_name) VALUES ('ZZ', 'M5', 'zz_m5_sumiu')"))
    listed = client.get("/api/resources/orphans").json()
    assert listed == res("orphans") and listed["orphans"]["symbol_tables"] == ["zz_m5_sumiu"]
    cleaned = client.post("/api/resources/orphans", json={"confirm": True}).json()
    assert cleaned["removed"] and client.get("/api/resources/orphans").json()["orphans"]["symbol_tables"] == []
    # Aparar: o plano antes da confirmação (como trim sem --yes) e as linhas velhas indo para o arquivo.
    table = ctx.db.find_table_for_symbol("Z", timeframes.parse("M5").label)
    before = len(ctx.db.load_ohlcv("Z", timeframes.parse("M5").label))
    ask = client.post("/api/resources/trim", json={"tables": [table], "days": 1})
    assert ask.status_code == 428 and ask.json()["would_trim"] == {table: 1} and table in ask.json()["error"]
    assert client.post("/api/resources/trim", json={"tables": [table]}).status_code == 422
    assert client.post("/api/resources/trim", json={"tables": ["nao_existe"], "days": 1}).status_code == 404
    trimmed = client.post("/api/resources/trim", json={"tables": [table], "days": 1, "confirm": True}).json()["results"][0]
    assert trimmed["ok"] and trimmed["rows"] == before            # a série toda é de 2025: mais velha que 1 dia
    assert any(a["table"] == table for a in client.get("/api/resources/archives").json()["archives"])
    # Apagar arquivos: só o que passa da retenção de [RESOURCES] (logs 30 dias), o log em uso fica.
    (tmp_path / "logs").mkdir()
    old = tmp_path / "logs" / "antigo.log"
    old.write_text("x")
    os.utime(old, (1_600_000_000, 1_600_000_000))
    (tmp_path / "logs" / "novo.log").write_text("y")
    assert client.get("/api/resources/files").json() == res("files") and len(res("files")["files"]) == 1
    gone = client.post("/api/resources/files", json={"confirm": True}).json()
    assert gone["ok"] and gone["removed"] == 1 and not old.exists() and (tmp_path / "logs" / "novo.log").exists()
    # Voltar a uma cópia: só da lista, recusada com trabalho em andamento, guarda antes o estado atual.
    copy = client.post("/api/resources/backup", json={"confirm": True}).json()
    assert copy["ok"]
    with ctx.db.engine.begin() as conn:
        conn.execute(text("CREATE TABLE depois_da_copia (x INTEGER)"))
    assert client.post("/api/resources/restore-backup", json={"confirm": True, "path": "/etc/passwd"}).status_code == 404
    from mt5_extracao.api import robots_view
    with robots_view._RUNNING:
        busy = client.post("/api/resources/restore-backup", json={"confirm": True, "path": copy["path"]})
    assert busy.status_code == 409 and busy.json()["state"] == "trabalho_em_andamento"
    back = client.post("/api/resources/restore-backup", json={"confirm": True, "path": copy["path"]}).json()
    assert back["ok"] and Path(back["safety_copy"]).exists() and "depois_da_copia" not in ctx.db.get_all_tables()
    assert len(res("backups")["backups"]) == 2                    # a escolhida e a do estado anterior
    actions = {a["action"] for a in client.get("/api/resources/history").json()["actions"] if a["origin"].startswith("plus")}
    assert {"órfãos", "arquivos", "voltar à cópia"} <= actions
    # Diagnóstico: o mesmo de `mt5x --json doctor` (o bootstrap imprime a lista de verificações).
    shown = client.get("/api/doctor").json()
    capsys.readouterr()
    bootstrap_main(["doctor", "--json"])
    checks = json.loads(capsys.readouterr().out)
    assert [(c["name"], c["status"]) for c in shown["checks"]] == [(c["name"], c["status"]) for c in checks]
    assert sum(shown["summary"].values()) == len(checks)


def test_operate_day_history_uses_the_server_day_and_the_performance_projection(env):
    """Operar › Histórico do dia: operações de hoje (dia do servidor) pela mesma projeção de Performance."""
    from mt5_extracao.api import operate_view
    from mt5_extracao.collector import account_facts, projection
    client, ctx = env()
    assert client.get("/api/operate/history").json()["available"] is False          # sem fatos gravados
    start, offset = operate_view.server_day_start(ctx.config)
    assert offset == 0.0 and start % 86400 == 0 and start <= time.time() < start + 86400

    def deal(ticket, position, kind, entry, at, profit=0.0, price=100.0):
        return {"ticket": ticket, "order": ticket + 1000, "time": at, "time_msc": at * 1000, "type": kind, "entry": entry,
                "magic": 0, "position_id": position, "reason": 0, "volume": 1.0, "price": price, "commission": -1.0,
                "swap": 0.0, "profit": profit, "fee": 0.0, "symbol": "X", "comment": "", "external_id": ""}
    rows = [deal(1, 10, 0, 0, start - 7200), deal(2, 10, 1, 1, start - 3600, profit=30.0),    # ontem: fica de fora
            deal(3, 11, 0, 0, start - 600), deal(4, 11, 1, 1, start + 600, profit=-12.0),    # entrou ontem, saiu hoje
            deal(5, 12, 1, 0, start + 900)]                                                  # aberta hoje
    assert account_facts.ingest_deals(ctx.db.engine, 42, "QA-Demo", rows) == 5
    shown = client.get("/api/operate/history").json()
    ops = {o["position_id"]: o for o in projection.operations(account_facts.load_deals(ctx.db.engine, 42, "QA-Demo"))}
    assert shown["account"] == {"login": 42, "server": "QA-Demo"} and shown["day_start"] == start
    assert [o["position_id"] for o in shown["operations"]] == [12, 11] and shown["operations"][1] == json.loads(json.dumps(ops[11]))
    assert shown["totals"] == {"operations": 2, "closed": 1, "open": 1, "net": ops[11]["net"]} and shown["clock_note"] is None


def test_performance_filters_curves_by_magic_daily_and_cards_follow_the_projection(env):
    """Performance da conta: origem manual × automático, ativos, curvas por magic que somam a consolidada, resultado
    diário do Calendário no mesmo recorte e os cartões (melhor/pior, hoje, drawdown atual)."""
    from mt5_extracao.api import operate_view
    from mt5_extracao.collector import account_facts, projection
    client, ctx = env()
    start, _ = operate_view.server_day_start(ctx.config)

    def pair(ticket, position, magic, symbol, entry_at, exit_at, profit):
        common = {"magic": magic, "position_id": position, "reason": 0, "volume": 1.0, "price": 100.0, "swap": 0.0,
                  "fee": 0.0, "symbol": symbol, "comment": "", "external_id": ""}
        return [{**common, "ticket": ticket, "order": ticket + 1000, "time": entry_at, "time_msc": entry_at * 1000,
                 "type": 0, "entry": 0, "commission": -1.0, "profit": 0.0},
                {**common, "ticket": ticket + 1, "order": ticket + 1001, "time": exit_at, "time_msc": exit_at * 1000,
                 "type": 1, "entry": 1, "commission": -1.0, "profit": profit}]
    day = 86400
    rows = (pair(10, 1, 0, "X", start - 3 * day, start - 3 * day + 600, 50.0)
            + pair(20, 2, 111, "X", start - 2 * day, start - 2 * day + 600, -80.0)
            + pair(30, 3, 222, "Y", start - 2 * day + 900, start - 2 * day + 1200, 30.0)
            + pair(40, 4, 111, "Y", start - day, start - day + 600, 120.0)
            + pair(50, 5, 0, "X", start + 60, start + 600, -20.0))
    assert account_facts.ingest_deals(ctx.db.engine, 7, "QA-Demo", rows) == len(rows)
    ops = projection.operations(account_facts.load_deals(ctx.db.engine, 7, "QA-Demo"))
    data = client.get("/api/performance").json()
    assert data["summary"]["n"] == 5 and data["magics"] == [0, 111, 222] and data["symbols"] == ["X", "Y"]
    # MP-PERF-02: a consolidada é a soma das curvas por magic em cada saída.
    latest, consolidated = {}, data["curve"]
    events = sorted(((p["time"], p["position_id"], c["magic"], p["value"]) for c in data["curves_by_magic"]
                     for p in c["points"]), key=lambda e: [x["position_id"] for x in consolidated].index(e[1]))
    for (at, position, magic, value), point in zip(events, consolidated):
        latest[magic] = value
        assert point["position_id"] == position and sum(latest.values()) == pytest.approx(point["value"])
    assert data["daily"] == json.loads(json.dumps(projection.calendar(ops)["days"]))
    assert [d["net"] for d in data["daily"]] == pytest.approx([48.0, -54.0, 118.0, -22.0])
    cards = data["cards"]
    assert cards["best"]["magic"] == 111 and cards["worst"]["magic"] == 0 and cards["open"] == 0
    assert cards["today"] == {"date": projection.server_date(start), "net": pytest.approx(-22.0), "n": 1}
    assert cards["drawdown_current_money"] == pytest.approx(22.0) == data["summary"]["drawdown_current_money"]
    assert all(o["duration_s"] in (600, 300, 540) for o in data["operations"])
    # MP-PERF-09: manual × automático por magic; e o filtro de ativos.
    manual = client.get("/api/performance?origin=manual").json()
    assert {r["magic"] for r in manual["ranking"]} == {0} and manual["summary"]["net"] == pytest.approx(48.0 - 22.0)
    auto = client.get("/api/performance", params={"origin": "automático"}).json()
    assert {r["magic"] for r in auto["ranking"]} == {111, 222} and auto["filters"]["origin"] == "automático"
    only_y = client.get("/api/performance?symbol=Y").json()
    assert {o["symbol"] for o in only_y["operations"]} == {"Y"} and only_y["filters"]["symbol"] == ["Y"]
    assert client.get("/api/performance?origin=terceiros").status_code == 400


def test_trades_ledger_import_runs_analysis_compare_and_calendar_match_the_cli(env, tmp_path, capsys):
    """Performance › Livro dos robôs: os mesmos dados de `mt5x trades import|runs|trajectory|report|insights|simulate|
    compare` e `trades calendar status|import`, com uma análise por vez."""
    from mt5_extracao import robots
    from mt5_extracao.api import trades_view
    from mt5_extracao.robots import backtest
    events = tmp_path / "eventos.csv"
    events.write_text("time,symbol,impact,name\n2025-01-06 10:00,USD,high,Payroll\n2025-01-07 11:00,BRL,low,IPCA\n")
    config_path = tmp_path / "config.ini"
    config_path.write_text(config_path.read_text() + f"[SCREENER]\nevents_file = {events}\n")
    client, ctx = env()
    config = ["--config", str(config_path)]
    robot = next(r for r in robots.load_catalog(None, ctx.db) if r.key == "python:donchian")
    run = backtest.run_python(ctx.db, None, robot, "X", "M5")
    assert run["metrics"]["trades"] > 0
    runs = client.get("/api/trades/runs").json()
    assert runs["runs"] == _cli_json(capsys, *config, "trades", "runs")["data"]["runs"]
    assert runs["robots"] == ["python:donchian"] and runs["symbols"] == ["X"]
    imported = client.post("/api/trades/import", json={}).json()
    again = _cli_json(capsys, *config, "trades", "import")["data"]
    assert again["runs"] == 0 and again["skipped"] == imported["runs"] + imported["skipped"]
    lens = {"robot": "python:donchian"}
    shown = client.post("/api/trades/report", json=lens).json()
    capsys.readouterr()
    from mt5_extracao import cli
    cli.main([*config, "trades", "report", "--robot", "python:donchian"])
    printed = capsys.readouterr().out
    assert all(line in printed for line in shown.pop("context_text")), (printed, shown["context_text"])   # as da CLI
    assert shown == _cli_json(capsys, *config, "trades", "report", "--robot", "python:donchian")["data"]
    by_symbol = client.post("/api/trades/report", json={"symbol": "X", "by": "hour"}).json()
    by_symbol.pop("context_text")
    assert by_symbol == _cli_json(capsys, *config, "trades", "report", "--symbol", "X", "--by", "hour")["data"]
    assert client.post("/api/trades/insights", json=lens).json() == \
        _cli_json(capsys, *config, "trades", "insights", "--robot", "python:donchian")["data"]
    simulated = client.post("/api/trades/simulate", json={**lens, "exclude_days": [4], "no_news": True}).json()
    assert simulated == _cli_json(capsys, *config, "trades", "simulate", "--robot", "python:donchian",
                                  "--exclude-days", "4", "--no-news")["data"]
    assert simulated["proposal"] is None and [r["tipo"] for r in simulated["rules"]] == ["excluir_dia", "excluir_noticia"]
    compared = client.post("/api/trades/compare", json={"run": run["run_id"], "modes": ["ponto_fixo", "trailing_atr"]}).json()
    assert compared == _cli_json(capsys, *config, "trades", "compare", "--run", run["run_id"], "--modes",
                                 "ponto_fixo,trailing_atr")["data"]
    assert compared["modes"]["ponto_fixo"]["metrics"]["net"] == pytest.approx(run["metrics"]["net_profit"])
    path = client.post("/api/trades/trajectory", json={"run": run["run_id"]}).json()
    assert path == _cli_json(capsys, *config, "trades", "trajectory", "--run", run["run_id"])["data"]["trajectory"]
    assert {m["key"] for m in client.get("/api/trades/modes").json()["modes"]} >= {"ponto_fixo", "trailing_atr"}
    # Calendário econômico: só os caminhos padrão; status igual ao da CLI.
    assert client.post("/api/trades/calendar/import", json={"source": "csv"}).json() == {"source": "csv", "events": 2}
    status = client.get("/api/trades/calendar").json()
    cli_status = _cli_json(capsys, *config, "trades", "calendar", "status")["data"]
    assert status == {"sources": cli_status["sources"], "merged_events": cli_status["merged_events"]}
    assert status["sources"]["csv"]["events"] == 2 and status["sources"]["csv"]["high_impact"] == 1
    # Recusas: lente ausente ou dupla, modo inexistente, run fora do livro, fonte desconhecida e análise simultânea.
    assert client.post("/api/trades/report", json={}).status_code == 400
    assert client.post("/api/trades/report", json={"robot": "python:donchian", "symbol": "X"}).status_code == 400
    assert client.post("/api/trades/report", json={"robot": "python:nao_existe"}).status_code == 400
    assert client.post("/api/trades/simulate", json=lens).status_code == 400                      # sem regra
    assert client.post("/api/trades/compare", json={"run": "nao_existe"}).status_code == 400
    assert client.post("/api/trades/compare", json={"run": run["run_id"], "modes": ["martingale"]}).status_code == 400
    assert client.post("/api/trades/calendar/import", json={"source": "planilha"}).status_code == 400
    with trades_view._RUNNING:
        busy = client.post("/api/trades/report", json=lens)
    assert busy.status_code == 409 and busy.json()["state"] == "livro_ocupado"


def test_calendar_grouping_filters_year_totals_and_day_detail_follow_the_projection(env):
    """Calendário (MP-CAL-01/02): agrupamento declarado pela saída ou entrada, filtros de Performance, totais por mês e
    ano, dispersão por dia e o detalhe do dia por robô e por ativo, cuja soma e curva fecham com a célula."""
    from mt5_extracao.collector import account_facts, projection
    client, ctx = env()
    day = 86400
    base = 1_780_000_000 // day * day                       # meia-noite do relógio do servidor (gravado como UTC)

    def pair(ticket, position, magic, symbol, entry_at, exit_at, profit):
        common = {"magic": magic, "position_id": position, "reason": 0, "volume": 1.0, "price": 100.0, "swap": 0.0,
                  "fee": 0.0, "symbol": symbol, "comment": "", "external_id": ""}
        return [{**common, "ticket": ticket, "order": ticket + 1000, "time": entry_at, "time_msc": entry_at * 1000,
                 "type": 0, "entry": 0, "commission": -1.0, "profit": 0.0},
                {**common, "ticket": ticket + 1, "order": ticket + 1001, "time": exit_at, "time_msc": exit_at * 1000,
                 "type": 1, "entry": 1, "commission": -1.0, "profit": profit}]
    rows = (pair(10, 1, 0, "X", base + 3600, base + 7200, 40.0)
            + pair(20, 2, 111, "Y", base + 9000, base + 9600, -15.0)
            + pair(30, 3, 111, "X", base + 80000, base + day + 3600, 25.0)          # entra num dia, sai no outro
            + pair(40, 4, 222, "Y", base + 40 * day, base + 40 * day + 600, -8.0))
    rows.append({"magic": 222, "position_id": 5, "reason": 0, "volume": 1.0, "price": 100.0, "swap": 0.0, "fee": 0.0,
                 "symbol": "X", "comment": "", "external_id": "", "ticket": 90, "order": 1090, "time": base + 600,
                 "time_msc": (base + 600) * 1000, "type": 0, "entry": 0, "commission": -1.0, "profit": 0.0})  # aberta
    assert account_facts.ingest_deals(ctx.db.engine, 3, "QA-Demo", rows) == len(rows)
    ops = projection.operations(account_facts.load_deals(ctx.db.engine, 3, "QA-Demo"))
    d0, d1, d40 = (projection.server_date(base + k * day) for k in (0, 1, 40))
    cal = client.get("/api/calendar").json()
    no_revisions = {"pending": 0, "applied": 0, "rejected": 0, "superseded": 0, "metadata": 0, "pending_items": []}
    assert cal == json.loads(json.dumps({**projection.calendar(ops), "account": cal["account"], "filters": cal["filters"],
                                         "magics": [0, 111, 222], "symbols": ["X", "Y"],
                                         "fact_revisions": no_revisions, "magic_tags": {}}))
    assert [(d["date"], d["n"], d["net"]) for d in cal["days"]] == [(d0, 2, 21.0), (d1, 1, 23.0), (d40, 1, -10.0)]
    assert (cal["days"][0]["best"], cal["days"][0]["worst"]) == (38.0, -17.0) and cal["grouping"] == "saída"
    assert sum(m["net"] for m in cal["months"]) == pytest.approx(sum(y["net"] for y in cal["years"])) == pytest.approx(34.0)
    assert sum(y["positive_days"] for y in cal["years"]) == 2 and cal["excluded"]["aberta"] == 1
    by_entry = client.get("/api/calendar?grouping=entrada").json()
    assert [(d["date"], d["n"]) for d in by_entry["days"]] == [(d0, 3), (d40, 1)] and by_entry["grouping"] == "entrada"
    manual = client.get("/api/calendar?origin=manual").json()
    assert [(d["date"], d["net"]) for d in manual["days"]] == [(d0, 38.0)] and manual["filters"]["origin"] == "manual"
    assert [d["date"] for d in client.get("/api/calendar?symbol=Y").json()["days"]] == [d0, d40]
    # MP-CAL-02: o dia aberto fecha com a célula.
    shown = client.get("/api/calendar/day", params={"date": d0}).json()
    assert shown["summary"]["n"] == 2 and shown["summary"]["net"] == pytest.approx(cal["days"][0]["net"])
    assert sum(g["net"] for g in shown["by_magic"]) == pytest.approx(21.0) == sum(g["net"] for g in shown["by_symbol"])
    assert [g["label"] for g in shown["by_magic"]] == ["Manual (magic 0)", "Magic 111"]
    assert shown["curve"][-1]["value"] == pytest.approx(21.0) and [o["position_id"] for o in shown["operations"]] == [1, 2]
    assert shown["excluded"] == {"aberta": 1, "incompleta": 0}
    entry_day = client.get("/api/calendar/day", params={"date": d0, "grouping": "entrada"}).json()
    assert [o["position_id"] for o in entry_day["operations"]] == [1, 2, 3]
    assert client.get("/api/calendar/day", params={"date": "09/12/2026"}).status_code == 400
    assert client.get("/api/calendar?grouping=sessão").status_code == 400
    assert client.get("/api/calendar?origin=terceiros").status_code == 400


def test_my_base_rows_favorites_benchmark_and_battery_follow_the_tk_inventory(env, tmp_path, capsys, monkeypatch):
    """Dados › Minha base: linhas, textos e ordem de asset_table (como o InventoryPanel do Tk), favoritos e benchmark em
    _asset_prefs, a bateria do "Iniciar Backtest" pelo robots.runner.BatchRunner igual a `mt5x robots backtest` e o
    cancelar pela Atividade."""
    from mt5_extracao import asset_table
    from mt5_extracao.api import base_view
    from mt5_extracao.robots import runner, store
    monkeypatch.setattr(base_view, "_favorites_file", lambda: tmp_path / "sem_favoritos.json")
    client, ctx = env()
    config = ["--config", str(tmp_path / "config.ini")]

    def expected(sort=None, reverse=False):
        inventory = ctx.db.data_inventory()
        stored = asset_table.load_prefs(ctx.db) or {"favorites": [], "benchmarks": {}}
        frame = asset_table.sort_rows(asset_table.build_rows(
            ((i["table"], i["symbol"], [i]) for i in inventory), stored["favorites"], asset_table.volumes(ctx.db, inventory),
            asset_table.profit_cells(store.load_runs(ctx.db)), stored["benchmarks"], set(), per_series=True), sort, reverse)
        return [(row.key, list(asset_table.display(row))) for row in frame.itertuples()]
    shown = client.get("/api/data/base").json()
    assert [(r["key"], r["texts"]) for r in shown["rows"]] == expected() and shown["columns"] == list(asset_table.COLUMNS)
    assert shown["summary"]["series"] == 5 and shown["favorites_source"] == "arquivo"
    for column in (asset_table.COL_SYMBOL, asset_table.COL_DETAILS):
        assert [(r["key"], r["texts"]) for r in client.get("/api/data/base", params={"sort": column, "reverse": True}).json()["rows"]] \
            == expected(column, True)
    # Favorito e benchmark: gravados onde o Tk grava; favorito vai ao topo.
    assert client.post("/api/data/favorites", json={"symbol": "Z", "favorite": True}).json()["favorites"] == ["Z"]
    assert client.post("/api/data/benchmark", json={"symbol": "Y", "benchmark": " IBOV "}).json()["benchmark"] == "IBOV"
    assert asset_table.load_prefs(ctx.db) == {"favorites": ["Z"], "benchmarks": {"Y": "IBOV"}}
    shown = client.get("/api/data/base").json()
    assert [r["symbol"] for r in shown["rows"]][:2] == ["Z", "Z"] and shown["favorites_source"] == "banco"
    assert [(r["key"], r["texts"]) for r in shown["rows"]] == expected()
    assert client.post("/api/data/favorites", json={"symbol": "Z", "favorite": "sim"}).status_code == 400
    # Bateria das séries marcadas: X M5 e Y M5 × dois robôs Python, como no Tk (séries, não o produto ativos × TFs).
    keys = [r["key"] for r in shown["rows"] if r["symbol"] in ("X", "Y") and r["timeframe_name"] == "M5"]
    job = client.post("/api/data/battery", json={"series": keys, "robots": ["python:donchian", "python:ema_atr"]})
    assert job.status_code == 202, job.text
    job = job.json()
    deadline = time.monotonic() + 120
    while job["state"] in ("na_fila", "executando"):
        assert time.monotonic() < deadline
        time.sleep(0.05)
        job = client.get(f"/api/data/battery/{job['job_id']}").json()
    assert job["state"] == "concluido" and job["result"]["summary"] == {"total": 4, "ok": 4, "failed": 0, "canceled": 0}
    cli_data = _cli_json(capsys, *config, "robots", "backtest", "python:donchian,python:ema_atr", "--symbols", "X,Y",
                         "--tfs", "M5")["data"]["batch"]
    core = lambda r: {k: r["run"]["metrics"][k] for k in ("trades", "net_profit", "profit_factor")}
    assert {(b["robot"], b["symbol"]): core(b) for b in job["result"]["batch"]} == \
        {(b["robot"], b["symbol"]): core(b) for b in cli_data}
    assert [(r["key"], r["texts"]) for r in client.get("/api/data/base").json()["rows"]] == expected()  # coluna de robôs
    assert any(r["profit"] is not None for r in client.get("/api/data/base").json()["rows"])
    # Recusas e cancelar pela Atividade (o executor não começa testes novos).
    assert client.post("/api/data/battery", json={"series": ["nao_existe"], "robots": ["python:donchian"]}).status_code == 404
    assert client.post("/api/data/battery", json={"series": keys, "robots": []}).status_code == 400
    original = runner.run_job
    monkeypatch.setattr(runner, "run_job", lambda *a, **k: (time.sleep(0.4), original(*a, **k))[1])
    job = client.post("/api/data/battery", json={"series": keys + [r["key"] for r in shown["rows"] if r["symbol"] == "Z"],
                                                 "robots": ["python:donchian", "python:ema_atr"]}).json()
    assert client.post("/api/data/battery", json={"series": keys, "robots": ["python:donchian"]}).status_code == 409
    assert [i["kind"] for i in client.get("/api/activity/jobs").json()["items"]][:1] == ["bateria"]
    assert client.delete(f"/api/activity/jobs/bateria/{job['job_id']}").status_code == 200
    deadline = time.monotonic() + 120
    while job["state"] in ("na_fila", "executando"):
        assert time.monotonic() < deadline
        time.sleep(0.05)
        job = client.get(f"/api/data/battery/{job['job_id']}").json()
    assert job["state"] == "cancelado" and job["result"]["summary"]["canceled"] > 0


def test_features_catalog_queries_export_and_materialization_match_the_cli(env, tmp_path, capsys, monkeypatch):
    """Laboratório › Características: `mt5x analytics features` list|catalog|show|affected|values|series|context|export|
    stored-sources|macro-sources|materialize pelos mesmos serviços, com a materialização em segundo plano e cancelável."""
    from types import SimpleNamespace
    from mt5_extracao.analytics import indicator_materializer, resampling
    client, ctx = env()
    config = ["--config", str(tmp_path / "config.ini")]
    ctx.db.save_ohlcv_data("F", timeframes.parse("M1").label, _bars(1500, "1min"))
    resampling.resample_symbol(ctx.db, "F", ["M5"], symbol_info=SimpleNamespace(name="F"))
    ids = list(indicator_materializer.selected_features(None))[:4]
    cli = lambda *args: _cli_json(capsys, *config, "analytics", "features", *args)["data"]
    assert client.get("/api/features/list").json()["features"] == cli("list")["features"] == []
    job = client.post("/api/features/materialize", json={"symbol": "F", "timeframe": "M5", "features": ids})
    assert job.status_code == 202, job.text
    job = job.json()
    deadline = time.monotonic() + 120
    while job["state"] == "executando":
        assert time.monotonic() < deadline
        time.sleep(0.05)
        job = client.get(f"/api/features/materialize/{job['job_id']}").json()
    assert job["state"] == "concluido", job
    made = job["result"]["materialization"]
    assert made["inserted"] > 0 and made["job"]["status"] == "COMPLETE" and made["features"] == len(ids)
    again = cli("materialize", "--symbol", "F", "--tf", "M5", "--features", ",".join(ids))["materialization"]
    assert again["inserted"] == 0                                   # a tela gravou o mesmo que a CLI gravaria
    assert [i["kind"] for i in client.get("/api/activity/jobs").json()["items"]] == ["caracteristicas"]
    listed = client.get("/api/features/list").json()["features"]
    assert listed == cli("list")["features"] and {i["feature_id"] for i in listed} == set(ids)
    assert client.get("/api/features/list?all_versions=true").json()["features"] == cli("list", "--all-versions")["features"]
    assert client.get("/api/features/catalog").json()["envelope"] == cli("catalog")["envelope"]
    fid, version = listed[0]["feature_id"], listed[0]["algorithm_version"]
    assert client.get("/api/features/show", params={"feature_id": fid}).json()["feature"] == cli("show", fid)["feature"]
    assert client.get("/api/features/affected", params={"changed": f"feature:{fid}"}).json()["affected"] == \
        cli("affected", "--changed", f"feature:{fid}")["affected"]
    as_of = "2025-01-08T00:00:00Z"
    shown = client.get("/api/features/values", params={"as_of": as_of, "symbol": "F", "tf": "M5", "feature": fid}).json()
    assert shown["values"] == cli("values", "--as-of", as_of, "--symbol", "F", "--tf", "M5", "--feature", fid)["values"]
    assert shown["total"] == len(shown["values"]) > 0 and shown["truncated"] is False
    page = client.get("/api/features/series", params={"symbol": "F", "tf": "M5", "feature": fid, "as_of": as_of,
                                                      "page_size": 50}).json()["envelope"]
    assert page == cli("series", "--symbol", "F", "--tf", "M5", "--feature", fid, "--as-of", as_of, "--page-size", "50")["envelope"]
    assert page["status"] == "ok" and page["page"]["next_cursor"]
    decision = "2025-01-06T12:00:00Z"
    assert client.get("/api/features/context", params={"symbol": "F", "tf": "M5", "as_of": decision, "features": ",".join(ids)}).json() == \
        cli("context", "--symbol", "F", "--tf", "M5", "--as-of", decision, "--features", ",".join(ids))
    csv = client.get("/api/features/export", params={"symbol": "F", "tf": "M5", "as_of": as_of, "features": fid})
    out = tmp_path / "caracteristicas.csv"
    cli("export", "--symbol", "F", "--tf", "M5", "--as-of", as_of, "--features", fid, "--out", str(out))
    assert csv.status_code == 200 and csv.content == out.read_bytes()
    assert client.get("/api/features/stored-sources").json()["sources"] == cli("stored-sources")["sources"]
    assert client.get("/api/features/macro-sources").json()["sources"] == cli("macro-sources")["sources"]
    # Recusas, uma por vez e cancelar pela Atividade.
    assert client.post("/api/features/materialize", json={"symbol": "F"}).status_code == 400
    assert client.get("/api/features/context", params={"symbol": "F", "tf": "M5", "as_of": "ontem"}).status_code == 400
    release = threading.Event()

    def slow(db, symbol, timeframe, *, cancel_check=None, **kwargs):
        while not cancel_check():
            release.wait(0.02)
        raise ValueError("Job cancelado entre lotes.")
    monkeypatch.setattr(indicator_materializer, "materialize", slow)
    job = client.post("/api/features/materialize", json={"symbol": "F", "timeframe": "M5"}).json()
    assert client.post("/api/features/materialize", json={"symbol": "F", "timeframe": "M5"}).status_code == 409
    assert client.delete(f"/api/activity/jobs/caracteristicas/{job['job_id']}").status_code == 200
    deadline = time.monotonic() + 30
    while job["state"] == "executando":
        assert time.monotonic() < deadline
        time.sleep(0.02)
        job = client.get(f"/api/features/materialize/{job['job_id']}").json()
    assert job["state"] == "cancelado" and "cancelado" in job["error"]["message"]


def test_robot_battery_contract_and_files_follow_the_cli(env, tmp_path, capsys):
    """Robôs: bateria de segurança (`mt5x robots battery`, sem --deep), contrato MQL5 (`robots validate`) e os arquivos
    do robô (o "Abrir a pasta" do Tk), sobre a biblioteca de teste do repositório."""
    from mt5_extracao.robots import backtest, catalog
    library = Path(__file__).parent / "robots_library"
    config_path = tmp_path / "config.ini"
    config_path.write_text(config_path.read_text() + f"[ROBOTS]\nlibrary_dirs = {library}\n")
    client, ctx = env()
    config = ["--config", str(config_path)]
    robot = catalog.get_robot(catalog.load_catalog(ctx.config, ctx.db), "python:donchian")
    backtest.run_python(ctx.db, None, robot, "X", "M5")
    shown = client.post("/api/robots/python:donchian/battery", json={}).json()["battery"]
    expected = _cli_json(capsys, *config, "robots", "battery", "python:donchian")["data"]["battery"]
    volatile = ("check_id", "created_at")
    assert {k: v for k, v in shown.items() if k not in volatile} == {k: v for k, v in expected.items() if k not in volatile}
    assert shown["symbol"] == "X" and shown["items"] and shown["approved"] is False
    detail = client.get("/api/robots/python:donchian").json()
    assert {c["check_id"] for c in detail["checks"][:2]} == {shown["check_id"], expected["check_id"]}
    refused = client.post("/api/robots/python:donchian/battery", json={"symbol": "NADA"})
    assert refused.status_code == 400 and "Testados: X" in refused.json()["message"]
    assert client.post("/api/robots/python:donchian/battery", json={"preset": "nao_existe"}).status_code == 404
    # Contrato MQL5 e arquivos do robô.
    contract = client.get("/api/robots/mql5:demoguard/contract").json()
    assert contract == _cli_json(capsys, *config, "robots", "validate", "mql5:demoguard")["data"]
    assert client.get("/api/robots/python:donchian/contract").status_code == 400
    files = client.get("/api/robots/mql5:demoguard/files").json()
    demo = catalog.get_robot(catalog.load_catalog(ctx.config, ctx.db), "mql5:demoguard")
    assert [f["path"] for f in files["files"]] == [str(f) for f in demo.files]
    assert {f["kind"] for f in files["files"]} == {"fonte", "include", "preset"} and all(f["exists"] for f in files["files"])
    assert files["folder"] == str(Path(demo.path).parent)
    assert client.get("/api/robots/python:donchian/files").json() == {"robot": "python:donchian", "path": robot.path,
                                                                      "folder": None, "files": []}
    assert client.get("/api/robots/mql5:nao_existe/files").status_code == 404


def test_resources_limits_automation_cycle_and_folders_follow_the_tk_and_cli(env, tmp_path, capsys):
    """Configurações › Recursos: "Salvar limites" e "Salvar" da Automação gravam em [RESOURCES] os mesmos valores do Tk
    (resources.policy), no arquivo real mesmo com o config.ini por link; "Rodar um ciclo agora" avalia os alertas como
    `mt5x resources auto`; as pastas do arquivo e das cópias são listadas."""
    import configparser
    from mt5_extracao.resources import policy
    link = tmp_path / "config.ini"
    real = tmp_path / "real.ini"
    real.write_text(link.read_text())
    link.unlink()
    link.symlink_to(real)
    client, ctx = env()
    config = ["--config", str(link)]
    before = client.get("/api/resources/settings").json()
    assert before["automation"]["auto_enabled"] is False and before["limits"]["block_db_gb"] == "0"
    assert [f["key"] for f in before["flags"]] == [k for k, _, _ in policy.AUTO_FLAGS]
    saved = client.post("/api/resources/limits", json={"block_disk_free_pct": "5", "block_db_gb": "0,5",
                                                       "retention_overrides": "X:30, Y:0"})
    assert saved.status_code == 200, saved.text
    assert link.is_symlink() and saved.json()["saved"] == "real.ini"
    stored = configparser.ConfigParser(interpolation=None)
    stored.read(real)
    assert dict(stored["RESOURCES"]) == policy.limits_values("5", "0,5", "X:30, Y:0") == \
        {"block_disk_free_pct": "5", "block_db_gb": "0.5", "retention_overrides": "X:30, Y:0"}
    assert stored["DATABASE"]["type"] == "sqlite"                         # o resto do arquivo fica como estava
    wrong = client.post("/api/resources/limits", json={"block_disk_free_pct": "120", "block_db_gb": "0"})
    assert wrong.status_code == 400 and "entre 0 e 99" in wrong.json()["message"]
    numbers = {**before["automation"]["numbers"], "monitor_interval_minutes": "15", "logs_keep_days": "7"}
    form = {"flags": {"auto_enabled": False, "auto_vacuum": True}, "rules": ["vazia", "obsoleta"],
            "archive_format": "sqlite", "numbers": numbers}
    assert client.post("/api/resources/automation", json=form).status_code == 200
    stored.read(real)
    expected = policy.automation_values(form["flags"], form["rules"], "sqlite", numbers)
    assert {k: stored["RESOURCES"][k] for k in expected} == expected and expected["auto_archive_rules"] == "obsoleta,vazia"
    after = client.get("/api/resources/settings").json()
    assert after["automation"]["auto_vacuum"] is True and after["automation"]["numbers"]["monitor_interval_minutes"] == "15"
    bad = client.post("/api/resources/automation", json={**form, "numbers": {**numbers, "monitor_interval_minutes": "1"}})
    assert bad.status_code == 400 and "Intervalo entre ciclos" in bad.json()["message"]
    assert client.post("/api/resources/automation", json={**form, "archive_format": "zip"}).status_code == 400
    # Ciclo com a automação desligada: só mede e avalia os alertas, como `mt5x resources auto`.
    cycle = client.post("/api/resources/cycle").json()
    cli_cycle = _cli_json(capsys, *config, "resources", "auto")["data"]
    assert cycle["alerts"] == cli_cycle["alerts"] and cycle["actions"] == cli_cycle["actions"] == []
    assert cycle["automation"]["enabled"] is False
    # Pastas do arquivo e das cópias (ao lado da base SQLite).
    folders = client.get("/api/resources/folders").json()
    assert folders["arquivo"]["path"] == str(tmp_path / "arquivo") and folders["copias"]["path"] == str(tmp_path / "copias")
    assert client.post("/api/resources/backup", json={"confirm": True}).json()["ok"]
    copies = client.get("/api/resources/folders").json()["copias"]
    assert copies["exists"] and [f["name"].endswith(".db") for f in copies["files"]] == [True]


def test_lab_queries_and_study_matrices_match_the_cli(env, tmp_path, capsys):
    """Laboratório › Consultas da base: `mt5x laboratory catalog|inventory|sources|derived|runs|compare-runs|
    preset-assets` e `matrix|target` de um estudo salvo, com o mesmo `data` da CLI."""
    from types import SimpleNamespace
    from mt5_extracao import robots
    from mt5_extracao.analytics import resampling
    from mt5_extracao.robots import backtest
    client, ctx = env()
    config = ["--config", str(tmp_path / "config.ini")]
    cli = lambda *args: {k: v for k, v in _cli_json(capsys, *config, "laboratory", *args)["data"].items()}
    ctx.db.save_ohlcv_data("F", timeframes.parse("M1").label, _bars(3000, "1min"))
    resampling.resample_symbol(ctx.db, "F", ["M7", "M9"], symbol_info=SimpleNamespace(name="F"))
    assert client.get("/api/lab/catalog").json() == cli("catalog")
    page = client.get("/api/lab/inventory", params={"page_size": 5}).json()
    assert page == cli("inventory", "--page-size", "5") and len(page["items"]) == 5 and page["next_cursor"]
    nxt = client.get("/api/lab/inventory", params={"page_size": 5, "cursor": page["next_cursor"]}).json()
    assert nxt == cli("inventory", "--page-size", "5", "--cursor", page["next_cursor"])
    assert client.get("/api/lab/inventory", params={"family": "momentum"}).json() == cli("inventory", "--family", "momentum")
    assert client.get("/api/lab/sources").json() == cli("sources")
    assert client.get("/api/lab/derived").json() == cli("derived")
    assert client.get("/api/lab/derived", params={"symbol": "F", "tf": "M7", "head": 3}).json() == \
        cli("derived", "--symbol", "F", "--tf", "M7", "--head", "3")
    as_of = "2025-02-01T00:00:00Z"
    synced = client.get("/api/lab/derived", params={"symbol": "F", "tf": ["M7", "M9"], "relations": True, "as_of": as_of}).json()
    assert synced == cli("derived", "--symbol", "F", "--tf", "M7", "--tf", "M9", "--relations", "--as-of", as_of)
    assert synced["kind"] == "stored_exact_day_comparison"
    assert client.get("/api/lab/derived", params={"tf": "M7"}).status_code == 400
    # Execuções gravadas, comparação e preset × ativos.
    robot = next(r for r in robots.load_catalog(None, ctx.db) if r.key == "python:donchian")
    runs = [backtest.run_python(ctx.db, None, robot, symbol, "M5")["run_id"] for symbol in ("X", "Y")]
    listed = client.get("/api/lab/runs", params={"limit": 5}).json()
    assert listed == cli("runs", "--limit", "5") and {r["run_id"] for r in listed["runs"]} == set(runs)
    compared = client.get("/api/lab/compare-runs", params={"run": runs, "mode": "same_preset"}).json()
    assert compared == cli("compare-runs", "--run", runs[0], "--run", runs[1], "--mode", "same_preset")
    html = client.get("/api/lab/compare-runs.html", params={"run": runs, "mode": "same_preset"})
    out = tmp_path / "comparacao.html"
    cli("compare-runs", "--run", runs[0], "--run", runs[1], "--mode", "same_preset", "--html", str(out))
    assert html.status_code == 200 and html.content == out.read_bytes()
    assert client.get("/api/lab/compare-runs", params={"run": runs[:1], "mode": "same_preset"}).status_code == 400
    assert client.get("/api/lab/preset-assets", params={"robot": "python:donchian"}).json() == \
        cli("preset-assets", "--robot", "python:donchian")
    # Matrizes do estudo salvo, iguais às da CLI sobre o mesmo relatório.
    job = _compute(client)
    saved = client.post("/api/studies", json={"job_id": job["job_id"], "title": "Matrizes"}).json()
    analysis = tmp_path / "analise.json"
    analysis.write_text(studies.load(ctx.db.engine, saved["study_id"])["row"]["report_json"], encoding="utf-8")
    assert client.get(f"/api/studies/{saved['study_id']}/matrix", params={"lag": 1}).json() == \
        cli("matrix", "--analysis", str(analysis), "--lag", "1")
    assert client.get(f"/api/studies/{saved['study_id']}/target", params={"horizon": 3}).json() == \
        cli("target", "--analysis", str(analysis), "--horizon", "3")
    assert client.get(f"/api/studies/{saved['study_id']}/matrix", params={"lag": 2}).status_code == 400


def test_parallel_preset_catalog_respects_db_and_config_without_retaining_connection(monkeypatch):
    import configparser
    import gc
    import threading
    import weakref
    from concurrent.futures import ThreadPoolExecutor
    from mt5_extracao.api import presets
    from mt5_extracao.robots import catalog

    class Local:
        pass

    calls = []

    def lookup(config, db, *, summary_runs):
        calls.append(config.getfloat("STRATEGY", "risk_per_trade"))
        return [len(calls)]

    monkeypatch.setattr(catalog, "load_catalog", lookup)
    monkeypatch.setattr(presets, "_CATALOG", {"key": None, "robots": [], "at": 0})
    db = Local()
    reference = weakref.ref(db)
    config = configparser.ConfigParser()
    config.read_dict({"STRATEGY": {"risk_per_trade": "0.01"}})
    barrier = threading.Barrier(2)

    def load():
        barrier.wait()
        return presets._catalog(config, db)

    with ThreadPoolExecutor(max_workers=2) as pool:
        jobs = [pool.submit(load) for _ in range(2)]
        assert [j.result() for j in jobs] == [[1], [1]]
    config["STRATEGY"]["risk_per_trade"] = "0.02"
    assert presets._catalog(config, db) == [2]
    del db
    gc.collect()
    assert reference() is None
    assert presets._catalog(config, Local()) == [3]
    assert calls == [0.01, 0.02, 0.02]


def test_review_individual_short_series_and_local_quality_are_read_only(env):
    from sqlalchemy import inspect
    client,ctx=env()
    assert ctx.db.save_ohlcv_data("QA135","15 minutos",_bars(135,"15min"))
    tables_before=set(inspect(ctx.db.engine).get_table_names())
    params={"symbol":"QA135","timeframe":"M15","strategy":"ema_atr","params_json":"{}"}
    review=client.get("/api/backtests/strategy-review",params=params)
    assert review.status_code==200,review.text
    data=review.json()
    assert data["coverage"]["rows"]==135
    assert data["warmup"]["indicator_minimum"]==200 and data["quality"]["eligible_rows"]==135
    assert any("200" in line for line in data["limitations"])
    table=data["coverage"]["table"]
    local=client.get("/api/data/local-quality",params={"table":table})
    assert local.status_code==200,local.text
    assert local.json()["sample_complete"] and local.json()["checked"]==135 and local.json()["structural_ok"]
    assert not local.json()["session_coverage_verified"]
    assert not ctx.db.quality_reports(table)
    assert set(inspect(ctx.db.engine).get_table_names())==tables_before
    proof={k:data["coverage"][k] for k in ("rows","start","end")}
    body={"strategy":"ema_atr","symbol":"QA135","timeframe":"M15","coverage_review":proof}
    actual=client.post("/api/backtests/strategy",json=body)
    assert actual.status_code==200,actual.text
    r=actual.json()
    assert r["bars"]==135 and r["metrics"]["trades"]==0
    assert any("135 barras" in line and "200" in line for line in r["view"]["notes"])
    assert ctx.db.save_ohlcv_data("QA135","15 minutos",_bars(136,"15min"))
    stale=client.post("/api/backtests/strategy",json=body)
    assert stale.status_code==400 and "diverge da cobertura revisada" in stale.json()["message"]


def test_review_scope_uses_saved_quality_and_refuses_changed_inventory(env):
    from mt5_extracao import data_quality
    client, ctx = env()
    body = {"robots": ["python:ema_atr"], "symbols": ["X", "Y"], "timeframes": ["M5", "M15"]}
    response = client.post("/api/backtests/review", json=body)
    assert response.status_code == 200, response.text
    data = response.json()
    missing = [item for item in data["matrix"] if not item["coverage"]]
    assert len(data["matrix"]) == 4 and len(missing) == 1
    assert (missing[0]["symbol"], missing[0]["target"]) == ("Y", "M15")
    assert data["request"]["symbols"] == ["X", "Y"]
    first = data["matrix"][0]["coverage"]
    assert first["rows"] == 800 and data["quality"][first["key"]] is None
    bars = _bars(80).drop(index=5)
    report = data_quality.check_quality(bars, bar_minutes=5, session_start="00:00", session_end="23:59")
    ctx.db.record_block(first["key"], bars.time.min(), bars.time.max(), len(bars), "ok", "qa", quality=report)
    row = next(r for r in client.get("/api/data/base?fresh=true").json()["rows"] if r["key"] == first["key"])
    assert row["quality"] == {"blocks": 1, "problems": 1, "gaps": 1, "unreadable": 0}
    assert client.post("/api/backtests/review", json={**body, "date_from": "2026-02-01",
                                                     "date_to": "2026-01-01"}).status_code == 400
    ctx.db.save_ohlcv_data("X", "5 minutos", _bars(801))
    assert client.post("/api/backtests/batches", json={**body, "matrix": data["matrix"]}).status_code == 409
    assert client.post("/api/data/battery", json={"series": [first["key"]], "robots": body["robots"],
                                                  "coverage": [first]}).status_code == 409
    assert client.post("/api/backtests/review", json=body).json()["matrix"][0]["coverage"]["rows"] == 801
