"""MT5 Plus: séries congeladas no corte usam o mesmo objeto de stored-observations.

A base é sintética. A resposta da API é o ``data.observations`` da CLI. A consulta não
grava fato, não congela de novo e não envia ordem.
"""
import json
from pathlib import Path

import pytest
from sqlalchemy import inspect

pytest.importorskip("fastapi")
from fastapi.testclient import TestClient  # noqa: E402

from mt5_extracao import sdk  # noqa: E402
from mt5_extracao.analytics import feature_store, features  # noqa: E402
from mt5_extracao.api import session as session_mod  # noqa: E402
from mt5_extracao.api.context import ApiContext  # noqa: E402
from mt5_extracao.api.server import create_app  # noqa: E402
from mt5_extracao.api.terminal import TerminalGateway  # noqa: E402
from mt5_extracao.database_manager import DatabaseManager  # noqa: E402
from tests.test_mentions_contract import contract, records, register  # noqa: E402

PORT = 18768
CUT = "2025-01-01T11:00:00Z"
EARLY = "2025-01-01T10:10:00Z"


def _cli_json(capsys, *argv):
    from mt5_extracao import cli
    capsys.readouterr()
    cli.main(["--json", *argv])
    return json.loads(capsys.readouterr().out)


def _client(config_path):
    gateway = TerminalGateway(str(config_path), provider=lambda: None, cache_seconds=0)
    ctx = ApiContext(str(config_path), gateway=gateway, log_dir=Path(config_path).parent)
    guard = session_mod.SessionGuard(key="chave", port=PORT)
    app = session_mod.GuardMiddleware(create_app(ctx, guard), guard,
                                      session_mod.content_security_policy(guard.origins()))
    client = TestClient(app, base_url=f"http://127.0.0.1:{PORT}")
    client.headers[session_mod.KEY_HEADER] = guard.key
    return client


def _config(tmp_path, path):
    config = tmp_path / "config.ini"
    config.write_text("[DATABASE]\ntype = sqlite\npath = %s\n[APP]\nbroker_utc_offset = 0\n"
                      "[BRIDGE]\nenabled = false\n[MT5]\npath = \n" % path)
    return config


def _seed(db, end="2025-01-01T10:05Z"):
    descriptor = contract(db)
    register(db, descriptor)
    windows = [
        dict(start="2025-01-01T10:00Z", end="2025-01-01T10:01Z", quantity=1, positive=0, negative=0, population_revision="a"),
        dict(start="2025-01-01T10:01Z", end="2025-01-01T10:02Z", quantity=0, positive=0, negative=0, population_revision="z"),
        dict(start="2025-01-01T10:02Z", end="2025-01-01T10:03Z", quantity=3, positive=1, negative=1, population_revision="b"),
        dict(start="2025-01-01T10:04Z", end="2025-01-01T10:05Z", quantity=None, positive=None, negative=None,
             coverage="unavailable", classification="unavailable", classified_at=None, reason="fonte ausente",
             population_revision="u"),
    ]
    for spec in windows:
        rows = records(descriptor, **spec)
        for row in rows:
            row["metadata"]["synthetic_fixture"] = True
        feature_store.save_values(db, rows)
    features.register(db, "qa.estado", "Estado QA", "1", unit="state", value_type="CATEGORY")
    feature_store.save_values(db, [{
        "symbol": "QA", "timeframe": "M1", "feature_id": "qa.estado", "algorithm_version": "1",
        "observation_time": "2025-01-01T10:02Z", "available_at": "2025-01-01T10:20Z",
        "observed_at": "2025-01-01T10:20Z", "value": "tendência", "metadata": {"synthetic_fixture": True},
    }, {
        "symbol": "QA", "timeframe": "M1", "feature_id": "qa.estado", "algorithm_version": "1",
        "observation_time": "2025-01-01T10:03Z", "available_at": "2025-01-01T10:20Z",
        "observed_at": "2025-01-01T10:20Z", "value": None, "quality": "INVALIDATED",
        "metadata": {"synthetic_fixture": True},
    }])
    return sdk.capture_feature_snapshot(
        db, symbol="QA", timeframe="M1", start="2025-01-01T10:00Z", end=end,
        stored_features=[(item["feature_id"], descriptor["algorithm_version"]) for item in descriptor["definitions"]]
        + [("qa.estado", "1")])


def _quantity(report):
    return next(item for item in report["channels"] if item["feature_id"] == "mentions.quantity")


def test_empty_base_refuses_a_missing_snapshot_without_creating_schema(tmp_path):
    path = tmp_path / "vazia.sqlite"
    db = DatabaseManager(db_path=str(path))
    try:
        before = set(inspect(db.engine).get_table_names())
    finally:
        db.close()
    client = _client(_config(tmp_path, path))
    missing = client.get("/api/features/stored-observations", params={
        "manifest": "ab" * 32, "as_of": CUT, "mean_period": 3})
    assert missing.status_code == 400
    body = missing.json()
    assert body["ok"] is False and body["state"] == "recusado_pelas_caracteristicas"
    assert "indisponível" in body["message"]
    db = DatabaseManager(db_path=str(path))
    try:
        assert set(inspect(db.engine).get_table_names()) == before
    finally:
        db.close()


def test_stored_observations_match_the_cli_and_keep_zero_gap_and_cutoff(tmp_path, capsys, monkeypatch):
    path = tmp_path / "observacoes.sqlite"
    db = DatabaseManager(db_path=str(path), broker_utc_offset=0)
    try:
        snap = _seed(db)
    finally:
        db.close()
    config = _config(tmp_path, path)
    client = _client(config)
    arguments = ["--config", str(config), "analytics", "features", "stored-observations", "--manifest", snap["manifest_id"]]
    monkeypatch.setattr(feature_store, "save_values", lambda *args, **kwargs: pytest.fail("a consulta não grava fato"))
    monkeypatch.setattr(sdk, "capture_feature_snapshot", lambda *args, **kwargs: pytest.fail("a consulta não congela de novo"))

    def read(**params):
        response = client.get("/api/features/stored-observations", params={"manifest": snap["manifest_id"], "as_of": CUT, **params})
        assert response.status_code == 200, response.text
        return response.json()["observations"]

    report = read()
    cli_report = _cli_json(capsys, *arguments, "--as-of", CUT)["data"]["observations"]
    assert report == cli_report
    assert report["manifest_id"] == snap["manifest_id"]
    assert report["as_of"].endswith("+00:00")
    assert report["temporal_basis"] == "publication_windows_seen_retrospectively_at_explicit_cut"
    quantity = _quantity(report)
    assert quantity["values"] == [1.0, 0.0, 3.0, None, None]
    assert quantity["qualities"] == ["VALID", "VALID", "VALID", "NOT_AVAILABLE_AT_CUT", "UNAVAILABLE"]
    assert quantity["mean"][2] == pytest.approx((1 + 0 + 3) / 3)
    assert quantity["mean"][3] is None and quantity["mean_available_at"][3] is None
    assert quantity["revisions"][1] == 1 and quantity["revisions"][3] is None
    assert quantity["available_at"][1].startswith("2025-01-01T10:20:00")
    assert quantity["available_at"][3] is None and quantity["unit"] == "publication/window"
    assert quantity["algorithm_version"]
    category = next(item for item in report["channels"] if item["feature_id"] == "qa.estado")
    assert category["value_type"] == "CATEGORY"
    assert category["display_values"] == [None, None, "tendência", None, None]
    assert category["qualities"][3] == "INVALIDATED"
    assert category["mean"] == [None] * 5
    explicit = read(mean_period=3)
    assert explicit == _cli_json(capsys, *arguments, "--as-of", CUT, "--mean-period", "3")["data"]["observations"]
    single = read(mean_period=1)
    assert single == _cli_json(capsys, *arguments, "--as-of", CUT, "--mean-period", "1")["data"]["observations"]
    assert _quantity(single)["mean"] == [1.0, 0.0, 3.0, None, None]

    hidden = read(as_of=EARLY)
    assert hidden == _cli_json(capsys, *arguments, "--as-of", EARLY)["data"]["observations"]
    early = _quantity(hidden)
    assert early["values"][1] is None and early["qualities"][1] == "NOT_AVAILABLE_AT_CUT"
    assert 0.0 not in early["values"]

    for params, fragment in (
        ({"manifest": "ab" * 32, "as_of": CUT}, "indisponível"),
        ({"manifest": snap["manifest_id"], "as_of": "2025-01-01"}, "fuso"),
        ({"manifest": snap["manifest_id"], "as_of": "ontem"}, "válida"),
        ({"manifest": snap["manifest_id"], "as_of": "2099-01-01T00:00:00Z"}, "já ter ocorrido"),
        ({"manifest": snap["manifest_id"], "as_of": CUT, "mean_period": 0}, "Período da média"),
        ({"manifest": snap["manifest_id"], "as_of": CUT, "mean_period": 501}, "Período da média"),
    ):
        refused = client.get("/api/features/stored-observations", params=params)
        assert refused.status_code == 400, params
        body = refused.json()
        assert body["state"] == "recusado_pelas_caracteristicas" and fragment in body["message"]
    blank = client.get("/api/features/stored-observations", params={"as_of": CUT})
    assert blank.status_code == 400 and blank.json()["state"] == "parametro_invalido"
