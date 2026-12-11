"""MT5 Plus: Relações salvas leem o mesmo recibo de relation-list e relation-result.

A base é sintética. A API devolve o envelope de sdk.query_saved_relations e o DTO de
sdk.load_feature_relation. Nada nesta consulta recalcula o par, abre backtest ou grava fato.
"""
import json
from pathlib import Path

import pytest
from sqlalchemy import inspect

pytest.importorskip("fastapi")
from fastapi.testclient import TestClient  # noqa: E402

from mt5_extracao import sdk  # noqa: E402
from mt5_extracao.api import session as session_mod  # noqa: E402
from mt5_extracao.api.context import ApiContext  # noqa: E402
from mt5_extracao.api.server import create_app  # noqa: E402
from mt5_extracao.api.terminal import TerminalGateway  # noqa: E402
from mt5_extracao.database_manager import DatabaseManager  # noqa: E402
from tests.test_saved_relation_queries import seed_saved_relations  # noqa: E402

PORT = 18767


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


@pytest.fixture
def saved(tmp_path):
    path = tmp_path / "relacoes.sqlite"
    db = DatabaseManager(db_path=str(path), broker_utc_offset=0)
    try:
        seed_saved_relations(db)
    finally:
        db.close()
    config = tmp_path / "config.ini"
    config.write_text("[DATABASE]\ntype = sqlite\npath = %s\n[APP]\nbroker_utc_offset = 0\n"
                      "[BRIDGE]\nenabled = false\n[MT5]\npath = \n" % path)
    return path, config


def test_empty_base_stays_without_schema_and_explains_the_absence(tmp_path):
    path = tmp_path / "vazia.sqlite"
    db = DatabaseManager(db_path=str(path))
    try:
        before = set(inspect(db.engine).get_table_names())
    finally:
        db.close()
    config = tmp_path / "config.ini"
    config.write_text("[DATABASE]\ntype = sqlite\npath = %s\n[APP]\nbroker_utc_offset = 0\n"
                      "[BRIDGE]\nenabled = false\n[MT5]\npath = \n" % path)
    listed = _client(config).get("/api/lab/saved-relations").json()
    assert listed["status"] == "ok" and listed["items"] == [] and listed["matched"] == 0
    assert listed["reasons"]
    db = DatabaseManager(db_path=str(path))
    try:
        assert set(inspect(db.engine).get_table_names()) == before
    finally:
        db.close()
    missing = _client(config).get("/api/lab/saved-relations/" + ("ab" * 32))
    assert missing.status_code == 400 and "não persistida" in missing.json()["message"]


def test_saved_relations_match_the_cli_across_pages_identity_and_reopen(saved, capsys, monkeypatch):
    path, config = saved
    client = _client(config)
    arguments = ["--config", str(config), "analytics", "features"]

    def listed(**params):
        response = client.get("/api/lab/saved-relations", params=params)
        assert response.status_code == 200, response.text
        return response.json()

    def cli_query(*extra):
        return _cli_json(capsys, *arguments, "relation-list", *extra)["data"]["query"]

    monkeypatch.setattr(sdk, "persist_feature_relation", lambda *args, **kwargs: pytest.fail("a consulta não grava relação"))
    page = listed(page_size=1)
    assert page == cli_query("--page-size", "1")
    assert page["status"] == "ok" and page["matched"] == 3 and len(page["items"]) == 1
    seen = []
    cursor = None
    while True:
        current = listed(page_size=1, **({"cursor": cursor} if cursor else {}))
        assert current == cli_query("--page-size", "1", *(("--cursor", cursor) if cursor else ()))
        seen.extend(item["analysis_id"] for item in current["items"])
        cursor = current["page"]["next_cursor"]
        if not cursor:
            break
    assert len(seen) == len(set(seen)) == 3
    whole = listed(page_size=25)
    assert whole == cli_query("--page-size", "25")
    assert {item["analysis_id"] for item in whole["items"]} == set(seen)

    exact = listed(symbol="QA", tf="M1", page_size=25)
    assert exact == cli_query("--symbol", "QA", "--tf", "M1", "--page-size", "25") and exact["matched"] == 3
    assert listed(symbol="qa", page_size=25)["matched"] == 0
    mismatch = listed(symbol="OTHER", tf="M1", page_size=1, cursor=page["page"]["next_cursor"])
    assert mismatch["status"] == "error" and mismatch["items"] == [] and mismatch["errors"][0]["code"] == "CURSOR_MISMATCH"
    bad = listed(analysis_id="nao-e-hex", page_size=25)
    assert bad["status"] == "error" and bad["items"] == [] and bad["errors"][0]["code"] == "BAD_RELATION_ID"
    refused = listed(page_size=0)
    assert refused["status"] == "error" and refused["errors"][0]["code"] == "BAD_PAGE_SIZE"

    chosen = whole["items"][0]["analysis_id"]
    focused = listed(analysis_id=chosen, page_size=25)
    assert focused == cli_query("--analysis-id", chosen, "--page-size", "25")
    assert [item["analysis_id"] for item in focused["items"]] == [chosen]
    first = client.get(f"/api/lab/saved-relations/{chosen}").json()
    again = client.get(f"/api/lab/saved-relations/{chosen}").json()
    cli_detail = _cli_json(capsys, *arguments, "relation-result", "--analysis-id", chosen)["data"]["relation"]
    assert first == again == cli_detail
    assert first["provenance"]["analysis_id"] == chosen
    assert first["provenance"]["lineage_manifests"] and first["scope"]["symbol"]
    unknown = client.get("/api/lab/saved-relations/" + "cd" * 32)
    assert unknown.status_code == 400 and "não persistida" in unknown.json()["message"]
    short = client.get("/api/lab/saved-relations/curto")
    assert short.status_code == 400 and short.json()["state"] == "recusado_pelo_laboratorio"
