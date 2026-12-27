"""A mesma consulta histórica no PostgreSQL do projeto."""
from tests.plus_postgres import env, plus_pg  # noqa: F401
from tests.test_plus_archive import ARCHIVE, PASS, historical


def test_conciliation_and_pending_archive_pg(plus_pg, tmp_path, monkeypatch):
    client, ctx = plus_pg()
    matrix, _ = historical(ctx.db, tmp_path, monkeypatch)
    report = client.get(ARCHIVE + "matrices/" + matrix + "/pending")
    assert report.status_code == 200, report.text
    assert report.json()["total"] == 4 and not report.json()["resume_allowed"]
    detail = client.get(ARCHIVE + "passes/" + PASS + "?positions=true")
    assert detail.status_code == 200, detail.text
    body = detail.json()
    assert body["delta"] == sum(row["delta"] for row in body["positions"]) == -1200
    assert body["journal_verified"] and body["separated"] and not body["activation_authorized"]
