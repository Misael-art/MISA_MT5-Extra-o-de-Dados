"""O catálogo usa o índice e a ficha pede somente os resultados visíveis."""
from contextlib import contextmanager

import pytest
from sqlalchemy import event, text

from mt5_extracao.api import robots_view
from mt5_extracao.robots import catalog, store
from tests.test_mt5_plus_studies import env
from tests.test_robots_matrix import run


KEY = "python:ema_atr"


@contextmanager
def queries(db):
    seen = []

    def record(conn, cursor, sql, params, context, many):
        sql = " ".join(sql.lower().split())
        if sql.startswith("select") and " from _robot_runs" in sql:
            seen.append((sql, params))

    event.listen(db.engine, "before_cursor_execute", record)
    try:
        yield seen
    finally:
        event.remove(db.engine, "before_cursor_execute", record)


def populate(db):
    robot = catalog.get_robot(catalog.python_robots(), KEY)
    source = next(iter(catalog.HIDDEN_RUN_SOURCES))
    run(db, robot, "A", "M5", 100, source=source, when="2026-01-04")
    for n in range(22):
        run(db, robot, "A", "M5", n, source="backtest")
    last = run(db, robot, "B", "M5", 10, source="backtest", trades=1, when="2026-01-03 08:00:00",
               backtest_scope=dict(forward_protocol="protocol-04", batch_id="selection-only"))
    store.save_check(db, dict(check_id="old", run_id=last["run_id"], robot_key=KEY, items=[], approved=True,
                              allows_real=True, created_at="2026-01-04 01:00:00"))
    with db.engine.begin() as conn:
        # O livro só contém um ganho. O PF escalar antigo não prova aprovação.
        conn.execute(text("UPDATE _robot_runs SET trades_json=:t, equity_json=:e WHERE run_id=:r"),
                     {"r": last["run_id"], "t": '[["2025-01-01 10:00:00",10,0.1]]',
                      "e": '[["2025-01-01 10:00:00",10010]]'})
    return last["run_id"]


def assert_lightweight(seen):
    assert seen
    assert all(all(c not in sql for c in store._VALUATION_COLUMNS) and "select *" not in sql for sql, _ in seen)


def check_selection(db, config):
    last = populate(db)
    reference = catalog.get_robot(catalog.load_catalog(config, db), KEY)
    with queries(db) as seen:
        robot = catalog.get_robot(catalog.overview(config, db), KEY)
        assert [r["run_id"] for r in robot.runs] == [r["run_id"] for r in reference.runs]
        assert robot.stage == reference.stage
        assert robot.checks == reference.checks == store.load_checks(db)
        assert not robot.checks[0]["approved"] and robot.checks[0]["approved_recorded"]
        assert robot.checks[0]["items"][-1]["id"] == "profit_factor_contract"
        assert all("metrics" not in r for r in robot.runs)
        assert all("equity_json" not in sql for sql, _ in seen)
        assert all("run_id in (" in sql for sql, _ in seen if "trades_json" in sql)
        detail = robots_view.detail(config, db, KEY)
    assert_lightweight(seen)
    charts = [params for sql, params in seen if "equity_json" in sql]
    assert len(charts) == 1 and len(charts[0]) == 21  # 20 identificadores e a chave do robô
    assert detail["run_count"] == 23
    assert [r["run_id"] for r in detail["runs"]] == [r["run_id"] for r in reference.runs[:20]]
    latest = detail["runs"][0]
    assert latest["run_id"] == last
    assert latest["metrics"]["profit_factor"] is None
    assert latest["equity"] == reference.runs[0]["equity"] == [["2025-01-01 10:00:00", 10010]]
    assert "trades" not in latest and "account_balance" not in latest
    assert latest["batch_id"] is None
    assert "Estudo cronológico · protocolo protocol-04" in latest["notes"]
    assert len(store.run_headers(db, KEY)) == 24
    assert store.run_index(db, robot_key=KEY, offset=10, limit=10) == store.run_headers(db, KEY)[10:20]
    with pytest.raises(ValueError, match="alterado"):
        store.load_run_summaries(db, run_id=last, with_chart=True, with_trades=True)


def test_catalog_and_detail(env):
    _, ctx = env()
    check_selection(ctx.db, ctx.config)


def test_listing_routes_and_rebuilding_missing_books(env):
    from mt5_extracao.laboratory import preset_assets
    from mt5_extracao.resources import hygiene
    from mt5_extracao.trade_analytics import importers
    client, ctx = env()
    db = ctx.db
    populate(db)
    with queries(db) as seen:
        listed = client.get("/api/robots?fresh=true").json()
        assert next(r for r in listed["items"] if r["key"] == KEY)["runs"] == 23
        for url in ("/api/dossier/options", "/api/presets/robots", "/api/campaigns/robots", "/api/robots/"+KEY):
            assert client.get(url).status_code == 200
        assert preset_assets.compare(db, KEY)["unproven"]
        assert hygiene.build_context(db, 20).tested["B"] == 1
        assert importers.import_existing_runs(db) == {"runs": 23, "trades": 1, "skipped": 1}
        assert importers.import_existing_runs(db)["trades"] == 0
    assert_lightweight(seen)


def test_check_selects_single_run(env):
    from mt5_extracao.robots import battery
    _, ctx = env()
    db = ctx.db
    populate(db)
    robots = catalog.overview(ctx.config, db)
    selected = next(h for h in store.run_headers(db, KEY)
                    if h["symbol"] == "A" and h["source"] not in catalog.HIDDEN_RUN_SOURCES)
    with queries(db) as seen:
        check = battery.run_battery(db, ctx.config, catalog.get_robot(robots, KEY), robots, symbol="a")
    assert check.run_id == selected["run_id"]
    assert len([sql for sql, _ in seen if "account_balance_json" in sql]) == 1
    assert all("run_id =" in sql for sql, _ in seen if "account_balance_json" in sql)


def test_only_a_preset_receipt_offers_revision_comparison():
    plan = dict(batch_id="revision", start="2025-01-01", end="2025-06-30")
    for identity in (None, {}, {"id": "p"}):
        metrics = dict(backtest_scope=dict(plan, preset_identity=identity))
        assert robots_view._run_view(dict(metrics=metrics))["batch_id"] is None
    identity = dict(id="p", content_hash="h", revision=2)
    metrics = dict(backtest_scope=dict(plan, preset_identity=identity))
    shown = robots_view._run_view(dict(metrics=metrics))
    assert shown["batch_id"] == "revision"
    assert any("Preset p · revisão 2" in s for s in shown["notes"])
