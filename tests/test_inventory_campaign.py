import configparser

from mt5_extracao.analytics import datasets
from mt5_extracao.robots import budget, campaign, catalog, runner, store
from tests.market_data import trend
from tests.test_batch_budget import local
from tests.test_robots_batch import env


def test_preview_freezes_data_and_explains_incompatible_combinations(env):
    expert = env.robots("alfa")[0]
    strategy = next(robot for robot in catalog.python_robots() if robot.key == "python:ema_atr")
    robots = [expert, strategy]
    assert env.db.save_ohlcv_data("EURUSD", "1 minuto", trend(60, freq="min", start="2026-11-25"))
    pairs = [
        (expert, {"symbol": "EURUSD", "timeframe": "M10", "aggregate_from": "M1"}),
        (expert, {"symbol": "EURUSD", "timeframe": "M7", "aggregate_from": "M1"}),
        (strategy, {"symbol": "EURUSD", "timeframe": "M10", "aggregate_from": "M1"}),
        (strategy, {"symbol": "EURUSD", "timeframe": "D1", "aggregate_from": "M1"}),
    ]
    batch_id = campaign.prepare(env.db, env.config, pairs)
    rows = campaign.review(env.db, env.config, batch_id, robots, None, offline=True)["rows"]
    assert [row["state"] for row in rows] == ["Bloqueado"] * 4
    assert "offline" in rows[0]["reason"]
    assert "não possui período nativo" in rows[1]["reason"]
    assert "6 no período" in rows[2]["reason"]
    assert "Sem janelas completas" in rows[3]["reason"]
    snapshot = datasets.load(env.db, rows[0]["local_data_manifest_id"])
    assert len(snapshot.bars) == 6 and snapshot.manifest["derivation"]["aggregation"]["source_timeframe"] == "M1"
    saved = budget.checkpoint(env.db, batch_id)
    assert saved["status"] == "pending" and not saved["jobs"] and not store.load_runs(env.db)
    assert [item["batch_id"] for item in campaign.recent(env.db)] == [batch_id]


def test_resume_reopens_checkpoint_and_reuses_completed_run_and_pending_revision(local):
    db, robot = local
    config = configparser.ConfigParser()
    assert db.save_ohlcv_data("QB", "1 hora", trend(350, freq="h"))
    pairs = [(robot, {"symbol": symbol, "timeframe": "H1"}) for symbol in ("QA", "QB")]
    batch_id = campaign.prepare(db, config, pairs)
    rows = campaign.review(db, config, batch_id, [robot], None)["rows"]
    assert [row["state"] for row in rows] == ["Elegível", "Elegível"]
    frozen = rows[1]["data_manifest_id"]

    def stop_after_first_result(event):
        if event["kind"] == runner.DONE:
            first.cancel()

    first = campaign.executor(db, config, batch_id, rows, [robot], lambda: None,
                              offline=True, on_event=stop_after_first_result)
    first.start()
    assert first.join(20)
    results = store.load_runs(db)
    assert len(results) == 1 and results[0]["symbol"] == "QA"
    completed_id = results[0]["run_id"]
    changed = db.load_ohlcv("QB", "1 hora")
    changed.loc[0, "close"] += .001
    assert db.save_ohlcv_data("QB", "1 hora", changed)
    assert datasets.capture(db, "QB", "H1").manifest_id != frozen
    db.close()
    from mt5_extracao.database_manager import DatabaseManager
    reopened = DatabaseManager(db_path=db.db_path)
    rows = campaign.review(reopened, config, batch_id, [robot], None)["rows"]
    assert [row["state"] for row in rows] == ["Concluído", "Pendente"]
    events = []
    second = campaign.executor(reopened, config, batch_id, rows, [robot], lambda: None,
                               offline=True, on_event=events.append).start()
    assert second.join(20) and not second.error
    assert [event["job"].symbol for event in events if event["kind"] == runner.STARTED] == ["QB"]
    results = {row["symbol"]: row for row in store.load_runs(reopened)}
    assert results["QA"]["run_id"] == completed_id and results["QB"]["data_manifest_id"] == frozen
    assert [row["state"] for row in campaign.review(reopened, config, batch_id, [robot], None)["rows"]] == [
        "Concluído", "Concluído"]
    reopened.close()


def test_offline_defers_expert_until_native_environment_is_available(env, monkeypatch, tmp_path):
    from mt5_extracao.robots import mt5_tools, sessions

    expert = env.robots("alfa")[0]
    assert env.db.save_ohlcv_data("EURUSD", "1 minuto", trend(60, freq="min", start="2026-11-25"))
    pair = (expert, {"symbol": "EURUSD", "timeframe": "M10", "aggregate_from": "M1"})
    batch_id = campaign.prepare(env.db, env.config, [pair])
    offline = campaign.review(env.db, env.config, batch_id, [expert], None, offline=True)
    first = campaign.executor(env.db, env.config, batch_id, offline["rows"], [expert], lambda: None,
                              offline=True, on_event=None).start()
    assert first.join(20) and not first.error
    checkpoint = budget.checkpoint(env.db, batch_id)
    assert checkpoint["status"] == "interrupted" and not checkpoint["jobs"]

    account = {"login": 123, "server": "Demo", "demo": True}
    monkeypatch.setattr(mt5_tools, "common_files_dir", lambda config: tmp_path)

    class FakeSession:
        def __init__(self, db, config, robot, symbol, timeframe, *, native_options, start, end, **options):
            assert options["account"] == account
            self.db, self.control = db, native_options["control"]
            self.trades_file, self.exception, self.state = "qa.csv", None, "created"
            self.record = dict(run_id=self.control.run_id, robot_key=robot.key, source="strategy tester",
                               symbol=symbol, timeframe=timeframe, data_start=start.isoformat(" "),
                               data_end=end.isoformat(" "), bars=6, metrics={}, equity=[],
                               created_at="2026-11-28 11:00:00")

        def run(self):
            store.save_run(self.db, self.record, control=self.control)
            self.state = "completed"

    monkeypatch.setattr(sessions, "Session", FakeSession)
    rows = campaign.review(env.db, env.config, batch_id, [expert], account)["rows"]
    assert rows[0]["state"] == "Pendente"
    second = campaign.executor(env.db, env.config, batch_id, rows, [expert], lambda: account,
                               offline=False, on_event=None).start()
    assert second.join(20) and not second.error and second.results[0]["run"]["timeframe"] == "M10"
    assert budget.checkpoint(env.db, batch_id)["status"] == "completed"
