from datetime import datetime, timedelta
import hashlib
import json

import pytest

from mt5_extracao.experiments.schema import digest
from mt5_extracao.laboratory import campaign_presets
from mt5_extracao.robots import backtest, budget, campaign, store
from mt5_extracao.trade_analytics import importers, ledger
from tests.test_robots_batch import env


START, END = "2026-08-03T00:00:00", "2026-10-02T00:00:00"


def _trades(days, hour, results, pattern=None):
    rows = []
    for day in days:
        first = datetime.fromisoformat(day).replace(hour=hour)
        for index, pnl in enumerate(results):
            entry = first + timedelta(hours=index)
            rows.append(dict(entry_time=entry, exit_time=entry + timedelta(minutes=20), direction=1, pnl=pnl,
                             entry_pattern=pattern))
    return rows


def _publish(env, entries):
    env.config.read_dict({"TRADE_ANALYTICS": {"min_trades_cell": "2"}})
    control = budget.Budget(env.db, env.config)
    jobs = [dict(robot=robot, key=budget.job_key(robot, "EURUSD", timeframe), symbol="EURUSD", timeframe=timeframe,
                 kind="mql5", start=START, end=END, local_data_manifest_id="local-" + timeframe,
                 execution=dict(mode="native_private", model="4")) for robot, timeframe, _, _ in entries]
    control.begin(dict(context=campaign.CONTEXT, signature="test-plan", jobs=jobs))
    run_ids = []
    for job, (_, _, rows, extra) in zip(jobs, entries, strict=True):
        child = control.admit(job["key"])
        run_ids.append(child.run_id)
        configuration = dict(inputs={"Risk": "0.5"}, currency="USD", leverage="1:100")
        metrics = dict(trades=len(rows), net_profit=sum(row["pnl"] for row in rows), source_fingerprint="revision",
                       initial_equity=1000, cash_reconciled=True, tester_model_code="4",
                       tester_configuration=configuration, **extra)
        record = dict(run_id=child.run_id, robot_key=job["robot"], timeframe=job["timeframe"], symbol="EURUSD",
                      source="strategy tester", data_start=START, data_end=END, created_at=END, bars=0,
                      metrics=metrics, params={}, equity=[])
        store.save_run(env.db, record, control=child)
        ledger.save_trades(env.db, child.run_id, rows, robot_key=job["robot"], timeframe=job["timeframe"], symbol="EURUSD")
    control.finish()
    return control.batch_id, run_ids


def test_three_views_use_the_campaign_and_freeze_ultra_rules_before_the_reserve(env, tmp_path):
    alfa = _trades(("2026-08-10", "2026-09-14", "2026-09-21"), 8, (20, -2, 15))
    alfa.append(dict(entry_time="2026-09-07 08:00", exit_time="2026-09-08 01:00", direction=1, pnl=800))
    beta = _trades(("2026-08-12", "2026-09-16", "2026-09-23"), 12, (12, -1, 9), "rompimento")
    batch_id, (a, b, daily) = _publish(env, [
        ("mql5:alfa", "M1", alfa, {}), ("mql5:beta", "H1", beta, {}), ("mql5:alfa", "D1", [], {}),
    ])
    assert campaign_presets.assets(env.db, batch_id) == ["EURUSD"]
    report = campaign_presets.build(env.db, env.config, batch_id, "EURUSD")
    group, = report["groups"]
    assert group["cut_points"] == ["2026-09-08T00:00:00", "2026-09-20T00:00:00"]
    assert report["coverage"] == {"concluído": 3} and not report["excluded"]
    assert group["by_robot"]["mql5:alfa"]["by_timeframe"]["M1"]["leader"] == a
    assert group["by_robot"]["mql5:beta"]["leader"] == b
    assert group["by_asset"]["leader"] == a
    assert group["by_asset"]["status"] == "confirmado_na_reserva"
    assert daily in group["by_asset"]["ranking"]
    candidates = {item["run_id"]: item for item in group["candidates"]}
    assert candidates[a]["embargoed"] == 1 and candidates[a]["metrics"]["search"]["net"] == 33
    assert candidates[a]["parameters"] == {"Risk": "0.5"}
    ultra = group["ultra"]
    assert ultra["status"] == "pesquisa_confirmada" and ultra["measures"]["holdout"]["net"] == 53
    assert {(rule["weekday"], rule["hour_start"]) for rule in ultra["rules"]} == {(0, 8), (2, 12)}
    assert [rule["entry_pattern"] for rule in ultra["rules"]] == [None, "rompimento"]
    assert ultra["pattern_coverage"] == {"tagged": 9, "total": 19}
    output = tmp_path / "presets.json"
    campaign_presets.write(output, report)
    restored = json.loads(output.read_text())
    assert restored.pop("sha256") == digest(restored) and not restored["activation_authorized"]

    losses = _trades(("2026-08-12", "2026-09-16"), 12, (12, -1, 9), "rompimento")
    losses += _trades(("2026-09-23",), 12, (-120, -10, -90), "rompimento")
    other, _ = _publish(env, [("mql5:alfa", "M1", alfa, {}), ("mql5:beta", "H1", losses, {})])
    next_group, = campaign_presets.build(env.db, env.config, other, "EURUSD")["groups"]
    assert next_group["ultra"]["status"] == "sem_ultra_confirmado"
    assert [(r["weekday"], r["hour_start"]) for r in next_group["ultra"]["rules"]] == [(0, 8), (2, 12)]


def test_reads_effective_defaults_from_a_hashed_legacy_report_and_refuses_tampering(env, tmp_path):
    html = ("<tr><td>Inputs:</td><td>1. Risco=</td></tr>"
            "<tr><td></td><td>Risk=0.5</td></tr><tr><td></td><td>Comment=a&amp;b</td></tr>"
            "<tr><td>Currency:</td><td>USD</td></tr><tr><td>Leverage:</td><td>1:100</td></tr>")
    assert backtest.report_configuration(html) == dict(inputs={"Risk": "0.5", "Comment": "a&b"}, currency="USD",
                                                       leverage="1:100")
    path = tmp_path / "native.htm"
    path.write_text(html, encoding="utf-8")
    proof = {"report_sha256": hashlib.sha256(html.encode()).hexdigest()}
    run = {"metrics": {"report": str(path), "data_quality": proof}}
    assert campaign_presets._native_configuration(run)["inputs"]["Risk"] == "0.5"
    path.write_text(html.replace("0.5", "0.7"), encoding="utf-8")
    with pytest.raises(ValueError, match="diverge do hash"):
        campaign_presets._native_configuration(run)


def test_reads_pattern_only_from_the_entry_column(tmp_path):
    csv = tmp_path / "trades.csv"
    csv.write_text("time;result;entry_time;direction;exit_reason;entry_pattern\n"
                   "2026.08.03 12:20;50;2026.08.03 12:00;buy;stop;rompimento\n"
                   "2026.08.03 14:30;-20;2026.08.03 14:00;sell;alvo;\n", encoding="utf-8")
    assert [row["entry_pattern"] for row in importers.read_hdk_trades_full(csv)] == ["rompimento", None]
