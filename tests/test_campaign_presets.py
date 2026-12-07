from datetime import datetime, timedelta
import hashlib
import json

import pytest

from mt5_extracao.experiments.schema import digest
from mt5_extracao.laboratory import campaign_heatmap, campaign_presets
from mt5_extracao.robots import backtest, budget, campaign, catalog, store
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
    from mt5_extracao.laboratory import strategy_board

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
    board = strategy_board.board(dict(symbol="EURUSD", state="pronto", kind="campaign", source=batch_id,
                                     report=report, group=group))
    cards = {card["key"]: card for card in board["series"]}
    assert [(i["robot"], i["timeframe"]) for i in cards["experimental"]["instances"]] == [
        ("mql5:alfa", "M1"), ("mql5:beta", "H1")]
    assert [i["key"] for i in cards["optimized"]["instances"]] == [a]
    breakdown = board["views"]["experimental"]["modes"]["timeframe"]["table"]["rows"]
    assert {row["label"] for row in breakdown} == {"M1", "H1"}
    assert sum(row["net"] for row in breakdown) == pytest.approx(cards["experimental"]["stats"]["net"])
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
    restored = json.loads(output.read_text(encoding="utf-8"))
    assert restored.pop("sha256") == digest(restored) and not restored["activation_authorized"]

    losses = _trades(("2026-08-12", "2026-09-16"), 12, (12, -1, 9), "rompimento")
    losses += _trades(("2026-09-23",), 12, (-120, -10, -90), "rompimento")
    other, _ = _publish(env, [("mql5:alfa", "M1", alfa, {}), ("mql5:beta", "H1", losses, {})])
    next_group, = campaign_presets.build(env.db, env.config, other, "EURUSD")["groups"]
    assert next_group["ultra"]["status"] == "sem_ultra_confirmado"
    assert [(r["weekday"], r["hour_start"]) for r in next_group["ultra"]["rules"]] == [(0, 8), (2, 12)]


def test_operational_matrix_requires_the_frozen_expert_inputs_and_tester_receipt(env, tmp_path):
    from mt5_extracao.laboratory import champion_portfolio
    from mt5_extracao.robots import campaign_matrix

    report_file = tmp_path / "tester.htm"
    report_file.write_text("<table>Recibo sintético</table>", encoding="utf-8")
    report_hash = hashlib.sha256(report_file.read_bytes()).hexdigest()
    extra = dict(report=str(report_file), data_quality=dict(report_sha256=report_hash))
    days = ("2026-08-10", "2026-09-14", "2026-09-21")
    spec = [("mql5:hdk_squeeze", "M12", 8), ("mql5:hdk_bbrsi", "M10", 12)]
    combinations, experts, ids = [], [], []
    for robot, timeframe, hour in spec:
        trades = _trades(days, hour, (20, -2, 15))
        for row in trades:
            row["exit_reason"] = "expert"
        trades[0]["exit_reason"] = "tp"
        batch, (run_id,) = _publish(env, [(robot, timeframe, trades, extra)])
        ids.append(run_id)
        experts.append(dict(robot=robot, fingerprint="revision", profile={"methods": []}))
        combinations.append(dict(id=robot, arm="controle", robot=robot, batch_id=batch,
                                 default=True, entry="market_next_open", exits={}, values={},
                                 effective_values={"Risk": "0.50", "InpExportTrades": "false"}))
    bad, (bad_id,) = _publish(env, [(spec[0][0], "M12", _trades(days, 8, (50, 50)), extra)])
    combinations.append(dict(combinations[0], id="variante", arm="risco-divergente", batch_id=bad,
                             default=False, effective_values={"Risk": "3"}))
    matrix = dict(signature="a" * 64, design={"variants": []}, grid=campaign_matrix.GRID, planned=3,
                  combinations=combinations, experts=experts, pending=[], excluded=[])
    matrix_id = campaign_matrix.save_preview(env.db, matrix)
    audit = campaign_matrix.audit_inputs(env.db, matrix_id, [])
    assert audit == {"checked": 3, "mismatches": [{"run_id": bad_id, "combo": "variante", "inputs": ["Risk"]}]}
    report = campaign_presets.build_matrix(env.db, env.config, matrix_id, "EURUSD")
    group, = report["groups"]
    assert [row["run_id"] for row in report["excluded"]] == [bad_id]
    assert "Risk" in report["excluded"][0]["reason"]
    for candidate in group["candidates"]:
        proof = candidate["operational_proof"]
        assert proof["report_sha256"] == report_hash and proof["expert_revision"] == "revision"
        assert proof["campaign_signature"] == matrix["signature"]
        assert proof["observed"] == {"target": 1} and proof["pending"] == ["market_order"]
        assert proof["activation_authorized"] is False
    for variant in champion_portfolio.VARIANTS:
        plan = champion_portfolio.freeze(report, variant)
        assert set(plan["study"]["operational_proofs"]) == set(ids)
        receipt = dict(status="portfolio_matches")
        measures = dict(net_cents=500, filled_entries=5)
        verdict, reasons = champion_portfolio._verdict(receipt, measures, plan)
        assert verdict == champion_portfolio.INCOMPLETE and "market_order" in reasons[-1]

    report_file.write_text("Relatório alterado", encoding="utf-8")
    after = campaign_presets.build_matrix(env.db, env.config, matrix_id, "EURUSD")
    assert len(after["excluded"]) == 3 and all("hash gravado" in row["reason"] for row in after["excluded"])
    assert after["groups"] == []


def test_pending_matrix_definitions_prevent_confirmed_ultra(env):
    from mt5_extracao.robots import campaign_matrix

    trades = _trades(("2026-08-10", "2026-09-14", "2026-09-21"), 8, (20, -2, 15))
    beta = _trades(("2026-08-12", "2026-09-16", "2026-09-23"), 12, (12, -1, 9), "rompimento")
    batch, _ = _publish(env, [("mql5:alfa", "M1", trades, {}), ("mql5:beta", "H1", beta, {})])
    assert campaign_presets.build(env.db, env.config, batch, "EURUSD")["groups"][0]["ultra"]["status"] == "pesquisa_confirmada"
    manifest = dict(signature="b" * 64, grid=campaign_matrix.GRID, planned=2,
                    combinations=[dict(id="c", robot="mql5:alfa", batch_id=batch, reused={},
                                       preset=None, description="Controle")],
                    pending=[dict(option="entry_calendar", reason="Grade pendente")], excluded=[])
    matrix_id = campaign_matrix.save_preview(env.db, manifest)
    state = campaign_matrix.status(env.db, env.config, matrix_id, [], None, offline=True)
    assert state["counts"] == {"concluído": 2} and state["scope_complete"] and not state["complete"]
    report = campaign_presets.build_matrix(env.db, env.config, matrix_id, "EURUSD")
    assert report["groups"][0]["ultra"]["status"] == "sem_ultra_confirmado"
    assert report["pending_definitions"] == manifest["pending"]


def test_operational_proof_checks_the_calendar_and_entry_times(tmp_path):
    import pandas as pd

    report = tmp_path / "tester.htm"
    report.write_text("recibo", encoding="utf-8")
    calendar = dict(ranges=[[540, 720]], weekdays=[0], month_days=list(range(1, 32)))
    arm = dict(arm="janela", id="preset", expert_revision="revision", campaign_signature="matriz",
               effective_values={}, entry_calendar=calendar, evidence_required=["entry_calendar"], disabled_methods=[])
    run = {"metrics": {"report": str(report), "entry_calendar": calendar}}
    candidate = dict(code_sha256="revision", report_sha256=hashlib.sha256(report.read_bytes()).hexdigest(), parameters={})
    trades = pd.DataFrame(dict(direct=["Sem registro"], stop_limit=["Sem registro"], gradient=["Sem registro"],
                               trailing=["Sem registro"], exit=["expert"], entry_time=pd.to_datetime(["2026-08-10 10:00"])))
    proof = campaign_presets._operational_proof(arm, run, candidate, trades)
    assert proof["observed"] == {"entry_calendar": 1} and not proof["pending"]
    trades.loc[0, "entry_time"] = pd.Timestamp("2026-08-10 12:00")
    with pytest.raises(ValueError, match="fora do calendário"):
        campaign_presets._operational_proof(arm, run, candidate, trades)
    trades.loc[0, "entry_time"] = pd.NaT
    proof = campaign_presets._operational_proof(arm, run, candidate, trades)
    assert proof["pending"] == ["entry_calendar"]
    run["metrics"].pop("entry_calendar")
    with pytest.raises(ValueError, match="diverge do braço"):
        campaign_presets._operational_proof(arm, run, candidate, trades)


def test_experimental_marginal_uses_same_books_and_measures_displaced_routes(env):
    days = ("2026-08-10", "2026-09-14", "2026-09-21")
    leaders = [
        ("mql5:alfa", "M1", _trades(days, 8, (20, 20)), {}),
        ("mql5:beta", "H1", _trades(days, 8, (10, 10)), {}),
    ]
    extra = _trades(days, 8, (30,))
    extra[-1]["pnl"] = -1_000
    batch_id, (_, beta, gamma) = _publish(env, [*leaders, ("mql5:gama", "M5", extra, {})])
    normal = campaign_presets.build(env.db, env.config, batch_id, "EURUSD")
    detailed = campaign_presets.build(env.db, env.config, batch_id, "EURUSD", experimental_marginal=True)
    default = normal["groups"][0]["experimental"]
    studied = detailed["groups"][0]["experimental"]
    assert "marginal" not in default
    assert {key: value for key, value in studied.items() if key != "marginal"} == default
    comparison = studied["marginal"]
    assert not comparison["reserve_evaluated"] and not comparison["activation_authorized"]
    arm, = comparison["arms"]
    assert arm["run_id"] == gamma and beta in arm["without_members"]
    assert set(arm["comparison"]) == {"search", "validation"}
    for values in arm["comparison"].values():
        assert values["with_route"]["n"] == values["without_route"]["n"] == 4
        assert values["delta"]["net"] == 20  # 30 da rota nova menos 10 da rota que perde a vaga.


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


def test_heatmap_freezes_cell_choice_and_exposes_every_operational_axis(env):
    days = ("2026-08-10", "2026-09-14", "2026-09-21")
    a = _trades(days, 8, (25, 25), "rompimento")
    a[0].update(exit_reason="trailing", target_price=1.25)
    for row in a[-2:]:
        row["pnl"] = -200
    b = _trades(days, 8, (10, 10), "rompimento")
    for row in b[-2:]:
        row["pnl"] = 500
    panel = _trades(days, 8, (5000, 5000), "rompimento")
    batch, (first, _, _) = _publish(env, [("mql5:alfa", "M1", a, {}), ("mql5:beta", "H1", b, {}),
                                        (catalog.MANUAL_PANEL, "M1", panel, {})])
    report = campaign_presets.build(env.db, env.config, batch, "EURUSD")
    group, = report["groups"]
    assert report["planned"] == 2 and report["excluded_manual"] == 1
    assert set(group["heatmaps"]) == set(campaign_heatmap.AXES)
    hour = next(cell for cell in group["heatmaps"]["period"]["cells"]
                if (cell["day"], cell["value"]) == (0, "08h–12h"))
    assert hour["run_id"] == first
    assert hour["measures"]["holdout"] == {"n": 2, "net": -400, "wins": 0}
    assert {cell["value"] for cell in group["heatmaps"]["gradient"]["cells"]} == {"Sem registro"}
    assert "Stop-limit" in group["heatmaps"]["stop_limit"]["values"]
    assert "Aplicado" in group["heatmaps"]["trailing"]["values"]
    assert "Alvo na entrada" in group["heatmaps"]["target"]["values"]
    rule, = group["ultra"]["rules"]
    assert rule["options"][0]["run_id"] == first and rule["options"][0]["holdout"]["net"] == -400


def test_operational_evidence_uses_the_matched_report_order_and_keeps_ambiguity(tmp_path):
    import pandas as pd

    def line(*cells):
        return "<tr>" + "".join(f"<td>{cell}</td>" for cell in cells) + "</tr>"

    entry, end = "2026.08.03 08:00:00", "2026.08.03 08:10:00"
    report = line(entry, 8, "EURUSD", "buy stop limit", 1, 1, 1, 1, end, "filled", "")
    report += line(entry, 11, "EURUSD", "buy", "in", 1, 1.1, 8, 0, 0, 0, 1000, "")
    report_path = tmp_path / "report.htm"
    report_path.write_text(report)
    csv_path = tmp_path / "trades.csv"
    headers = "time;symbol;result;entry_time;direction;entry_order;entry_deal;linear_gradient_applied;trailing_stop_applied\n"
    csv_path.write_text(headers + f"{end};EURUSD;20;{entry};buy;8;11;true;false\n")
    trades = pd.DataFrame([dict(seq=1, entry_time=pd.Timestamp("2026-08-03 08:00"),
                                exit_time=pd.Timestamp("2026-08-03 08:10"), direction=1, pnl=20,
                                exit_reason="tp")])
    run = dict(symbol="EURUSD", metrics=dict(report=str(report_path), trades_csv=str(csv_path),
               data_quality=dict(report_sha256=hashlib.sha256(report.encode()).hexdigest())))
    route = campaign_heatmap.configuration({"InpUseTrailing": "true"}, native=True)
    observed = campaign_heatmap.describe(run, trades, route, native=True)
    assert observed == {"gradient": ["Aplicado"], "trailing": ["Configurado sem aplicação"], "direct": ["Pendente"],
                        "target": ["Saída no alvo"], "stop_limit": ["Stop-limit"], "exit": ["tp"]}
    report_path.write_text(report.replace("buy stop limit", "buy"))
    assert campaign_heatmap.describe(run, trades, route, native=True)["stop_limit"] == ["Sem registro"]


def test_persisted_flags_distinguish_configured_applied_false_and_unknown(env, tmp_path):
    path = tmp_path / "operations.csv"
    path.write_text(
        "time;result;entry_time;direction;linear_gradient_applied;trailing_stop_applied\n"
        "2026.08.03 09:00;20;2026.08.03 08:00;buy;1;0\n"
        "2026.08.03 11:00;40;2026.08.03 10:00;buy;;1\n")
    rows = importers.read_hdk_trades_full(path)
    ledger.save_trades(env.db, "observed", rows, symbol="EURUSD")
    stored = ledger.load(env.db, run_id="observed")
    route = campaign_heatmap.configuration({"InpGradientLevels": "2", "InpTrailAtrMult": "1"}, native=True)
    actual = campaign_heatmap.describe({"metrics": {}}, stored, route, native=True)
    assert actual["gradient"] == ["Aplicado", "Sem registro"]
    assert actual["trailing"] == ["Configurado sem aplicação", "Aplicado"]


def test_matrix_report_keeps_batch_signatures_when_runs_are_populated(env):
    alfa = _trades(("2026-08-10", "2026-09-14", "2026-09-21"), 8, (20, -2, 15))
    beta = _trades(("2026-08-12", "2026-09-16", "2026-09-23"), 12, (12, -1, 9))
    first, _ = _publish(env, [("mql5:alfa", "M1", alfa, {})])
    second, _ = _publish(env, [("mql5:beta", "H1", beta, {})])
    report = campaign_presets.build(env.db, env.config, first, "EURUSD", batch_ids=[first, second],
                                    matrix_id="matriz")
    assert report["batch_ids"] == [first, second]
    assert set(report["plan_signatures"]) == {first, second}
    assert report["coverage"] == {"concluído": 2}


def test_partial_portfolio_runs_validated_leaders_together_under_the_risk_cap(env):
    days = ("2026-08-10", "2026-09-14", "2026-09-21")
    batch_id, (alfa, beta, gamma) = _publish(env, [
        ("mql5:alfa", "M1", _trades(days, 8, (20, -2, 15)), {}),
        ("mql5:beta", "H1", _trades(days, 8, (12, -1, 9)), {}),
        ("mql5:gamma", "M5", _trades(days, 8, (5, -1, 4)), {}),
    ])
    group, = campaign_presets.build(env.db, env.config, batch_id, "EURUSD")["groups"]
    portfolio = group["portfolio"]
    # Dois membros a 0,5% cabem no teto de 1%; o terceiro, de menor resultado na procura, fica bloqueado.
    assert portfolio["members"] == [alfa, beta, gamma]
    assert portfolio["accepted"] == 18 and portfolio["blocked_by_cap"] == 9 and portfolio["max_open_positions"] == 2
    assert portfolio["measures"]["holdout"]["net"] == 33 + 20
    assert portfolio["contribution"][gamma] == {"search": 0, "validation": 0, "holdout": 0}
    assert portfolio["status"] == "carteira_confirmada_no_estudo" and not portfolio["activation_authorized"]


def test_partial_portfolio_stays_partial_while_the_matrix_is_incomplete(env):
    days = ("2026-08-10", "2026-09-14", "2026-09-21")
    first, _ = _publish(env, [("mql5:alfa", "M1", _trades(days, 8, (20, -2, 15)), {})])
    second, _ = _publish(env, [("mql5:beta", "H1", _trades(days, 12, (12, -1, 9)), {})])
    report = campaign_presets.build(env.db, env.config, first, "EURUSD", batch_ids=[first, second], matrix_id="m")
    assert report["groups"][0]["portfolio"]["status"] == "carteira_confirmada_no_estudo"
    control = budget.Budget(env.db, env.config)
    pending = dict(robot="mql5:gamma", key=budget.job_key("mql5:gamma", "EURUSD", "M5"), symbol="EURUSD",
                   timeframe="M5", kind="mql5", start=START, end=END, local_data_manifest_id="local-M5",
                   execution=dict(mode="native_private", model="4"))
    control.begin(dict(context=campaign.CONTEXT, signature="pendente", jobs=[pending]))
    third = control.batch_id
    partial = campaign_presets.build(env.db, env.config, first, "EURUSD", batch_ids=[first, second, third],
                                     matrix_id="m")["groups"][0]["portfolio"]
    assert partial["status"] == "carteira_parcial" and partial["measures"]["holdout"]["net"] == 33 + 20
    assert any("parcial" in reason for reason in partial["reasons"])


def test_shared_account_loss_limits_block_the_other_experts_like_the_hadouken_guard():
    """Limite diário medido na conta: a perda de um Expert bloqueia a entrada do outro no mesmo dia."""
    import pandas as pd

    def member(run_id, search):
        return dict(run_id=run_id, parameters={"InpRiskPct": "0.5", "InpDailyLossPct": "2.0",
                                               "InpWeeklyLossPct": "4.0", "InpMaxDrawdownPct": "10.0"},
                    metrics={"search": {"net": search, "max_drawdown_pct": 0.0, "n": 10}})

    def book(run_id, rows):
        return pd.DataFrame([dict(run_id=run_id, seq=i, entry_time=pd.Timestamp(a), exit_time=pd.Timestamp(b),
                                  pnl=pnl, segment="search") for i, (a, b, pnl) in enumerate(rows)])
    members = [member("a", 2.0), member("b", 1.0)]
    trades = [book("a", [("2026-09-01 08:00", "2026-09-01 09:00", -2500.0),     # perde 2,5% da conta
                         ("2026-09-02 08:00", "2026-09-02 09:00", 100.0)]),
              book("b", [("2026-09-01 10:00", "2026-09-01 11:00", 900.0),       # mesmo dia: bloqueada
                         ("2026-09-02 10:00", "2026-09-02 11:00", 300.0)])]     # dia seguinte: liberada
    result = campaign_presets._combine(members, trades, 100000.0)
    assert result["blocked_by_account_limits"] == {"diário": 1}
    assert result["accepted"] == 3 and round(result["full"]["net"], 2) == -2100.0
    assert "limites de perda da conta" in result["basis"]
