from collections import defaultdict
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace

import pytest

from mt5_extracao.experiments.schema import digest
from mt5_extracao.laboratory import ultra_market_ultra7 as ultra7
from mt5_extracao.robots import ultra_market_runner


@pytest.fixture
def candidates(monkeypatch):
    rows, cells = [], []
    for index, (tf, strategy) in enumerate(ultra7.ROUTES):
        key = ultra7._robot(strategy)
        cells.append(dict(timeframe=tf, robot=key, run_id=str(index)))
        rows.append(dict(timeframe=tf, symbol="EURUSD", robot_key=key, source="strategy tester", run_id=str(index),
                         data_start="2026-08-25", data_end="2026-11-27", metrics=dict(trades=30, return_pct=.001,
                             tester_configuration=dict(inputs={"InpExportTrades": "true"}))))
    monkeypatch.setattr(ultra7.store, "load_runs", lambda *_args, **_kwargs: rows)
    return dict(schema="mt5x-ultra-perfil-candidato/1", symbol="EURUSD", profiles=[dict(cells=cells)]), rows


def _manifest(plan):
    return dict(symbol="EURUSD", manifest_hash="a" * 64, coverage={"off_grid": 0},
                time=dict(basis="mt5_raw_clock", start_msc=plan["selection_end_msc"]))


def test_freeze_uses_native_evidence_not_panel_dates(candidates):
    candidate, evidence = candidates
    plan = ultra7.freeze(None, candidate, hours=[14, 7], max_spread_points=21)
    assert plan["hours"] == [7, 14]
    assert [(p["timeframe"], p["strategy"]) for p in plan["routes"]] == list(ultra7.ROUTES)
    assert len({route["magic"] for route in plan["routes"]}) == 14
    assert plan["routes"][0]["inputs"] == {"InpExportTrades": "true"}
    assert plan["cap_pct"] == "0.80" and all(route["risk_pct"] == "0.20" for route in plan["routes"])
    manifest = _manifest(plan)
    ultra7.check_reserve(plan, manifest)
    manifest["time"]["start_msc"] -= 1
    with pytest.raises(ValueError, match="sobrepõe"):
        ultra7.check_reserve(plan, manifest)
    with pytest.raises(ValueError, match="horas distintas"):
        ultra7.freeze(None, candidate, hours=[0, 0], max_spread_points=21)
    evidence[1]["metrics"]["trades"] = 29
    with pytest.raises(ValueError, match="execução nativa promissora"):
        ultra7.freeze(None, candidate, hours=[7], max_spread_points=21)


def test_native_audit_distinguishes_entry_from_exit_and_reads_margin():
    rows = defaultdict(list, ULTRA7_POLICY=[["1", "128", "21", "100"]],
                       ULTRA7_MARGIN=[["21.01", "970.54", "500"]],
                       ENTRY=[["ultra7:horario"], ["ultra7:spread"]])
    bundle = dict(ultra7=dict(filter_hours=True, hours=[7], max_spread_points=21, leverage=100),
                  window=dict(ticks=500))
    entry = {"msc": (24 + 7) * 3600000, "entry": "DEAL_ENTRY_IN"}
    exit_ = {"msc": (24 + 9) * 3600000, "entry": "DEAL_ENTRY_OUT"}
    observed, errors = ultra7.audit(bundle, rows, [entry, exit_])
    assert errors == []
    assert observed == dict(peak_margin_cents=2101, lowest_free_margin_cents=97054,
                            vetoes={"ultra7:horario": 1, "ultra7:spread": 1})
    assert ultra7.audit(bundle, rows, [dict(exit_, entry="DEAL_ENTRY_IN")])[1] == ["ultra7_entry_hours"]
    assert "ultra7_margin" in ultra7.audit(bundle, defaultdict(list, ULTRA7_POLICY=rows["ULTRA7_POLICY"]), [entry])[1]


def test_spread_stop_audit_requires_the_frozen_limit_and_records_the_veto():
    policy = dict(filter_hours=False, hours=[], max_spread_points=0, leverage=100, spread_stop_max_bps=1250)
    bundle = dict(ultra7=policy, window=dict(ticks=500))
    code = ultra7.native_policy(policy)
    assert "const int Ultra7SpreadStopMaxBps=1250;" in code
    assert "(tick.ask-tick.bid)/stop_distance" in code
    assert "buy ? price-sent_stop : sent_stop-price" in code
    rows = defaultdict(list, ULTRA7_POLICY=[["0", "0", "0", "100"]], ULTRA7_MARGIN=[["0", "100", "500"]],
                       ENTRY=[["ultra7:spread_stop"]])
    assert ultra7.audit(bundle, rows, [])[1] == ["ultra7_spread_stop_policy"]
    rows["ULTRA7_COST"] = [["1250"]]
    result, errors = ultra7.audit(bundle, rows, [])
    assert errors == []
    assert result["vetoes"] == {"ultra7:spread_stop": 1}
    rows["ULTRA7_COST"] = [["1251"]]
    assert ultra7.audit(bundle, rows, [])[1] == ["ultra7_spread_stop_policy"]


@pytest.mark.parametrize("diverged", [False, True])
def test_pair_runs_the_same_binary_and_window_and_reports_signed_delta(tmp_path, monkeypatch, candidates, diverged):
    candidate, _ = candidates
    plan = ultra7.freeze(None, candidate, hours=[7], max_spread_points=21)
    manifest = _manifest(plan)
    monkeypatch.setattr(ultra7.ultra_market, "verify", lambda snapshot: manifest)
    receipts = []

    def fake_native(config, snapshot, output, *, mode, timeout, ultra7, filter_hours, control):
        assert mode == "portfolio" and snapshot == "reserve" and ultra7 == plan
        assert control is (receipts[0] if filter_hours else None)
        output.mkdir()
        report = output / "report.htm"
        report.write_text("<tr><td>Equity Drawdown Relative:</td><td>4.20% (42.00)</td></tr>", encoding="utf-8")
        receipt = dict(status="portfolio_matches", receipt_path=str(output / "receipt.json"),
                       manifest_hash=manifest["manifest_hash"], window=manifest["time"],
                       preset_sha256="policy", source_sha256="source", source_closure_sha256="includes",
                       binary_sha256="changed" if diverged and filter_hours else "same",
                       report_sha256=ultra_market_source_sha(report),
                       ultra7=dict(plan_sha256=digest(plan), filter_hours=filter_hours, deposit_cents=100000, leverage=100),
                       comparison=dict(owners=[dict(key="bb_rsi:M1", magic=9700701, evaluated_bars=2,
                           signal_bars=2, entries=1, refused={"spread": 1})],
                           final=dict(cash=100100 if filter_hours else 100000), peak=dict(chronological=2),
                           ultra7=dict(peak_margin_cents=3412, lowest_free_margin_cents=96588, vetoes={})))
        receipts.append(receipt)
        return receipt

    ultra_market_source_sha = ultra7.ultra_market._sha
    monkeypatch.setattr(ultra_market_runner, "run", fake_native)
    result = ultra7.run(None, None, "reserve", candidate, tmp_path / "pair", hours=[7], max_spread_points=21)
    assert (tmp_path / "pair" / "comparativo.json").is_file()
    assert result["status"] == ("diverged" if diverged else "compared")
    if not diverged:
        assert result["delta_com_menos_sem"]["net_cents"] == 100
        assert result["delta_com_menos_sem"]["return_pct"] == .1
        assert result["arms"]["sem_filtro"]["equity_drawdown_pct"] == 4.2


def test_native_runner_reuses_compiled_control_and_changes_tester_input(tmp_path, monkeypatch):
    runner = ultra_market_runner
    data = tmp_path / "terminal"
    data.mkdir()
    manifest = dict(manifest_hash="fita", account=dict(currency="USD", leverage=100),
                    time=dict(start_inclusive="2026-11-27", end_exclusive="2026-11-28"))
    monkeypatch.setattr(runner.ultra_market, "verify", lambda snapshot: manifest)
    for name in ("data_dir", "install_dir", "find_metaeditor"):
        monkeypatch.setattr(runner.mt5, name, lambda config: data)
    monkeypatch.setattr(runner.mt5, "wine_prefix", lambda config: None)
    monkeypatch.setattr(runner.mt5, "tester_lease", nullcontext)
    monkeypatch.setattr(runner.mt5, "terminal_running", lambda config: False)
    monkeypatch.setattr(runner.ultra_runner, "_demo_startup", lambda: "")

    def export(config, snapshot, source, *, attempt, **kwargs):
        source.write_text("same source", encoding="utf-8")
        checksum = ultra7.ultra_market._sha(source)
        return dict(binding=attempt, source_files={source.name: checksum}, source_sha256=checksum, symbol="EURUSD",
                    source_closure_sha256="includes", manifest_hash="fita", preset_sha256="plan", preset={})

    compiled = []

    def compile_source(source, *args, **kwargs):
        binary = source.with_suffix(".ex5")
        binary.write_bytes(b"compiled once")
        compiled.append(binary)
        return SimpleNamespace(ok=True, warnings=0, log_path=None, compiled=binary)

    def tester(config, data, ini, key, **kwargs):
        report = data / f"{key}.htm"
        report.write_text("<table></table>", encoding="utf-8")
        return report

    monkeypatch.setattr(runner.ultra_market_portfolio, "export", export)
    monkeypatch.setattr(runner.mt5, "compile_source", compile_source)
    monkeypatch.setattr(runner.mt5, "run_tester", tester)
    control = runner.run(None, None, tmp_path / "control", mode="portfolio", ultra7={})
    filtered = runner.run(None, None, tmp_path / "filtered", mode="portfolio", ultra7={}, filter_hours=True, control=control)
    assert len(compiled) == 1
    assert filtered["binary_sha256"] == control["binary_sha256"]
    for enabled, receipt in (("false", control), ("true", filtered)):
        inputs = Path(receipt["receipt_path"]).with_name("portfolio.set").read_text(encoding="utf-16")
        assert f"Ultra7FilterHours={enabled}\n" in inputs
        assert f"UltraBinding={receipt['binding']}\n" in inputs
