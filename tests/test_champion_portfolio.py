"""Carteira de campeões: rotas nativas dos líderes, passe no Tester e liberação na jornada do ativo."""
import json
from types import SimpleNamespace
from pathlib import Path
from uuid import uuid4

import pytest

from mt5_extracao.experiments.schema import digest
from mt5_extracao.laboratory import asset_journey, campaign_presets, champion_portfolio as champions
from mt5_extracao.laboratory import ultra_market_ultra7
from mt5_extracao.robots import ultra_market_runner
from tests.test_campaign_presets import _publish, _trades
from tests.test_robots_batch import env  # noqa: F401  (fixture)

DAYS = ("2026-08-10", "2026-09-14", "2026-09-21")
SERIES = [dict(timeframe="M1", rows=500)]


@pytest.fixture(autouse=True)
def _tape_profile(monkeypatch):
    """As fitas destes testes são falsas: o perfil diário vem pronto, sem dia anômalo."""
    monkeypatch.setattr(champions.ultra_market, "diagnostics",
                        lambda snapshot: dict(coverage=dict(daily=[], anomalous_days=[])))


def _champions(env):
    return _publish(env, [("mql5:hdk_squeeze", "M12", _trades(DAYS, 8, (20, -2, 15)), {}),
                          ("mql5:hdk_bbrsi", "M10", _trades(DAYS, 12, (12, -1, 9)), {})])


def _manifest(plan):
    return dict(symbol="EURUSD", manifest_hash="f" * 64, coverage={"off_grid": 0},
                account=dict(leverage=plan["leverage"], currency="USD"),
                time=dict(basis="mt5_raw_clock", start_msc=plan["start_msc"], end_msc=plan["end_msc"]))


def test_freeze_binds_each_leader_to_its_native_route(env):
    batch_id, (squeeze, bbrsi) = _champions(env)
    report = campaign_presets.build(env.db, env.config, batch_id, "EURUSD")
    portfolio = report["groups"][0]["portfolio"]
    assert portfolio["tester_confirmation"] == champions.PENDING
    plan = champions.freeze(report)
    assert [(r["strategy"], r["timeframe"], r["run_id"]) for r in plan["routes"]] == [
        ("squeeze", "M12", squeeze), ("bb_rsi", "M10", bbrsi)]
    assert [r["magic"] for r in plan["routes"]] == [champions.MAGIC_BASE, champions.MAGIC_BASE + 1]
    assert all(r["inputs"] == {"Risk": "0.5"} and r["risk_pct"] == "0.5" for r in plan["routes"])
    assert (plan["cap_pct"], plan["deposit_cents"], plan["leverage"]) == ("1.0", 100000, 100)
    assert plan["identity"] == portfolio["identity"] and plan["hours"] == [] and plan["max_spread_points"] == 0
    champions.check_window(plan, _manifest(plan))
    for change, message in ((dict(start_msc=plan["start_msc"] + 86400000), "janela comum"),
                            (dict(leverage=500), "alavancagem")):
        manifest = _manifest(plan)
        (manifest["account"] if "leverage" in change else manifest["time"]).update(change)
        with pytest.raises(ValueError, match=message):
            champions.check_window(plan, manifest)
    report["groups"][0]["candidates"][0]["parameters"]["entry_calendar"] = {"hours": [8]}
    with pytest.raises(ValueError, match="calendário"):
        champions.freeze(report)


def test_python_or_unknown_experts_have_no_native_route(env):
    batch_id, _ = _publish(env, [("mql5:alfa", "M1", _trades(DAYS, 8, (20, -2, 15)), {}),
                                 ("mql5:beta", "H1", _trades(DAYS, 12, (12, -1, 9)), {})])
    with pytest.raises(ValueError, match="motor nativo"):
        champions.freeze(campaign_presets.build(env.db, env.config, batch_id, "EURUSD"))


def test_native_policy_without_spread_cap_checks_only_the_quote():
    plan = dict(hours=[], max_spread_points=0)
    policy = ultra_market_ultra7.native_policy(plan)
    assert "ultra7:spread" not in policy and "ultra7:cotacao" in policy and "Ultra7HourMask=0;" in policy
    assert "ultra7:spread" in ultra_market_ultra7.native_policy(dict(hours=[7], max_spread_points=21))


@pytest.mark.parametrize("symbol", ["FUT-DEC", "FX.CROSS", "AÇÃO", "BTC-USD"])
def test_spread_stop_is_optional_and_changes_the_frozen_portfolio_identity(env, tmp_path, symbol):
    batch_id, _ = _champions(env)
    report = campaign_presets.build(env.db, env.config, batch_id, "EURUSD")
    report["asset"] = symbol
    for variant in champions.VARIANTS:
        report["groups"][0][champions.VARIANTS[variant]].pop("identity", None)
        baseline = champions.freeze(report, variant)
        chosen = champions.freeze(report, variant, spread_stop_max_bps=1250)
        assert baseline == champions.freeze(report, variant, spread_stop_max_bps=None)
        assert chosen["symbol"] == symbol and chosen["spread_stop_max_bps"] == 1250
        assert chosen["routes"] == baseline["routes"] and "spread_stop_max_bps" not in baseline
        assert chosen["identity"] != baseline["identity"] and chosen["plan_sha256"] != baseline["plan_sha256"]
        path = tmp_path / "plano.json"
        path.write_text(json.dumps(chosen), encoding="utf-8")
        assert champions.frozen(path) == chosen
        for bad in (False, 0, 1250.5, "1250", 10001):
            with pytest.raises(ValueError, match="pontos-base"):
                champions.freeze(report, variant, spread_stop_max_bps=bad)


def _fake_native(plan, manifest, cash, status="portfolio_matches"):
    def run(config, snapshot, output, *, mode, timeout, ultra7, filter_hours, control):
        assert mode == "portfolio" and ultra7 == plan and filter_hours is False and control is None
        output.mkdir(parents=True)
        report = output / "report.htm"
        report.write_text("<tr><td>Equity Drawdown Relative:</td><td>1.50% (15.00)</td></tr>", encoding="utf-8")
        receipt = dict(attempt=uuid4().hex, status=status, receipt_path=str(output / "receipt.json"),
                    manifest_hash=manifest["manifest_hash"], report_sha256=champions.ultra_market._sha(report),
                    ultra7=dict(plan_sha256=digest(plan), filter_hours=False, deposit_cents=plan["deposit_cents"]),
                    comparison=dict(owners=[dict(key="squeeze:M12", magic=champions.MAGIC_BASE, evaluated_bars=9,
                                                 signal_bars=3, entries=3, refused={})],
                                    final=dict(cash=cash), peak=dict(chronological=2),
                                    ultra7=dict(peak_margin_cents=1, lowest_free_margin_cents=1, vetoes={})))
        (output / "receipt.json").write_text(json.dumps(receipt), encoding="utf-8")
        return receipt
    return run


def test_approved_native_pass_is_recorded_and_unlocks_the_portfolio(env, tmp_path, monkeypatch):
    batch_id, _ = _champions(env)
    report = campaign_presets.build(env.db, env.config, batch_id, "EURUSD")
    assert report["groups"][0]["portfolio"]["status"] == "carteira_confirmada_no_estudo"
    assert asset_journey.summary(env.db, env.config, "EURUSD", SERIES)["decision"]["portfolio_ready"] is False
    plan = champions.freeze(report)
    manifest = _manifest(plan)
    monkeypatch.setattr(champions.ultra_market, "verify", lambda snapshot: manifest)
    monkeypatch.setattr(ultra_market_runner, "run", _fake_native(plan, manifest, cash=100000 + 4250))
    result = champions.run(env.config, env.db, "fita", report, tmp_path / "passe")
    assert result["status"] == champions.APPROVED and result["net"] == 42.5 and result["filled_entries"] == 3
    assert (tmp_path / "passe" / "carteira-nativa.json").is_file()
    assert (tmp_path / "passe" / "carteira-plano.json").is_file()
    assert (tmp_path / "passe" / "qualidade-da-fita.json").is_file() and "tape_alerts" not in result
    confirmation = campaign_presets.build(env.db, env.config, batch_id, "EURUSD")["groups"][0]["portfolio"][
        "tester_confirmation"]
    assert confirmation["status"] == champions.APPROVED and confirmation["receipt_path"] == result["receipt_path"]
    decision = asset_journey.summary(env.db, env.config, "EURUSD", SERIES)["decision"]
    assert decision["portfolio_ready"] is True and decision["portfolio_source"] == batch_id
    # Dia anômalo na fita: o passe não muda o veredito, mas registra o alerta e a razão.
    alert = dict(day="2026-10-27", reasons=["spread mediano 20 ticks (típico até 1)"])
    monkeypatch.setattr(champions.ultra_market, "diagnostics",
                        lambda snapshot: dict(coverage=dict(daily=[], anomalous_days=[alert])))
    flagged = champions.run(env.config, env.db, "fita", report, tmp_path / "passe-alerta")
    assert flagged["status"] == champions.APPROVED and flagged["tape_alerts"] == [alert]
    assert any("2026-10-27" in reason for reason in flagged["reasons"])


def test_native_pass_of_other_members_or_a_loss_keeps_the_portfolio_gated(env, tmp_path, monkeypatch):
    batch_id, _ = _champions(env)
    report = campaign_presets.build(env.db, env.config, batch_id, "EURUSD")
    plan = champions.freeze(report)
    manifest = _manifest(plan)
    monkeypatch.setattr(champions.ultra_market, "verify", lambda snapshot: manifest)
    monkeypatch.setattr(ultra_market_runner, "run", _fake_native(plan, manifest, cash=100000 - 500))
    result = champions.run(env.config, env.db, "fita", report, tmp_path / "perda")
    assert result["status"] == champions.REPROVED and result["reasons"]
    assert asset_journey.summary(env.db, env.config, "EURUSD", SERIES)["decision"]["portfolio_ready"] is False
    champions.record(env.db, dict(result, pass_id="outro", identity="outra-carteira", status=champions.APPROVED,
                                  finished_at="2999-01-01T00:00:00+00:00"))
    assert asset_journey.summary(env.db, env.config, "EURUSD", SERIES)["decision"]["portfolio_ready"] is False
    monkeypatch.setattr(ultra_market_runner, "run", _fake_native(plan, manifest, cash=0, status="portfolio_mismatch"))
    assert champions.run(env.config, env.db, "fita", report, tmp_path / "falha")["status"] == champions.INCOMPLETE


def test_journey_button_opens_the_champion_execution_flow(env):
    import tkinter as tk
    from mt5_extracao.ui.journey import AssetJourney
    from mt5_extracao.ui.theme import Theme
    from tests.test_asset_journey import _state

    try:
        root = tk.Tk()
    except tk.TclError as error:
        pytest.skip(str(error))
    opened = []
    laboratory = SimpleNamespace(open_champion_portfolio=lambda source, symbol: opened.append((source, symbol)))
    ui = SimpleNamespace(root=root, theme=Theme(root), app=SimpleNamespace(db_manager=env.db, config=env.config),
                         robots_panel=SimpleNamespace(robots=[]), laboratory_panel=laboratory,
                         run_bg=lambda work, done: done(work(), None))
    try:
        view = AssetJourney(root, SimpleNamespace(ui=ui, series_by_symbol={}))
        view.symbol = "EURUSD"
        view.state = _state()
        view.state["decision"].update(portfolio_ready=True, portfolio_source="matrix:m")
        view._render(view.state)
        _, portfolio = view.steps["decision"]["buttons"]
        assert not portfolio.instate(["disabled"])
        portfolio.invoke()
        assert opened == [("matrix:m", "EURUSD")]
    finally:
        root.destroy()


def test_experimental_ultra_runs_every_optimized_preset_in_the_native_portfolio(env, tmp_path, monkeypatch):
    from mt5_extracao.laboratory import campaign_comparison

    batch_id, (squeeze, bbrsi, pullback) = _publish(env, [
        ("mql5:hdk_squeeze", "M12", _trades(DAYS, 8, (20, -2, 15)), {}),
        ("mql5:hdk_bbrsi", "M10", _trades(DAYS, 12, (12, -1, 9)), {}),
        ("mql5:hdk_pullback", "M15", _trades(DAYS, 16, (7,)), {})])
    report = campaign_presets.build(env.db, env.config, batch_id, "EURUSD")
    group = report["groups"][0]
    assert group["experimental"]["undersampled"] == [pullback]
    assert group["experimental"]["tester_confirmation"] == champions.PENDING
    plan = champions.freeze(report, "experimental")
    assert {route["run_id"] for route in plan["routes"]} == {squeeze, bbrsi, pullback}
    assert plan["variant"] == "experimental" and plan["study"]["undersampled"] == [pullback]
    assert plan["identity"] == group["experimental"]["identity"] != champions.freeze(report)["identity"]
    manifest = _manifest(plan)
    champions.check_window(plan, manifest)
    monkeypatch.setattr(champions.ultra_market, "verify", lambda snapshot: manifest)
    monkeypatch.setattr(ultra_market_runner, "run", _fake_native(plan, manifest, cash=100000 + 6100))
    result = champions.run(env.config, env.db, "fita", report, tmp_path / "experimental", variant="experimental")
    assert result["status"] == champions.APPROVED and result["variant"] == "experimental"
    assert result["study_gap"] == round(61.0 - plan["study"]["full"]["net"], 2)
    group = campaign_presets.build(env.db, env.config, batch_id, "EURUSD")["groups"][0]
    assert group["experimental"]["tester_confirmation"]["status"] == champions.APPROVED
    assert group["portfolio"]["tester_confirmation"] == champions.PENDING   # cada carteira tem o seu passe
    data = group["comparison"]
    card = campaign_comparison.card("experimental", data, None, [{"pnl": 1.0, "segment": "search"}], 1000)
    assert any(note.startswith("Tester nativo aprovado: +61,00") for note in card["notes"])


def test_long_portfolio_passes_accept_hours_but_other_modes_stay_short():
    with pytest.raises(ValueError, match="1800"):
        ultra_market_runner.run(None, "fita", "saida", mode="ticks", timeout=3600)
    with pytest.raises(ValueError, match=str(ultra_market_runner.PORTFOLIO_TIMEOUT)):
        ultra_market_runner.run(None, "fita", "saida", mode="portfolio", timeout=ultra_market_runner.PORTFOLIO_TIMEOUT + 1)


def test_native_pass_can_run_in_a_private_copy_of_the_terminal(env, tmp_path, monkeypatch):
    from mt5_extracao.robots import sessions

    batch_id, _ = _champions(env)
    report = campaign_presets.build(env.db, env.config, batch_id, "EURUSD")
    plan = champions.freeze(report)
    manifest = _manifest(plan)
    copies, private = [], object()
    monkeypatch.setattr(sessions, "private_terminal",
                        lambda config, directory, symbol: copies.append((directory, symbol)) or private)
    fake = _fake_native(plan, manifest, cash=100000 + 100)

    def run(config, *args, **kwargs):
        assert config is private          # o Tester usa a cópia, não o terminal configurado
        return fake(config, *args, **kwargs)
    monkeypatch.setattr(champions.ultra_market, "verify", lambda snapshot: manifest)
    monkeypatch.setattr(ultra_market_runner, "run", run)
    result = champions.run(env.config, env.db, "fita", report, tmp_path / "passe", private_root=tmp_path / "copias")
    (directory, symbol), = copies
    assert symbol == "EURUSD" and directory.parent == tmp_path / "copias"
    assert result["private_terminal"] == str(directory) and result["status"] == champions.APPROVED


def test_portuguese_report_is_measured_and_a_finished_pass_can_be_concluded_again(env, tmp_path, monkeypatch):
    from mt5_extracao.laboratory import ultra_market_paired

    html = ("<tr><td>Rebaixamento Relativo do Saldo :</td><td>7.46% (8 611.73)</td>"
            "<td>Rebaixamento Relativo do Capital Líquido:</td><td>9.34% (10 943.14)</td></tr>")
    assert ultra_market_paired.drawdown(html) == 9.34
    batch_id, _ = _champions(env)
    report = campaign_presets.build(env.db, env.config, batch_id, "EURUSD")
    plan = champions.freeze(report)
    manifest = _manifest(plan)
    monkeypatch.setattr(champions.ultra_market, "verify", lambda snapshot: manifest)
    monkeypatch.setattr(ultra_market_runner, "run", _fake_native(plan, manifest, cash=100000 + 4250))
    first = champions.run(env.config, env.db, "fita", report, tmp_path / "passe")
    again = champions.conclude(env.db, tmp_path / "passe")
    assert again["status"] == first["status"] == champions.APPROVED and again["net"] == first["net"] == 42.5
    assert again["snapshot_sha256"] == first["snapshot_sha256"] and again["plan_sha256"] == plan["plan_sha256"]


def test_portfolio_bundle_compacts_the_guard_journal_without_touching_hadouken():
    from mt5_extracao.robots import ultra_market_portfolio as portfolio

    source = ("   bool ReserveRequest(const MqlTradeRequest &request,\n"
              "   static bool PersistJournal()\n   {\n"
              '      string text=SerializeJournal();if(text=="" || StringLen(text)>8388608)return false;\n   }\n'
              '   static bool ReconcileManagementActive(string &reason)\n   {\n'
              '         if(count>=65536 || ArrayResize(ids,count+1)!=count+1)return false;\n'
              '         ids[count++]=(ulong)StringToInteger(StringSubstr(name,StringLen(ManagementPrefix()),'
              'StringLen(name)-StringLen(ManagementPrefix())-2));\n'
              '      if(!ReconcileManagementOne(ids[i],detail))return false;\n   }\n')
    patched = portfolio._compact_guard(source)
    assert patched.count("static bool CompactJournal()") == 1 and patched.count("if(!CompactJournal())return false;") == 1
    assert patched.index("CompactJournal()") < patched.index("static bool PersistJournal()")
    reconcile = patched.split("static bool ReconcileManagementActive(", 1)[1]
    terminal = reconcile.index("state==HDK_RESERVATION_SETTLED || state==HDK_RESERVATION_REJECTED")
    validation = reconcile.index('if(!ManagementRecordValid(base)){reason="intenção de gestão inválida";return false;}')
    skip = reconcile.index("continue;", validation)
    assert terminal < validation < skip < reconcile.index("ids[count++]=id;")
    assert reconcile.index("ids[count++]=id;") < reconcile.index("ReconcileManagementOne(ids[i],detail)")
    with pytest.raises(ValueError, match="Contrato MQL5"):
        portfolio._compact_guard(source.replace("SerializeJournal()", "Serialize()"))


def test_portfolio_bundle_sizes_the_lot_inside_the_budget_instead_of_refusing():
    from pathlib import Path
    from mt5_extracao.robots import catalog, ultra_market_portfolio as portfolio
    from mt5_extracao.laboratory import ultra_market_portfolio_audit as audit

    from mt5_extracao import services
    try:
        config = services.load_config(services.resolve_config_path("config/config.ini"))
    except (OSError, ValueError):
        config = None
    roots = [root for root in catalog.library_dirs(config) if (root / "Include" / portfolio._ENGINE).is_file()]
    if not roots:
        pytest.skip("referência HADOUKEN ausente")
    include = roots[0] / "Include"
    guard = portfolio._compact_guard((include / portfolio._GUARD).read_text(encoding="utf-8-sig"))
    assert guard.count("static bool BudgetRoom(") == 1 and guard.index("BudgetRoom(") < guard.index("bool ReserveRequest(")
    risk = portfolio._step_down_lot((include / portfolio._RISK).read_text(encoding="utf-8-sig"))
    assert "while(final_risk>budget" in risk and risk.count('reason="lote final excede o risco autorizado pelo preset"') == 1
    canonical = (include / portfolio._ENGINE).read_text(encoding="utf-8-sig")
    engine = portfolio._engine(canonical, 3)
    filtered = portfolio._engine(canonical, 3, entry_cost=True)
    assert "Ultra7EntryCost" not in engine
    assert filtered.index("double sent_stop = UltraSentStop(stop);") < filtered.index("Ultra7EntryCost(tick,buy,price,sent_stop)")
    assert filtered.index("Ultra7EntryCost(tick,buy,price,sent_stop)") < filtered.index("g_risk.CalcLot(_Symbol")
    assert engine.count("UltraFitLot(owner_3, InpMagicNumber, type, price, sent_stop, lot, risk_money);") == 1
    # O risco do lote é medido com o stop arredondado que o executor envia, não com o stop cru do sinal.
    assert "g_risk.CalcLot(_Symbol, type, price, sent_stop, lot, risk_money, reason)" in engine
    host = (Path(portfolio.__file__).with_name("templates") / "UltraMarketPortfolio.mq5.tmpl").read_text(encoding="utf-8")
    assert host.index("void UltraFitLot(") < host.index("$includes") and "double UltraSentStop(" in host
    # A folga global não reduz o lote: só a do robô (diferença de base patrimônio × saldo) é corrigida.
    fit = host[host.index("void UltraFitLot("):host.index("$includes")]
    assert "BudgetRoom(magic,_Symbol,room,global_room,reason)" in fit and "MathMin" not in fit
    rows = audit._records("x MT5X_ULTRA_PORTFOLIO|FIT|9701901|1|0.66000000|0.65000000|502.71|495.10|496.40\n")
    assert rows["FIT"] == [["9701901", "1", "0.66000000", "0.65000000", "502.71", "495.10", "496.40"]]


def test_frozen_plan_repeats_the_same_portfolio_and_rejects_edits(env, tmp_path, monkeypatch):
    batch_id, _ = _champions(env)
    report = campaign_presets.build(env.db, env.config, batch_id, "EURUSD")
    plan = champions.freeze(report)
    path = tmp_path / "carteira-plano.json"
    path.write_text(json.dumps(plan), encoding="utf-8")
    assert champions.frozen(path) == plan
    manifest = _manifest(plan)
    monkeypatch.setattr(champions.ultra_market, "verify", lambda snapshot: manifest)
    monkeypatch.setattr(ultra_market_runner, "run", _fake_native(plan, manifest, cash=100000 + 700))
    result = champions.run(env.config, env.db, "fita", None, tmp_path / "passe", plan=champions.frozen(path))
    assert result["plan_sha256"] == plan["plan_sha256"] and result["status"] == champions.APPROVED
    edited = dict(plan, cap_pct="2.0")
    path.write_text(json.dumps(edited), encoding="utf-8")
    with pytest.raises(ValueError, match="assinatura"):
        champions.frozen(path)


def test_agent_journal_split_at_midnight_is_joined_before_comparison(tmp_path):
    from mt5_extracao.robots import ultra_runner

    agent = tmp_path / "logs" / "Tester" / "Agent-127.0.0.1-1" / "logs"
    agent.mkdir(parents=True)
    marker = "MT5X_ULTRA_PORTFOLIO|"
    (agent / "20261201.log").write_text(f"a {marker}BAR|1\n", encoding="utf-16")
    (agent / "20261202.log").write_text(f"b {marker}BAR|2\n", encoding="utf-16")
    with pytest.raises(ValueError, match="divergem"):
        ultra_runner._marked(sorted(agent.glob("*.log")), marker)
    joined = ultra_market_runner._join_daily(sorted(agent.glob("*.log")))
    assert [path.name for path in joined] == ["journal-completo.log"]
    path, records = ultra_runner._marked(joined, marker)
    assert records == ["BAR|1", "BAR|2"]


def test_conclude_uses_the_reconciled_receipt_from_the_resume(env, tmp_path, monkeypatch):
    batch_id, _ = _champions(env)
    report = campaign_presets.build(env.db, env.config, batch_id, "EURUSD")
    plan = champions.freeze(report)
    manifest = _manifest(plan)
    monkeypatch.setattr(champions.ultra_market, "verify", lambda snapshot: manifest)
    monkeypatch.setattr(ultra_market_runner, "run", _fake_native(plan, manifest, cash=0, status="failed"))
    first = champions.run(env.config, env.db, "fita", report, tmp_path / "passe")
    assert first["status"] == champions.INCOMPLETE
    original = Path(first["receipt_path"])
    reconciled = original.parent / "reconciled"
    reconciled.mkdir()
    receipt = json.loads(original.read_text(encoding="utf-8"))
    (reconciled / "report.htm").write_text((original.parent / "report.htm").read_text(encoding="utf-8"), encoding="utf-8")
    receipt.update(status="portfolio_matches", receipt_path=str(reconciled / "receipt.json"),
                   comparison=dict(receipt["comparison"], final=dict(cash=100000 + 900)))
    (reconciled / "receipt.json").write_text(json.dumps(receipt), encoding="utf-8")
    again = champions.conclude(env.db, tmp_path / "passe")
    assert again["status"] == champions.APPROVED and again["net"] == 9.0
