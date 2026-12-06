from decimal import Decimal
import csv
import json

import pytest

from mt5_extracao.experiments.schema import digest
from mt5_extracao.laboratory import champion_portfolio, portfolio_context, trajectory_study, ultra_market
from mt5_extracao.laboratory.ultra_market_portfolio_audit import _deals
from mt5_extracao.robots.ultra_market_portfolio import _COMPAT_SPEC, MARKER


DAY = 86_400_000


def frozen_tape(folder, market, begin):
    symbol, currency, tick, step, mode = market
    folder.mkdir()
    contract = dict.fromkeys(_COMPAT_SPEC, 1)
    contract.update(point=tick, trade_tick_size=tick, volume_step=step, trade_calc_mode=mode,
                    currency_profit=currency, trade_contract_size=10)
    account = dict(currency=currency, leverage=100, margin_mode=2, currency_digits=2)
    time = dict(basis="mt5_raw_clock", start_msc=begin, end_msc=begin + DAY)
    name = f"{begin // 1000}-{(begin + DAY) // 1000}.csv"
    rows = [(30_000, 104, 106), (40_000, 100, 101), (50_000, 97, 98), (60_000, 102, 103)]
    with (folder / name).open("w", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(ultra_market.TICK_FIELDS)
        writer.writerows((begin + offset, bid * tick, ask * tick, 0, 0, 6, 0) for offset, bid, ask in rows)
    block = dict(file=name, start_msc=begin, end_msc=begin + DAY, rows=len(rows), sha256=ultra_market._sha(folder / name))
    manifest = dict(schema=ultra_market.SCHEMA, symbol=symbol, account=account, time=time, blocks=[block],
                    source=dict(server="QA-Demo", mode="demo", provider="mt5", origin="test", copy_mode="all"),
                    coverage=dict(executable=True, rows=len(rows), off_grid=0, last_msc=begin + rows[-1][0]),
                    contract=dict(current=contract))
    manifest["manifest_hash"] = digest(manifest)
    (folder / "manifest.json").write_text(json.dumps(manifest))
    return manifest


def training_plan(manifest):
    routes = [dict(strategy=kind, timeframe=tf, run_id=kind + "-base", magic=champion_portfolio.MAGIC_BASE + i,
                   risk_pct="0.5", inputs={"InpRiskPct": "0.5"})
              for i, (kind, tf) in enumerate((("ema_atr", "M15"), ("donchian", "H1")))]
    plan = dict(schema=champion_portfolio.SCHEMA, symbol=manifest["symbol"], clock="mt5_raw_clock",
                source="synthetic", identity="carteira", routes=routes, cap_pct="1.0", deposit_cents=100_000,
                leverage=100, variant="experimental", hours=[], max_spread_points=0, study=dict(full=dict(net=0, n=2)),
                account_currency=manifest["account"]["currency"], **{k: manifest["time"][k] for k in ("start_msc", "end_msc")})
    return dict(plan, plan_sha256=digest(plan))


def stored_pass(folder, plan, manifest, returns, *, tag):
    tick, step = (Decimal(str(manifest["contract"]["current"][key])) for key in ("trade_tick_size", "volume_step"))
    folder.mkdir()
    (folder / "carteira-plano.json").write_text(json.dumps(plan))
    root = folder / "tester" / tag
    root.mkdir(parents=True)
    report = root / "report.htm"
    report.write_text("<tr><td>Equity Drawdown Relative:</td><td>2.00% (100.00)</td></tr>")
    journal = root / "agent.log"
    start = manifest["time"]["start_msc"]
    raw = []
    for i, pnl in enumerate(returns):
        magic = plan["routes"][0]["magic"]
        buy = i % 2 == 0
        for opened in (True, False):
            stamp, price = (20_000, 100) if opened else (65_000, 101 if buy else 99)
            raw.append(list(map(str, [i * 2 + (1 if opened else 2), magic, i + 1, i + 5, start + stamp,
                "DEAL_ENTRY_IN" if opened else "DEAL_ENTRY_OUT", "DEAL_TYPE_BUY" if opened == buy else "DEAL_TYPE_SELL",
                "DEAL_REASON_EXPERT", step, tick * price, tick * (96 if buy else 104) if opened else 0,
                0, -0.01 if opened else 0, 0, 0, 0 if opened else Decimal(pnl + 1) / 100])))
    lines = [MARKER + "DEAL|" + "|".join(row) for row in raw]
    if "context_policy" in plan:
        lines.append(MARKER + "ULTRA7_CONTEXT|" + digest(plan["context_policy"]))
    journal.write_text("\n".join(lines))
    path = root / "receipt.json"
    status = "portfolio_matches"
    stats = dict(issues=[], deals=list(_deals(raw, tick, step)), peak=dict(chronological=2),
                 final=dict(audit_confirmed=True, settled=True, open_positions=0, pending_orders=0,
                            cash=plan["deposit_cents"] + sum(returns)),
                 ultra7=dict(peak_margin_cents=900, lowest_free_margin_cents=4000),
                 owners=[dict(key="ema_atr", magic=plan["routes"][0]["magic"], evaluated_bars=80,
                              signal_bars=len(returns), entries=len(returns), refused={})])
    config = dict(filter_hours=False, plan_sha256=digest(plan), deposit_cents=plan["deposit_cents"])
    if "context_policy" in plan:
        config["context_policy_sha256"] = digest(plan["context_policy"])
    receipt = dict(status=status, mode="portfolio", tester_model="4", manifest_hash=manifest["manifest_hash"],
                   journal=journal.name, journal_sha256=ultra_market._sha(journal), comparison=stats,
                   report_sha256=ultra_market._sha(report), ultra7=config,
                   canonical_files={"guard": "test"}, receipt_path=str(path))
    path.write_text(json.dumps(receipt))
    (folder / "carteira-nativa.json").write_text(json.dumps(dict(receipt_status=status, receipt_path=str(path),
        snapshot_sha256=manifest["manifest_hash"], plan_sha256=plan["plan_sha256"])))
    return path


@pytest.mark.parametrize("market", [("FUTURE.QA", "BRL", .25, 1, 1), ("TOKEN.QA", "CAD", .0001, .001, 2)])
def test_calibrates_from_training_ticks_and_compares_all_native_effects(tmp_path, market):
    source, target = tmp_path / "training", tmp_path / "evaluation"
    train = frozen_tape(source, market, DAY)
    eval_ = frozen_tape(target, market, 3 * DAY)
    old = tmp_path / "old"
    stored_pass(old, training_plan(train), train, [70, -35], tag="training")
    blocked = tmp_path / "blocked"
    with pytest.raises(ValueError, match="depois"):
        trajectory_study.prepare(old, source, source, blocked, rule="duration", minimum=2, scale_bps=10000)
    assert not blocked.exists()

    output = tmp_path / "plans"
    evaluation_block = target / eval_["blocks"][0]["file"]
    held_block = tmp_path / "blind"
    evaluation_block.rename(held_block)
    study = trajectory_study.prepare(old, source, target, output, rule="giveback", minimum=2,
                                     scale_bps=10000, giveback_bps=5000)
    held_block.rename(evaluation_block)
    summary = study["calibration"]["references"]["ema_atr-base"]["metrics"]
    assert set(summary["all"]) == set(trajectory_study.METRICS)
    assert summary["gain"]["mfe_r"]["mean"] == 1 and summary["loss"]["mfe_r"]["mean"] == .5
    assert summary["all"]["entry_crosses"]["mean"] == 2
    policy = study["candidate"]["context_policy"]["trajectory"]
    assert policy["routes"] == {"ema_atr-base": {"giveback": dict(trigger_r_bps=7500, fraction_bps=5000)}}
    assert study["candidate"]["routes"] == study["control"]["routes"]
    native, _ = portfolio_context.native_policy(study["candidate"])
    assert "UltraPathTrigger[2]={7500,0}" in native and "tick.bid : tick.ask" in native
    assert "UltraContextExit" not in portfolio_context.native_policy(study["control"])[0]

    control, candidate = tmp_path / "control", tmp_path / "candidate"
    stored_pass(control, study["control"], eval_, [100, -90, -40], tag="control")
    path = stored_pass(candidate, study["candidate"], eval_, [95, -20], tag="candidate")
    result = trajectory_study.compare(output / "estudo.json", target, control, candidate, tmp_path / "compared.json")
    delta = result["delta_candidate_minus_control"]
    assert delta["net_cents"] == 105 and delta["entries"] == -1 and delta["profit_factor"] > 0
    assert delta["traded_lots"] == pytest.approx(-2 * market[3])
    assert (delta["turnover_quote"] is None) == (market[4] == 1)
    assert result["trajectory_metrics"]["control"]["ema_atr-base"]["loss"]["mfe_r"]["n"] == 2
    assert not result["activation_authorized"]

    receipt = json.loads(path.read_text())
    receipt["comparison"]["deals"][0]["steps"] += 1
    path.write_text(json.dumps(receipt))
    with pytest.raises(ValueError, match="livro final"):
        trajectory_study.compare(output / "estudo.json", target, control, candidate, tmp_path / "bad.json")


def test_duration_candidate_and_minimum_are_bound_to_routes(tmp_path):
    market = ("STOCK.QA", "BRL", .01, 1, 32)
    source, target = tmp_path / "training", tmp_path / "evaluation"
    train = frozen_tape(source, market, DAY)
    frozen_tape(target, market, 3 * DAY)
    old = tmp_path / "old"
    stored_pass(old, training_plan(train), train, [70, -35], tag="training")
    candidate = trajectory_study.prepare(old, source, target, tmp_path / "enough", rule="duration", minimum=2,
                                         scale_bps=20000)["candidate"]
    native, _ = portfolio_context.native_policy(candidate)
    assert "slot==0 && ultra_msc-opened>=2*60000L" in native and "slot==1" not in native
    blocked = trajectory_study.prepare(old, source, target, tmp_path / "short", rule="duration", minimum=3,
                                       scale_bps=10000)
    assert blocked["status"] == "insufficient_sample" and blocked["candidate"] is None
    assert not (tmp_path / "short" / "candidato.json").exists()


def test_champion_cli_accepts_frozen_plan_without_campaign(tmp_path, monkeypatch, capsys):
    from mt5_extracao import cli

    manifest = frozen_tape(tmp_path / "eval", ("FX.QA", "CAD", .0001, .01, 0), DAY)
    plan = training_plan(manifest)
    plan_path = tmp_path / "plan.json"
    plan_path.write_text(json.dumps(plan))

    def run(_config, _db, snapshot, report, output, **kwargs):
        assert kwargs["plan"] == plan and report is None and snapshot == tmp_path / "eval"
        return {"status": "estudo_pareado", "result_path": str(output / "carteira-nativa.json")}

    monkeypatch.setattr(champion_portfolio, "run", run)
    assert cli.main(["--json", "--db", str(tmp_path / "cli.sqlite"), "laboratory", "champion-portfolio",
                     "--plan", str(plan_path), "--snapshot", str(tmp_path / "eval"),
                     "--out", str(tmp_path / "result")]) == 0
    assert json.loads(capsys.readouterr().out)["data"]["status"] == "estudo_pareado"


def test_trajectory_cli_help(capsys):
    from mt5_extracao import cli

    for action, flag in (("trajectory-prepare", "--scale-bps"), ("trajectory-compare", "--control-pass")):
        with pytest.raises(SystemExit) as completed:
            cli.main(["laboratory", action, "--help"])
        assert completed.value.code == 0
        assert flag in capsys.readouterr().out
