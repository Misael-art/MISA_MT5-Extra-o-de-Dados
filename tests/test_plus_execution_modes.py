"""A comparação fixa a entrada, as regras e a revisão dos custos do ensaio antes de mostrar alternativas."""
import pandas as pd
import pytest
from sqlalchemy import text

from mt5_extracao.robots import backtest, catalog, store
from mt5_extracao.strategies.backtester import EXIT_REASONS, BacktestConfig, SymbolSpec
from mt5_extracao.trade_analytics import commands, ledger
from mt5_extracao.trade_analytics.execution import engine, runner
from tests.test_mt5_plus_studies import env, _bars
from tests.test_plus_batch_review import BODY, _review, _submit, wait

COMPARE = "/api/trades/compare"
QUALIFY = "/api/trades/qualification"


def test_use_bound_settings_instead_of_current_preferences_and_show_both_sides(env):
    client, ctx = env()
    options = dict(BODY, methods=["fixed_r", "temporal_v1"], strategy_params={"python:ema_atr": {"fast":11}},
                   method_values={"target_r":1.8}, study_risk_pct=.4,
                   study_costs=dict(account_currency="BRL", commission_per_lot=.8, slippage_points=1))
    plan = _review(client, options)
    assert plan["eligible"] == 3, plan["counts"]
    batch = wait(client, _submit(client, plan).json())
    assert batch["state"] == "concluido"
    runs = store.load_runs(ctx.db)
    assert len(runs) == 3
    if "STRATEGY" not in ctx.config:
        ctx.config.add_section("STRATEGY")
    ctx.config["STRATEGY"].update(dict(initial_equity="12", commission_per_lot="90", slippage_points="100"))
    # Mesmo a tabela e o instrumento de hoje têm de ser ignorados.
    ctx.db.save_ohlcv_data("X","5 minutos",_bars(800, drift=50))
    ctx.db.save_symbol_spec("X",dict(point=.1, digits=1, tick_size=.1, tick_value=100., volume_min=1.,
                                    volume_step=1., volume_max=50., contract_size=1000., spread=10.,
                                    currency_profit="BRL"),source="synthetic_test")
    for record in runs:
        run = record["run_id"]
        assert record["metrics"]["trades"] > 0
        q = client.get(QUALIFY, params={"run":run}).json()
        from mt5_extracao.composition.ultra_gradients import MODES
        assert len(q["allowed_modes"]) == 11 and set(MODES) <= set(q["allowed_modes"]), q
        assert set(q["blocked"]) == {"martingale", "anti_martingale"}
        answer = client.post(COMPARE, json=dict(run=run,modes=q["allowed_modes"]))
        assert answer.status_code == 200, answer.text
        data = answer.json()
        assert data["study_only"] and not data["activation_authorized"]
        assert data["binding"]["manifest"] == record["data_manifest_id"]
        assert data["binding"]["parameters"]["fast"] == 11
        settings = data["binding"]["settings"]
        assert settings["commission_per_lot"] == .8 and settings["slippage_points"] == 1
        assert settings["risk_per_trade"] == .004 and settings["initial_equity"] == 100000
        original = data["modes"]["ponto_fixo"]
        assert original["metrics"]["net"] == pytest.approx(record["metrics"]["net_profit"],abs=1.e-6)
        for mode in data["modes"].values():
            assert mode["metrics"]["n"] == record["metrics"]["trades"]
            assert sum(s["n"] for s in mode["sides"].values()) == mode["metrics"]["n"]
            assert sum(s["net"] for s in mode["sides"].values()) == pytest.approx(mode["metrics"]["net"])
    assert len(ledger.runs(ctx.db)) == len(runs)


def test_deny_generic_backtest_in_api_and_cli_even_if_contract_has_been_updated(env):
    client, ctx = env()
    db = ctx.db
    db.save_ohlcv_data("BBB", "5 minutos", _bars(800))
    robot = catalog.get_robot(catalog.load_catalog(None,db), "python:donchian")
    record = backtest.run_python(db,None,robot,"BBB","M5")
    run = record["run_id"]
    assert not record["metrics"]["spec_known"] and record["metrics"]["trades"]
    db.save_symbol_spec("BBB", dict(point=.01, digits=2, tick_size=.01, tick_value=1., volume_min=1.,
                                      volume_step=1., volume_max=100., contract_size=100., spread=1.,
                                      currency_profit="BRL"), source="synthetic_test")
    q = client.get(QUALIFY, params={"run":run}).json()
    assert not q["allowed_modes"] and "contrato" in q["reason"]
    assert client.post(COMPARE, json=dict(run=run)).status_code == 400
    with pytest.raises(ValueError, match="contrato"):
        commands.compare_data(db,None,run)


def test_reference_does_not_cover_up_lost_trades_mismatches_or_a_changed_ledger(env, monkeypatch):
    client, ctx = env()
    robot = catalog.get_robot(catalog.load_catalog(None,ctx.db),"python:donchian")
    run = backtest.run_python(ctx.db,None,robot,"X","M5")["run_id"]
    assert client.post(COMPARE, json=dict(run=run, modes=["alvo_r","alvo_r"])).status_code == 400
    original = engine.simulate
    called = []

    def corrupted(*args, **kwargs):
        result = original(*args, **kwargs)
        called.append(True)
        result.trades[0].pnl += .01
        return result

    with monkeypatch.context() as m:
        m.setattr(engine,"simulate",corrupted)
        with pytest.raises(ValueError,match="diverge do livro"):
            runner.compare(ctx.db,None,run,["trailing_atr"],save=True)
        assert called == [True]
    def changed_curve(*args, **kwargs):
        result = original(*args, **kwargs)
        result.floating_equity.iloc[0] += .01
        return result

    with monkeypatch.context() as m:
        m.setattr(engine,"simulate",changed_curve)
        with pytest.raises(ValueError,match="curva floating_equity"):
            runner.compare(ctx.db,None,run,["trailing_atr"],save=True)
    assert len(ledger.runs(ctx.db)) == 1
    with ctx.db.engine.begin() as conn:
        conn.execute(text("UPDATE _trade_ledger SET volume=volume+1 WHERE seq=0 AND run_id=:r"),dict(r=run))
    response = client.post(COMPARE,json=dict(run=run))
    assert response.status_code == 400 and "volume" in response.text


def single(direction, bars, *, stop=102., target=None, policy=None, spec=None):
    row = dict(entry_time=bars.time.iloc[0], exit_time=bars.time.iloc[-1], stop_price=stop,
               exit_reason="fim dos dados", entry_price=100., target_price=target,
               volume=2., direction=direction, seq=0)
    return engine.simulate(pd.DataFrame([row]), bars, spec or SymbolSpec(point=.01, tick_size=.01, tick_value=1.),
                           BacktestConfig(), policy or engine.ExitPolicy(), execution_timeframe="M5")


def test_sell_open_spread_is_an_executable_extreme_and_paid_at_the_stop():
    bars = _bars(3, start="2025-01-01 09:55")
    bars[["open","high","low","close"]] = [100.,100.2,99.5,100.]
    spec = SymbolSpec(point=.01, tick_size=.01, tick_value=1., spread_by_hour=(2.,)*24,
                      spread_at_open=(310.,)*24)
    sim = single(-1, bars, spec=spec)
    trade = sim.trades[0]
    assert trade.exit_price == pytest.approx(103.10) and trade.exit_time == bars.time.iloc[1]
    assert trade.pnl == pytest.approx(-620.)
    assert trade.exit_reason == "stop"


@pytest.mark.parametrize("side", [1, -1])
def test_missing_eod_uses_next_open_and_expires_after_gap(side):
    bars = _bars(3)
    bars["time"] = pd.to_datetime(["2025-01-01 23:40", "2025-01-01 23:45", "2025-01-02 04:00"])
    bars[["open","high","low","close"]] = [100.,100.2,99.5,100.]
    bars.loc[2,["open","high","low","close"]] = [101.,101.5,100.,100.]
    policy = engine.ExitPolicy(eod_exit=True)
    trade = single(side,bars,policy=policy,stop=100-2*side).trades[0]
    assert trade.exit_reason == EXIT_REASONS["eod_gap"]
    assert trade.exit_time == bars.time.iloc[2] and trade.exit_price == pytest.approx(101.+(.01 if side < 0 else 0))
    bars.loc[2,["open","high","low","close"]] = 100-4*side
    trade = single(side,bars,policy=policy,stop=100-2*side).trades[0]
    assert trade.exit_reason == EXIT_REASONS["stop"]


def test_partial_beyond_take_profit_never_increases_net_and_frozen_level_is_obeyed():
    bars = _bars(2)
    bars[["open","high","low","close"]] = [100.,104.5,99.,100.]
    policy = engine.ExitPolicy(partial_r=2, partial_fraction=.5)
    trade = single(1,bars,policy=policy,stop=98.,target=102.).trades[0]
    assert trade.exit_reason == EXIT_REASONS["target"] and trade.pnl == pytest.approx(400.)
    bars.loc[1,["open","high","low","close"]] = [100.,100.,97.,99.]
    spec = SymbolSpec(point=.01,tick_size=.01,tick_value=1.,execution_profile={"freeze_level":500})
    trade = single(1,bars,policy=policy,stop=98.,spec=spec).trades[0]
    assert trade.exit_reason == EXIT_REASONS["stop"] and trade.pnl == pytest.approx(200.)

def test_method_scope_makes_backtest_and_execution_capabilities_explicit(env):
    client, _ = env()
    options = client.get("/api/backtests/options").json()["operational"]
    catalog = {row["component"]:row for row in options["routes"]}
    assert len(options["methods"]) == 13
    assert catalog["Entrada pendente"]["place"] == "Lote com Gradiente"
    assert "stop-limit" in catalog["Entrada pendente"]["action"]
    assert "Gradiente" in catalog["Adições à posição"]["action"]
    assert catalog["Compra e venda"]["place"] == "Estratégia"
    assert "abertura seguinte" in catalog["Compra e venda"]["action"]
    modes = client.get("/api/trades/modes").json()["modes"]
    assert all(m["help"] and m["name"] in " ".join(row["action"] for row in catalog.values()) for m in modes)

def test_legacy_coverage_reports_missing_stops_prices_and_approximate_times(env):
    client, ctx = env()
    t = _bars(4).time
    first = dict(entry_time=t[0],exit_time=t[2],direction=1,volume=1.,entry_price=100.,
                 stop_price=98.,exit_price=100.,exit_reason="fim dos dados",pnl=0.)
    rows = [first, dict(first, entry_time=t[1]+pd.Timedelta(seconds=5)),
            dict(first,volume=None),dict(first,entry_price=None),dict(first,stop_price=None)]
    def save():
        ledger.save_trades(ctx.db, "diagnostico", rows, robot_key="legacy", symbol="X", timeframe="M5",
                           source="imported")
    save()
    request = dict(run="diagnostico",modes=["ponto_fixo"])
    response = client.post(COMPARE,json=request)
    assert response.status_code == 200, response.text
    answer = response.json()
    assert answer["binding"] is None
    assert answer["modes"]["ponto_fixo"]["coverage"] == dict(total=5, used=2, skipped=3, approximate=1)
    rows.append(dict(first, direction=None))
    save()
    assert client.post(COMPARE,json=request).status_code == 400
    rows[-1] = dict(first,symbol="Y")
    save()
    assert client.post(COMPARE,json=request).status_code == 400


def test_parameters_are_reviewable_and_only_apply_to_the_selected_gradient(env):
    client, ctx = env()
    robot = catalog.get_robot(catalog.load_catalog(None, ctx.db), "python:donchian")
    run = backtest.run_python(ctx.db, None, robot, "X", "M5")["run_id"]
    key = "gradiente_reposicao"
    body = dict(run=run, modes=[key])
    for invalid in ({key: {"niveis": True}}, {"gradiente_fixo": {}}, {key: {"extra": 1}},
                    {key: {"niveis": 12}}, {key: {"fator_lote": False}}, [key]):
        assert client.post(COMPARE, json=dict(body, parameters=invalid)).status_code == 400
    data = client.post(COMPARE, json=dict(body, parameters={key: {"niveis": 1, "espacamento_pontos": 10}})).json()
    row = data["modes"][key]
    assert row["parameters"]["niveis"] == 1
    assert row["metrics"]["gradient"]["peak_positions"] <= 3
    assert row["metrics"]["gradient"]["cycles"] == row["metrics"]["n"]
    assert row["metrics"]["gradient"]["additions"] == row["additions"]
