"""Regressões monetárias do Plus. Nenhuma ordem ou conta real."""
from dataclasses import replace
from types import SimpleNamespace

import pytest

from mt5_extracao.analytics import datasets
from mt5_extracao.api.contracts_view import observe
from mt5_extracao.database_manager import DatabaseManager
from mt5_extracao.strategies import ExitRules, specs
from mt5_extracao.strategies.backtester import BacktestConfig, SymbolSpec, run_backtest
from mt5_extracao.strategies.contract import assessment
from tests.market_data import random_walk
from tests.test_backtester import Manual, bars, SPEC
from tests.test_mt5_plus_api import authed, LiveFake, make_client


class Reference(LiveFake):
    def account_info(self):
        account = super().account_info()
        account.currency = "USD"
        return account

    def symbol_info(self, symbol):
        return SimpleNamespace(name=symbol, point=.00001, digits=5, trade_tick_size=.00001, trade_tick_value=1.,
                               currency_profit="USD", volume_min=.01, volume_max=100., volume_step=.01,
                               trade_contract_size=100000., spread=3, ask=1.16627, bid=1.16624,
                               trade_stops_level=2, trade_freeze_level=1, trade_calc_mode=0, currency_margin="EUR",
                               swap_mode=1, swap_long=-1., swap_short=.2, swap_rollover3days=3)

    def order_calc_profit(self, action, symbol, volume, entry, close):
        return (1 if action == 0 else -1) * 100000 * volume * (close-entry)

    def order_calc_margin(self, action, symbol, volume, price):
        return volume * price * 1000

    def order_send(self, *args):
        pytest.fail("Coleta não pode enviar ordens")


def contract():
    fake = Reference()
    values = observe("EURUSD", vars(fake.account_info()), lambda name, *args: getattr(fake, name)(*args))
    return specs.to_symbol_spec("EURUSD", values)


def test_observation_is_local_authenticated_and_frozen_not_backdated(tmp_path, make_client):
    fake = Reference()
    with_db = DatabaseManager(db_path=str(tmp_path / "base.db"))
    with_db.save_ohlcv_data("EURUSD", "1 minuto", random_walk(500, freq="min"))
    client, guard = make_client(backend=fake)
    url, body = "/api/data/contracts", {"symbols": ["EURUSD"], "calibrate": True}
    assert client.post(url, json=body).status_code == 403
    authed(client, guard)
    assert client.post(url, json={"symbols": ["outra"]}).status_code == 422
    response = client.post(url, json=body)
    assert response.status_code == 200, response.text
    row, = response.json()["items"]
    assert row["ok"] and not row["contract"]["historical"] and "não há ticks" in row["calibration"]
    assert row["reference"]["buy"]["gain"] == pytest.approx(100.)
    assert row["reference"]["sell"]["loss"] == pytest.approx(100.)
    snapshot = datasets.capture(with_db, "EURUSD", "M1")
    assert snapshot.spec.execution_profile["server"] == "Fake-Demo" and "login" not in str(snapshot.spec_row)
    assert snapshot.spec.provenance["specification_status"] == "unknown"
    fake.order_calc_profit = lambda *a: 9999
    assert client.post(url, json=body).json()["observed"] == 0
    assert with_db.get_symbol_spec("EURUSD")["execution_profile"] == snapshot.spec_row["execution_profile"]
    datasets.declare_source(with_db, {"server": "outra"})
    assert client.post(url, json=body).status_code == 409
    with_db.engine.dispose()


@pytest.mark.parametrize("name", ["point", "trade_tick_size", "trade_tick_value", "volume_min", "volume_step",
                                  "volume_max", "trade_contract_size", "currency_profit"])
def test_no_synthetic_defaults_can_enter_observed_cache(name):
    info = Reference().symbol_info("EURUSD")
    setattr(info, name, 0)
    with pytest.raises(ValueError):
        specs.checked_spec("EURUSD", info)


def test_changed_owner_discards_observation(make_client, tmp_path):
    class Switched(Reference):
        switched = False

        def symbol_info(self, symbol):
            self.switched = True
            return super().symbol_info(symbol)

        def account_info(self):
            account = super().account_info()
            if self.switched:
                account.login += 1
            return account

    db = DatabaseManager(db_path=str(tmp_path / "base.db"))
    db.save_ohlcv_data("EURUSD", "1 minuto", random_walk(100, freq="min"))
    client = authed(*make_client(backend=Switched()))
    result = client.post("/api/data/contracts", json={"symbols": ["EURUSD"]}).json()
    assert result["observed"] == 0 and "mudou" in result["items"][0]["message"]
    assert db.get_symbol_spec("EURUSD") is None
    db.engine.dispose()


def test_wrong_side_sell_is_blocked_before_sizing_and_tick_size_changes_outcome():
    data = bars([[1.20000, 1.20002, 1.19998, 1.20000]] * 2, start="2025-01-06 09:00", freq="min", spread=3)
    cfg = BacktestConfig(initial_equity=90000)
    sell = Manual(short=[0], stop={0: 1.20015499})
    generic = run_backtest(data, sell, SymbolSpec(known=False), cfg)
    assert not generic.trades and generic.metrics["entry_vetoes"] == {"invalid_stop": 1}
    assert generic.metrics["entry_veto_examples"][0]["close_side"] == pytest.approx(1.23)
    observed = run_backtest(data, sell, contract(), cfg)
    trade, = observed.trades
    assert trade.entry_price == 1.20000 and trade.exit_price == pytest.approx(1.20003)
    assert trade.stop_price == 1.20015 and trade.volume == 60.00
    assert trade.pnl == pytest.approx(-180.00)
    assert observed.metrics["peak_margin"] == pytest.approx(60*1200)
    assert assessment(contract(), cfg, currency="BRL")["state"] == "blocked"


@pytest.mark.parametrize("direction", [1, -1])
def test_min_distance_and_margin_for_both_sides(direction):
    data = bars([[1.16624] * 4] * 2, freq="min", spread=3)
    signal = {"long" if direction == 1 else "short": [0]}
    invalid = run_backtest(data, Manual(**signal, rules=ExitRules(stop_points=4)), contract())
    assert invalid.metrics["entry_vetoes"] == {"invalid_stop": 1}
    fixed = Manual(**signal, rules=ExitRules(signal_only_lots=1))
    refused = run_backtest(data, fixed, contract(), BacktestConfig(initial_equity=1167))
    assert refused.metrics["entry_vetoes"] == {"insufficient_margin": 1}
    assert refused.skipped_min_lot == 0
    assert not refused.trades and refused.metrics["entry_veto_examples"][0]["cost"] == pytest.approx(3)
    accepted = run_backtest(data, fixed, contract(), BacktestConfig(initial_equity=1200))
    assert len(accepted.trades) == 1
    assert accepted.metrics["entry_attempts"] == 1 and not accepted.metrics["entry_vetoes"]


@pytest.mark.parametrize("compound", [True, False])
def test_insolvency_from_real_gap_is_retained_but_never_counted_as_lot(compound):
    data = bars([[100]*4, [100]*4, [1]*4, [100]*4, [100]*4], freq="min")
    result = run_backtest(data, Manual(long=[0, 3], stop={0: 99, 3: 99}), SPEC,
                          BacktestConfig(initial_equity=100, risk_per_trade=.1, compound=compound))
    assert len(result.trades) == 1 and result.trades[0].pnl == -990
    assert result.metrics["entry_vetoes"] == {"capital_exhausted": 1}
    assert result.skipped_min_lot == 0 and result.metrics["max_drawdown_pct"] > 1


def test_invalid_ask_open_is_not_ignored_in_real_gap_with_hourly_spread():
    data = bars([[100]*4] * 3, freq="h")
    spec = replace(SPEC, spread_by_hour=(1,)*24, spread_at_open=(1, 1, 20) + (1,)*21)
    trade, = run_backtest(data, Manual(short=[0], stop={0: 110}), spec).trades
    assert trade.exit_price == 120 and trade.exit_reason == "stop"


def test_commission_and_slip_fit_budget_with_contract():
    data = bars([[1.16624] * 4]*2, freq="min", spread=3)
    cfg = BacktestConfig(initial_equity=10000, slippage_points=1, commission_per_lot=3)
    result = run_backtest(data, Manual(long=[0], stop={0: 1.16608}), contract(), cfg)
    trade, = result.trades
    assert trade.volume == 3.7
    assert (trade.entry_price - trade.stop_price + .00001)*100000*trade.volume + 6*trade.volume <= 100


def test_calibration_chunk_boundaries_and_observed_updates(tmp_path):
    from tests.test_real_costs import ticks
    db = DatabaseManager(db_path=str(tmp_path / "base.db"))
    fake = Reference()
    values = observe("EURUSD", vars(fake.account_info()), lambda name, *args: getattr(fake, name)(*args))
    db.save_symbol_spec("EURUSD", values)
    data = ticks([("2026-07-23 00:00:00.050", 1.14108, 21), ("2026-07-23 00:00:00.050", 1.14108, 9),
                  ("2026-07-23 01:00:30", 1.14100, 5), ("2026-07-24 10:00:01", 1.14200, 1)])
    db.save_ticks(db.get_table_name_for_symbol("EURUSD", "ticks"), data)
    measured = specs.calibrate_spread(db, "EURUSD")
    assert measured["days"] == 2 and measured["open"][0] == 21 and measured["hours"][0] == 9.
    for size in [1, 2, 3, 100]:
        assert specs._stream_profile(db.iter_tick_spreads("EURUSD", size=size), .00001) == measured
    old = db.get_symbol_spec("EURUSD")
    observed = observe("EURUSD", vars(fake.account_info()), lambda name, *args: getattr(fake, name)(*args))
    db.save_symbol_spec("EURUSD", observed)
    assert db.get_symbol_spec("EURUSD")["spread_profile"] == old["spread_profile"]
    assert not db.save_spread_profile("EURUSD", measured, expected=old)
    observed["execution_profile"]["server"] = "Outro-Demo"
    db.save_symbol_spec("EURUSD", observed)
    assert db.get_symbol_spec("EURUSD")["spread_profile"] is None
    db.close()


def test_crossed_quotes_do_not_become_negative_costs():
    from tests.test_real_costs import ticks
    with pytest.raises(ValueError, match="cruzada"):
        specs.spread_profile(ticks([("2026-07-23 00:00:00", 1.14108, -1)]), .00001)


def test_closed_entry_bar_differs_from_stop_after_twelve_more_minutes():
    # Preços e capital sintéticos. O fim forçado da primeira janela não é um stop.
    rows = [[1.2, 1.20001, 1.2, 1.2], [1.2, 1.20007, 1.19994, 1.19997]]
    rows.extend([[1.19997, 1.20009, 1.19996, 1.2]]*11)
    rows.append([1.2, 1.20017, 1.19998, 1.20012])
    data = bars(rows, start="2025-01-06 09:00", freq="min", spread=3)
    signal = Manual(short=[0], stop={0:1.20015499})
    cfg = BacktestConfig(initial_equity=90000)
    early, = run_backtest(data.iloc[:2].copy(), signal, contract(), cfg).trades
    full, = run_backtest(data, signal, contract(), cfg).trades
    assert early.entry_price == full.entry_price == 1.2
    assert early.volume == full.volume == 60.
    assert early.exit_reason == "fim dos dados" and early.pnl == pytest.approx(0.)
    assert full.stop_price == full.exit_price == pytest.approx(1.20015)
    assert full.exit_time == data.time.iloc[13] and full.exit_reason == "stop"
    assert full.pnl == pytest.approx(-900.)
