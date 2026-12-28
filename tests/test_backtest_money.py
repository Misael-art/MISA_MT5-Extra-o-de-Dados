"""Empates exatos no livro e nas estatísticas, sem zerar um ganho ou uma perda genuína."""
from dataclasses import replace
from decimal import Decimal

import pytest

from mt5_extracao.strategies import ExitRules
from mt5_extracao.strategies.backtester import BacktestConfig, run_backtest
from mt5_extracao.strategies.temporal import TemporalPolicy
from mt5_extracao.trade_analytics.execution import engine
from tests.test_backtest_quote_grid import market, strategy
from tests.test_backtester import Manual, bars
from tests.test_trade_resim import _ledger_rows


def simulate(data, robot, spec, cfg):
    run = run_backtest(data, robot, spec, cfg, observation_timeframe="M1")
    trade, = run.trades
    replay = engine.simulate(_ledger_rows(run.trades), data, spec, cfg, engine.ExitPolicy.from_rules(robot.exit_rules()),
                             execution_timeframe="M1", observation_timeframe="M1")
    again, = replay.trades
    assert (trade.exit_price, trade.volume, trade.pnl) == (again.exit_price, again.volume, again.pnl)
    for result in (run, replay):
        end = result.trajectory["records"][-1]
        assert end["kind"] == "exit" and end["realized_net"] == end["net_pnl"] == trade.pnl
    return run, replay


def assert_flat(run):
    trade, = run.trades
    assert trade.pnl == 0 and trade.r_multiple == 0
    assert run.metrics["win_rate"] == run.metrics["losses"] == 0
    assert run.metrics["gross_profit"] == run.metrics["gross_loss"] == 0
    assert run.metrics["net_profit"] == 0 and run.metrics["profit_factor_status"] == "no_losses"
    assert run.account_balance.iloc[-1] == run.config.initial_equity


@pytest.mark.parametrize("direction", [1, -1])
@pytest.mark.parametrize("day,points,rate", [
    ("01", 1, -1.),  # segunda
    ("03", 3, -1.),  # quarta, três noites
    ("01", -1, 1.),  # crédito paga a variação adversa
])
def test_swap_exactly_cancels_move_in_both_directions(direction, day, points, rate):
    price = 1.23456
    close = round(price + direction * points * .00001, 5)
    data = bars([[price] * 4] * 2 + [[close] * 4] * 2, freq="min", start=f"2024-01-{day} 23:58")
    spec = replace(market(), swap_long=rate, swap_short=rate)
    robot = strategy(direction, round(price - direction * .001, 5))
    run, replay = simulate(data, robot, spec, BacktestConfig())
    assert_flat(run)
    for result in (run, replay):
        mark, = [x for x in result.trajectory["records"] if x["kind"] == "mark" and x["bar_index"] == 2]
        assert mark["net_pnl"] == 0
        assert result.floating_equity.iloc[2] == run.config.initial_equity


@pytest.mark.parametrize("commission", [.5, .499999999999, .500000000001])
@pytest.mark.parametrize("direction", [-1, 1])
def test_no_epsilon_on_fees_or_profit_factor(commission, direction):
    price = 1.23456
    close = round(price + direction * .00001, 5)
    data = bars([[price] * 4] * 2 + [[close] * 4], freq="min")
    robot = strategy(direction, round(price - direction * .001, 5))
    run, _ = simulate(data, robot, market(), BacktestConfig(commission_per_lot=commission))
    trade, = run.trades
    expected = (1 - 2 * Decimal(str(commission))) * Decimal(str(trade.volume))
    assert trade.pnl == float(expected)
    assert run.metrics["win_rate"] == int(expected > 0)
    assert run.metrics["losses"] == int(expected < 0)
    if not expected:
        assert_flat(run)


def test_partial_uses_exact_steps_before_a_flat_close():
    data = bars([[1.23456] * 4, [1.23456, 1.23481, 1.23456, 1.23456], [1.23431] * 4], freq="min")
    robot = strategy(1, 1.23431, rules=ExitRules(partial_r=1., partial_fraction=.5, breakeven_after_partial=False))
    run, replay = simulate(data, robot, market(), BacktestConfig(risk_per_trade=.009825))
    assert_flat(run)
    for result in (run, replay):
        fills = [x for x in result.trajectory["records"] if x["fill_volume"] is not None]
        assert [x["fill_volume"] for x in fills] == [39.3, 19.65, 19.65]
        assert [x["realized_net"] for x in fills] == [0., 491.25, 0.]


def test_lab_combines_lots_without_counting_a_fractional_loss():
    data = bars([[1.23456] * 4, [1.23456, 1.23456, 1.23452, 1.23454], [1.23454] * 4], freq="min")
    spec, cfg = market(), BacktestConfig()
    run = run_backtest(data, strategy(1, 1.23356), spec, cfg, observation_timeframe="M1")
    policy = engine.ExitPolicy(grid_levels=1, grid_spacing_points=4)
    result = engine.simulate(_ledger_rows(run.trades), data, spec, cfg, policy,
                             execution_timeframe="M1", observation_timeframe="M1")
    trade, = result.trades
    assert trade.volume == 2 * run.trades[0].volume
    assert trade.pnl == 0 and trade.r_multiple == 0
    assert [x["fill_price"] for x in result.trajectory["records"] if x["fill_price"] is not None] == [
        1.23456, 1.23452, 1.23454]


def test_net_at_temporal_decision_and_mark_uses_costs_already_incurred():
    data = bars([[1.23456] * 4, [1.23456, 1.23457, 1.23456, 1.23457], [1.23457] * 4], freq="min")
    robot = strategy(1, 1.23356, rules=ExitRules(temporal=TemporalPolicy(tie_seconds=60)))
    run, replay = simulate(data, robot, market(), BacktestConfig(commission_per_lot=1.))
    for result in (run, replay):
        # A comissão de saída não participa da marcação da posição ainda aberta.
        first, = [e for e in result.trajectory["records"] if e["kind"] == "mark"]
        assert first["net_pnl"] == 0
        assert result.trades[0].exit_reason == "prazo de empate"
        assert result.trades[0].pnl == -result.trades[0].volume


def test_fixed_lots_no_swap_and_slippage_are_not_reinterpreted_as_a_fee():
    data = bars([[1.23456] * 4] * 2 + [[1.23459] * 4], freq="min", start="2024-01-01 23:58")
    cfg = BacktestConfig(commission_per_lot=.5, slippage_points=1, swap=False)
    robot = strategy(1, 1.23356, rules=ExitRules(signal_only_lots=.01))
    run = run_backtest(data, robot, market(), cfg, observation_timeframe="M1")
    trade, = run.trades
    assert (trade.entry_price, trade.exit_price) == (1.23457, 1.23458)
    assert trade.volume == .01 and trade.r_multiple is None
    assert trade.pnl == 0 and not run.metrics["losses"] and not run.metrics["win_rate"]


@pytest.mark.parametrize("withdrawal,volume", [(0., 40.93), (.000000000001, 40.92)])
def test_next_order_respects_exact_limit_after_compound_and_external_flows(withdrawal, volume):
    # Os três alvos dão 769,20 + 774,90 + 780,90. Com stop de 25 ticks,
    # o orçamento de 1% permite exatamente 40,93 lotes antes do resgate.
    data = bars([[1.23456] * 4] + [[1.23456, 1.23486, 1.23456, 1.23456]] * 3 + [[1.23456] * 4], freq="min")
    robot = Manual(long=[0, 1, 2, 3], stop={0: 1.23417, 1: 1.23417, 2: 1.23417, 3: 1.23431},
                   target={0: 1.23486, 1: 1.23486, 2: 1.23486})
    run = run_backtest(data, robot, market(), BacktestConfig(), cashflows=[0, 0, 0, -withdrawal, 0],
                       observation_timeframe="M1")
    assert [t.volume for t in run.trades] == [25.64, 25.83, 26.03, volume]
    assert [t.pnl for t in run.trades] == [769.2, 774.9, 780.9, 0.]
    assert run.metrics["net_profit"] == 2325.
    assert run.equity.iloc[-1] == run.account_balance.iloc[-1] == 102325.


def test_flat_portfolio_does_not_invent_a_tiny_return():
    price = 1.23456
    data = bars([[price] * 4, [price, 1.23466, price, price], [price, 1.23476, price, price],
                 [price, price, 1.23426, price]], freq="min")
    robot = Manual(long=[0, 1, 2], stop={0: 1.23426, 1: 1.23426, 2: 1.23426},
                   target={0: 1.23466, 1: 1.23476})
    result = run_backtest(data, robot, market(), BacktestConfig(initial_equity=30., compound=False),
                          observation_timeframe="M1")
    assert [t.pnl for t in result.trades] == [.1, .2, -.3]
    assert result.metrics["win_rate"] == 2 / 3 and result.metrics["losses"] == 1
    assert result.metrics["net_profit"] == result.metrics["return_pct"] == 0
    assert result.equity.iloc[-1] == result.account_balance.iloc[-1] == 30.
