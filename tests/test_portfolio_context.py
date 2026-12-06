from collections import defaultdict
import json

import pytest

from mt5_extracao.experiments.schema import digest
from mt5_extracao.laboratory import campaign_presets, champion_portfolio, portfolio_context, ultra_market_ultra7
from mt5_extracao.robots import ultra_market_portfolio
from tests.test_campaign_presets import _publish, _trades
from tests.test_robots_batch import env  # noqa: F401


def test_context_is_opt_in_and_binds_the_routes_and_the_native_receipt(env):
    days = ("2026-08-10", "2026-09-14", "2026-09-21")
    batch, _ = _publish(env, [("mql5:hdk_donchian", "M15", _trades(days, 10, (3, 8)), {}),
                            ("mql5:hdk_emaatr", "M5", _trades(days, 10, (5, 4)), {})])
    report = campaign_presets.build(env.db, env.config, batch, "EURUSD")
    base = champion_portfolio.freeze(report)
    context = {"hours": [23, 1], "family_per_side": True,
               "regime": {"window": 30, "trend_min_bps": 5000, "compression_max_bps": 100},
               "session": {"start_minute": 1200, "end_minute": 120, "flatten": True},
               "max_minutes": 45, "giveback": {"trigger_r_bps": 9500, "fraction_bps": 4500}}
    chosen = champion_portfolio.freeze(report, context_policy=context)
    assert base == champion_portfolio.freeze(report, context_policy={})
    assert chosen["routes"] == base["routes"] and chosen["identity"] != base["identity"]
    assert chosen["context_policy"]["hours"] == [1, 23]
    assert "UltraContextExit" not in ultra_market_ultra7.native_policy(base)
    native = ultra_market_ultra7.native_policy(chosen)
    for token in ("ultra7:familia", "ultra7:regime", "ultra7:calendario", "ultra7:sessao",
                  "contexto:tempo", "contexto:devolucao", "contexto:sessao", "HistorySelectByPosition"):
        assert token in native
    assert "minute<1200 && minute>=120" in native and "day+=86400000" in native
    policy_hash = digest(chosen["context_policy"])
    assert policy_hash in native
    rows = defaultdict(list, ULTRA7_POLICY=[["0", "0", "0", "100"]], ULTRA7_MARGIN=[["0", "20", "1"]])
    receipt = dict(ultra7=dict(hours=[], filter_hours=False, leverage=100, max_spread_points=0,
                               context_policy_sha256=policy_hash), window=dict(ticks=1))
    assert ultra_market_ultra7.audit(receipt, rows, [])[1] == ["ultra7_context_policy"]
    rows["ULTRA7_CONTEXT"] = [[policy_hash]]
    assert ultra_market_ultra7.audit(receipt, rows, [])[1] == []


def test_a_hedging_campaign_can_qualify_own_symbol_broker_and_currency():
    manifest = dict(symbol="FUT.CONTROLE", source=dict(server="Broker-Demo", mode="demo"),
                    account=dict(margin_mode=2, currency="BRL", currency_digits=2),
                    time=dict(basis="mt5_raw_clock", start_msc=86400000, end_msc=172800000),
                    coverage=dict(executable=True, last_msc=90000000, rows=1), blocks=[dict(rows=1)],
                    contract=dict(current=dict(point=.01, trade_tick_size=.25)), manifest_hash="a"*64)
    assert ultra_market_portfolio.market_contract(manifest, champion=True)["symbol"] == "FUT.CONTROLE"
    with pytest.raises(ValueError, match="symbol"):
        ultra_market_portfolio.market_contract(manifest)
    manifest["account"]["margin_mode"] = 1
    with pytest.raises(ValueError, match="margin_mode"):
        ultra_market_portfolio.market_contract(manifest, champion=True)


@pytest.mark.parametrize("policy", [{"pause": True}, {"hours": [2, 2]}, {"max_minutes": True},
                                   {"session": {"start_minute": 100, "end_minute": 100, "flatten": True}},
                                   {"giveback": {"trigger_r_bps": 1, "fraction_bps": 10001}}])
def test_invalid_context_declines_to_infer_policy(policy):
    with pytest.raises(ValueError):
        portfolio_context.normalize(json.loads(json.dumps(policy)))
    rule = {"regime": {"window": 20, "trend_min_bps": 5500, "compression_max_bps": 100}}
    with pytest.raises(ValueError, match="orb"):
        portfolio_context.check_routes(rule, [dict(strategy="orb")])


def test_audit_repairs_drawdown_reference_and_stops_parsing_pause_at_expiry():
    from mt5_extracao.laboratory.ultra_market_portfolio_audit import _local_expected

    opened = dict(ticket=1, owner=3, position=6, order=7, msc=1000, entry="DEAL_ENTRY_IN",
                  steps=1, commission=0, fee=0, swap=0, profit=0)
    closed = dict(opened, ticket=2, msc=3000, entry="DEAL_ENTRY_OUT", profit=-100)
    rule = {"max_drawdown_cents": 50, "pause_seconds": 86400}
    assert _local_expected([opened, closed], 3, 0, 2, rule, observed_at=86402)[3] == "local_drawdown_pause"
    assert _local_expected([opened, closed], 3, 0, 2, rule, observed_at=86403)[3] == ""
    assert _local_expected([opened, closed], 3, 0, 2, {"max_drawdown_cents": 50})[3] == "local_drawdown"
