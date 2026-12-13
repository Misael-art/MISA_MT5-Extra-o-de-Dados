import pandas as pd

from mt5_extracao.robots.super_atr_signals import SuperAtrSignals, poll_connector
from mt5_extracao.strategies.super_atr_cross import SuperAtrCross
from mt5_extracao.timeframes import Timeframe
from tests.market_data import random_walk


class Terminal:
    def __init__(self, bars, current):
        self.bars = bars
        self.current = current
        self.account = (1, "Demo")
        self.is_initialized = True
        self.counts = []

    def identity(self):
        return self.account

    def account_summary(self):
        return {"login": self.account[0], "server": self.account[1]} if self.account else None

    def rates(self, symbol, count):
        assert symbol == "EURUSD"
        self.counts.append(count)
        return self.bars.iloc[max(0, self.current + 1 - count):self.current + 1].copy()

    def get_rates(self, symbol, timeframe, start, count):
        assert timeframe == Timeframe.M1.mt5 and start == 0
        return self.rates(symbol, count)


def test_new_buy_sell_signal_only_at_the_next_open_and_exits_opposite():
    bars = random_walk(900, vol=.001, start_price=1.1, freq="1min", wick=.0001)
    theoretical = SuperAtrCross(timeframe_maior="M15").gerar_sinais(bars)
    selected = list(theoretical.index[(theoretical.entry_long | theoretical.entry_short) & (theoretical.index > 250)])
    first, second = next((i, j) for i, j in zip(selected, selected[1:]) if theoretical.entry_long.iat[i])
    peer = Terminal(bars, first)
    monitor = SuperAtrSignals()
    snapshot = poll_connector(monitor, peer, "EURUSD", "M15")
    assert snapshot["source"] == "terminal" and snapshot["position"] == "venda"
    assert all(not row["live"] for row in snapshot["events"])
    assert snapshot["last_complete_at"] == bars.time.iat[first].isoformat(timespec="minutes")
    # Mudar o candle que ainda está aberto não deve produzir evento.
    peer.bars.iloc[first, peer.bars.columns.get_loc("close")] += .00001
    assert poll_connector(monitor, peer, "EURUSD", "M15") == snapshot
    assert peer.counts[-1] == 3
    for index, expected_entry, expected_exit in ((first, "compra", "venda"), (second, "venda", "compra")):
        peer.current = index
        poll_connector(monitor, peer, "EURUSD", "M15")
        peer.current = index + 1
        report = poll_connector(monitor, peer, "EURUSD", "M15")
        assert report["position"] == expected_entry
        event = report["events"][0]
        assert (event["entry"], event["exit"], event["live"]) == (expected_entry, expected_exit, True)
        assert event["at"] == bars.time.iat[index + 1].isoformat(timespec="minutes")
        assert poll_connector(monitor, peer, "EURUSD", "M15") == report
    peer.account = None
    lost = poll_connector(monitor, peer, "EURUSD", "M15")
    assert lost["state"] == "terminal_indisponivel" and "position" not in lost
    peer.account = (2, "Demo")
    restored = poll_connector(monitor, peer, "EURUSD", "M15")
    assert all(not row["live"] for row in restored["events"])


def test_account_switch_during_read_discards_snapshot_and_history_is_not_relabelled():
    bars = random_walk(500, vol=.001, start_price=1.1, freq="1min", wick=.0001)
    peer = Terminal(bars, 350)
    monitor = SuperAtrSignals()

    def interrupted(symbol, count):
        rows = peer.rates(symbol, count)
        peer.account = (2, "Other")
        return rows

    refused = monitor.poll("EURUSD", "M10", peer.identity, interrupted)
    assert refused["state"] == "conta_alterada" and "events" not in refused
    fresh = monitor.poll("EURUSD", "M10", peer.identity, peer.rates)
    assert fresh["state"] == "ok" and fresh["minor"] == "M3"
    assert all(not row["live"] for row in fresh["events"])
    peer.bars = pd.concat([peer.bars.iloc[:348], peer.bars.iloc[[348]], peer.bars.iloc[348:]], ignore_index=True)
    broken = monitor.poll("EURUSD", "M10", peer.identity, peer.rates)
    assert broken["state"] == "aguardando_dados" and "events" not in broken



def test_gap_and_same_account_reconnection_do_not_label_history_as_live():
    bars = random_walk(900, vol=.001, start_price=1.1, freq="1min", wick=.0001)
    theoretical = SuperAtrCross(timeframe_maior="M15").gerar_sinais(bars)
    first, second = theoretical.index[(theoretical.entry_long | theoretical.entry_short)
                                      & (theoretical.index > 250)][:2]
    peer = Terminal(bars, first - 1)
    monitor = SuperAtrSignals()
    poll_connector(monitor, peer, "EURUSD", "M15")
    peer.current = first + 1
    missed = poll_connector(monitor, peer, "EURUSD", "M15")
    assert missed["events"][0]["at"] == bars.time.iat[first + 1].isoformat(timespec="minutes")
    assert missed["events"][0]["live"] is False

    peer.current = second
    poll_connector(monitor, peer, "EURUSD", "M15")
    account = peer.account
    peer.account = None
    assert poll_connector(monitor, peer, "EURUSD", "M15")["state"] == "terminal_indisponivel"
    peer.account = account
    peer.current = second + 1
    restored = poll_connector(monitor, peer, "EURUSD", "M15")
    assert restored["events"][0]["at"] == bars.time.iat[second + 1].isoformat(timespec="minutes")
    assert restored["events"][0]["live"] is False
