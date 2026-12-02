"""Curadoria de espécies: faixas alinhadas, desvio sem olhar o futuro e relações só na procura e na validação."""
import json

import numpy as np
import pandas as pd
import pytest

from tests.test_robots_batch import env  # noqa: F401  (fixture)

from mt5_extracao.laboratory import species_curation as curation


class _M1:
    """Base falsa: M1 sintético com um dia de volatilidade e spread fora da curva."""
    def __init__(self):
        times = pd.date_range("2026-06-01", "2026-09-30 23:59", freq="1min")
        times = times[times.dayofweek < 5]
        rng = np.random.default_rng(7)
        step = rng.normal(0, 0.00005, len(times))
        shock = (times.normalize() == pd.Timestamp("2026-09-10"))
        step[shock] *= 12
        close = 1.10 + np.cumsum(step)
        self.frame = pd.DataFrame(dict(time=times, open=close - step / 2, high=close + 0.00004, low=close - 0.00004,
                                       close=close, tick_volume=rng.integers(20, 40, len(times)),
                                       spread=np.where(shock, 25.0, 1.0), real_volume=0))

    def load_ohlcv(self, symbol, timeframe, start=None, end=None):
        assert timeframe == "1 minuto"
        frame = self.frame
        return frame[(frame.time >= pd.Timestamp(start)) & (frame.time <= pd.Timestamp(end))].copy()


def _group():
    member = dict(run_id="a", robot="mql5:alfa", timeframe="H1", metrics=dict(search=dict(net=10)))
    loser = dict(run_id="b", robot="mql5:beta", timeframe="H1", metrics=dict(search=dict(net=-5)))
    return dict(start="2026-08-03T00:00:00", end="2026-09-26T00:00:00",
                cut_points=["2026-09-03T00:00:00", "2026-09-17T00:00:00"], candidates=[member, loser],
                experimental=dict(members=["a"]))


def _book():
    days = pd.bdate_range("2026-08-03", "2026-09-25")
    pnl = [(-80.0 if day == pd.Timestamp("2026-09-10") else 10.0 * ((i % 3) - 1)) for i, day in enumerate(days)]
    times = days + pd.Timedelta(hours=10)
    return pd.DataFrame(dict(run_id="a", seq=range(len(days)), entry_time=times, exit_time=times + pd.Timedelta(hours=2),
                             pnl=pnl))


def test_deviation_uses_only_the_past():
    series = pd.Series([1.0] * 30 + [10.0] + [1.0] * 5)
    score = curation.deviation(series.astype(float) + np.arange(36) * 1e-3)
    assert score.iloc[30] == 99 and abs(score.iloc[29]) < 5
    # mudar o futuro não muda o desvio de hoje
    changed = series.copy(); changed.iloc[33] = 500
    assert curation.deviation(changed + np.arange(36) * 1e-3).iloc[:33].equals(score.iloc[:33])


def test_lanes_align_result_and_flag_the_shock_day_without_showing_the_holdout():
    group = _group()
    members = curation.selection(group, "carteira")
    data = curation.build(_M1(), "EURUSD", group, members, [_book()], period="1D")
    json.dumps(data, allow_nan=False)
    times = pd.to_datetime(data["times"])
    assert times.min() >= pd.Timestamp("2026-08-03") and times.max() < pd.Timestamp("2026-09-17")
    assert set(data["stages"]) == {"search", "validation"} and data["tests"] == 1
    shock = list(times).index(pd.Timestamp("2026-09-10"))
    lanes = {lane["key"]: lane for lane in data["lanes"]}
    assert lanes["spread"]["flags"][shock] and lanes["range"]["flags"][shock]
    assert data["result"]["net"][shock] == -80.0 and data["result"]["flags"][shock]
    assert [row["key"] for row in data["relations"]] == list(curation.LANES)
    assert set(data["relations"][0]) >= {"search", "validation", "consistent"}
    shown = curation.build(_M1(), "EURUSD", group, members, [_book()], period="1D", holdout=True)
    assert "holdout" in shown["stages"]
    assert [item["run_id"] for item in curation.selection(group, "perdedores")] == ["b"]
    with pytest.raises(ValueError, match="H1, H4 ou D1"):
        curation.build(_M1(), "EURUSD", group, members, [_book()], period="15min")


def test_panel_serves_the_curation_view(env):
    from mt5_extracao.robots import panel, panel_server
    page = panel.render(dict(robots=[], symbols=[], cells=[], timeframes=[], inventory={}, statuses={},
                             generated_at="agora"), live=True)
    assert 'id="tab-curation"' in page and "function renderCuration" in page and "__CURATION_JS__" not in page
    app = panel_server.PanelApp(env.db, env.config)
    app.strategy_symbols = lambda: []
    assert app.curation("EURUSD")["state"] == "sem_campanha"
    entry = dict(symbol="EURUSD", state="pronto", group=_group())
    with pytest.raises(ValueError, match="1 a 5"):
        curation.panel(_M1(), entry, threshold="9")
    with pytest.raises(ValueError, match="H1, H4 ou D1"):
        curation.panel(_M1(), entry, timeframe="M5")
