"""Curadoria de espécies: faixas alinhadas, desvio sem olhar o futuro e relações só na procura e na validação."""
import json
import subprocess
import time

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


def test_market_indicators_normalize_price_and_compare_only_previous_sessions():
    index = pd.date_range("2026-07-01", periods=50 * 4, freq="6h")
    close = pd.Series(np.linspace(1.0, 1.2, len(index)), index=index)
    hour = index.hour
    volume = np.where(hour == 0, 10, 1000).astype(float)
    volume[-4] = 50
    frame = pd.DataFrame(dict(open=close - .0001, high=close + .0003, low=close - .0003,
                              close=close, volume=volume, spread=volume))
    properties = curation.lanes(frame, .00001)
    assert properties.rvol.iloc[-4] == 5
    assert properties.rvol.iloc[-3] == 1
    assert properties.spread_session.iloc[-4] == 5
    assert properties.macro_slope.isna().all()  # EMA 200 + 5 barras de inclinação
    assert properties.chop.dropna().between(0, 100).all()
    assert np.allclose(properties.body + properties.wick, 100)
    scaled = frame.copy()
    scaled[["open", "high", "low", "close"]] *= 1000
    translated = curation.lanes(scaled, .01)
    for key in ("atr_ratio", "spread_atr", "bb_position", "ema_slope", "di_balance", "donchian"):
        assert np.allclose(properties[key], translated[key], equal_nan=True)
    assert curation.lanes(frame).spread_atr.isna().all()


def test_confluences_are_selected_in_search_and_show_validation_coverage():
    from mt5_extracao.laboratory import curation_evidence as evidence

    net = pd.Series(list(range(-50, 50)) * 2, dtype=float)
    table = pd.DataFrame({"net": net, "closed": 1})
    stages = pd.Series(["search"] * 100 + ["validation"] * 100)
    scores = pd.DataFrame(0., index=net.index, columns=["a", "b", "only_in_validation"])
    scores.loc[:8, "a"] = 3
    scores.loc[:5, "b"] = -3
    scores.loc[100:105, "only_in_validation"] = 6
    scores.loc[102:109, "b"] = np.nan
    scores.loc[100:101, ["a", "b"]] = [3, -3]
    active = pd.Series(True, index=net.index)
    data = evidence.evidence(table, scores, scores.shift(), stages, active, 2, curation._spearman)["closed"]
    chosen = data["pairs"][0]
    assert chosen["clauses"] == [("a", "upper"), ("b", "lower")]
    assert chosen["side"] == "loss" and chosen["timing"] == "before" and chosen["search"]["hits"] == 6
    assert chosen["validation"]["n"] == 92  # a ausência de sinal não vira um zero observado
    assert chosen["validation"]["hits"] == 2 and chosen["validation"]["tail"] == 3
    assert data["rows"]["a"]["search"]["same"]["upper"]["gain"]["hits"] == 0


def test_cockpit_uses_entry_context_and_keeps_holdout_out_of_evidence():
    group = _group()
    trades = _book().assign(entry_price=1.10, exit_price=1.11, direction=1, mae=.005, mfe=.02)
    trades.loc[0, "entry_time"] = pd.NaT
    trades.loc[11, "exit_time"] += pd.Timedelta(days=2)
    first_val = trades.index[trades.exit_time >= pd.Timestamp(group["cut_points"][0])][0]
    trades.loc[first_val, "entry_time"] -= pd.Timedelta(days=1)
    entries = curation.selection(group, "carteira")
    db = _M1()
    data = curation.build(db, "EURUSD", group, entries, [trades], period="1D", cockpit=True)
    shown = curation.build(db, "EURUSD", group, entries, [trades], period="1D", cockpit=True, holdout=True)
    json.dumps(data, allow_nan=False)
    assert data["evidence"] == shown["evidence"]
    assert all(data["stages"][op["exit"]] != "holdout" for op in data["operations"])
    assert data["operations"][0]["previous"] is None and not data["operations"][0]["eligible"]
    spanning = next(op for op in data["operations"] if op["entry"] is not None and op["exit"] - op["entry"] == 2)
    assert spanning["previous"] == data["prior_index"][spanning["entry"]]
    assert spanning["previous"] < spanning["entry"] < spanning["exit"]
    assert spanning["mfe_atr"] > spanning["mae_atr"] > 0
    assert spanning["excursion_basis"] == "Livro"
    cross = next(op for op in data["operations"] if op["entry"] is not None
                 and data["stages"][op["exit"]] != data["stages"][op["entry"]])
    assert not cross["eligible"]
    assert sum(data["result"]["active"]) > sum(data["result"]["closed"])
    assert data["evidence"]["active"]["stages"]["search"]["n"] > data["evidence"]["closed"]["stages"]["search"]["n"]


def test_m1_excursions_exclude_partial_minutes_and_need_a_point_for_short_positions():
    from mt5_extracao.laboratory import curation_evidence as evidence

    index = pd.date_range("2026-08-03", periods=4, freq="min")
    m1 = pd.DataFrame({"low": [.5, .95, .98, .1], "high": [1.5, 1.1, 1.02, 2.], "spread": 2.}, index=index)
    trade = next(pd.DataFrame({"mae": [np.nan], "mfe": [np.nan]}).itertuples())
    assert evidence._envelope(m1, -1, None) is None
    changes = evidence._excursions(trade, evidence._envelope(m1, -1, .01), 1, 3, -1, 1., .99)
    assert changes[:2] == pytest.approx((.12, .03))
    assert changes[2] == "M1 ask estimado"


def test_live_cockpit_links_heatmap_timeline_and_entry_hypothesis(env, tmp_path, monkeypatch):
    from mt5_extracao.robots import panel, panel_server
    from mt5_extracao.trade_analytics import ledger
    from tests.test_dashboard_browser import browser

    chrome = browser()
    m1 = _M1()
    env.db.save_symbol_spec("EURUSD", dict(point=0.00001))
    monkeypatch.setattr(env.db, "load_ohlcv", m1.load_ohlcv)
    trades = _book().assign(entry_price=1.10, exit_price=1.11, direction=1, mae=.005, mfe=.02)
    ledger.save_trades(env.db, "a", trades.to_dict("records"), symbol="EURUSD", robot_key="mql5:alfa")
    server = panel_server.PanelServer(env.db, env.config)
    monkeypatch.setattr(server.app, "strategy_symbols", lambda: ["EURUSD"])
    server.app._boards["EURUSD"] = (time.monotonic(), dict(symbol="EURUSD", state="pronto", group=_group()))
    render = panel.render
    probe = """<script>
      const steps = [];
      const timer = setInterval(() => {
        const timeline = document.querySelector('.cu-timeline');
        if (!timeline) return;
        clearInterval(timer);
        timeline.dispatchEvent(new KeyboardEvent('keydown', {key: 'Enter'}));
        steps.push(document.querySelector('.cu-readout').textContent.includes('Guia fixada'));
        const point = document.querySelector('.cu-scatter [data-cu-exit]');
        for (let index = 0; point && index < Number(point.dataset.cuExit); index++) {
          timeline.dispatchEvent(new KeyboardEvent('keydown', {key: 'ArrowRight'}));
        }
        steps.push(!!point && point.classList.contains('cu-period-on'));
        const cell = document.querySelector('.cu-heat button');
        cell.click();
        steps.push(document.querySelector('.cu-heat button').getAttribute('aria-pressed') === 'true');
        const simulate = [...document.querySelectorAll('button')].find(b => b.textContent === 'Simular bloqueio antes da entrada');
        simulate.click();
        steps.push(document.querySelectorAll('.cu-curves svg').length === 2);
        steps.push(document.querySelector('.cu-analysis table').textContent.includes('Perdas retiradas'));
        const cohort = document.querySelector('select[aria-label="Amostra estatística"]');
        cohort.value = 'active'; cohort.dispatchEvent(new Event('change'));
        steps.push(document.querySelector('select[aria-label="Amostra estatística"]').value === 'active');
        steps.push(!document.querySelector('#cu-holdout').checked);
        document.documentElement.dataset.curationProbe = steps.join(',');
      }, 100);
    </script>"""
    monkeypatch.setattr(panel, "render", lambda *args, **kwargs: render(*args, **kwargs).replace("</html>", probe + "</html>"))
    server.start()
    try:
        reply = subprocess.run([chrome, "--headless=new", "--disable-gpu", "--no-sandbox", "--no-first-run",
                                f"--user-data-dir={tmp_path / 'browser'}", "--window-size=1370,950",
                                "--virtual-time-budget=12000", "--dump-dom", server.url + "#curation"],
                               capture_output=True, encoding="utf-8", timeout=55)
    finally:
        server.stop()
    assert reply.returncode == 0, reply.stderr[-700:]
    assert 'data-curation-probe="true,true,true,true,true,true,true"' in reply.stdout, reply.stderr[-700:]
