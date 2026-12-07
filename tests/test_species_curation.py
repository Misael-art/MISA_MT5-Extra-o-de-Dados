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
    with pytest.raises(ValueError, match="indicadores nativos"):
        curation.panel(object(), entry, native=["spread"], anchor="close")


def test_instances_keep_one_preset_per_robot_and_timeframe_in_the_checklist():
    group = _group()
    a, b = group["candidates"]
    m1 = dict(a, run_id="m1", timeframe="M1", configuration="M1 estável")
    m1_old = dict(m1, run_id="m1-other", configuration="Outro preset")
    same_tf = dict(a, run_id="not-in-portfolio")
    group["candidates"] += [m1_old, m1, same_tf]
    group["by_robot"] = {a["robot"]: {"by_timeframe": {
        "M1": {"leader": m1["run_id"], "ranking": [m1_old["run_id"], m1["run_id"]]},
        "H1": {"leader": same_tf["run_id"], "ranking": [same_tf["run_id"], a["run_id"]]},
    }}}
    assert curation.portfolio_options(group) == [m1, a, b]
    assert curation.selection(group, "carteira") == [a]
    assert curation.selection(group, "selecionados", ["m1", "m1"]) == [m1]
    assert curation.selection(group, "selecionados", []) == []
    with pytest.raises(ValueError, match="campanha mudou"):
        curation.selection(group, "selecionados", ["m1-other"])


def test_book_totals_use_the_selected_instances_and_ignore_chart_resolution(monkeypatch):
    group = _group()
    a = group["candidates"][0]
    group["candidates"] = [dict(a, timeframe="M1"), dict(a, run_id="m2", timeframe="M2")]
    book_a = _book().iloc[:1].assign(pnl=25)
    book_b = pd.concat([book_a.assign(run_id="m2", pnl=-8),
                        book_a.assign(run_id="m2", exit_time=pd.Timestamp("2026-09-19 12:00"), pnl=1000)])
    monkeypatch.setattr(curation, "study_books", lambda *_: [book_a, book_b])
    entry = dict(state="pronto", group=group, symbol="EURUSD")
    empty = curation.panel(object(), entry, choice="selecionados", selected=[])
    assert empty["selected_instances"] == [] and len(empty["available_instances"]) == 2
    market = _M1()
    selected = curation.panel(market, entry, choice="selecionados", timeframe="H4", selected=["m2"])
    total = curation.panel(market, entry, choice="todos", timeframe="D1")
    assert selected["instance_results"] == {"m2": {"net": -8., "trades": 1}}
    assert {x["timeframe"] for x in selected["selected_instances"]} == {"M2"}
    assert selected["timeframe"] == "H4" and sum(selected["result"]["net"]) == -8
    assert total["instance_results"] == {"a": {"net": 25., "trades": 1}, "m2": {"net": -8., "trades": 1}}
    assert len(total["selected_instances"]) == 2 and sum(total["result"]["net"]) == 17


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


def test_new_market_lanes_measure_memory_gaps_and_effort_causally():
    index = pd.date_range("2026-07-01", periods=200, freq="6h")
    changes = np.resize([.01, -.01], len(index) - 1)
    close = pd.Series(np.r_[1., np.cumprod(1 + changes)], index=index)
    frame = pd.DataFrame(dict(open=close, close=close, high=close + .003, low=close - .003,
                              volume=np.r_[np.full(199, 10.), 20.]))
    values = curation.lanes(frame)
    last = values.iloc[-1]
    assert last.return_autocorr == pytest.approx(-1)
    assert last.return_skew == pytest.approx(0, abs=1e-10)
    assert last.return_kurtosis < -2
    assert 0 < last.ema_cross_rate <= 100
    assert last.gap_atr == pytest.approx(abs(close.iloc[-1] - close.iloc[-2]) / (last.atr * close.iloc[-1] / 1e4))
    assert last.effort_result == pytest.approx(40.)  # RVOL 2 ÷ piso 0,05 ATR em candle sem corpo.
    changed = frame.copy()
    changed.loc[index[-1], ["open", "close", "high", "low", "volume"]] *= 10
    changed_values = curation.lanes(changed)
    scaled = frame.copy()
    scaled[["open", "close", "high", "low"]] *= 1000
    scaled_values = curation.lanes(scaled)
    for key in ("return_autocorr", "return_skew", "return_kurtosis", "ema_cross_rate", "gap_atr", "effort_result"):
        assert changed_values[key].iloc[:-1].equals(values[key].iloc[:-1])
        assert np.allclose(scaled_values[key], values[key], equal_nan=True)
    flat = frame.assign(open=1., close=1.)
    result = curation.lanes(flat).iloc[-1]
    assert pd.isna(result.return_autocorr) and pd.isna(result.return_kurtosis) and pd.isna(result.return_skew)
    assert result.ema_cross_rate == 0


def test_portfolio_exposure_sees_intrabar_overlap_without_rewriting_prior_peaks():
    from mt5_extracao.laboratory.curation_evidence import portfolio_exposure

    index = pd.date_range("2026-08-03", periods=6, freq="h")
    start = index[0]
    entries = [5, 60, 120, 180, 190, 240]
    exits = [60, 70, 130, 220, 200, 280]
    book = pd.DataFrame(dict(entry_time=start + pd.to_timedelta(entries, unit="min"),
                             exit_time=start + pd.to_timedelta(exits, unit="min")))
    expected = [100, 100, 100, 100, 50, 0]
    assert portfolio_exposure(book, index, "1h", start).tolist() == expected
    future = pd.DataFrame(dict(entry_time=[start + pd.Timedelta(hours=7)] * 5,
                               exit_time=[start + pd.Timedelta(hours=8)] * 5))
    assert portfolio_exposure(pd.concat([book, future]), index, "1h", start).tolist() == expected


def test_collinearity_reports_signed_ranks_and_pair_coverage_without_holdout():
    from mt5_extracao.laboratory.curation_evidence import collinearity

    x = np.arange(65, dtype=float)
    values = pd.DataFrame(dict(a=x, b=2*x, inverse=-x, sparse=np.r_[x[:19], np.full(46, np.nan)], constant=1.))
    values.loc[:3, "b"] = np.nan
    stages = pd.Series(["search"] * 24 + ["validation"] * 24 + ["holdout"] * 17)
    rows = {tuple(pair["keys"]): pair for pair in collinearity(values, stages)}
    assert rows["a", "b"]["search"] == {"rho": 1., "n": 20}
    assert rows["a", "b"]["window"] == {"rho": 1., "n": 44}
    assert rows["a", "inverse"]["validation"] == {"rho": -1., "n": 24}
    assert all("sparse" not in key and "constant" not in key for key in rows)
    values.loc[48:, "b"] *= -1
    assert list(rows.values()) == collinearity(values, stages)


def test_entry_anchor_and_native_context_follow_the_order_time():
    group = _group()
    group["candidates"][0]["timeframe"] = "M1"
    times = pd.date_range("2026-08-01", "2026-08-04 23:59", freq="min")
    prev = pd.Timestamp("2026-08-03 10:16")
    entry = prev + pd.Timedelta(minutes=1, seconds=8, milliseconds=300)
    exit_ = pd.Timestamp("2026-08-03 15:30")
    m1 = pd.DataFrame(dict(time=times, open=1.0, close=1.0, high=1.001, low=.999,
                           tick_volume=7, spread=np.where(times == prev, 8, np.where(times > prev, 100, 1))))

    class Market:
        def load_ohlcv(self, symbol, timeframe, start, end):
            return m1[m1.time.between(start, end)].copy()

    members = curation.selection(group, "carteira")
    book = _book().iloc[:1].assign(entry_time=entry, exit_time=exit_, pnl=-12)
    book = pd.concat([book, book.assign(entry_time=pd.Timestamp("2026-08-03 00:05"),
                                       exit_time=pd.Timestamp("2026-08-03 01:05"), pnl=2)], ignore_index=True)
    common = dict(period="4h", cockpit=True)
    closing = curation.build(Market(), "EURUSD", group, members, [book], **common)
    anchored = curation.build(Market(), "EURUSD", group, members, [book], anchor="entry",
                              native=["spread", "portfolio_exposure"], **common)
    early, op = anchored["operations"]
    assert early["previous"] is None and early["panel_ready"] and early["eligible"]
    spread = next(lane for lane in anchored["lanes"] if lane["key"] == "spread")
    assert spread["before_value"][early["entry"]] == 1
    assert closing["result"]["net"][op["exit"]] == -12 and closing["result"]["net"][op["entry"]] == 0
    assert anchored["result"]["net"][op["entry"]] == -12 and anchored["result"]["net"][op["exit"]] == 0
    assert anchored["times"][op["previous"]] == "2026-08-03T04:00:00"
    assert op["native_candle"] == "2026-08-03T10:16:00"
    assert op["native"]["spread"]["value"] == 8 and op["native"]["spread"]["score"] >= 2
    assert op["native"]["portfolio_exposure"]["value"] == 0
    assert op["entry_sample"] and op["eligible"]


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
    assert data["collinearity"] == shown["collinearity"]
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


def test_operation_path_counts_only_observed_side_changes_and_times_complete_minutes():
    from types import SimpleNamespace
    from mt5_extracao.laboratory import curation_evidence as evidence

    start = pd.Timestamp("2026-08-03 09:00")
    index = start + pd.to_timedelta([0, 1, 2, 3, 4, 5, 7, 8, 9], unit="min")
    close = np.array([300., 101., 100., 99., 101., 100., 98., 99., 1.])
    m1 = pd.DataFrame(dict(low=close - .5, high=close + .5, spread=2), index=index)
    m1.loc[index[2], "high"] = 104
    m1.loc[index[5], "low"] = 95
    trade = SimpleNamespace(entry_time=start + pd.Timedelta(seconds=30),
                            exit_time=start + pd.Timedelta(minutes=9), left=1, right=8)
    times = index.as_unit("ns").asi8
    measures = evidence._operation_path(trade, times, evidence._envelope(m1, 1, .1), close, 1, 100., .1)
    assert measures == dict(pre_mfe=4., pre_mae=-5., mfe_min=2., mae_min=5., entry_crosses=2,
                            path_bars=7, path_side="bid")
    short = evidence._operation_path(trade, times, evidence._envelope(m1, -1, .1), close + .2, -1, 100., .1)
    assert [short["pre_mfe"], short["pre_mae"], short["mfe_min"], short["mae_min"]] == pytest.approx([4.8, -4.2, 5, 2])
    assert short["path_side"] == "ask_estimado"
    missing = evidence._operation_path(trade, times, None, None, -1, 100., None)
    assert missing["entry_crosses"] is None and missing["pre_mfe"] is None


def test_operation_reference_keeps_holdout_out_and_counts_each_metric_sample():
    from mt5_extracao.laboratory.curation_evidence import operation_references

    means = operation_references([
        dict(entry_sample=True, pnl=12., duration_min=10, pre_mfe=3, entry_crosses=0),
        dict(entry_sample=True, pnl=-2., duration_min=30, pre_mfe=None, entry_crosses=2),
        dict(entry_sample=False, pnl=1000., duration_min=500, pre_mfe=50, entry_crosses=100),
    ])
    assert means["duration_min"] == dict(mean=20, n=2)
    assert means["pnl"] == dict(mean=5, n=2, gains=1, losses=1)
    assert means["pre_mfe"] == dict(mean=3, n=1)
    assert means["entry_crosses"] == dict(mean=1, n=2)
    assert means["mae_min"] == dict(mean=None, n=0)


def test_operation_types_use_registered_pattern_and_exit_reason():
    from types import SimpleNamespace

    from mt5_extracao.laboratory import campaign_comparison, curation_evidence

    type_of = curation_evidence._operation_types
    marked = SimpleNamespace(entry_pattern="Reversão", linear_gradient_applied=1, exit_reason="sl",
                             trailing_stop_applied=1)
    assert type_of(marked, 1) == ("Compra · Reversão · " + campaign_comparison.methods.LABELS["linear_gradient"],
                                  campaign_comparison.TRAILING)
    assert type_of(SimpleNamespace(exit_reason="tp"), -1) == ("Venda", "Alvo")
    assert type_of(SimpleNamespace(exit_reason=np.nan), None) == ("Direção não registrada", campaign_comparison.UNKNOWN)
    assert type_of(SimpleNamespace(exit_reason="expert"), 1)[1] == campaign_comparison.SIGNAL_OR_TIME
    columns = list(campaign_comparison.COLUMNS)
    order = ["A mercado", campaign_comparison.UNKNOWN, "Outro tipo de ordem", campaign_comparison.UNKNOWN, "tp"]
    hour = "2026-06-15T11:00:00"
    row = [3, hour, 17., "search", "Alfa", "Padrão", "A mercado · Compra", "Alvo", *order]
    comparison = dict(columns=columns, books={"a": [row], "b": [row]})
    assert curation_evidence._recorded_entries(comparison, ["a"]) == {("a", 3, hour, 17.): "A mercado · Compra"}
    assert type_of(SimpleNamespace(entry_pattern="Reteste"), 1, "A mercado · Compra")[0] == "A mercado · Compra · Reteste"


def test_live_cockpit_links_heatmap_timeline_and_entry_hypothesis(env, tmp_path, monkeypatch):
    from mt5_extracao.robots import panel, panel_server
    from mt5_extracao.trade_analytics import ledger
    from tests.test_dashboard_browser import browser

    chrome = browser()
    m1 = _M1()
    env.db.save_symbol_spec("EURUSD", dict(point=0.00001, tick_size=0.00001, tick_value=1, currency_profit="USD"))
    monkeypatch.setattr(env.db, "load_ohlcv", m1.load_ohlcv)
    trades = _book().assign(entry_price=1.10, exit_price=1.11, direction=1, mae=.005, mfe=.02,
                            entry_pattern=lambda frame: np.where(frame.seq % 2, "Reteste", "Rompimento"),
                            exit_reason=lambda frame: np.where(frame.seq % 2, "sl", "tp"))
    ledger.save_trades(env.db, "a", trades.to_dict("records"), symbol="EURUSD", robot_key="mql5:alfa", timeframe="H1")
    ledger.save_trades(env.db, "m2", trades.iloc[:1].assign(pnl=17).to_dict("records"),
                       symbol="EURUSD", robot_key="mql5:alfa", timeframe="M2")
    server = panel_server.PanelServer(env.db, env.config)
    monkeypatch.setattr(server.app, "strategy_symbols", lambda: ["EURUSD"])
    group = _group()
    group["candidates"] = [group["candidates"][0], dict(group["candidates"][0], run_id="m2", timeframe="M2")]
    server.app._boards["EURUSD"] = (time.monotonic(), dict(symbol="EURUSD", state="pronto", group=group))
    render = panel.render
    probe = """<script>
      const steps = [];
      function workspace() {
        const svg = () => document.querySelector('.cu-timeline');
        const tool = text => [...document.querySelectorAll('.cu-chart-toolbar button')]
          .find(button => button.textContent === text);
        const count = () => Number(svg().dataset.count);
        const point = (x, y) => new DOMPoint(x, y).matrixTransform(svg().getScreenCTM());
        const priceAxis = () => svg().querySelector('rect[data-axis="price"]');
        const top = () => Number(priceAxis().getAttribute('y'));
        const send = (name, x, y, extra = {}, target = svg()) => {
          const p = point(x, y);
          target.dispatchEvent(new PointerEvent(name, {bubbles: true, pointerId: 10,
            clientX: p.x, clientY: p.y, ...extra}));
        };
        const drag = (x1, y1, x2, y2, extra, target) => {
          send('pointerdown', x1, y1, extra, target);
          send('pointermove', x2, y2, extra);
          send('pointerup', x2, y2, extra);
        };
        const total = count(), p = point(400, top() + 50);
        svg().dispatchEvent(new WheelEvent('wheel', {bubbles: true, cancelable: true, deltaY: -100,
          clientX: p.x, clientY: p.y}));
        steps.push(count() < total);
        const beforeKey = count();
        svg().dispatchEvent(new KeyboardEvent('keydown', {key: '+'}));
        steps.push(count() < beforeKey);
        drag(220, top() + 50, 480, top() + 130, {button: 2});
        const selected = tool('Aplicar zoom por área');
        steps.push(!!selected);
        const beforeArea = count();
        selected.click();
        steps.push(count() < beforeArea);
        const first = svg().dataset.first;
        drag(560, top() + 70, 240, top() + 100, {ctrlKey: true});
        steps.push(svg().dataset.first !== first);
        const ticks = () => [...svg().querySelectorAll('text[data-axis="price"]')].map(node => node.textContent).join(',');
        const beforeScale = ticks();
        drag(990, top() + 80, 990, top() + 130, {}, priceAxis());
        steps.push(ticks() !== beforeScale);
        const afterScale = ticks();
        priceAxis().dispatchEvent(new MouseEvent('dblclick', {bubbles: true}));
        steps.push(ticks() !== afterScale);
        drag(310, top() + 50, 440, top() + 100);
        steps.push(/pontos.*candles?.*USD/.test(document.querySelector('.cu-readout').textContent));
        const select = document.querySelector('select[aria-label="Ferramenta de estudo"]');
        select.value = 'text'; select.dispatchEvent(new Event('change'));
        send('pointerdown', 390, top() + 70);
        send('pointerup', 390, top() + 70);
        document.querySelector('.cu-study-editor textarea').value = 'Validar o retorno';
        document.querySelector('.cu-study-editor form').requestSubmit();
        steps.push(svg().querySelector('[data-cu-study]').textContent.includes('Validar o retorno'));
        const tree = document.querySelector('.cu-study-tree');
        const action = text => [...tree.querySelectorAll('button')].find(button => button.textContent === text);
        action('Bloquear').click();
        steps.push(!!svg().querySelector('[data-cu-study][data-locked]'));
        action('Ocultar').click();
        steps.push(!svg().querySelector('[data-cu-study]'));
        action('Mostrar').click();
        action('Excluir').click();
        steps.push(!svg().querySelector('[data-cu-study]') && tree.textContent.includes('Nenhum estudo'));
        tool('Cruz').click();
        tool('Janela inteira').click();
        steps.push(count() === total);
        const shell = svg().closest('[data-panel-chart]');
        const screen = shell.querySelector('[data-panel-screen]');
        screen.click();
        steps.push(shell.classList.contains('panel-chart-expanded') && tool('Mão').isConnected);
        svg().dispatchEvent(new KeyboardEvent('keydown', {key: '+'}));
        steps.push(count() < total);
        screen.click();
        steps.push(!shell.classList.contains('panel-chart-expanded'));
        tool('Janela inteira').click();
      }
      function annotations() {
        const svg = () => document.querySelector('.cu-timeline');
        const priceTop = () => Number(svg().querySelector('rect[data-axis="price"]').getAttribute('y'));
        const mark = (x, y, kind, end = null, target = null) => {
          const select = document.querySelector('select[aria-label="Ferramenta de estudo"]');
          select.value = kind; select.dispatchEvent(new Event('change'));
          const send = (name, at, node) => {
            const p = new DOMPoint(at, y).matrixTransform(svg().getScreenCTM());
            node.dispatchEvent(new PointerEvent(name, {bubbles: true, pointerId: 11, clientX: p.x, clientY: p.y}));
          };
          send('pointerdown', x, target ? svg().querySelector(target) : svg());
          if (end != null) send('pointermove', end, svg());
          send('pointerup', end ?? x, svg());
        };
        mark(300, priceTop() + 77, 'text');
        const field = () => document.querySelector('.cu-study-editor textarea');
        field().value = 'Anotação persistente'; field().dispatchEvent(new Event('input'));
        const lanes = () => document.querySelector('select[aria-label="Grupo de faixas"]');
        lanes().dispatchEvent(new Event('change'));
        steps.push(field()?.value === 'Anotação persistente' && !field().closest('.cu-study-editor').hidden);
        field().dispatchEvent(new KeyboardEvent('keydown', {bubbles: true, key: 'Enter', ctrlKey: true}));
        steps.push(!!svg().querySelector('[data-cu-study-kind="text"]') &&
          svg().querySelector('[data-cu-study-kind="text"]').textContent.includes('Anotação persistente'));
        mark(350, priceTop() + 80, 'arrowRise');
        mark(570, priceTop() + 90, 'arrowLeft');
        steps.push(svg().querySelector('[data-cu-study-kind="arrowRise"]')?.textContent.includes('↗') &&
          svg().querySelector('[data-cu-study-kind="arrowLeft"]')?.textContent.includes('←'));
        const display = document.querySelector('.cu-chart-display');
        display.open = true;
        const calendar = [...display.querySelectorAll('[data-cu-calendar-choice]')];
        calendar.forEach(input => input.click());
        const bands = [...svg().querySelectorAll('[data-cu-calendar]')];
        steps.push(bands.length === 4 && bands.every(band => band.querySelectorAll('text').length > 1));
        mark(400, 40, 'vertical');
        const vertical = () => svg().querySelector('[data-cu-vertical]');
        steps.push(!!vertical() && Number(vertical().getAttribute('y1')) < priceTop() &&
          Number(vertical().getAttribute('y2')) >= Number(bands.at(-1).querySelector('rect').getAttribute('y')));
        const x = Number(vertical().getAttribute('x1'));
        mark(x, 40, '', x + 100, '[data-cu-vertical]');
        steps.push(Number(vertical().getAttribute('x1')) > x + 90);
        calendar[2].click();
        steps.push(!svg().querySelector('[data-cu-calendar="week"]') && svg().querySelectorAll('[data-cu-calendar]').length === 3);
        calendar.filter(input => input.checked).forEach(input => input.click());
        const allEntries = display.querySelector('[data-cu-trade-all="entry"]');
        const types = side => [...svg().querySelectorAll('[data-cu-trade-marker="' + side + '"]')].map(el => el.textContent);
        const single = [...display.querySelectorAll('[data-cu-trade-choice="entry"]')]
          .find(input => input.parentNode.textContent.includes('Rompimento'));
        single.click();
        steps.push(types('entry').length > 0 && types('entry').every(label => label.includes('Rompimento')) &&
          allEntries.indeterminate && !types('exit').length);
        allEntries.click();
        steps.push(types('entry').some(label => label.includes('Reteste')) && allEntries.checked);
        const allExits = display.querySelector('[data-cu-trade-all="exit"]');
        allExits.click();
        steps.push(types('exit').some(label => label.includes('Alvo')) && types('exit').some(label => label.includes('Stop')));
        allEntries.click(); allExits.click();
        steps.push(!svg().querySelector('[data-cu-trade-marker]'));
        document.querySelector('.cu-chart-toolbar button[title^="Cruz"]').click();
      }
      function until(test, next) {
        const timer = setInterval(() => {
          if (test()) { clearInterval(timer); next(); }
        }, 80);
      }
      const timer = setInterval(() => {
        const timeline = document.querySelector('.cu-timeline');
        if (!timeline) return;
        clearInterval(timer);
        workspace();
        annotations();
        const fullTimeline = document.querySelector('.cu-timeline');
        fullTimeline.dispatchEvent(new KeyboardEvent('keydown', {key: 'Enter'}));
        steps.push(document.querySelector('.cu-readout').textContent.includes('Guia fixada'));
        const point = document.querySelector('.cu-scatter [data-cu-entry]');
        for (let index = 0; point && index < Number(point.dataset.cuEntry); index++) {
          fullTimeline.dispatchEvent(new KeyboardEvent('keydown', {key: 'ArrowRight'}));
        }
        steps.push(!!point && point.classList.contains('cu-period-on'));
        const cell = document.querySelector('.cu-heat button');
        cell.click();
        steps.push(document.querySelector('.cu-heat button').getAttribute('aria-pressed') === 'true');
        steps.push(document.querySelectorAll('.cu-curves svg').length === 2);
        const scenario = document.querySelector('[data-panel-chart="curation-scenario-search"]');
        const scenarioButton = scenario.querySelector('[data-panel-screen]');
        const originalBox = scenario.querySelector('svg').getAttribute('viewBox');
        scenarioButton.click();
        scenario.querySelector('.panel-chart-tools button[title="Aproximar"]').click();
        steps.push(scenario.classList.contains('panel-chart-expanded') &&
          scenario.querySelector('svg').getAttribute('viewBox') !== originalBox);
        scenarioButton.click();
        steps.push(document.querySelector('.cu-analysis table').textContent.includes('Perdas retiradas'));
        const stats = document.querySelector('.cu-heat button');
        steps.push(stats.querySelectorAll('.cu-stage-signal').length === 2 && stats.textContent.includes('/'));
        const range = document.querySelector('[data-cu-signal="range/before/upper"]');
        range.dispatchEvent(new MouseEvent('click', {bubbles: true, ctrlKey: true}));
        steps.push(document.querySelectorAll('.cu-heat [aria-pressed="true"]').length === 2);
        steps.push(document.querySelectorAll('select[aria-label^="Escala ·"]').length === 2);
        const mode = document.querySelector('select[aria-label="Ação da hipótese"]');
        mode.value = 'size'; mode.dispatchEvent(new Event('change'));
        const metrics = document.querySelector('.cu-analysis table').textContent;
        steps.push(metrics.includes('Redimensionadas') && metrics.includes('Candles únicos') &&
          metrics.includes('Profit Factor') && metrics.includes('DD máx. fechado'));
        const collinear = document.querySelector('.cu-collinear');
        steps.push(!!collinear && collinear.textContent.includes('P/V') && collinear.textContent.includes('n='));
        const groupSelect = document.querySelector('select[aria-label="Grupo de faixas"]');
        groupSelect.value = 'Carteira'; groupSelect.dispatchEvent(new Event('change'));
        steps.push(document.querySelector('.cu-timeline').textContent.includes('Exposição simultânea'));
        const cohort = document.querySelector('select[aria-label="Amostra estatística"]');
        cohort.value = 'active'; cohort.dispatchEvent(new Event('change'));
        steps.push(document.querySelector('select[aria-label="Amostra estatística"]').value === 'active');
        steps.push(!document.querySelector('#cu-holdout').checked);
        const counts = () => document.querySelector('.cu-instance-summary').textContent;
        const pick = key => document.querySelector('[data-cu-pick="' + key + '"]');
        const ready = () => !!document.querySelector('.cu-instance-net');
        steps.push(counts().includes('1 instância necessária') && pick('all').indeterminate);
        pick('all').click();
        until(ready, () => {
          steps.push(counts().includes('2 instâncias necessárias') && counts().includes('1 robô distinto'));
          steps.push(pick('all').checked && pick('instance-m2').checked);
          pick('all').click();
          until(() => document.querySelector('#view').textContent.includes('Marque pelo menos uma instância'), () => {
            steps.push(!document.querySelector('.cu-timeline') && counts().includes('0 instâncias'));
            pick('instance-m2').click();
            until(ready, () => {
              steps.push(counts().includes('1 instância necessária') && counts().includes('17,00'));
              steps.push(!pick('instance-a').checked && document.querySelector('.cu-instance-frames').textContent.includes('M2'));
              const group = document.querySelector('select[aria-label="Grupo de faixas"]');
              group.value = 'Preço'; group.dispatchEvent(new Event('change'));
              const compare = document.querySelector('.cu-operation-controls button');
              compare.click();
              until(() => document.querySelector('[data-cu-average="duration_min"]'), () => {
                steps.push(document.querySelectorAll('[data-cu-metric]').length === 7);
                steps.push(!!document.querySelector('[data-cu-operation-overlay]') &&
                  document.querySelector('[data-cu-operation-readout="pnl"]').textContent.includes('Gain 17,00'));
                const duration = document.querySelector('[data-cu-metric="duration_min"]');
                duration.click();
                steps.push(!document.querySelector('[data-cu-average="duration_min"]') && !!document.querySelector('[data-cu-average="pnl"]'));
                document.documentElement.dataset.curationProbe = steps.join(',');
              });
            });
          });
        });
      }, 100);
    </script>"""
    monkeypatch.setattr(panel, "render", lambda *args, **kwargs: render(*args, **kwargs).replace("</html>", probe + "</html>"))
    server.start()
    try:
        reply = subprocess.run([chrome, "--headless=new", "--disable-gpu", "--no-sandbox", "--no-first-run",
                                f"--user-data-dir={tmp_path / 'browser'}", "--window-size=1370,950",
                                "--virtual-time-budget=22000", "--dump-dom", server.url + "#curation"],
                               capture_output=True, encoding="utf-8", timeout=55)
    finally:
        server.stop()
    assert reply.returncode == 0, reply.stderr[-700:]
    assert 'data-curation-probe="' + ",".join(["true"] * 50) + '"' in reply.stdout, reply.stderr[-700:]
