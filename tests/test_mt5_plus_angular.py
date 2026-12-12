"""Piloto SQL → gráfico → estudo congelado, sem MT5."""
import json

import numpy as np
import pandas as pd
import pytest

from mt5_extracao.api import studies
from mt5_extracao.laboratory import angular, service

from tests.test_mt5_plus_studies import _bars, env  # noqa: F401


def test_angular_normalizes_with_past_only_and_marks_the_first_tail_entry():
    source = np.arange(450, dtype=float)
    source[330] += 4
    source[331] += 4
    times = pd.Series(pd.date_range("2025-01-06", periods=len(source), freq="15min", tz="UTC"))
    result = angular.measure(source, times)
    assert result.loc[102, "angle"] != result.loc[102, "angle"]
    assert result.loc[103, "angle"] == 45
    assert result.loc[329, "mean"] == 45
    assert result.loc[330, "scale"] == 1
    assert result.loc[330, "angle"] == pytest.approx(np.degrees(np.arctan(7/3)))
    assert result.loc[330, "upper"] == 45 and result.loc[330, "mean"] == 45
    assert result.loc[330, "event"] == 1
    assert result.loc[331, "event"] == 0
    assert result.loc[333, "event"] == -1
    pd.testing.assert_frame_equal(result.iloc[:332], angular.measure(source[:332], times[:332]))
    # Uma barra ausente separa as janelas angulares e não produz um salto sintético.
    gap = times.copy()
    gap.iloc[310:] += pd.Timedelta(minutes=15)
    assert angular.measure(source, gap).loc[310:412, "angle"].isna().all()
    frozen = angular.measure(np.full(len(source), 9.), times)
    assert frozen.angle.isna().all()
    assert {row["reason"] for row in angular.records(frozen, times, "angular.rsi_14.angle")} >= {
        "ANGULAR_SCALE_ZERO"
    }


def test_angular_chart_and_saved_study_reproduce_values_and_events(env):
    client, ctx = env()
    bars = _bars(840, "15min")
    ctx.db.save_ohlcv_data("EURUSD", "15 minutos", bars)
    ids = list(angular.FEATURES)
    params = dict(symbol="EURUSD", timeframe="M15", count=850, source="base", indicators=",".join(ids))
    response = client.get("/api/chart/bars", params=params)
    assert response.status_code == 200, response.text
    projected = response.json()["indicators"]
    assert all(item["points"] for item in projected)
    body = dict(symbol="EURUSD", timeframe="M15", bars=850, features=ids, as_of="2025-03-01T00:00:00Z")
    study = studies.compute(ctx.db, studies.validate_request(body))
    report = study["report"]
    assert report == angular.load_report(json.dumps(report))
    assert all(channel["events"]["confirmations"] > 0 for channel in report["channels"])
    for plot, channel in zip(projected, report["channels"], strict=True):
        assert plot["id"] == channel["feature"]
        expected = [(v, p) for v, p in zip(channel["values"], channel["angular"]) if v is not None]
        assert [(row["value"], row["angular"]) for row in plot["points"]] == expected
    saved = studies.save(ctx.db.engine, study, title="Angulação")
    opened = studies.reopen(ctx.db, saved["study_id"], saved["revision"])
    assert opened["status"] == "integro"
    assert opened["report"] == report
    proof = studies.verify(ctx.db, saved["study_id"], saved["revision"])
    assert proof["match"] and all(ch["events_equal"] and ch["values_equal"] for ch in proof["channels"])
    channel = report["channels"][0]
    index = next(i for i, event in enumerate(channel["event_confirmation_ends"]) if event is not None)
    candle = studies.candle(ctx.db, saved["study_id"], index)
    assert candle["channels"][0]["angular"] == channel["angular"][index]
    report["channels"][0]["angular"][index]["event"] *= -1
    with pytest.raises(ValueError, match="foram alterados"):
        angular.load_report(json.dumps(report))
    assert angular.formula_source_hash(["momentum.rsi_14"]) == service.formula_source_hash()
    refused = client.post("/api/studies/jobs", json={**body, "timeframes": ["M15", "M5"]})
    assert refused.status_code == 422
    assert "somente EURUSD M15" in refused.json()["message"]


def test_screen_projects_only_consistent_direction_lags_between_different_angular_sources():
    rsi_angle, rsi_deviation = 'M15:angular.rsi_14.angle', 'M15:angular.rsi_14.deviation'
    macd, atr = 'M15:angular.macd_histogram.angle', 'M15:angular.atr_close.angle'
    split = {'verdict': 'HOLDOUT_CONSISTENT', 'holdout_correlation': -.122, 'holdout_pairs': 420}
    candidates = [
        (rsi_angle, macd, 6, split), (rsi_angle, atr, 0, None), (rsi_deviation, atr, 3, split),
        (atr, atr, 1, split), (atr, macd, 3, {**split, 'verdict': 'FIT_WEAK'}),
    ]
    report = {'channels': [{'id': ident, 'feature': ident.removeprefix('M15:')}
                           for ident in (rsi_angle, rsi_deviation, macd, atr)],
              'pairs': [dict(left=left, right=right, lag_bars=lag, out_of_sample=oos)
                        for left, right, lag, oos in candidates]}
    untouched = json.loads(json.dumps(report))
    screen = studies.screen_view(report)
    assert 'pairs' not in screen
    assert screen['angular_lag_links'] == [dict(left='momentum.rsi_14', right='momentum.macd_histogram_12_26_9',
                                                lag_bars=6, correlation=-.122, holdout_pairs=420)]
    assert report == untouched
