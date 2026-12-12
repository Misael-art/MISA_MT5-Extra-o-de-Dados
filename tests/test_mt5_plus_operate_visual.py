"""Geometria de Operar, sem depender da renderização de uma GPU."""
import base64
from pathlib import Path
import shutil
import subprocess

import pytest


def test_chart_visual_grammar_preserves_scale_and_splits_crossings():
    node = shutil.which("node")
    if not node:
        pytest.skip("Node indisponível para verificar o renderizador JavaScript")
    module = Path(__file__).resolve().parents[1] / "mt5_extracao/api/web/js/views/operate_visual.js"
    encoded = base64.b64encode(module.read_bytes()).decode("ascii")
    script = r"""
import assert from 'node:assert/strict';
const { axisRange, createPaneArt, indicatorStyle, thresholdSegments } = await import(process.argv[1]);
globalThis.document = { documentElement: { dataset: { theme: 'dark' } } };
const ind = (id, unit = 'price_units') => ({ id, unit });
const style = (id) => indicatorStyle(ind(id), 0, true);
const before = style('channel.donchian_20_previous_upper');
assert.equal(before.kind, 'step');
assert.equal(before.opacity, 0.35);
assert.deepEqual(before.dash, [2, 3]);
assert.deepEqual(style('momentum.macd_signal_12_26_9').dash, [6, 4]);
assert.equal(style('trend.alligator_lips_5').width, 1.8);

const original = () => ({ priceRange: { minValue: 0.4, maxValue: 1.2 } });
const channel = ind('channel.donchian_20_current_position', 'channel_fraction');
assert.deepEqual(axisRange(channel, style(channel.id), original).priceRange, { minValue: 0, maxValue: 1.2 });
const rsi = ind('momentum.rsi_14', 'points_0_100');
assert.deepEqual(axisRange(rsi, style(rsi.id), original).priceRange, { minValue: 0, maxValue: 100 });

const parts = thresholdSegments({ x: 10, y: 3, value: -2 }, { x: 30, y: 9, value: 6 }, [0]);
assert.deepEqual(parts[0][1], { x: 15, y: 4.5, value: 0 });
assert.deepEqual(parts[1][0], parts[0][1]);
const levels = thresholdSegments({ x: 10, y: 3, value: 90 }, { x: 30, y: 9, value: 10 }, [30, 70]);
assert.deepEqual(levels.map((part) => part[1].value), [70, 30, 10]);

let primitive, requests = 0;
const rectangles = [], lines = [];
const context = new Proxy({
  fillRect(x, y, w, h) { rectangles.push([this.fillStyle, this.globalAlpha, w, h]); },
  stroke() { lines.push([this.strokeStyle, this.globalAlpha]); },
}, { get(target, key) { return target[key] ?? (() => {}); } });
const target = { useMediaCoordinateSpace: (draw) => draw({ context, mediaSize: { width: 100, height: 80 } }) };
const timeScale = () => ({
  getVisibleLogicalRange: () => ({ from: 0, to: 7 }),
  timeToCoordinate: (time) => time * 10, logicalToCoordinate: (index) => index * 10,
});
const pane = { attachPrimitive(p) { primitive = p; p.attached({ requestUpdate: () => requests++ }); } };
const art = createPaneArt({ timeScale }, pane);
const hist = ind('momentum.macd_histogram_12_26_9');
const slope = ind('momentum.rsi_14_slope_3', 'points_per_3_bars');
const entry = (indicator, values) => ({ ind: { ...indicator, points: values.map((value, time) => ({ time, value })) },
  style: style(indicator.id), study: { series: { priceToCoordinate: (price) => 40 - price } } });
art.set([entry(hist, [2, 3, 1, -2, -4, -1]), entry(slope, [-2, 2])], new Map(Array.from({length: 6}, (_, i) => [i, i])));
const [background, plots] = primitive.paneViews();
assert.deepEqual([background.zOrder(), plots.zOrder()], ['bottom', 'normal']);
plots.renderer().draw(target);
assert.deepEqual(rectangles.map(([color, alpha, width]) => [color, alpha, width]), [
  ['#26A69A', .4, 6], ['#26A69A', 1, 6], ['#26A69A', .4, 6],
  ['#EF5350', 1, 6], ['#EF5350', 1, 6], ['#EF5350', .4, 6],
]);
assert.deepEqual(lines, [['#FB7185', 1], ['#2DD4BF', 1]]);
lines.length = rectangles.length = 0;
art.focus(slope.id);
plots.renderer().draw(target);
assert.deepEqual(lines, [['#FB7185', 1], ['#2DD4BF', 1]]);
assert.deepEqual(rectangles[1], ['#26A69A', .15, 6, 3]);
assert.equal(requests, 2);
"""
    result = subprocess.run(
        [node, "--input-type=module", "-e", script, "data:text/javascript;base64," + encoded],
        capture_output=True, text=True, timeout=10, check=False,
    )
    assert result.returncode == 0, result.stderr
