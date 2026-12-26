"""Geometria de Operar, sem depender da renderização de uma GPU."""
from pathlib import Path
import shutil
import subprocess

import pytest


def test_chart_visual_grammar_preserves_scale_and_splits_crossings():
    node = shutil.which("node")
    if not node:
        pytest.skip("Node indisponível para verificar o renderizador JavaScript")
    module = Path(__file__).resolve().parents[1] / "mt5_extracao/api/web/js/views/operate_visual.js"
    script = r"""
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
const source = 'data:text/javascript;base64,' + readFileSync(process.argv[1]).toString('base64');
const { axisRange, candleDirection, createPaneArt, indicatorPane, indicatorScaleGroups, indicatorStyle,
  individualCaption, lastValueColor, realVolumeStatus, thresholdSegments, visualPalette } = await import(source);
globalThis.document = { documentElement: { dataset: { theme: 'dark' } } };
const ind = (id, unit = 'price_units') => ({ id, unit });
const style = (id) => indicatorStyle(ind(id), 0, true);
const before = style('channel.donchian_20_previous_upper');
assert.equal(before.kind, 'step');
assert.equal(before.opacity, 0.56);
assert.deepEqual(before.dash, [6, 4]);
const previousWidth = { ...ind('channel.donchian_20_previous_width'), plot: 'pane' };
const soloWidth = indicatorStyle(previousWidth, 0, false);
assert.equal(soloWidth.opacity, 1);
assert.ok(soloWidth.width > before.width);
assert.equal(soloWidth.tone, 'donchianPast');
assert.deepEqual(soloWidth.dash, before.dash);
assert.equal(indicatorStyle({ ...ind('channel.donchian_20_previous_upper'), plot: 'overlay' }, 0, false).opacity, 0.56);
assert.deepEqual(individualCaption(previousWidth), {
  title: 'Donchian (20) · Largura do canal', unit: 'Unid. de preço', reference: 'Janela anterior',
});
assert.equal(individualCaption(ind('channel.donchian_20_current_distance_lower')).reference, 'Janela atual');
assert.equal(individualCaption({ ...ind('momentum.rsi_14', 'points_0_100'), label: 'RSI (14)' }).unit, 'Pontos (0–100)');
assert.deepEqual(style('momentum.macd_signal_12_26_9').dash, [6, 4]);
assert.equal(style('trend.alligator_lips_5').width, 1.8);
assert.equal(style('price.return_1').kind, 'histogram');
assert.equal(style('price.return_5').kind, 'line');
assert.equal(style('trend.ema20_distance_atr14').zero, true);

const place = (id, unit, shown = [], group) => indicatorPane({ id, unit, group }, true, new Set(shown));
assert.deepEqual(place('channel.donchian_20_current_width', 'price_units'),
  place('channel.donchian_20_previous_distance_upper', 'price_units'));
assert.notEqual(place('channel.donchian_20_current_position', 'channel_fraction')[0],
  place('channel.donchian_20_current_width', 'price_units')[0]);
assert.deepEqual(place('momentum.macd_line_12_26_9', 'price_units'), place('momentum.macd_histogram_12_26_9', 'price_units'));
assert.notEqual(place('momentum.macd_histogram_atr_14', 'atr_units')[0], place('momentum.macd_signal_12_26_9', 'price_units')[0]);
assert.deepEqual(place('price.return_1', 'fraction'), place('price.return_5', 'fraction'));
assert.deepEqual(place('volume.real', 'volume_units:instrument', ['volume.ticks'], 'volume'), ['Volume', 'left']);
assert.deepEqual(place('volume.real', 'volume_units:instrument', [], 'volume'), ['Volume', 'right']);
assert.match(realVolumeStatus({ id: 'volume.real', points: [{value: 0}, {value: 0}] }), /apenas zeros/);
assert.match(realVolumeStatus({ id: 'volume.real', points: [] }), /sem dados/);
assert.equal(realVolumeStatus({ id: 'volume.real', points: [{value: 0}, {value: 9}] }), '');
assert.equal(realVolumeStatus({ id: 'price.return_1', points: [{value: 0}] }), '');

const catalog = [
  ind('momentum.rsi_14', 'points_0_100'), ind('momentum.macd_line_12_26_9'), ind('momentum.macd_signal_12_26_9'),
  ind('momentum.macd_histogram_atr_14', 'atr_units'),
  ind('momentum.rsi_14_slope_3', 'points_per_3_bars'), ind('momentum.ao_5_34_slope_1', 'price_units_per_bar'),
  ind('channel.donchian_20_current_position', 'channel_fraction'), ind('trend.efficiency_ratio_20', 'fraction'),
  ind('price.return_1', 'fraction'), ind('price.return_5', 'fraction'),
  {...ind('volume.real', 'volume_units:instrument'), group: 'volume'},
  {...ind('volume.ticks', 'ticks'), group: 'volume'},
].map((item) => ({...item, plot: 'pane'}));
catalog.push({...ind('trend.alligator_jaw_13'), plot: 'overlay'},
  {...ind('channel.donchian_20_current_upper'), plot: 'overlay'});
const cci = { ...ind('momentum.cci_20', 'cci_points'), label: 'CCI (20)', plot: 'pane' };
const groups = indicatorScaleGroups([...catalog, cci]);
assert.deepEqual(indicatorPane(cci, true, new Set()), ['CCI', 'right']);
assert.equal(individualCaption(cci).unit, 'Pontos CCI');
assert.deepEqual(axisRange(cci, style(cci.id), () => ({ priceRange: { minValue: -40, maxValue: 160 } })).priceRange,
  { minValue: -100, maxValue: 160 });
const idsInScale = id => groups.find(({items}) => items.some(item => item.id === id)).items.map(item => item.id);
assert.deepEqual(idsInScale('momentum.rsi_14'), ['momentum.rsi_14']);
assert.deepEqual(idsInScale('momentum.macd_line_12_26_9'), ['momentum.macd_line_12_26_9', 'momentum.macd_signal_12_26_9']);
assert.deepEqual(idsInScale('momentum.macd_histogram_atr_14'), ['momentum.macd_histogram_atr_14']);
assert.deepEqual(idsInScale('momentum.rsi_14_slope_3'), ['momentum.rsi_14_slope_3']);
assert.deepEqual(idsInScale('channel.donchian_20_current_position'), ['channel.donchian_20_current_position', 'trend.efficiency_ratio_20']);
assert.deepEqual(idsInScale('price.return_1'), ['price.return_1', 'price.return_5']);
assert.deepEqual(idsInScale('volume.real'), ['volume.real']);
assert.deepEqual(idsInScale('volume.ticks'), ['volume.ticks']);
assert.equal(groups[0].title, 'Preço');
assert.deepEqual(idsInScale('trend.alligator_jaw_13'), ['trend.alligator_jaw_13', 'channel.donchian_20_current_upper']);
assert.equal(groups.flatMap(({items}) => items).length, catalog.length + 1);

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
const rectangles = [], lines = [], marks = [];
const context = new Proxy({
  fillRect(x, y, w, h) { rectangles.push([this.fillStyle, this.globalAlpha, w, h]); },
  arc(x, y, r) { marks.push([x, r]); },
  setLineDash(dash) { this.customDash = dash; },
  stroke() { lines.push([this.strokeStyle, this.globalAlpha, this.customDash]); },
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
const entry = (indicator, values, axis = 'right') => ({ axis, ind: { ...indicator, points: values.map((value, time) => ({ time, value })) },
  style: style(indicator.id), study: { series: { priceToCoordinate: (price) => 40 - price } } });
art.set([entry(hist, [2, 3, 1, -2, -4, -1]), entry(slope, [-2, 2])], new Map(Array.from({length: 6}, (_, i) => [i, i])));
const [background, plots] = primitive.paneViews();
assert.deepEqual([background.zOrder(), plots.zOrder()], ['bottom', 'normal']);
plots.renderer().draw(target);
assert.deepEqual(rectangles.map(([color, alpha, width]) => [color, alpha, width]), [
  ['#26A69A', .4, 6], ['#26A69A', 1, 6], ['#26A69A', .4, 6],
  ['#EF5350', 1, 6], ['#EF5350', 1, 6], ['#EF5350', .4, 6],
]);
assert.deepEqual(lines, [['#FB7185', 1, []], ['#2DD4BF', 1, []]]);
lines.length = rectangles.length = 0;
art.focus(slope.id);
plots.renderer().draw(target);
assert.deepEqual(lines, [['#FB7185', 1, []], ['#2DD4BF', 1, []]]);
assert.deepEqual(rectangles[1], ['#26A69A', .15, 6, 3]);
assert.equal(requests, 2);
lines.length = rectangles.length = 0;
art.set([entry(hist, [2, -2]), entry(rsi, [25, 75], 'left'),
  entry(channel, [0.1, 0.9])], new Map([[0, 0], [1, 1]]));
background.renderer().draw(target);
assert.deepEqual(rectangles.slice(0, 2), [['#34D399', .065, 100, 30], ['#F87171', .065, 100, 30]]);
assert.equal(rectangles.length, 4);
assert.deepEqual(lines.filter(([, alpha]) => alpha > .5), [['#E2E8F0', .63, [2, 3]]]);

art.focus(null);
rectangles.length = 0;
const tick = {...ind('volume.ticks', 'ticks'), group:'volume'};
const volumes = [10, 10, 30, 7];
const candleDirections = [{open:1,close:2}, {open:2,close:1}, {open:2,close:2}, {}].map(candleDirection);
assert.deepEqual(candleDirections, [1, -1, 0, 0]);
art.set([entry(tick, volumes)], new Map(volumes.map((_, i) => [i, i])), candleDirections);
plots.renderer().draw(target);
const palette = visualPalette();
assert.deepEqual(rectangles.map(([color, , , height]) => [color, height]),
  [[palette.rsiLow, 10], [palette.rsiHigh, 10], [palette.slate, 30], [palette.slate, 7]]);
assert.equal(lastValueColor(style(tick.id), 10, palette, -1), palette.rsiHigh);
assert.equal(lastValueColor(style('volume.real'), 10, palette, -1), palette.volume);
assert.equal(style('momentum.ao_5_34_acceleration_1').kind, 'histogram');

marks.length = 0;
art.set([entry(rsi, [45, 73, 75, 50, 23, 26])], new Map(Array.from({length:6}, (_, i) => [i, i])));
plots.renderer().draw(target);
assert.deepEqual(marks, [[40, 2], [10, 2]]);
marks.length = 0;
const breach = ind('channel.donchian_20_previous_distance_upper');
art.set([entry(breach, [-2, 1, 2, 4])], new Map([[0, 0], [1, 1], [3, 3]]));
plots.renderer().draw(target);
assert.deepEqual(marks.sort(([x], [y]) => x - y), [[10, 2], [30, 1.35]]); // O ponto isolado não recebe marcador de entrada.
"""
    result = subprocess.run(
        [node, "--input-type=module", "-e", script, str(module)],
        capture_output=True, text=True, timeout=10, check=False,
    )
    assert result.returncode == 0, result.stderr


def test_frozen_study_channels_keep_canonical_keys_and_missing_points():
    node = shutil.which("node")
    if not node:
        pytest.skip("Node indisponível para verificar adaptação do relatório")
    views = Path(__file__).resolve().parents[1] / "mt5_extracao/api/web/js/views"
    script = r"""
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
const load = (name) => import('data:text/javascript;base64,' +
  readFileSync(process.argv[1] + '/' + name).toString('base64'));
const { studyChartChannels } = await load('study_chart_channels.js');
const { indicatorPane } = await load('operate_visual.js');
const tick = { id: 'volume.ticks', plot: 'pane', group: 'volume', unit: 'ticks' };
const rsi = { id: 'momentum.rsi_14', plot: 'pane', group: 'momentum', unit: 'points_0_100' };
const catalog = new Map([[tick.id, tick], [rsi.id, rsi]]);
const tf = (timeframe, reg) => ({
  id: timeframe + ':' + reg.id, feature: reg.id, name: reg.id, timeframe, unit: reg.unit, values: [0, null, 51.25],
});
const stored = { ...tf('M5', rsi), id: 'M5:stored:rsi' };
const linked = { ...tf('M5', rsi), id: 'M5:linked:rsi', linked_source: { id: 'feed' } };
const report = { grid_timeframe: 'M5', populations: [{timeframe:'M5'}, {timeframe:'M15'}],
  channels: [tf('M5', tick), tf('M15', tick), tf('M5', rsi), tf('M15', rsi), stored, linked] };
const before = JSON.stringify(report);
const [tick5, tick15, rsi5, rsi15, fact, pulse] = studyChartChannels(report, [10, 20, 30], catalog);
assert.equal(tick5.id, tick15.id);
assert.notEqual(tick5.key, tick15.key);
assert.equal(tick5.neutralCandle, false);
assert.equal(tick15.neutralCandle, true);
assert.deepEqual(tick15.points, [{time: 10, value: 0}, {time: 30, value: 51.25}]);
assert.equal(rsi5.comparisonContext, 'M5');
assert.equal(rsi15.comparisonContext, 'M15');
assert.notDeepEqual(rsi5.style, rsi15.style);
assert.deepEqual(indicatorPane(rsi5, true, new Set()), indicatorPane(rsi15, true, new Set()));
assert.notDeepEqual(indicatorPane(fact, true, new Set()), indicatorPane(rsi5, true, new Set()));
assert.equal(pulse.pulse, true);
assert.equal(pulse.key, linked.id);
assert.equal(JSON.stringify(report), before);
"""
    subprocess.run([node, "--input-type=module", "-e", script, str(views)], check=True, timeout=10)


def test_primary_pane_reuses_the_graph_and_moves_the_previous_primary_down():
    node = shutil.which("node")
    if not node:
        pytest.skip("Node indisponível para verificar a promoção de painéis")
    modules = Path(__file__).resolve().parents[1] / "mt5_extracao/api/web/js"
    script = r"""
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
const source = (name) => readFileSync(process.argv[1] + '/' + name, 'utf8');
const data = (code) => 'data:text/javascript;base64,' + Buffer.from(code).toString('base64');
const { promoteChartPane } = await import(data(source('chart_frame.js')
  .replace('./core.js', data(source('core.js')))
  .replace('./views/operate_visual.js', data(source('views/operate_visual.js')))));
const panes = [];
const logicalRange = {from: 8, to: 31};
const restored = [];
const scale = {getVisibleLogicalRange: () => ({...logicalRange}), setVisibleLogicalRange: range => restored.push(range)};
const chart = { panes: () => panes.slice(), timeScale: () => scale };
const makePane = (name, factor) => ({
  name,
  getStretchFactor: () => factor,
  setStretchFactor(next) { factor = next; },
  moveTo(index) {
    panes.splice(panes.indexOf(this), 1);
    panes.splice(index, 0, this);
  },
});
const price = makePane('price', 3), volume = makePane('volume', 1), momentum = makePane('momentum', 1);
panes.push(price, volume, momentum);
promoteChartPane(chart, volume);
assert.deepEqual(panes, [volume, price, momentum]);
promoteChartPane(chart, momentum, 2.7);
assert.deepEqual(panes, [momentum, volume, price]);
assert.deepEqual(panes.map((pane) => pane.getStretchFactor()), [2.7, 1, 1]);
promoteChartPane(chart, price);
assert.deepEqual(panes, [price, momentum, volume]);
assert.deepEqual(panes.map((pane) => pane.getStretchFactor()), [3, 1, 1]);
assert.deepEqual(restored, [logicalRange, logicalRange, logicalRange]);
"""
    subprocess.run([node, "--input-type=module", "-e", script, str(modules)], check=True, timeout=10)


def test_angular_view_keeps_one_event_per_source_and_preserves_frozen_gaps(tmp_path):
    node = shutil.which("node")
    if not node:
        pytest.skip("Node indisponível para verificar a apresentação da angulação")
    root = Path(__file__).resolve().parents[1] / "mt5_extracao/api/web/js"
    (tmp_path / "views").mkdir()
    (tmp_path / "package.json").write_text('{"type":"module"}')
    for path in ("core.js", "chart_frame.js", "views/operate_visual.js", "views/angular_view.js"):
        shutil.copyfile(root / path, tmp_path / path)
    script = r"""
import assert from 'node:assert/strict';
import { angularEventsAtBars, angularInvestigation, tailLabel } from './views/angular_view.js';
import { chartPriceDecimals } from './chart_frame.js';
const rsi = 'momentum.rsi_14', atr = 'volatility.atr_pct_14';
const point = (time, value, source_value, event) => ({ time, value, angular: { source_value, event } });
const angle = { id: 'angular.rsi_14.angle', angular_output: 'angle', angular_source: rsi,
  points: [point(900, -61, 37, -1), point(2700, 2, 49, 0)] };
const deviation = { ...angle, id: 'angular.rsi_14.deviation', angular_output: 'deviation' };
const volatility = { id: 'angular.atr_close.angle', angular_output: 'angle', angular_source: atr,
  points: [point(900, 85, 0.00037, 1), point(3600, 22, 0.00039, 1)] };
const untouched = JSON.stringify([angle, deviation, volatility]);
const events = angularEventsAtBars([volatility, deviation, angle]);
assert.deepEqual([...events.keys()], [900, 3600]);
assert.equal(events.get(900).size, 2);
assert.equal(events.get(900).get(rsi).event, -1);
assert.equal(events.get(900).get(atr).event, 1);
assert.equal(tailLabel(-1), 'Abaixo de P05');
const view = angularInvestigation([volatility, angle, deviation], rsi, atr);
assert.deepEqual(view.map(({ id }) => id), [rsi, angle.id, deviation.id, atr]);
assert.deepEqual(view[0].points, [{ time: 900, value: 37 }, { time: 2700, value: 49 }]);
assert.deepEqual(view[3].points, [{ time: 900, value: 0.00037 }, { time: 3600, value: 0.00039 }]);
assert.equal(JSON.stringify([angle, deviation, volatility]), untouched);
const native = { id: rsi, points: [{ time: 900, value: 36 }, { time: 1800, value: 41 }] };
assert.equal(angularInvestigation([native, angle], rsi, '')[0].points, native.points);
assert.equal(chartPriceDecimals([{ open: 1.1, high: 1.10136, low: 1.1, close: 1.101 }]), 5);
assert.equal(chartPriceDecimals([{ open: 2e-7, close: 1e-7 }]), 6);
"""
    subprocess.run([node, "--input-type=module", "-e", script], cwd=tmp_path, check=True, timeout=10)


def test_angular_links_keep_one_ring_per_source_and_require_exact_lag(tmp_path):
    node = shutil.which("node")
    if not node:
        pytest.skip("Node indisponível para verificar os vínculos angulares")
    root = Path(__file__).resolve().parents[1] / "mt5_extracao/api/web/js"
    (tmp_path / "views").mkdir()
    (tmp_path / "package.json").write_text('{"type":"module"}')
    for path in ("core.js", "views/operate_visual.js", "views/angular_view.js", "views/angular_links.js"):
        shutil.copyfile(root / path, tmp_path / path)
    script = r"""
import assert from 'node:assert/strict';
import { angularMark } from './views/operate_visual.js';
import { angularEndpoints, angularLinkGroups } from './views/angular_links.js';
const rsi = 'momentum.rsi_14', macd = 'momentum.macd_histogram_12_26_9', atr = 'volatility.atr_pct_14';
const pt = (time, sign, event = sign) => ({ time, value: 60 * sign, angular: { angle: 60 * sign, event, closed_at_utc: new Date(time * 1000).toISOString() } });
const item = (id, source, output, points) => ({ instance: id,
  ind: { id, angular_source: source, angular_output: output, points }, study: { series: id } });
const rsiAngle = item('rsi-angle', rsi, 'angle', [pt(900, -1, 1), pt(7200, 1)]);
const rsiDeviation = item('rsi-deviation', rsi, 'deviation', [pt(900, -1, 1), pt(7200, 1)]);
const macdAngle = item('macd-angle', macd, 'angle', [pt(900, 1), pt(6300, 1), pt(14400, -1)]);
const atrAngle = item('atr-angle', atr, 'angle', [pt(900, 1), pt(6300, -1), pt(7200, 1)]);
const scenes = [rsiDeviation, rsiAngle, macdAngle, atrAngle].map((entry) => ({ pane: entry.instance, items: [entry] }));
const indices = new Map([[900, 0], [6300, 6], [7200, 7], [14400, 13]]);
const data = angularEndpoints(scenes, new Set());
assert.deepEqual(data.map((p) => p.series), ['rsi-angle', 'macd-angle', 'atr-angle']);
assert.deepEqual(angularEndpoints(scenes, new Set(['rsi-angle', 'atr-angle'])).map((p) => p.series), ['rsi-deviation', 'macd-angle']);
const simultaneous = angularLinkGroups(data, indices, 'coincident');
assert.deepEqual(simultaneous.map((g) => g.key), ['012', '02', '12']);
assert.equal(simultaneous[0].points.length, 3);
assert.deepEqual(simultaneous[0].points.map((p) => p.sign), [-1, 1, 1]);
const palette = { positive: 'green', negative: 'pink', slate: 'gray' };
assert.deepEqual(angularMark({ angle: 10, event: -1 }, palette), { sign: 1, label: 'Aclive', symbol: '▲', tone: 'green' });
assert.deepEqual(angularMark({ angle: -10, event: 1 }, palette), { sign: -1, label: 'Declive', symbol: '▼', tone: 'pink' });
assert.equal(angularMark({ angle: 0, event: 1 }, palette).sign, 0);
assert.equal(simultaneous[0].edges, null);
const pair = { left: rsi, right: macd, lag_bars: 6, correlation: -.12 };
const pair2 = { left: rsi, right: atr, lag_bars: 6, correlation: .17 };
const connected = angularLinkGroups(data, indices, 'lagged', [pair, pair2]);
assert.equal(connected.length, 1);
assert.equal(connected[0].key, '012');
assert.equal(connected[0].edges.length, 2);
assert.equal(connected[0].edges[0].b.time, 6300);
assert.deepEqual(angularLinkGroups(data, indices, 'lagged', [{ ...pair, correlation: .12 }]), []);
assert.deepEqual(angularLinkGroups(data, indices, 'off'), []);
"""
    subprocess.run([node, "--input-type=module", "-e", script], cwd=tmp_path, check=True, timeout=10)
