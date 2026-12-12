import { cssVar, fmt, h } from "./core.js";
import { chartOptions, resultChartFrame, themeChart } from "./chart_frame.js";

export function comparisonChart(box, curves, controls = [], { priceFormat, reference } = {}) {
  const L = window.LightweightCharts;
  const group = h("input", { type: "checkbox", checked: true });
  const status = h("span", { class: "hint muted", role: "status" });
  const checks = curves.map(({ label, title, color }, index) => {
    const input = h("input", { type: "checkbox", checked: true });
    const sample = h("span", { "aria-hidden": true, style: `color: var(--${color})` }, ["━", "┅", "┈"][index % 3]);
    return { input, label: h("label", { class: "chip", title }, input, sample, label) };
  });
  const selection = h("div", { class: "result-curve-list", role: "group", "aria-label": "Curvas visíveis" }, checks.map(({ label }) => label));
  const frame = resultChartFrame(box, [controls, h("label", { class: "chip" }, group, "Plotar agrupado"), selection, status]);
  let chart, cleanup, entries = [], previousLayout = null;
  const active = () => checks.flatMap(({ input }, i) => input.checked ? [i] : []);

  function draw() {
    const visible = active();
    group.disabled = visible.length > 12;
    group.checked ||= group.disabled;
    status.textContent = visible.length > 12 ? "Selecione até 12 curvas para separar em painéis." :
      !visible.length ? "Selecione uma curva para exibir." : "";
    const layout = group.checked ? "grouped" : visible.join(",");
    if (layout === previousLayout && chart) {
      entries.forEach(({ series, index }) => series.applyOptions({ visible: checks[index].input.checked }));
      return;
    }
    const range = chart?.timeScale().getVisibleRange();
    cleanup?.();
    previousLayout = layout;
    box.style.setProperty("--result-chart-height", `${Math.max(300, 170 * (group.checked ? 1 : visible.length))}px`);
    chart = L.createChart(box, { autoSize: true, ...chartOptions() });
    const indices = group.checked ? curves.map((_, index) => index) : visible;
    entries = indices.map((index, pane) => {
      const { label, color, points } = curves[index];
      const series = chart.addSeries(L.LineSeries, { color: cssVar(color), title: label, lineWidth: 2,
        lineStyle: [L.LineStyle.Solid, L.LineStyle.Dashed, L.LineStyle.Dotted][index % 3],
        ...(priceFormat ? { priceFormat } : {}), priceLineVisible: false,
        lastValueVisible: !group.checked || curves.length <= 4, visible: checks[index].input.checked }, group.checked ? 0 : pane);
      series.setData(points);
      if (reference !== undefined && (!group.checked || pane === 0)) series.createPriceLine({
        price: reference, lineWidth: 1, lineStyle: L.LineStyle.Dotted, color: cssVar("muted"), axisLabelVisible: false,
      });
      return { series, index };
    });
    if (range && entries.some(({ index }) => curves[index].points.length)) chart.timeScale().setVisibleRange(range);
    else chart.timeScale().fitContent();
    cleanup = themeChart(chart, () => entries.forEach(({ series, index }) => series.applyOptions({ color: cssVar(curves[index].color) })));
  }

  selection.addEventListener("change", draw);
  group.addEventListener("change", draw);
  return { element: frame.element, draw, dispose() { frame.dispose(); cleanup?.(); } };
}

// A curva existente já representa a sequência gravada de patrimônio. O eixo
// ordinal conserva inclusive execuções sem timestamp e pontos no mesmo instante.
export function equityChart(points) {
  const L = window.LightweightCharts;
  const data = (points || []).flatMap((point, index) => {
    const value = typeof point === "number" ? point : point?.equity ?? point?.[1];
    return Number.isFinite(value) ? [{ time: index + 1, value }] : [];
  });
  if (!L || data.length < 2) return null;
  const box = h("div", { class: "chart-box small", role: "region", "aria-label": "Curva de patrimônio do backtest" });
  const frame = resultChartFrame(box, [h("span", { class: "hint muted" }, "Eixo horizontal: posição na curva gravada")]);
  let cleanup;
  return {
    element: frame.element,
    draw() {
      const label = (position) => fmt.int(position);
      const chart = L.createChart(box, { autoSize: true, ...chartOptions(), localization: { timeFormatter: label },
        timeScale: { ...chartOptions().timeScale, tickMarkFormatter: label } });
      const format = () => ({ lineColor: cssVar("series0"), topColor: cssVar("series0") + "38", bottomColor: "transparent" });
      const series = chart.addSeries(L.AreaSeries, { ...format(), priceLineVisible: false });
      series.setData(data);
      chart.timeScale().fitContent();
      cleanup = themeChart(chart, () => series.applyOptions(format()));
    },
    dispose() { frame.dispose(); cleanup?.(); },
  };
}
