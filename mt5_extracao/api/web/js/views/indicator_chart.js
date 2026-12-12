import { clear, cssVar, fmt, h } from "../core.js";
import { axisRange, candleDirection, createPaneArt, indicatorPane, indicatorStyle, individualCaption,
  indicatorVisualNote, lastValueColor, realVolumeStatus, strokeSample, visualPalette } from "./operate_visual.js";

export function createIndicatorChart({ chart, chartBox, chartScroll, paneJump, jumpControl }) {
  let studies = [], paneArt = [], legends = [], jumpTargets = [];
  let layoutKey = "", legendFrame = 0;
  let hidden = new Set();

  function jump() {
    const row = jumpTargets[Number(paneJump.value)]?.row;
    if (row) chartScroll.scrollTop += row.getBoundingClientRect().top - chartScroll.getBoundingClientRect().top;
  }
  paneJump.addEventListener("change", jump);

  function reset() {
    cancelAnimationFrame(legendFrame);
    chartBox.querySelectorAll(".operate-pane-legend").forEach((legend) => legend.remove());
    for (const { art } of paneArt) art?.remove();
    paneArt = [];
    legends = [];
    jumpTargets = [];
    jumpControl.hidden = true;
    clear(paneJump);
    for (const { series } of studies) chart.removeSeries(series);
    studies = [];
    layoutKey = "";
    while (chart.panes().length > 1) chart.removePane(chart.panes().length - 1);
  }

  function draw(indicators, bars, grouped, decimals, styleOrder) {
    const individual = !grouped;
    const groups = new Map([["Preço", { index: 0, axes: new Map(), items: [] }]]);
    const visible = indicators.filter((ind) => ind.points.length && !realVolumeStatus(ind));
    const shown = new Set(visible.map(({ id }) => id));
    for (const ind of visible) {
      const instance = ind.key ?? ind.id;
      const [paneName, axis] = indicatorPane(ind, grouped, shown);
      const key = paneName;
      const style = indicatorStyle(ind, styleOrder.get(ind.id) ?? ind.order ?? 0, grouped);
      if (!groups.has(key)) groups.set(key, { index: groups.size, axes: new Map(), items: [] });
      const pane = groups.get(key);
      pane.items.push({ ind, instance, axis, style: { ...style, ...ind.style } });
      let peak = pane.axes.get(axis) || 0;
      for (const { value } of ind.points) peak = Math.max(peak, Math.abs(value));
      pane.axes.set(axis, peak);
    }
    const plan = [...groups.values()];
    const key = JSON.stringify([individual, plan.map(({ items }) => items.map(({ ind, instance, axis, style }) => [instance, ind.label, axis, style.kind, Boolean(ind.pulse)]))]);
    const reuse = layoutKey === key;
    if (!reuse) {
      reset();
      // Os dois lados da tabela precisam existir em todos os painéis que compartilham uma coluna.
      chart.applyOptions({ leftPriceScale: { visible: plan.some(({ axes }) => axes.has("left")) } });
    }
    const dense = plan.length > 6;
    const paneHeight = individual ? 136 : dense ? 110 : 128;
    const fullPaneHeight = individual ? 124 : dense ? 96 : 110;
    chartBox.style.setProperty("--operate-chart-height", `${Math.max(560, 370 + (plan.length - 1) * paneHeight)}px`);
    chartBox.style.setProperty("--operate-full-height", `${Math.max(520, 270 + (plan.length - 1) * fullPaneHeight)}px`);
    const indices = new Map(bars.map(({ time }, index) => [time, index]));
    const directions = shown.has("volume.ticks") ? bars.map(candleDirection) : [];
    const palette = visualPalette();
    let n = 0;
    for (const { index, axes, items } of plan) {
      for (const item of items) {
        const { ind, axis, style } = item;
        const peak = axes.get(axis);
        const volume = ind.group === "volume";
        let precision = !peak || peak >= 1 ? 2 : Math.min(9, Math.ceil(-Math.log10(peak)) + 2);
        if (index === 0) precision = decimals;
        const last = ind.points.at(-1);
        item.value = last.value;
        item.direction = ind.neutralCandle ? 0 : directions[indices.get(last.time)];
        item.lastValue = volume ? fmt.int(item.value) : fmt.num(item.value, precision);
        const priceFormat = volume ? { type: "volume" } : { type: "price", precision, minMove: 10 ** -precision };
        // Os valores e escalas ficam no gráfico nativo. A camada de desenho só representa esses pontos.
        const options = { priceFormat, priceScaleId: axis, lineVisible: false, priceLineVisible: false,
          color: lastValueColor(style, item.value, palette, item.direction), lastValueVisible: reuse && Boolean(studies[n].hasBadge),
          crosshairMarkerVisible: false, pointMarkersVisible: Boolean(ind.pulse), pointMarkersRadius: 2.5,
          visible: !hidden.has(item.instance),
          autoscaleInfoProvider: (original) => axisRange(ind, style, original) };
        const series = reuse ? studies[n].series : chart.addSeries(window.LightweightCharts.LineSeries, options, index);
        if (!reuse) studies.push({ series });
        else if (studies[n].label) setLegendValue(studies[n].label, item);
        if (reuse) series.applyOptions(options);
        series.setData(ind.points);
        item.study = studies[n++];
      }
      if (!reuse) {
        const pane = chart.panes()[index];
        pane.setStretchFactor(index === 0 ? (individual ? 2.7 : 3) : 1);
        for (const axis of ["left", "right"]) {
          const bounded = items.some((item) => item.axis === axis && item.ind.unit === "points_0_100");
          // Reserva espaço acima do traço para o cabeçalho dos painéis individuais.
          const scaleMargins = individual && index ? { top: 0.29, bottom: 0.12 }
            : bounded ? { top: 0.04, bottom: 0.04 } : { top: 0.2, bottom: 0.1 };
          chart.priceScale(axis, index).applyOptions({ scaleMargins });
        }
        paneArt.push({ art: items.length ? createPaneArt(chart, pane) : null, axes, items, index, focused: null, badges: new Map() });
      }
      const scene = paneArt[index];
      scene.items = items;
      scene.indices = indices;
      scene.directions = directions;
      scene.art?.set(items.filter((item) => !item.ind.pulse && !hidden.has(item.instance)), indices, directions);
      setPaneBadges(scene);
    }
    if (reuse) return;
    updateAxisColors();
    layoutKey = key;
    legendFrame = requestAnimationFrame(() => {
      for (const [name, { index, axes, items }] of groups) {
        const row = chart.panes()[index].getHTMLElement();
        const solo = individual && index > 0;
        const caption = solo && items.length === 1 ? individualCaption(items[0].ind) : null;
        const paneTitle = name === (items[0]?.ind.key ?? items[0]?.ind.id) || name === items[0]?.ind.id
          ? items[0].ind.label : name;
        if (individual && row) jumpTargets.push({ row, caption: caption ? [caption.title, caption.reference].filter(Boolean).join(" · ") : paneTitle });
        if (!items.length || !row?.cells[1]) continue;
        const scene = paneArt[index];
        const dual = axes.has("left") && axes.has("right");
        const legend = h("div", { class: solo ? "operate-pane-legend operate-pane-legend-individual" : "operate-pane-legend", dataset: { pane: name } },
          !solo ? h("span", { class: "operate-pane-title" }, paneTitle) : null, items.map((item) => {
          const { ind, instance, axis, style, study } = item;
          const title = (caption && !ind.key ? caption.title : null) || `${ind.label}${dual ? (axis === "left" ? " (esq.)" : " (dir.)") : ""}`;
          const sample = h("canvas", { class: "operate-legend-swatch", width: 36, height: 20, "aria-hidden": true });
          const label = h("button", { type: "button", class: "operate-legend-item", hidden: hidden.has(instance), dataset: { indicator: ind.id, channel: instance, axis, geometry: style.kind } },
            sample, h("span", { class: "operate-legend-name" }, title),
            caption?.reference ? h("span", { class: "operate-legend-reference" }, caption.reference) : null,
            caption?.unit ? h("span", { class: "operate-legend-unit" }, caption.unit) : null);
          study.label = label;
          setLegendValue(label, item);
          const focus = () => {
            scene.focused = instance; scene.art.focus(instance); setPaneBadges(scene);
            legend.dataset.focused = instance;
          };
          const blur = () => {
            if (scene.focused !== instance) return;
            scene.focused = null; scene.art.focus(null); setPaneBadges(scene);
            delete legend.dataset.focused;
          };
          label.addEventListener("pointerenter", focus);
          label.addEventListener("pointerleave", () => { if (!label.matches(":focus-visible")) blur(); });
          label.addEventListener("focus", focus);
          label.addEventListener("blur", () => { if (!label.matches(":hover")) blur(); });
          legends.push({ sample, style });
          return label;
        }));
        row.cells[1].append(legend);
      }
      if (jumpTargets.length > 1) {
        clear(paneJump, jumpTargets.map(({ caption }, index) => h("option", { value: index }, caption)));
        jumpControl.hidden = false;
      }
      paintSwatches();
    });
  }

  function legendText(label) {
    return [...label.children].slice(1).map((node) => node.textContent).join(" · ");
  }

  function setLegendValue(label, { ind, lastValue }) {
    const note = ind.note ?? indicatorVisualNote(ind.id);
    label.title = `${legendText(label)} · ${lastValue}${note ? `. ${note}` : ""}`;
    label.setAttribute("aria-label", label.title);
  }

  function primaryOnAxis(scene, axis) {
    const candidates = scene.items.filter((item) => item.axis === axis && !hidden.has(item.instance));
    return candidates.find(({ instance }) => instance === scene.focused)
      || candidates.find(({ ind }) => ind.id === "price.return_5")
      || candidates.find(({ style }) => style.opacity === 1) || candidates[0];
  }

  function setPaneBadges(scene) {
    for (const axis of scene.axes.keys()) {
      const item = primaryOnAxis(scene, axis);
      // O eixo do preço já tem o último preço. Uma sobreposição ganha badge ao receber foco.
      const next = (scene.index || scene.focused ? item?.study : null) || null;
      const previous = scene.badges.get(axis);
      if (previous === next) continue;
      if (previous) {
        previous.series.applyOptions({ lastValueVisible: false });
        previous.hasBadge = false;
      }
      if (next) {
        next.series.applyOptions({ lastValueVisible: true });
        next.hasBadge = true;
      }
      scene.badges.set(axis, next);
    }
  }

  function updateAxisColors() {
    const palette = visualPalette(), plain = cssVar("ink2");
    paneArt.forEach((scene, index) => {
      for (const axis of ["left", "right"]) {
        const primary = scene.items.find((item) => item.axis === axis);
        const tone = scene.axes.size > 1 ? palette[primary?.style.tone] : null;
        chart.priceScale(axis, index).applyOptions({ textColor: tone || plain });
      }
      for (const { study, style, value, direction } of scene.items) {
        study.series.applyOptions({ color: lastValueColor(style, value, palette, direction) });
      }
    });
  }

  function paintSwatches() {
    const palette = visualPalette();
    for (const { sample, style } of legends) {
      const ctx = sample.getContext("2d");
      ctx.setTransform(2, 0, 0, 2, 0, 0);
      ctx.clearRect(0, 0, 18, 10);
      strokeSample(ctx, style, palette, 0, 5, 17);
    }
  }

  function setHidden(ids) {
    hidden = new Set(ids);
    for (const scene of paneArt) {
      let changed = false;
      for (const { instance, study } of scene.items) {
        const visible = !hidden.has(instance);
        if (study.series.options().visible === visible) continue;
        changed = true;
        study.series.applyOptions({ visible });
        if (study.label) study.label.hidden = !visible;
      }
      if (!changed) continue;
      if (hidden.has(scene.focused)) {
        scene.focused = null;
        scene.art?.focus(null);
        const legend = scene.items[0]?.study.label?.parentElement;
        if (legend) delete legend.dataset.focused;
      }
      scene.art?.set(scene.items.filter((item) => !item.ind.pulse && !hidden.has(item.instance)), scene.indices, scene.directions);
      setPaneBadges(scene);
    }
  }

  return { draw, reset, setHidden,
    theme() { updateAxisColors(); paintSwatches(); },
    dispose() { cancelAnimationFrame(legendFrame); paneJump.removeEventListener("change", jump); },
  };
}
