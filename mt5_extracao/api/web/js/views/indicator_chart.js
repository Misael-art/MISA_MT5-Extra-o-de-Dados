import { clear, cssVar, fmt, h } from "../core.js";
import { primaryChartButton, promoteChartPane } from "../chart_frame.js";
import { angularEndpoints, angularLinkGroups, createAngularLinkControls, createAngularLinkLayer } from "./angular_links.js";
import { angularEventsAtBars, angularInvestigation, angularSources, createAngularNavigation, tailLabel } from "./angular_view.js";
import { angularMark, axisRange, candleDirection, createPaneArt, indicatorPane, indicatorStyle, individualCaption,
  indicatorVisualNote, lastValueColor, realVolumeStatus, strokeSample, visualPalette } from "./operate_visual.js";

const PRICE = "Preço";
const itemKey = ({ key, id }) => key ?? id;

export function createIndicatorChart({ chart, chartBox, chartScroll, paneJump, jumpControl, onLayout, angularReadout, angularView, onAngularEvent, appearance }) {
  const pricePane = chart.panes()[0];
  let studies = [], paneArt = [], legends = [], jumpTargets = [];
  let layoutKey = "", legendFrame = 0;
  let primaryKey = PRICE, individual = false;
  let hidden = new Set();
  let angularActive = false, lastCursor = "";
  let angularFocus = "", guided = false, sourceIndicators = [], barIndices = new Map();
  let angularData = [], pinnedEvent = null, evaluatedLinks = null;
  const linkControls = angularView && createAngularLinkControls(updateLinks);
  const linkLayer = angularView && createAngularLinkLayer(chart, chartBox, chartScroll);
  if (linkControls) angularView.element.append(linkControls.element);

  function updateLinks() {
    if (!linkControls) return;
    const endpoints = angularEndpoints(paneArt, hidden);
    const mode = linkControls.use({ individual, count: endpoints.length, relations: evaluatedLinks });
    const groups = linkControls.filterGroups(angularLinkGroups(endpoints, barIndices, mode, evaluatedLinks ?? []));
    linkLayer.set(groups);
    linkControls.show(groups, mode, evaluatedLinks);
  }
  const navigation = angularView && createAngularNavigation({ chart, chartBox, pricePane,
    onEvent: (event, index) => {
      pinnedEvent = event;
      linkLayer?.focus(event);
      lastCursor = "";
      showAngular({});
      onAngularEvent?.(event, index);
    }, notify: angularView.present });

  function updateNavigation() {
    if (!navigation) return;
    const options = angularView.settings();
    const visible = angularData.filter((item) => !hidden.has(item.key ?? item.id));
    navigation.setData(angularEventsAtBars(visible), barIndices, options);
  }

  function sceneFocus(scene, hovered = null) {
    return hovered || scene.items.find(({ ind, instance }) => ind.angular_source === angularFocus && !hidden.has(instance))?.instance || null;
  }

  function setSceneFocus(scene, hovered = null) {
    const current = sceneFocus(scene, hovered);
    scene.focused = current;
    scene.art?.focus(current);
    if (current) scene.legend.dataset.focused = current;
    else delete scene.legend.dataset.focused;
    if (scene.angularReference) {
      const source = scene.items.find((item) => item.instance === current && !hidden.has(current))
        || scene.items.find((item) => item.ind.angular_output === "angle" && !hidden.has(item.instance));
      scene.angularReference.textContent = source ? `${angularSources.get(source.ind.angular_source).label} · P05–P95 e média` : "";
      scene.angularReference.hidden = !source;
    }
    setPaneBadges(scene);
  }

  function showAngular({ time, paneIndex }) {
    if (!angularReadout) return;
    const stamp = pinnedEvent?.time ?? time;
    const key = pinnedEvent ? `evento|${stamp}|${pinnedEvent.source}` : `${stamp}|${paneIndex}`;
    if (lastCursor === key) return;
    lastCursor = key;
    const scene = paneArt.find(({ pane }) => pane.paneIndex() === paneIndex);
    const sample = (item) => item.angularPoints?.get(stamp);
    const fromPane = (scene?.items || []).filter((item) => !hidden.has(item.instance) && sample(item));
    const source = pinnedEvent?.source || angularFocus;
    const fallback = angularData.filter((item) => item.angular_source === source && !hidden.has(itemKey(item)));
    const single = fallback.find((item) => item.angular_output === "angle") || fallback[0];
    const items = fromPane.length && !pinnedEvent ? fromPane : single ? [{ ind: single, angularPoints: single.angularPoints }] : [];
    const palette = visualPalette();
    const lines = items.filter((item) => sample(item)).map((item) => {
      const point = sample(item);
      const event = point.event ? ` · ${angularMark(point, palette).label} · ${tailLabel(point.event)}` : "";
      return `${pinnedEvent ? "Evento selecionado · " : ""}${item.ind.label} · origem ${point.source_value?.toPrecision(5) ?? "—"} · ângulo ${fmt.signed(point.angle)}° · desvio ${fmt.num(point.deviation)}° · média ${fmt.num(point.mean)}° · P05/P95 ${fmt.num(point.lower)}/${fmt.num(point.upper)}° · inclinação ${point.slope.toPrecision(4)} · escala ${point.scale.toPrecision(4)} · ${fmt.dateTime(point.closed_at_utc)} UTC${event}`;
    });
    angularReadout.textContent = lines.join("\n");
    angularReadout.hidden = !lines.length;
  }
  function readAngular(active) {
    if (!angularReadout) return;
    lastCursor = "";
    angularReadout.hidden = true;
    if (active === angularActive) return;
    angularActive = active;
    if (active) chart.subscribeCrosshairMove(showAngular);
    else chart.unsubscribeCrosshairMove(showAngular);
  }

  function jump() {
    const row = jumpTargets[Number(paneJump.value)]?.row;
    if (row) chartScroll.scrollTop += row.getBoundingClientRect().top - chartScroll.getBoundingClientRect().top;
  }
  paneJump.addEventListener("change", jump);

  function reset() {
    cancelAnimationFrame(legendFrame);
    for (const scene of paneArt) scene.legend?.remove();
    for (const { art } of paneArt) art?.remove();
    paneArt = [];
    legends = [];
    jumpTargets = [];
    jumpControl.hidden = true;
    clear(paneJump);
    pricePane.moveTo(0);
    for (const { series } of studies) chart.removeSeries(series);
    studies = [];
    layoutKey = "";
    readAngular(false);
    while (chart.panes().length > 1) chart.removePane(chart.panes().length - 1);
    chartBox.dataset.paneCount = "1";
  }

  function clearData() {
    reset();
    appearance?.sync([]);
    sourceIndicators = angularData = [];
    evaluatedLinks = null;
    barIndices = new Map();
    angularView?.sync([]);
    navigation?.clear();
    updateNavigation();
    updateLinks();
  }

  function draw(indicators, bars, grouped, decimals, styleOrder, links = null) {
    evaluatedLinks = links;
    angularView?.sync(indicators);
    const options = angularView?.settings();
    angularFocus = options?.focus || "";
    if (options?.guided && !guided) primaryKey = PRICE;
    guided = Boolean(options?.guided);
    if (guided) indicators = angularInvestigation(indicators, angularFocus, options.comparison);
    sourceIndicators = indicators;
    if (angularFocus) indicators = indicators.filter((item) => item.angular_output !== "deviation" || item.angular_source === angularFocus);
    individual = !grouped && !options?.guided;
    const groups = new Map([[PRICE, { name: PRICE, index: 0, axes: new Map(), items: [] }]]);
    const visible = indicators.filter((ind) => ind.points.length && !realVolumeStatus(ind));
    const shown = new Set(visible.map(({ id }) => id));
    for (const ind of visible) {
      const instance = ind.key ?? ind.id;
      const [paneName, axis] = ind.displayPane ? [ind.displayPane, "right"] : indicatorPane(ind, !individual, shown);
      const key = paneName;
      const style = indicatorStyle(ind, styleOrder.get(ind.id) ?? ind.order ?? 0, !individual);
      if (!groups.has(key)) groups.set(key, { name: key, index: groups.size, axes: new Map(), items: [] });
      const pane = groups.get(key);
      pane.items.push({ ind, instance, axis, style: { ...style, ...ind.style } });
      let peak = pane.axes.get(axis) || 0;
      for (const { value } of ind.points) peak = Math.max(peak, Math.abs(value));
      pane.axes.set(axis, peak);
    }
    const plan = [...groups.values()];
    if (appearance) {
      const items = plan.flatMap(pane => pane.items);
      appearance.sync(items);
      for (const item of items) {
        item.original = { ...item.style };
        appearance.apply(item);
      }
    }
    const key = JSON.stringify([individual, guided, plan.map(({ name, items }) => [
      name, items.map(({ ind, instance, axis, style }) => [instance, ind.label, axis, style.kind, Boolean(ind.pulse)]),
    ])]);
    const reuse = layoutKey === key;
    if (!reuse) {
      reset();
      // Os dois lados da tabela precisam existir em todos os painéis que compartilham uma coluna.
      chart.applyOptions({ leftPriceScale: { visible: plan.some(({ axes }) => axes.has("left")) } });
    }
    const dense = plan.length > 6;
    const paneHeight = individual ? 136 : dense ? 110 : 128;
    const fullPaneHeight = individual ? 124 : dense ? 96 : 110;
    chartBox.dataset.paneCount = String(plan.length);
    chartBox.style.setProperty("--operate-chart-height", `${guided ? 565 : Math.max(560, 370 + (plan.length - 1) * paneHeight)}px`);
    chartBox.style.setProperty("--operate-full-height", `${guided ? 455 : Math.max(520, 270 + (plan.length - 1) * fullPaneHeight)}px`);
    const indices = new Map(bars.map(({ time }, index) => [time, index]));
    barIndices = indices;
    angularData = sourceIndicators.filter((item) => item.angular_output).map((item) => ({ ...item,
      angularPoints: new Map(item.points.map(({ time, angular }) => [time, angular])) }));
    const directions = shown.has("volume.ticks") ? bars.map(candleDirection) : [];
    const palette = visualPalette();
    let n = 0;
    for (const { name, index, axes, items } of plan) {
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
        item.study.style = style;
        if (ind.angular_output) item.angularPoints = angularData.find((item) => (item.key ?? item.id) === itemKey(ind))?.angularPoints;
      }
      if (!reuse) {
        const pane = chart.panes()[index];
        for (const axis of ["left", "right"]) {
          const bounded = items.some((item) => item.axis === axis && item.ind.unit === "points_0_100");
          // Reserva espaço acima do traço para o cabeçalho dos painéis individuais.
          const scaleMargins = individual && index ? { top: 0.29, bottom: 0.12 }
            : bounded ? { top: 0.04, bottom: 0.04 } : { top: 0.2, bottom: 0.1 };
          chart.priceScale(axis, index).applyOptions({ scaleMargins });
        }
        paneArt.push({ name, pane, art: items.length ? createPaneArt(chart, pane) : null, axes, items, focused: null, badges: new Map() });
      }
      const scene = paneArt[index];
      scene.items = items;
      scene.indices = indices;
      scene.directions = directions;
      scene.art?.set(items.filter((item) => !item.ind.pulse && !hidden.has(item.instance)), indices, directions);
      setPaneBadges(scene);
    }
    readAngular(visible.some((ind) => ind.angular_output));
    if (!reuse) {
      for (const scene of paneArt) buildLegend(scene);
      updateAxisColors();
      layoutKey = key;
    }
    if (reuse && appearance) { updateAxisColors(); paintSwatches(); }
    for (const scene of paneArt) if (scene.items.some(({ ind }) => ind.angular_output)) setSceneFocus(scene);
    updateNavigation();
    updateLinks();
    if (pinnedEvent) showAngular({});
    if (!reuse || !paneArt.some((scene) => scene.name === primaryKey && selectable(scene))) {
      markPrimary(paneArt.find((scene) => scene.name === primaryKey && selectable(scene)) || paneArt[0]);
    }
  }

  function selectable(scene) {
    return scene.name === PRICE || scene.items.some((item) => !hidden.has(item.instance));
  }

  function markPrimary(scene, scroll = false) {
    primaryKey = scene.name;
    promoteChartPane(chart, scene.pane, guided ? 1.6 : individual ? 2.7 : 3);
    if (scroll) chartScroll.scrollTop = 0;
    mountLegends();
  }

  function mountLegends() {
    cancelAnimationFrame(legendFrame);
    legendFrame = requestAnimationFrame(() => {
      jumpTargets = [];
      const scenes = [...paneArt].sort((a, b) => a.pane.paneIndex() - b.pane.paneIndex());
      for (const scene of scenes) {
        const row = scene.pane.getHTMLElement();
        const cell = row?.cells[1];
        if (!cell) continue;
        if (scene.legend.parentElement !== cell) cell.append(scene.legend);
        scene.primary?.setAttribute("aria-pressed", String(scene.name === primaryKey));
        if (individual) jumpTargets.push({ row, caption: scene.caption });
      }
      clear(paneJump, jumpTargets.map(({ caption }, index) => h("option", { value: index }, caption)));
      jumpControl.hidden = jumpTargets.length <= 1;
      paintSwatches();
      navigation?.position();
      linkLayer?.schedule();
      onLayout?.();
    });
  }

  function buildLegend(scene) {
    const { name, axes, items } = scene;
    const solo = individual && name !== PRICE;
    const caption = solo && items.length === 1 ? individualCaption(items[0].ind) : null;
    const paneTitle = name === (items[0]?.ind.key ?? items[0]?.ind.id) || name === items[0]?.ind.id
      ? items[0].ind.label : name;
    scene.caption = caption ? [caption.title, caption.reference].filter(Boolean).join(" · ") : paneTitle;
    const displayedPaneTitle = name === PRICE && items.length ? "Preço · indicadores sobrepostos" : paneTitle;
    const dual = axes.has("left") && axes.has("right");
    const primary = paneArt.length > 1 ? primaryChartButton(scene.caption, () => {
      if (scene.name !== primaryKey && selectable(scene)) markPrimary(scene, true);
    }) : null;
    scene.primary = primary;
    if (primary) primary.disabled = !selectable(scene);

    scene.angularReference = items.some(({ ind }) => ind.angular_output === "angle")
      ? h("span", { class: "angular-reference", hidden: true }) : null;
    const legend = h("div", { class: solo ? "operate-pane-legend operate-pane-legend-individual" : "operate-pane-legend", dataset: { pane: name } },
      primary, !solo && (items.length || primary) ? h("span", { class: "operate-pane-title" }, displayedPaneTitle) : null,
      items.map((item) => {
        const { ind, instance, axis, style, study } = item;
        const title = (caption && !ind.key ? caption.title : null) || `${ind.label}${dual ? (axis === "left" ? " (esq.)" : " (dir.)") : ""}`;
        const sample = h("canvas", { class: "operate-legend-swatch", width: 36, height: 20, "aria-hidden": true });
        const label = h("button", { type: "button", class: "operate-legend-item", hidden: hidden.has(instance), dataset: { indicator: ind.id, channel: instance, axis, geometry: style.kind } },
          sample, h("span", { class: "operate-legend-name" }, title),
          caption?.reference ? h("span", { class: "operate-legend-reference" }, caption.reference) : null,
          caption?.unit ? h("span", { class: "operate-legend-unit" }, caption.unit) : null,
          ind.id === "momentum.rsi_14" ? h("span", { class: "operate-legend-value" }, "") : null);
        study.label = label;
        setLegendValue(label, item);
        const focus = () => setSceneFocus(scene, instance);
        const blur = () => { if (scene.focused === instance) setSceneFocus(scene); };
        label.addEventListener("pointerenter", focus);
        label.addEventListener("pointerleave", () => { if (!label.matches(":focus-visible")) blur(); });
        label.addEventListener("focus", focus);
        label.addEventListener("blur", () => { if (!label.matches(":hover")) blur(); });
        if (appearance?.supports(item)) {
          label.setAttribute("aria-description", "Ajustar linha do indicador");
          label.addEventListener("click", () => appearance.open(ind.id));
        }
        legends.push({ sample, study });
        return label;
      }), scene.angularReference);
    scene.legend = legend;
  }

  function setLegendValue(label, { ind, lastValue }) {
    const note = ind.note ?? indicatorVisualNote(ind.id);
    const rsi = label.querySelector(".operate-legend-value");
    if (rsi) rsi.textContent = `${lastValue} · ref. 30 / 70`;
    label.title = `${legendText(label)}${rsi ? "" : ` · ${lastValue}`}${note ? `. ${note}` : ""}`;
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
      const next = (scene.name !== PRICE || scene.focused ? item?.study : null) || null;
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
    paneArt.forEach((scene) => {
      for (const axis of ["left", "right"]) {
        const primary = scene.items.find((item) => item.axis === axis);
        const tone = scene.axes.size > 1 ? palette[primary?.style.tone] : null;
        chart.priceScale(axis, scene.pane.paneIndex()).applyOptions({ textColor: tone || plain });
      }
      for (const { study, style, value, direction } of scene.items) {
        study.series.applyOptions({ color: lastValueColor(style, value, palette, direction) });
      }
    });
  }

  function paintSwatches() {
    const palette = visualPalette();
    for (const { sample, study } of legends) {
      const { style } = study;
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
      if (scene.primary) scene.primary.disabled = !selectable(scene);
      scene.art?.set(scene.items.filter((item) => !item.ind.pulse && !hidden.has(item.instance)), scene.indices, scene.directions);
      setSceneFocus(scene, hidden.has(scene.focused) ? null : scene.focused);
    }
    updateNavigation();
    updateLinks();
    const current = paneArt.find((scene) => scene.name === primaryKey);
    if (current && !selectable(current)) markPrimary(paneArt[0]);
  }

  return { draw, reset: clearData, setHidden,
    visibleCount() { return paneArt.reduce((n, scene) => n + scene.items.filter(({ instance }) => !hidden.has(instance)).length, 0); },
    setPriceSeries(series) { navigation?.setPriceSeries(series); },
    selectEvent(time, source) { navigation?.select(time, source); },
    stepEvent(direction) { navigation?.step(direction); },
    clearEvent() { navigation?.clear(); },
    updateMarkers() { navigation?.setOptions(angularView.settings()); },
    refreshEventCursor() { navigation?.positionAfterResize(); linkLayer?.schedule(); },
    captureLinks(ctx) { linkLayer?.capture(ctx); },
    restyle() {
      if (!appearance) return;
      for (const scene of paneArt) for (const item of scene.items) appearance.apply(item);
      updateAxisColors();
      paintSwatches();
    },
    theme() { updateAxisColors(); paintSwatches(); navigation?.theme(); linkLayer?.schedule(); },
    dispose() { readAngular(false); navigation?.dispose(); linkLayer?.dispose(); cancelAnimationFrame(legendFrame); paneJump.removeEventListener("change", jump); },
  };
}

export function legendText(label) {
  return [...label.children].slice(1).map((node) => node.textContent).join(" · ");
}
