import { clear, fmt, h } from "../core.js";
import { angularDirection, angularMark, visualPalette } from "./operate_visual.js";

export const angularSources = new Map([
  ["momentum.rsi_14", { label: "RSI (14)", unit: "points_0_100", tone: "violet" }],
  ["momentum.macd_histogram_12_26_9", { label: "Histograma MACD", unit: "price_units", tone: "sky" }],
  ["volatility.atr_pct_14", { label: "ATR / close (14)", unit: "fraction", tone: "amber" }],
]);
export const tailLabel = (sign) => sign > 0 ? "Acima de P95" : sign < 0 ? "Abaixo de P05" : "—";

export function directionBadge(point) {
  const { sign, label, symbol } = angularMark(point, visualPalette());
  return h("span", { class: `angular-direction angular-direction-${sign}` }, symbol, " ", label);
}

export function angularEventsAtBars(indicators) {
  const events = new Map();
  for (const { angular_source: source, points } of indicators) {
    if (!angularSources.has(source)) continue;
    for (const { time, angular } of points) {
      if (angular?.event !== 1 && angular?.event !== -1) continue;
      if (!events.has(time)) events.set(time, new Map());
      events.get(time).set(source, { time, source, ...angular });
    }
  }
  return new Map([...events].sort(([a], [b]) => a - b));
}

export function angularInvestigation(indicators, source, comparison) {
  function native(ident) {
    const actual = indicators.find((item) => item.id === ident && item.points.length);
    const reference = indicators.find((item) => item.angular_source === ident && item.angular_output === "angle")
      || indicators.find((item) => item.angular_source === ident);
    const def = angularSources.get(ident);
    if (!def || (!actual && !reference)) return null;
    const points = actual?.points ?? reference.points.flatMap(({ time, angular }) => Number.isFinite(angular?.source_value)
      ? [{ time, value: angular.source_value }] : []);
    if (!points.length) return null;
    return { ...(actual || { id: ident, ...def, plot: "pane" }), points,
      displayPane: def.label,
      note: actual?.note ?? "Valor de origem registrado por barra na série angular. A série mantém as lacunas da angulação." };
  }
  const angular = indicators.filter((item) => item.angular_source === source);
  const angle = angular.find((item) => item.angular_output === "angle");
  const deviation = angular.find((item) => item.angular_output === "deviation");
  return [native(source), angle, deviation, comparison === source ? null : native(comparison)].filter(Boolean);
}

export function createAngularView({ redraw, updateMarkers, step, canInspect, inspect, resetEvent }) {
  let ids = [];
  const focus = h("select", { "aria-label": "Foco da angulação" });
  const compare = h("select", { "aria-label": "Indicador comparado" });
  const show = h("input", { type: "checkbox" });
  const guided = h("input", { type: "checkbox" });
  const previous = h("button", { type: "button", onclick: () => step(-1) }, "Evento anterior");
  const next = h("button", { type: "button", onclick: () => step(1) }, "Próximo evento");
  const details = inspect ? h("button", { type: "button", hidden: true }, "Inspecionar candle do evento") : null;
  const status = h("span", { role: "status", class: "hint" });
  const actions = h("div", { class: "toolbar angular-event-actions", hidden: true }, previous, next, details, status);
  const compareBox = h("label", { class: "chip", hidden: true }, "Comparar", compare);
  const selection = h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Foco", focus),
    h("label", { class: "chip" }, show, "Mostrar eventos no preço"),
    h("label", { class: "chip" }, guided, "Vista de investigação"), compareBox);
  const element = h("div", { class: "angular-controls", hidden: true }, selection,
    h("div", { class: "angular-direction-legend", "aria-label": "Legenda da direção do ângulo" },
      directionBadge({ angle: 1 }), directionBadge({ angle: -1 }),
      h("span", { class: "hint muted" }, "Direção do indicador. A entrada na cauda é mostrada nos detalhes.")), actions);

  function choices(preferred) {
    const comparables = ids.filter((id) => id !== focus.value);
    clear(compare, h("option", { value: "" }, "Sem comparação"),
      comparables.map((id) => h("option", { value: id }, angularSources.get(id).label)));
    compare.value = comparables.includes(preferred) ? preferred
      : comparables.includes("volatility.atr_pct_14") ? "volatility.atr_pct_14" : comparables[0] ?? "";
    compareBox.hidden = !guided.checked || !comparables.length;
  }
  function sync(indicators) {
    const present = new Set(indicators.filter((item) => item.points.length).map((item) => item.angular_source));
    const found = [...angularSources.keys()].filter((id) => present.has(id));
    if (found.join() === ids.join()) return;
    ids = found;
    const keep = focus.value;
    element.hidden = !ids.length;
    clear(focus, ids.map((id) => h("option", { value: id }, angularSources.get(id).label)), h("option", { value: "" }, "Todos"));
    // Preserva a escolha após recálculos dentro do mesmo conjunto; ao entrar, prioriza o RSI.
    focus.value = !keep && guided.checked ? ids[0] ?? "" : ids.includes(keep) ? keep : ids[0] ?? "";
    if (!ids.length) guided.checked = show.checked = false;
    choices(compare.value);
  }
  function focusChanged() {
    if (guided.checked && !focus.value) guided.checked = false;
    choices(compare.value);
    resetEvent();
    redraw();
  }
  focus.addEventListener("change", focusChanged);
  guided.addEventListener("change", () => { if (guided.checked && !focus.value) focus.value = ids[0]; choices(compare.value); redraw(); });
  compare.addEventListener("change", redraw);
  show.addEventListener("change", () => { if (!show.checked) resetEvent(); updateMarkers(); });
  return { element, sync,
    selectFocus(source) { if (ids.includes(source) && source !== focus.value) { focus.value = source; focusChanged(); } },
    settings: () => ({ focus: focus.value, comparison: compare.value, guided: guided.checked, showPrice: show.checked }),
    present({ count, event }) {
      actions.hidden = !show.checked && !event;
      previous.disabled = next.disabled = !count;
      previous.hidden = next.hidden = !show.checked;
      status.textContent = event ? `${angularSources.get(event.source).label} · ${angularMark(event, visualPalette()).label} · ${tailLabel(event.event)} · ${fmt.dateTime(event.closed_at_utc)} UTC`
        : count ? `${count} ${count === 1 ? "barra marcada" : "barras marcadas"}` : "Sem eventos de angulação no recorte.";
      if (details) {
        details.hidden = !event || !canInspect();
        details.onclick = event && !details.hidden ? () => inspect(event) : null;
      }
    },
  };
}

export function createAngularNavigation({ chart, chartBox, pricePane, onEvent, notify }) {
  const cursor = h("div", { class: "angular-event-cursor", hidden: true, "aria-hidden": "true" });
  chartBox.append(cursor);
  const scale = chart.timeScale();
  let events = new Map(), markersById = new Map(), times = [], active = null, focus = "", series = null, markers = null;
  let indices = new Map(), showPrice = false, frame = 0;
  let width = chartBox.clientWidth;
  const resizer = new ResizeObserver(() => {
    if (width === chartBox.clientWidth) return;
    width = chartBox.clientWidth;
    cancelAnimationFrame(frame);
    frame = requestAnimationFrame(positionAfterResize);
  });
  resizer.observe(chartBox);

  function position() {
    const x = active ? scale.timeToCoordinate(active.time) : null;
    const cell = pricePane.getHTMLElement()?.cells[1];
    cursor.hidden = !cell || x === null || x < 0 || x > cell.clientWidth;
    if (cursor.hidden) return;
    const bounds = chartBox.getBoundingClientRect();
    const zoom = bounds.width / chartBox.offsetWidth || 1;
    cursor.style.left = `${(cell.getBoundingClientRect().left - bounds.left) / zoom + x}px`;
  }

  function reveal(time, center = false) {
    const index = indices.get(time);
    const view = scale.getVisibleLogicalRange();
    if (!view || !Number.isInteger(index)) return;
    if (!center && index >= view.from && index <= view.to) return;
    const half = (view.to - view.from) / 2;
    scale.setVisibleLogicalRange({ from: index - half, to: index + half });
  }

  function positionAfterResize() {
    position();
    if (active && cursor.hidden) {
      reveal(active.time, true);
      position();
    }
  }

  function updateMarkers() {
    const palette = visualPalette();
    markersById = new Map();
    times = [];
    if (showPrice) for (const [time, bucket] of events) {
      if (focus && !bucket.has(focus)) continue;
      times.push(time);
      for (const event of focus ? [bucket.get(focus)] : bucket.values()) {
        const id = `angular:${time}:${angularDirection(event)}`;
        if (!markersById.has(id)) markersById.set(id, event);
      }
    }
    if (series && !markers && markersById.size) markers = window.LightweightCharts.createSeriesMarkers(series, [], { autoScale: false });
    markers?.setMarkers([...markersById].map(([id, event]) => {
      const { sign, tone } = angularMark(event, palette);
      return { id, time: event.time, size: 0.6, position: sign < 0 ? "belowBar" : "aboveBar",
        shape: sign > 0 ? "arrowUp" : sign < 0 ? "arrowDown" : "circle", color: tone };
    }));
    notify({ count: times.length, event: active });
  }

  function select(time, source) {
    const bucket = events.get(time);
    const event = bucket?.get(source || focus) || bucket?.values().next().value;
    if (!event) return false;
    active = event;
    reveal(time);
    position();
    if (cursor.hidden) { reveal(time, true); position(); }
    notify({ count: times.length, event });
    onEvent?.(event, indices.get(time));
    return true;
  }

  function click(param) {
    if (!showPrice || chartBox.classList.contains("annotating")) return;
    const event = markersById.get(param.hoveredObjectId);
    if (event) select(event.time, event.source);
  }
  chart.subscribeClick(click);
  scale.subscribeVisibleLogicalRangeChange(position);

  return {
    setPriceSeries(next) {
      if (series === next) return;
      markers?.detach();
      markers = null;
      series = next;
      if (series) updateMarkers();
    },
    setData(next, index, options) {
      events = next;
      indices = index;
      if (active && !events.get(active.time)?.has(active.source)) {
        active = null;
        onEvent?.(null, null);
      }
      focus = options.focus;
      showPrice = options.showPrice;
      updateMarkers();
      position();
    },
    setOptions(options) { focus = options.focus; showPrice = options.showPrice; updateMarkers(); },
    select, position, positionAfterResize,
    step(direction) {
      const index = active ? times.findIndex((time) => direction > 0 ? time > active.time : time >= active.time) : -1;
      const time = direction > 0 ? times[index] ?? times[0] : times[index < 0 ? times.length - 1 : index - 1] ?? times.at(-1);
      if (time !== undefined) select(time, focus);
    },
    clear() {
      const hadEvent = Boolean(active);
      active = null;
      position();
      notify({ count: times.length, event: null });
      if (hadEvent) onEvent?.(null, null);
    },
    theme: updateMarkers,
    dispose() {
      resizer.disconnect();
      cancelAnimationFrame(frame);
      markers?.detach();
      chart.unsubscribeClick(click);
      scale.unsubscribeVisibleLogicalRangeChange(position);
      cursor.remove();
    },
  };
}
