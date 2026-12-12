import { clear, fmt, h } from "../core.js";
import { angularSources } from "./angular_view.js";
import { angularDirection } from "./operate_visual.js";

const sourceOrder = [...angularSources.keys()];
const keyFor = (points) => [...new Set(points.map(({ source }) => sourceOrder.indexOf(source)))].sort().join("");
const keyOrder = ["01", "02", "12", "012"];
const shortSource = ["RSI", "MACD", "ATR/close"];
const sourceName = (source) => angularSources.get(source).label;

// A marca do ângulo e a do desvio representam o mesmo evento. Prefere o ângulo visível.
export function angularEndpoints(scenes, hidden) {
  const endpoints = new Map();
  for (const { items, pane } of scenes) for (const item of items) {
    const { ind, instance, study } = item;
    const source = ind.angular_source;
    if (!angularSources.has(source) || hidden.has(instance)) continue;
    if (endpoints.has(source) && ind.angular_output !== "angle") continue;
    endpoints.set(source, { source, pane, series: study.series, points: ind.points });
  }
  return [...endpoints.values()];
}

function sameBar(events) {
  const buckets = new Map();
  for (const point of events) {
    if (!buckets.has(point.time)) buckets.set(point.time, []);
    buckets.get(point.time).push(point);
  }
  return [...buckets.values()].filter((points) => points.length > 1)
    .map((points) => ({ points, key: keyFor(points), edges: null }));
}

function lagged(events, relations) {
  const bySource = new Map(sourceOrder.map((id) => [id, new Map()]));
  for (const point of events) bySource.get(point.source).set(point.index, point);
  const adjacency = new Map();
  const edges = [];
  for (const relation of relations) {
    const { left, right, lag_bars: lag, correlation } = relation;
    if (!bySource.has(left) || !bySource.has(right) || left === right || ![1, 3, 6].includes(lag) || !correlation) continue;
    for (const a of bySource.get(left).values()) {
      const b = bySource.get(right).get(a.index + lag);
      if (!b || b.close - a.close !== lag * 15 * 60 * 1000 || a.sign * b.sign !== Math.sign(correlation)) continue;
      const edge = { a, b, relation };
      edges.push(edge);
      for (const point of [a, b]) {
        if (!adjacency.has(point)) adjacency.set(point, []);
        adjacency.get(point).push(edge);
      }
    }
  }
  const visited = new Set(), groups = [];
  for (const edge of edges) {
    if (visited.has(edge.a)) continue;
    const points = [], connected = new Set(), stack = [edge.a];
    visited.add(edge.a);
    while (stack.length) {
      const point = stack.pop();
      points.push(point);
      for (const link of adjacency.get(point)) {
        connected.add(link);
        const other = link.a === point ? link.b : link.a;
        if (!visited.has(other)) { visited.add(other); stack.push(other); }
      }
    }
    groups.push({ points, key: keyFor(points), edges: [...connected] });
  }
  return groups;
}

export function angularLinkGroups(endpoints, indices, mode, relations = []) {
  if (endpoints.length < 2 || mode === "off") return [];
  const events = endpoints.flatMap((endpoint) => endpoint.points.flatMap(({ time, value, angular }) => {
    const index = indices.get(time);
    if (!Number.isInteger(index) || (angular?.event !== 1 && angular?.event !== -1)) return [];
    return [{ endpoint, source: endpoint.source, index, time, value, sign: angularDirection(angular), close: Date.parse(angular.closed_at_utc) }];
  }));
  return mode === "coincident" ? sameBar(events) : lagged(events, relations);
}

export function createAngularLinkControls(onChange) {
  const control = h("select", { "aria-label": "Vínculos angulares", onchange: onChange });
  const direction = h("select", { "aria-label": "Direção dos vínculos", onchange: onChange },
    h("option", { value: "" }, "Todas as direções"),
    h("option", { value: "up" }, "Só aclive"),
    h("option", { value: "down" }, "Só declive"),
    h("option", { value: "mixed" }, "Direções diferentes"));
  const filter = h("label", { class: "chip", hidden: true }, "Filtrar vínculos", direction);
  const legend = h("div", { class: "angular-links-legend", "aria-label": "Legenda dos vínculos de angulação" });
  const status = h("span", { class: "hint muted", role: "status" });
  const element = h("div", { class: "angular-links-controls", hidden: true },
    h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Vínculos angulares", control), filter, status), legend);
  let hasStudy = null;
  function use({ individual, count, relations }) {
    element.hidden = count < 2;
    control.disabled = !individual || element.hidden;
    const study = Array.isArray(relations);
    if (hasStudy !== study) {
      hasStudy = study;
      const previous = control.value;
      clear(control, h("option", { value: "off" }, "Desligados"),
        h("option", { value: "coincident" }, "Eventos na mesma barra"),
        study ? h("option", { value: "lagged" }, "Defasagens do estudo") : null);
      control.value = previous === "coincident" || (study && previous === "lagged") ? previous : "off";
    }
    const mode = control.disabled ? "off" : control.value;
    filter.hidden = mode === "off";
    return mode;
  }
  function show(groups, mode, relations) {
    if (control.disabled) status.textContent = element.hidden ? "" : "Desmarque Plotar agrupado para ligar painéis separados.";
    else if (mode === "coincident") status.textContent = groups.length
      ? `${fmt.int(groups.length)} barras com eventos em comum no recorte carregado` : "Sem coincidências para esta seleção.";
    else if (mode === "lagged") status.textContent = !relations?.length
      ? "O estudo não marcou defasagens angulares consistentes."
      : groups.length ? `${fmt.int(groups.length)} vínculos exploratórios de direção angular no recorte carregado`
        : "Sem pares de eventos compatíveis com esta seleção.";
    else status.textContent = "";
    const present = new Set(groups.map(({ key }) => key));
    const entries = keyOrder.filter((key) => present.has(key)).map((key) => h("span", {
      class: `angular-link-badge angular-link-color-${key}`,
      title: key.split("").map((i) => sourceName(sourceOrder[Number(i)])).join(" · "),
    }, key.split("").map((i) => shortSource[Number(i)]).join(" · ")));
    const links = new Map(groups.flatMap((group) => (group.edges || []).map(({ relation }) => [
      `${relation.left}|${relation.right}|${relation.lag_bars}`, relation,
    ])));
    clear(legend, entries, [...links.values()].map((r) => h("span", { class: "hint angular-link-evidence" },
      `${sourceName(r.left)} → ${sourceName(r.right)} · ${r.lag_bars} barras / ${r.lag_bars * 15} min · r ${fmt.signed(r.correlation, 3)} · ${fmt.int(r.holdout_pairs)} pares fora da amostra`)));
    legend.hidden = !entries.length;
  }
  function filterGroups(groups) {
    if (!direction.value) return groups;
    return groups.filter(({ points }) => {
      if (direction.value === "up") return points.every((point) => point.sign === 1);
      if (direction.value === "down") return points.every((point) => point.sign === -1);
      return new Set(points.map((point) => point.sign)).size > 1;
    });
  }
  return { element, use, show, filterGroups };
}

const ringRadius = 6;

function trace(ctx, a, b) {
  const distance = Math.hypot(b.x - a.x, b.y - a.y);
  if (distance <= 2 * ringRadius) return;
  const dx = (b.x - a.x) * ringRadius / distance, dy = (b.y - a.y) * ringRadius / distance;
  const x = (a.x + b.x) / 2, y = (a.y + b.y) / 2;
  ctx.beginPath();
  ctx.moveTo(a.x + dx, a.y + dy);
  ctx.quadraticCurveTo(x + (Math.abs(b.x - a.x) < 2 ? 8 : 0), y, b.x - dx, b.y - dy);
  ctx.stroke();
}

export function createAngularLinkLayer(chart, chartBox, chartScroll) {
  const canvas = h("canvas", { class: "angular-links-layer", "aria-hidden": "true", hidden: true });
  chartBox.append(canvas);
  const scale = chart.timeScale();
  let groups = [], frame = 0, activeEvent = null, subscribed = false;
  const observer = new ResizeObserver(schedule);

  function paint(ctx, top, height) {
    const range = scale.getVisibleLogicalRange();
    if (!groups.length || !range) return 0;
    const bounds = chartBox.getBoundingClientRect();
    const zoom = bounds.width / chartBox.offsetWidth || 1;
    const tokens = getComputedStyle(chartBox);
    const tones = new Map(keyOrder.map((key) => [key, tokens.getPropertyValue(`--angular-link-${key}`).trim()]));
    const panes = new Map();
    let count = 0;
    function project(point) {
      if (point.index < range.from - 1 || point.index > range.to + 1) return null;
      const { pane, series } = point.endpoint;
      if (!panes.has(pane)) panes.set(pane, pane.getHTMLElement()?.cells[1]?.getBoundingClientRect());
      const cell = panes.get(pane);
      const x = scale.logicalToCoordinate(point.index), y = series.priceToCoordinate(point.value);
      if (!cell || x == null || y == null || x < 0 || x > cell.width / zoom || y < 0 || y > cell.height / zoom) return null;
      return { x: (cell.left - bounds.left) / zoom - chartBox.clientLeft + x,
        y: (cell.top - bounds.top) / zoom - chartBox.clientTop + y };
    }
    ctx.save();
    ctx.lineCap = "round";
    const selectedGroup = (group) => group.points.some((point) => point.time === activeEvent?.time && point.source === activeEvent.source);
    const ordered = activeEvent ? [...groups.filter((group) => !selectedGroup(group)), ...groups.filter(selectedGroup)] : groups;
    for (const group of ordered) {
      const positions = new Map(group.points.flatMap((point) => {
        const pos = project(point);
        return pos ? [[point, pos]] : [];
      }));
      if (positions.size < 2) continue;
      const points = [...positions.values()].sort((a, b) => a.y - b.y);
      const edges = group.edges ? group.edges.flatMap(({ a, b }) => positions.has(a) && positions.has(b)
        ? [[positions.get(a), positions.get(b)]] : []) : points.slice(1).map((point, i) => [points[i], point]);
      const visible = edges.filter(([a, b]) => Math.min(a.y, b.y) <= top + height && Math.max(a.y, b.y) >= top);
      if (!visible.length) continue;
      count++;
      const selected = selectedGroup(group);
      ctx.strokeStyle = tones.get(group.key);
      ctx.globalAlpha = selected ? 1 : 0.73;
      ctx.lineWidth = selected ? 1.8 : 1.25;
      ctx.setLineDash([2, 4]);
      for (const [a, b] of visible) trace(ctx, a, b);
      ctx.globalAlpha = selected ? 1 : 0.88;
      ctx.setLineDash([]);
      for (const point of new Set(visible.flat())) {
        if (point.y + ringRadius < top || point.y - ringRadius > top + height) continue;
        ctx.beginPath();
        ctx.arc(point.x, point.y, ringRadius, 0, 2 * Math.PI);
        ctx.stroke();
      }
    }
    ctx.restore();
    return count;
  }

  function draw() {
    if (!groups.length) return;
    const top = chartScroll.scrollTop;
    const width = chartBox.clientWidth, height = Math.min(chartBox.clientHeight, chartScroll.clientHeight + 1);
    const pixelRatio = Math.min(window.devicePixelRatio || 1, 2);
    const w = Math.ceil(width * pixelRatio), h = Math.ceil(height * pixelRatio);
    if (canvas.width !== w) canvas.width = w;
    if (canvas.height !== h) canvas.height = h;
    canvas.style.top = `${top}px`;
    canvas.style.height = `${height}px`;
    const ctx = canvas.getContext("2d");
    ctx.setTransform(pixelRatio, 0, 0, pixelRatio, 0, 0);
    ctx.clearRect(0, 0, width, height);
    ctx.translate(0, -top);
    canvas.dataset.visibleLinks = String(paint(ctx, top, height));
  }
  function schedule() {
    cancelAnimationFrame(frame);
    if (groups.length) frame = requestAnimationFrame(draw);
  }
  function followDrag(event) { if (event.buttons) schedule(); }
  function listen(active) {
    if (active === subscribed) return;
    subscribed = active;
    if (active) {
      scale.subscribeVisibleLogicalRangeChange(schedule);
      chartScroll.addEventListener("scroll", schedule, { passive: true });
      chartBox.addEventListener("pointermove", followDrag);
      chartBox.addEventListener("wheel", schedule, { passive: true });
      observer.observe(chartBox);
    } else {
      scale.unsubscribeVisibleLogicalRangeChange(schedule);
      chartScroll.removeEventListener("scroll", schedule);
      chartBox.removeEventListener("pointermove", followDrag);
      chartBox.removeEventListener("wheel", schedule);
      observer.disconnect();
    }
  }
  return {
    set(next) {
      groups = next;
      canvas.hidden = !groups.length;
      if (!groups.length) canvas.dataset.visibleLinks = "0";
      listen(Boolean(groups.length));
      schedule();
    },
    focus(event) { activeEvent = event; schedule(); },
    schedule,
    capture(ctx) { paint(ctx, 0, chartBox.clientHeight); },
    dispose() { listen(false); cancelAnimationFrame(frame); canvas.remove(); },
  };
}
