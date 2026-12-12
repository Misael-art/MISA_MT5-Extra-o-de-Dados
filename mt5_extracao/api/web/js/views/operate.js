// Operar (§11.4) em leitura: gráfico com indicadores do registro Python (INV-9), tipo de gráfico, captura PNG,
// atalhos de TF (dígitos + Enter, §11.11), régua no botão do meio, posições e ordens ao vivo e o histórico do dia
// (fatos gravados da conta). A boleta aparece como "em breve": ordens dependem do executor MQL5 sobre a Safety (F6).
import { api, card, clear, cssVar, errorBox, fmt, h, soonCard, table, viewHeader } from "../core.js";
import * as ws from "../ws.js";
import { orderColumns, positionColumns } from "./overview.js";
import { axisRange, candleDirection, createPaneArt, indicatorPane, indicatorScaleGroups, indicatorStyle,
  indicatorVisualNote, individualCaption, lastValueColor, realVolumeStatus, strokeSample, visualPalette } from "./operate_visual.js";

// Atalho de TF (§11.11): o que se digita com o gráfico em foco, seguido de Enter.
const TF_KEYS = { 1: "M1", 5: "M5", 15: "M15", 30: "M30", 60: "H1", 240: "H4", D: "D1", W: "W1", M: "MN1", MN: "MN1" };
const CHART_TYPES = [["velas", "Velas"], ["barras", "Barras"], ["linha", "Linha"]];

export function render(main, { store }) {
  const chartBox = h("div", { class: "chart-box", role: "region", "aria-label": "Gráfico de preço e indicadores" });
  const meta = h("p", { class: "chart-meta", role: "status" });
  const symbol = h("select", { "aria-label": "Ativo" });
  const timeframe = h("select", { "aria-label": "Timeframe" });
  const count = h("input", { type: "number", min: "10", max: "5000", required: true, value: localStorage.getItem("mt5p.count") || "1000", "aria-label": "Quantidade de candles", style: "width:90px" });
  const source = h("select", { "aria-label": "Origem das barras" }, h("option", { value: "auto" }, "Origem: automática"), h("option", { value: "terminal" }, "Terminal"), h("option", { value: "base" }, "Base"));
  const indicatorList = h("div", { class: "ind-list operate-indicator-list", "aria-label": "Indicadores por escala" });
  const positionsBox = h("div");
  const ordersBox = h("div");
  const load = h("button", { class: "primary", disabled: true, onclick: () => draw(selected) }, "Carregar");
  const auto = h("input", { type: "checkbox", disabled: true, checked: localStorage.getItem("mt5p.indicatorsAuto") === "true" });
  const all = h("input", { type: "checkbox", disabled: true });
  const grouped = h("input", { type: "checkbox", checked: localStorage.getItem("mt5p.indicatorsGrouped") !== "false" });
  const selection = h("p", { class: "hint muted operate-selection" });
  const volumeNote = h("p", { class: "hint muted operate-volume-note", hidden: true, role: "status" });
  const indicatorStates = h("ul", { class: "operate-indicator-states" });
  const stateDetails = h("details", { hidden: true }, h("summary", {}, "Estado dos indicadores"), indicatorStates);
  const chartType = h("select", { "aria-label": "Tipo de gráfico" }, CHART_TYPES.map(([v, l]) => h("option", { value: v }, l)));
  chartType.value = localStorage.getItem("mt5p.chartType") || "velas";
  const capture = h("button", { onclick: () => screenshot(), disabled: true }, "Captura (PNG)");
  const fullscreen = h("button", { onclick: toggleFullscreen, "aria-pressed": false }, "Tela cheia");
  const paneJump = h("select");
  const jumpControl = h("label", { class: "operate-pane-jump", hidden: true }, "Ir para painel", paneJump);
  const chartHeader = h("div", { class: "toolbar operate-chart-header" },
    symbol, timeframe, count, source, chartType, capture, fullscreen, jumpControl);
  chartBox.title = "No gráfico: digite o TF + Enter (5, 15, 60, D…). Botão do meio mede. Esc sai.";
  const chartScroll = h("div", { class: "operate-chart-scroll", tabindex: 0, "aria-label": "Área rolável dos painéis do gráfico" }, chartBox);
  const chartFrame = h("section", { class: "operate-chart-frame", "aria-label": "Gráfico de Operar" }, chartHeader, chartScroll, meta);
  const historyBox = h("div");
  clear(main, viewHeader("Operar", "Gráfico em leitura com barras do terminal ou da base e indicadores calculados pelo registro Python. A boleta e a negociação pelo gráfico chegam com o executor MQL5 (F6/F7)."),
    h("div", { class: "chart-layout" },
      chartFrame,
      h("div", { class: "grid" },
        card("Indicadores",
          h("div", { class: "toolbar operate-indicator-controls" }, load, h("label", {}, auto, "Carregar automaticamente")),
          h("div", { class: "operate-indicator-controls" },
            h("label", {}, all, "Carregar todos"), h("label", {}, grouped, "Plotar agrupado")),
          selection, volumeNote, indicatorList, stateDetails),
        soonCard("Boleta", "Comprar, vender, zerar e pendentes viram intenções executadas pelo executor MQL5 sobre a Safety, com auditoria. Nenhum botão de ordem existe nesta prévia.", "F6"))),
    h("div", { class: "grid two section" }, card("Posições abertas", positionsBox), card("Ordens pendentes", ordersBox)),
    h("section", { class: "card section" }, h("h2", {}, "Histórico do dia"),
      h("p", { class: "hint" }, "Operações com entrada ou saída hoje (dia do servidor), dos fatos da conta já gravados. Para trazer os mais novos, sincronize em ",
        h("a", { href: "#/performance" }, "Performance"), "."),
      h("div", { class: "toolbar" }, h("button", { onclick: () => loadHistory() }, "Atualizar")), historyBox));
  chartBox.tabIndex = 0;
  const keyHint = h("div", { class: "chart-key", hidden: true });
  const ruler = h("div", { class: "chart-ruler", hidden: true });
  for (const el of [keyHint, ruler]) { el.style.position = "absolute"; el.style.zIndex = "4"; el.style.padding = "4px 8px"; el.style.borderRadius = "6px"; el.style.background = "var(--field)"; el.style.border = "1px solid var(--border)"; el.style.fontVariantNumeric = "tabular-nums"; el.style.pointerEvents = "none"; }
  keyHint.style.left = "12px"; keyHint.style.top = "12px";
  const rulerLine = document.createElementNS("http://www.w3.org/2000/svg", "svg");
  rulerLine.style.position = "absolute"; rulerLine.style.inset = "0"; rulerLine.style.zIndex = "4"; rulerLine.style.pointerEvents = "none"; rulerLine.style.width = "100%"; rulerLine.style.height = "100%";
  rulerLine.setAttribute("aria-hidden", "true");
  chartBox.append(keyHint, ruler, rulerLine);

  let chart = null;
  let candles = null;
  let studies = [];
  let paneArt = [];
  let legends = [];
  let jumpTargets = [];
  let layoutKey = "";
  let legendFrame = 0;
  let catalog = null;
  let plottable = [];
  const indicatorBoxes = new Map();
  const scaleBoxes = [];
  const styleOrder = new Map();
  let request = 0;
  let inFlight = null;
  let autoTimer = 0;
  let disposed = false;
  let loaded = null;
  let loadedContext = "";
  let priceMeta = "";
  const selected = new Set(JSON.parse(localStorage.getItem("mt5p.indicators") || "[]"));
  let applied = new Set();
  const chartMsg = h("div", { class: "empty chart-msg", hidden: true });
  chartBox.append(chartMsg);

  paneJump.addEventListener("change", () => {
    const row = jumpTargets[Number(paneJump.value)]?.row;
    if (row) chartScroll.scrollTop += row.getBoundingClientRect().top - chartScroll.getBoundingClientRect().top;
  });

  function colors() {
    return { bg: cssVar("surface"), ink: cssVar("ink2"), grid: cssVar("grid"), border: cssVar("border"), up: cssVar("up"), down: cssVar("down") };
  }

  function chartOptions(c) {
    const palette = visualPalette();
    return {
      layout: { background: { color: c.bg }, textColor: c.ink, fontFamily: getComputedStyle(document.body).fontFamily,
        attributionLogo: true, panes: { separatorColor: palette.slate + "9e", separatorHoverColor: c.grid } },
      grid: { vertLines: { color: palette.neutral + "0d" }, horzLines: { color: palette.neutral + "0d" } },
      leftPriceScale: { borderColor: c.border }, rightPriceScale: { borderColor: c.border },
      timeScale: { borderColor: c.border, timeVisible: true, secondsVisible: false, lockVisibleTimeRangeOnResize: true },
    };
  }

  function candleColors(c) {
    return { upColor: c.up, downColor: c.down, borderUpColor: c.up, borderDownColor: c.down, wickUpColor: c.up, wickDownColor: c.down };
  }

  // Uma instância do gráfico por tela: consultas novas só trocam os dados e as séries de estudo.
  let bars = [];
  let decimals = 2;
  function makeMain() {
    const L = window.LightweightCharts;
    const c = colors();
    const previous = candles;
    const mode = chartType.value || "velas";
    const type = { linha: L.LineSeries, barras: L.BarSeries, velas: L.CandlestickSeries }[mode];
    const options = mode === "linha" ? { color: c.ink, lineWidth: 1.5 } : { ...candleColors(c), thinBars: false };
    candles = chart.addSeries(type, { ...options, priceScaleId: "right" }, 0);
    if (previous) chart.removeSeries(previous);
    candles.setSeriesOrder(0);
    updatePrice();
  }
  function updatePrice() {
    candles.applyOptions({ priceFormat: { type: "price", precision: decimals, minMove: 1 / 10 ** decimals } });
    candles.setData(chartType.value === "linha" ? bars.map(({ time, close }) => ({ time, value: close }))
      : bars.map(({ time, open, high, low, close }) => ({ time, open, high, low, close })));
  }
  function ensureChart() {
    if (chart) return;
    const c = colors();
    chart = window.LightweightCharts.createChart(chartBox, { autoSize: true, crosshair: { mode: 0 }, ...chartOptions(c) });
    makeMain();
  }

  function clearStudies() {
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

  function drawStudies(indicators) {
    const individual = !grouped.checked;
    const groups = new Map([["Preço", { index: 0, axes: new Map(), items: [] }]]);
    const visible = indicators.filter((ind) => ind.points.length && !realVolumeStatus(ind));
    const shown = new Set(visible.map(({ id }) => id));
    for (const ind of visible) {
      const [key, axis] = indicatorPane(ind, grouped.checked, shown);
      if (!groups.has(key)) groups.set(key, { index: groups.size, axes: new Map(), items: [] });
      const pane = groups.get(key);
      pane.items.push({ ind, axis, style: indicatorStyle(ind, styleOrder.get(ind.id), grouped.checked) });
      let peak = pane.axes.get(axis) || 0;
      for (const { value } of ind.points) peak = Math.max(peak, Math.abs(value));
      pane.axes.set(axis, peak);
    }
    const plan = [...groups.values()];
    const key = JSON.stringify([individual, plan.map(({ items }) => items.map(({ ind, axis, style }) => [ind.id, axis, style.kind]))]);
    const reuse = layoutKey === key;
    if (!reuse) {
      clearStudies();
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
        item.direction = directions[indices.get(last.time)];
        item.lastValue = volume ? fmt.int(item.value) : fmt.num(item.value, precision);
        const priceFormat = volume ? { type: "volume" } : { type: "price", precision, minMove: 10 ** -precision };
        // Os valores e escalas ficam no gráfico nativo. A camada de desenho só representa esses pontos.
        const options = { priceFormat, priceScaleId: axis, lineVisible: false, priceLineVisible: false,
          color: lastValueColor(style, item.value, palette, item.direction), lastValueVisible: reuse && Boolean(studies[n].hasBadge),
          crosshairMarkerVisible: false,
          autoscaleInfoProvider: (original) => axisRange(ind, style, original) };
        const series = reuse ? studies[n].series : chart.addSeries(window.LightweightCharts.LineSeries, options, index);
        if (!reuse) studies.push({ series });
        else if (studies[n].label) setLegendValue(studies[n].label, item.lastValue);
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
      scene.art?.set(items, indices, directions);
      setPaneBadges(scene);
    }
    if (reuse) return;
    updateAxisColors();
    layoutKey = key;
    legendFrame = requestAnimationFrame(() => {
      for (const [name, { index, axes, items }] of groups) {
        const row = chart.panes()[index].getHTMLElement();
        const solo = individual && index > 0;
        const caption = solo ? individualCaption(items[0].ind) : null;
        if (individual && row) jumpTargets.push({ row, caption: caption ? [caption.title, caption.reference].filter(Boolean).join(" · ") : "Preço" });
        if (!items.length || !row?.cells[1]) continue;
        const scene = paneArt[index];
        const dual = axes.has("left") && axes.has("right");
        const legend = h("div", { class: solo ? "operate-pane-legend operate-pane-legend-individual" : "operate-pane-legend", dataset: { pane: name } },
          !individual ? h("span", { class: "operate-pane-title" }, name) : null, items.map((item) => {
          const { ind, axis, style, study } = item;
          const title = caption?.title || `${ind.label}${dual ? (axis === "left" ? " (esq.)" : " (dir.)") : ""}`;
          const sample = h("canvas", { class: "operate-legend-swatch", width: 36, height: 20, "aria-hidden": true });
          const label = h("button", { type: "button", class: "operate-legend-item", dataset: { indicator: ind.id, axis, geometry: style.kind } },
            sample, h("span", { class: "operate-legend-name" }, title),
            caption?.reference ? h("span", { class: "operate-legend-reference" }, caption.reference) : null,
            caption?.unit ? h("span", { class: "operate-legend-unit" }, caption.unit) : null);
          study.label = label;
          setLegendValue(label, item.lastValue);
          const focus = () => {
            scene.focused = ind.id; scene.art.focus(ind.id); setPaneBadges(scene);
            legend.dataset.focused = ind.id;
          };
          const blur = () => {
            if (scene.focused !== ind.id) return;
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

  function setLegendValue(label, value) {
    const note = indicatorVisualNote(label.dataset.indicator);
    label.title = `${legendText(label)} · ${value}${note ? `. ${note}` : ""}`;
    label.setAttribute("aria-label", label.title);
  }

  function primaryOnAxis(scene, axis) {
    const candidates = scene.items.filter((item) => item.axis === axis);
    return candidates.find(({ ind }) => ind.id === scene.focused)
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

  function showMessage(text) {
    chartMsg.textContent = text;
    chartMsg.hidden = !text;
  }

  function selectionStatus() {
    all.checked = plottable.length > 0 && selected.size === plottable.length;
    all.indeterminate = selected.size > 0 && !all.checked;
    for (const [id, box] of indicatorBoxes) box.checked = selected.has(id);
    for (const { ids, box, count } of scaleBoxes) {
      const checked = ids.filter((id) => selected.has(id)).length;
      box.checked = checked === ids.length;
      box.indeterminate = checked > 0 && !box.checked;
      count.textContent = `${checked}/${ids.length}`;
    }
    const real = loaded?.indicators.find(({ id }) => id === "volume.real");
    const note = real ? realVolumeStatus(real) : "";
    volumeNote.textContent = note;
    volumeNote.hidden = !note;
    const shown = loaded?.indicators.filter((ind) => ind.points.length && !(ind === real && note)).length || 0;
    const missing = (loaded?.indicators.length || 0) - shown;
    const pending = !auto.checked && (selected.size !== applied.size || [...selected].some((id) => !applied.has(id)));
    selection.textContent = `${selected.size} selecionados · ${shown} no gráfico${missing ? ` · ${missing} sem valores` : ""}${pending ? " · use Carregar" : ""}`;
  }

  function scheduleAuto() {
    clearTimeout(autoTimer);
    // Invalida já na seleção para uma resposta antiga não aparecer durante a espera.
    request++;
    inFlight?.abort();
    inFlight = null;
    autoTimer = setTimeout(() => draw(selected), 120);
    meta.textContent = "Carregando…";
  }

  async function draw(indicators = auto.checked ? selected : applied) {
    clearTimeout(autoTimer);
    autoTimer = 0;
    if (!symbol.value || !count.reportValidity()) { meta.textContent = priceMeta; return; }
    applied = new Set(plottable.filter(({ id }) => indicators.has(id)).map(({ id }) => id));
    selectionStatus();
    localStorage.setItem("mt5p.symbol", symbol.value); localStorage.setItem("mt5p.tf", timeframe.value); localStorage.setItem("mt5p.count", count.value);
    localStorage.setItem("mt5p.indicators", JSON.stringify([...applied]));
    const mine = ++request;
    if (inFlight) inFlight.abort();
    inFlight = new AbortController();
    meta.textContent = "Carregando…";
    try {
      const context = JSON.stringify([symbol.value, timeframe.value, count.value, source.value]);
      const params = new URLSearchParams({ symbol: symbol.value, timeframe: timeframe.value, count: count.value, source: source.value, indicators: [...applied].join(",") });
      const data = await api(`/api/chart/bars?${params}`, { signal: inFlight.signal });
      if (mine !== request) return;                       // chegou depois de uma seleção nova
      ensureChart();
      showMessage("");
      const range = loadedContext === context && loaded?.source === data.source ? chart.timeScale().getVisibleLogicalRange() : null;
      // Casas decimais só para exibir o preço como veio (nenhum valor é recalculado).
      decimals = Math.min(6, Math.max(0, ...data.bars.slice(-50).map((b) => (String(b.close).split(".")[1] || "").length)));
      bars = data.bars;
      endRuler();
      updatePrice();
      drawStudies(data.indicators);
      if (range) chart.timeScale().setVisibleLogicalRange(range);
      else { chart.timeScale().fitContent(); chartScroll.scrollTop = 0; }
      loaded = data;
      loadedContext = context;
      capture.disabled = !bars.length;
      selectionStatus();
      const notes = data.indicators.map((ind) => {
        const states = Object.entries(ind.states).map(([k, v]) => `${k} ${v}`).join(", ");
        return `${ind.label} (v${ind.algorithm_version || "?"}: ${states}${ind.dropped_by_shift ? `; ${ind.dropped_by_shift} valor(es) além da última barra não desenhado(s)` : ""})`;
      });
      clear(indicatorStates, notes.map((note) => h("li", {}, note)));
      stateDetails.hidden = notes.length === 0;
      meta.textContent = priceMeta = `${data.symbol} · ${data.timeframe} · ${data.bars.length} barras · origem: ${data.source} · relógio do eixo: ${data.clock}`;
      chartBox.dataset.request = String(mine);
      chartBox.dataset.loaded = `${data.symbol}|${data.timeframe}`;
    } catch (error) {
      if (mine !== request || error.name === "AbortError") return;
      if (chart) { bars = []; candles.setData([]); clearStudies(); }
      loaded = null;
      capture.disabled = true;
      stateDetails.hidden = true;
      chartBox.style.removeProperty("--operate-chart-height");
      chartBox.style.removeProperty("--operate-full-height");
      selectionStatus();
      delete chartBox.dataset.loaded;
      meta.textContent = priceMeta = "";
      showMessage(error.message);
    } finally {
      if (mine === request) inFlight = null;
    }
  }

  function selectIndicators(ids, checked) {
    for (const id of ids) {
      if (checked) selected.add(id);
      else selected.delete(id);
    }
    selectionStatus();
    if (auto.checked) scheduleAuto();
  }

  function indicatorRow(ind, unit) {
    const box = h("input", { type: "checkbox", value: ind.id, disabled: !ind.plot,
      onchange: () => selectIndicators([ind.id], box.checked) });
    if (ind.plot) indicatorBoxes.set(ind.id, box);
    const note = indicatorVisualNote(ind.id);
    return h("label", { class: ind.plot ? "ind-row" : "ind-row off",
      title: ind.plot ? [ind.id, ind.unit, note].filter(Boolean).join(" · ") : ind.reason },
      box, h("span", { class: "ind-row-text" }, ind.label, unit ? h("small", {}, unit) : null),
      ind.plot ? null : h("span", { class: "badge soon" }, ind.blocked ? "bloqueado" : "F5"));
  }

  function renderIndicators() {
    const scales = indicatorScaleGroups(catalog.indicators).map(({ title, unit, items }, index) => {
      if (items.length === 1) return indicatorRow(items[0], unit);
      const ids = items.map(({ id }) => id);
      const box = h("input", { type: "checkbox", "aria-label": `Selecionar ${title}`,
        onchange: () => selectIndicators(ids, box.checked) });
      const count = h("span", { class: "ind-scale-count", "aria-hidden": "true" });
      scaleBoxes.push({ ids, box, count });
      const rows = h("div", { class: "ind-scale-rows", id: `operate-indicators-scale-${index}`, hidden: true },
        items.map((ind) => indicatorRow(ind)));
      const toggle = h("button", { type: "button", class: "ind-scale-toggle", "aria-expanded": "false", "aria-controls": rows.id,
        onclick: () => {
          rows.hidden = !rows.hidden;
          toggle.setAttribute("aria-expanded", String(!rows.hidden));
          if (rows.hidden) return;
          const viewport = indicatorList.getBoundingClientRect();
          const headerRoom = toggle.getBoundingClientRect().top - viewport.top;
          const hiddenRows = rows.getBoundingClientRect().bottom - viewport.bottom;
          indicatorList.scrollTop += Math.max(0, Math.min(headerRoom, hiddenRows));
        } },
        h("span", { class: "ind-row-text" }, title, unit ? h("small", {}, unit) : null), count);
      return h("section", { class: "ind-scale", "aria-label": title },
        h("div", { class: "ind-scale-head" }, box, toggle), rows);
    });
    const unavailable = catalog.indicators.filter((ind) => !ind.plot);
    clear(indicatorList, scales, unavailable.length ? h("details", { class: "ind-scale ind-unavailable" },
      h("summary", {}, "Indicadores indisponíveis"), h("div", { class: "ind-scale-rows" }, unavailable.map((ind) => indicatorRow(ind)))) : null);
  }

  auto.addEventListener("change", () => {
    localStorage.setItem("mt5p.indicatorsAuto", String(auto.checked));
    load.disabled = auto.checked || !symbol.value;
    selectionStatus();
    if (auto.checked) draw(selected);
    else if (autoTimer) {
      clearTimeout(autoTimer);
      autoTimer = 0;
      meta.textContent = priceMeta;
    }
  });
  all.addEventListener("change", () => {
    selected.clear();
    if (all.checked) for (const { id } of plottable) selected.add(id);
    selectionStatus();
    draw(selected);
  });
  grouped.addEventListener("change", () => {
    localStorage.setItem("mt5p.indicatorsGrouped", String(grouped.checked));
    if (loaded) {
      const range = chart.timeScale().getVisibleLogicalRange();
      endRuler();
      drawStudies(loaded.indicators);
      chartScroll.scrollTop = 0;
      if (range) chart.timeScale().setVisibleLogicalRange(range);
    }
  });
  chartType.addEventListener("change", () => { localStorage.setItem("mt5p.chartType", chartType.value); if (chart) makeMain(); });
  count.addEventListener("change", () => draw());

  async function toggleFullscreen() {
    try {
      if (document.fullscreenElement === chartFrame) await document.exitFullscreen();
      else await chartFrame.requestFullscreen();
    } catch {
      meta.textContent = "O navegador não permitiu abrir ou sair da tela cheia.";
    }
  }
  function onFullscreen() {
    const active = document.fullscreenElement === chartFrame;
    fullscreen.textContent = active ? "Sair da tela cheia" : "Tela cheia";
    fullscreen.setAttribute("aria-pressed", String(active));
    endRuler();
  }
  document.addEventListener("fullscreenchange", onFullscreen);

  // --- captura ---------------------------------------------------------------------------------------------
  function screenshot() {
    if (!loaded || !bars.length) return;
    const image = chart.takeScreenshot(true);
    const ctx = image.getContext("2d");
    const origin = chartBox.getBoundingClientRect();
    const surface = cssVar("surface"), ink = cssVar("ink");
    ctx.save();
    ctx.scale(image.width / chartBox.clientWidth, image.height / chartBox.clientHeight);
    ctx.font = `11px ${getComputedStyle(chartBox).fontFamily}`;
    ctx.textBaseline = "middle";
    for (const label of chartBox.querySelectorAll(".operate-pane-legend-individual, .operate-pane-title, .operate-legend-item")) {
      const { left, top, width, height } = label.getBoundingClientRect();
      const x = left - origin.left - chartBox.clientLeft, y = top - origin.top - chartBox.clientTop;
      const header = label.classList.contains("operate-pane-legend-individual");
      ctx.fillStyle = header ? getComputedStyle(label).backgroundColor : surface;
      ctx.fillRect(x, y, width, height);
      if (header) continue;
      ctx.fillStyle = ink;
      if (label.classList.contains("operate-pane-title")) {
        ctx.fillText(label.textContent, x + 4, y + height / 2);
      } else {
        ctx.drawImage(label.firstElementChild, x + 4, y + (height - 10) / 2, 18, 10);
        ctx.fillText(legendText(label), x + 25, y + height / 2, Math.max(1, width - 25));
      }
    }
    ctx.restore();
    const link = h("a", { href: image.toDataURL("image/png"), download: `grafico_${loaded.symbol}_${loaded.timeframe}.png`.replace(/[^A-Za-z0-9._-]+/g, "_") });
    document.body.append(link); link.click(); link.remove();
  }

  // --- atalhos de TF e régua ---------------------------------------------------------------------------------
  let typed = "";
  let measuring = null;
  const point = () => 1 / 10 ** decimals;
  function endRuler() { measuring = null; ruler.hidden = true; clear(rulerLine); }
  chartBox.addEventListener("keydown", (e) => {
    if (e.ctrlKey || e.altKey || e.metaKey || e.target.closest(".operate-legend-item")) return;
    if (e.key === "Escape") { typed = ""; keyHint.hidden = true; endRuler(); return; }
    if (e.key === "Enter" && typed) {
      const tf = TF_KEYS[typed];
      const ok = tf && [...timeframe.options].some((o) => o.value === tf);
      keyHint.textContent = ok ? `TF ${tf}` : `TF "${typed}" não existe aqui`;
      typed = "";
      if (ok) { timeframe.value = tf; draw(); }
      setTimeout(() => { if (!typed) keyHint.hidden = true; }, 1200);
      e.preventDefault();
      return;
    }
    if (/^[0-9]$/.test(e.key) || /^[dwmnDWMN]$/.test(e.key)) {
      typed = (typed + e.key.toUpperCase()).slice(-4);
      keyHint.textContent = `TF: ${typed}_`;
      keyHint.hidden = false;
      e.preventDefault();
    }
  });
  const at = (e) => {
    const pane = chart?.panes()[0].getHTMLElement()?.cells[1]?.getBoundingClientRect();
    if (!pane || e.clientX < pane.left || e.clientX > pane.right || e.clientY < pane.top || e.clientY > pane.bottom) return null;
    const box = chartBox.getBoundingClientRect();
    const x = e.clientX - box.left, y = e.clientY - box.top;
    return { x, y, price: candles.coordinateToPrice(e.clientY - pane.top), logical: chart.timeScale().coordinateToLogical(e.clientX - pane.left) };
  };
  chartBox.addEventListener("mousedown", (e) => {
    if (e.button !== 1 || !chart || !bars.length) return;
    e.preventDefault();
    chartBox.focus();
    if (measuring) { endRuler(); return; }
    measuring = at(e);
  });
  chartBox.addEventListener("mousemove", (e) => {
    if (!measuring) return;
    const now = at(e);
    if (!now || measuring.price === null || now.price === null) return;
    const delta = now.price - measuring.price;
    const pct = measuring.price ? (delta / measuring.price) * 100 : null;
    const nBars = measuring.logical === null || now.logical === null ? null : Math.round(now.logical - measuring.logical);
    ruler.textContent = `${delta >= 0 ? "+" : ""}${fmt.num(delta, decimals)} (${fmt.int(Math.round(delta / point()))} pontos) · ${pct === null ? "—" : `${pct >= 0 ? "+" : ""}${fmt.num(pct, 2)}%`} · ${nBars === null ? "—" : `${nBars} barra(s)`}`;
    ruler.className = `chart-ruler ${delta >= 0 ? "good" : "bad"}`;
    ruler.hidden = false;
    // Perto da borda direita a etiqueta vai para o outro lado do cursor, para não sair do gráfico.
    const width = ruler.offsetWidth;
    ruler.style.left = `${now.x + 12 + width > chartBox.clientWidth - 8 ? Math.max(4, now.x - 12 - width) : now.x + 12}px`;
    ruler.style.top = `${Math.max(now.y - 34, 4)}px`;
    clear(rulerLine);
    const line = document.createElementNS("http://www.w3.org/2000/svg", "line");
    for (const [k, v] of [["x1", measuring.x], ["y1", measuring.y], ["x2", now.x], ["y2", now.y]]) line.setAttribute(k, String(v));
    line.setAttribute("stroke", "currentColor"); line.setAttribute("stroke-dasharray", "4 3"); line.setAttribute("stroke-width", "1.2");
    rulerLine.append(line);
  });
  chartBox.addEventListener("auxclick", (e) => { if (e.button === 1) e.preventDefault(); });

  // --- histórico do dia (fatos gravados da conta) -----------------------------------------------------------
  async function loadHistory() {
    clear(historyBox, h("p", { class: "muted" }, "Carregando…"));
    try {
      const d = await api("/api/operate/history");
      if (d.available === false) { clear(historyBox, h("p", { class: "muted" }, d.error)); return; }
      const t = d.totals;
      const time = (epoch) => (epoch ? fmt.serverTime(epoch).slice(11) : "—");
      clear(historyBox,
        h("p", { class: "hint" }, `Conta ${d.account.login} (${d.account.server}) · dia do servidor ${fmt.serverTime(d.day_start).slice(0, 10)} · ${t.operations} operação(ões): ${t.closed} fechada(s), ${t.open} aberta(s) · resultado líquido das fechadas ${fmt.signed(t.net)}`),
        d.clock_note ? h("p", { class: "notice" }, d.clock_note) : null,
        table([
          { label: "Posição", num: true, value: (o) => String(o.position_id) }, { label: "Ativo", value: (o) => o.symbol },
          { label: "Lado", value: (o) => o.side || "—" }, { label: "Volume", num: true, value: (o) => fmt.num(o.volume) },
          { label: "Entrada", value: (o) => `${time(o.entry_time)} · ${fmt.num(o.entry_price, decimals)}` },
          { label: "Saída", value: (o) => (o.exit_time ? `${time(o.exit_time)} · ${fmt.num(o.exit_price, decimals)}` : "—") },
          { label: "Líquido", num: true, value: (o) => (o.net === null ? "—" : fmt.signed(o.net)), cls: (o) => (o.net === null ? "" : fmt.signClass(o.net)) },
          { label: "Estado", value: (o) => o.status, cls: (o) => (o.status === "incompleta" ? "warn" : "") },
          { label: "Magic", num: true, value: (o) => (o.magic ? String(o.magic) : "0 · manual") }],
          d.operations, { empty: "Nenhuma operação hoje nos fatos gravados.", maxHeight: "320px" }));
    } catch (e) { clear(historyBox, errorBox(e)); }
  }
  loadHistory();

  api("/api/chart/catalog").then((data) => {
    if (disposed) return;
    catalog = data;
    plottable = data.indicators.filter((ind) => ind.plot);
    const shown = new Set(plottable.map(({ id }) => id));
    const orders = new Map();
    for (const ind of plottable) {
      const [key] = indicatorPane(ind, true, shown);
      const order = orders.get(key) || 0;
      styleOrder.set(ind.id, order);
      orders.set(key, order + 1);
    }
    const availableIds = new Set(plottable.map(({ id }) => id));
    for (const id of selected) if (!availableIds.has(id)) selected.delete(id);
    const names = new Set([...data.symbols.map((s) => s.name), ...data.base_series.map((s) => s.symbol)]);
    clear(symbol, names.size ? [...names].map((name) => h("option", { value: name }, name)) : h("option", { value: "" }, "Sem ativos na base nem no terminal"));
    clear(timeframe, data.timeframes.map((tf) => h("option", { value: tf.name }, `${tf.name} · ${tf.label}`)));
    const savedSymbol = localStorage.getItem("mt5p.symbol");
    if (names.has(savedSymbol)) symbol.value = savedSymbol;
    timeframe.value = localStorage.getItem("mt5p.tf") || "M5";
    const savedSource = localStorage.getItem("mt5p.source");
    if (["auto", "terminal", "base"].includes(savedSource)) source.value = savedSource;
    source.addEventListener("change", () => { localStorage.setItem("mt5p.source", source.value); draw(); });
    // Sem terminal, só existem as séries da base: escolhe um timeframe gravado para o ativo.
    const fitBase = () => {
      if (data.symbols_source !== "base") return;
      const tfs = data.base_series.filter((x) => x.symbol === symbol.value).map((x) => x.timeframe);
      if (tfs.length && !tfs.includes(timeframe.value)) timeframe.value = tfs[0];
    };
    symbol.addEventListener("change", () => { fitBase(); draw(); });
    timeframe.addEventListener("change", () => draw());
    fitBase();
    symbol.title = `Lista vinda de: ${data.symbols_source}`;
    renderIndicators();
    auto.disabled = !symbol.value || !plottable.length;
    all.disabled = auto.disabled;
    load.disabled = auto.checked || auto.disabled;
    selectionStatus();
    if (symbol.value) draw(selected);
    else showMessage("Sem ativos: conecte o terminal ou extraia dados no MT5 Extração.");
  }).catch((error) => { if (!disposed) main.prepend(errorBox(error)); });

  const onTheme = () => {
    if (!chart) return;
    const c = colors();
    chart.applyOptions(chartOptions(c));
    candles.applyOptions(chartType.value === "linha" ? { color: c.ink } : candleColors(c));
    updateAxisColors();
    paintSwatches();
  };
  document.addEventListener("mt5p:theme", onTheme);
  const offPositions = ws.subscribe("positions:principal", (m) => {
    if (m.type !== "state") return;
    const currency = store.terminal && store.terminal.account ? store.terminal.account.currency : "";
    clear(positionsBox, m.data.available ? table(positionColumns(currency), m.data.items, { empty: "Nenhuma posição aberta." }) : h("p", { class: "muted" }, "Indisponível: terminal sem conexão."));
  });
  const offOrders = ws.subscribe("orders:principal", (m) => {
    if (m.type !== "state") return;
    clear(ordersBox, m.data.available ? table(orderColumns(), m.data.items, { empty: "Nenhuma ordem pendente." }) : h("p", { class: "muted" }, "Indisponível: terminal sem conexão."));
  });
  return () => {
    disposed = true;
    request++;
    inFlight?.abort();
    clearTimeout(autoTimer);
    cancelAnimationFrame(legendFrame);
    document.removeEventListener("mt5p:theme", onTheme);
    document.removeEventListener("fullscreenchange", onFullscreen);
    if (document.fullscreenElement === chartFrame) document.exitFullscreen().catch(() => {});
    offPositions();
    offOrders();
    chart?.remove();
  };
}
