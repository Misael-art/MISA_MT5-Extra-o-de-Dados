import { connectionPath, params as routeParams } from "../destination.js";
import { ultraReplay } from "./ultra_replay.js";
import { harmonicReplay } from "./harmonic.js";
import { marketDesk } from "./market_desk.js";
import { simulationDetails } from "./simulation.js";
// Operar (§11.4) em leitura: gráfico com indicadores do registro Python (INV-9), tipo de gráfico, captura PNG,
// atalhos de TF (dígitos + Enter, §11.11), régua no botão do meio, posições e ordens ao vivo e o histórico do dia
// (fatos gravados da conta). A boleta aparece como "em breve": ordens dependem do executor MQL5 sobre a Safety (F6).
import { api, card, clear, cssVar, errorBox, fmt, h, soonCard, table, viewHeader } from "../core.js";
import { orderColumns, positionColumns, showAccountExposure } from "./overview.js";
import { indicatorPane, realVolumeStatus } from "./operate_visual.js";
import { createIndicatorChart, legendText } from "./indicator_chart.js";
import { createAngularView } from "./angular_view.js";
import { createIndicatorPicker } from "./indicator_picker.js";
import { chartColors, chartOptions, chartPriceDecimals, fullscreenButton } from "../chart_frame.js";

// Atalho de TF (§11.11): o que se digita com o gráfico em foco, seguido de Enter.
import { periods, seriesQuery, sourceLinks } from "../periods.js";

const TF_KEYS = { D: "D1", W: "W1", M: "MN1", MN: "MN1" };
const CHART_TYPES = [["velas", "Velas"], ["barras", "Barras"], ["linha", "Linha"]];

export function render(main, { store }) {
  const incoming = routeParams();
  const exactBase = incoming.get("source") === "base";
  const returnToData = exactBase && incoming.get("retorno") === "dados";
  let revealIncoming = exactBase;
  const chartBox = h("div", { class: "chart-box", role: "region", "aria-label": "Gráfico de preço e indicadores" });
  const meta = h("p", { class: "chart-meta", role: "status" });
  const symbol = h("select", { "aria-label": "Ativo" });
  const timeframe = h("select", { "aria-label": "Timeframe" });
  const count = h("input", { type: "number", min: "10", max: "5000", required: true, value: localStorage.getItem("mt5p.count") || "1000", "aria-label": "Quantidade de candles", style: "width:90px" });
  const source = h("select", { "aria-label": "Origem das barras" }, h("option", { value: "auto" }, "Origem: automática"), h("option", { value: "terminal" }, "Terminal"), h("option", { value: "base" }, "Base"));
  const from = h("input", { type: "date", "aria-label": "De no gráfico" });
  const to = h("input", { type: "date", "aria-label": "Até no gráfico" });
  const dates = periods(from, to, "Período do gráfico", () => draw(), { query: incoming });
  const chartSource = () => ({ symbol: symbol.value, timeframe: timeframe.value, period: dates.body() });
  const datesBox = h("details", { hidden: true },
    h("summary", {}, "Período da base · últimas barras até o limite do gráfico"),
    h("div", { class: "toolbar wrap" }, dates.controls, from, to, dates.hint,
      h("button", { onclick: () => {
        location.hash = "#/backtests?" + seriesQuery({ symbol: symbol.value, timeframe: timeframe.value }, dates.body());
      } }, "Backtest no período")), sourceLinks(chartSource, "operar"));
  const indicatorList = h("div", { class: "ind-list operate-indicator-list", "aria-label": "Indicadores por escala" });
  const positionsBox = h("div");
  const ordersBox = h("div");
  const load = h("button", { class: "primary", disabled: true, onclick: () => draw(selected) }, "Carregar");
  const auto = h("input", { type: "checkbox", disabled: true, checked: localStorage.getItem("mt5p.indicatorsAuto") !== "false" });
  const all = h("input", { type: "checkbox", disabled: true });
  const grouped = h("input", { type: "checkbox", checked: localStorage.getItem("mt5p.indicatorsGrouped") !== "false" });
  const selection = h("p", { class: "hint muted operate-selection" });
  const volumeNote = h("p", { class: "hint muted operate-volume-note", hidden: true, role: "status" });
  const angularReadout = h("div", { class: "chart-meta angular-readout", hidden: true });
  const pilot = h("button", { type: "button", hidden: true, onclick: () => {
    source.value = "base";
    localStorage.setItem("mt5p.source", source.value);
    for (const ind of plottable) if (ind.angular_output) selected.add(ind.id);
    draw(selected);
  } }, "Angulação na base");
  const indicatorStates = h("ul", { class: "operate-indicator-states" });
  const stateDetails = h("details", { hidden: true }, h("summary", {}, "Estado dos indicadores"), indicatorStates);
  const chartType = h("select", { "aria-label": "Tipo de gráfico" }, CHART_TYPES.map(([v, l]) => h("option", { value: v }, l)));
  chartType.value = localStorage.getItem("mt5p.chartType") || "velas";
  const capture = h("button", { onclick: () => screenshot(), disabled: true }, "Captura (PNG)");
  const fullscreen = fullscreenButton({ onChange: () => endRuler(),
    onError: (message) => { meta.textContent = message; } });
  const paneJump = h("select");
  const jumpControl = h("label", { class: "operate-pane-jump", hidden: true }, "Ir para painel", paneJump);
  const angularView = createAngularView({ redraw: redrawCurrent,
    step: (direction) => indicatorChart?.stepEvent(direction), resetEvent: () => indicatorChart?.clearEvent(),
    updateMarkers: () => indicatorChart?.updateMarkers() });
  const fullHistory = h("button", { hidden: true, onclick: () => draw(applied, true) });
  const chartHeader = h("div", {}, h("div", { class: "toolbar operate-chart-header" },
    symbol, timeframe, count, source, chartType, capture, fullscreen.element, jumpControl), angularView.element);
  chartBox.title = "No gráfico: digite o TF + Enter (5, 15, 60, D…). Botão do meio mede. Esc sai.";
  const chartScroll = h("div", { class: "operate-chart-scroll", tabindex: 0, "aria-label": "Área rolável dos painéis do gráfico" }, chartBox);
  const chartFrame = h("section", { class: "operate-chart-frame", "aria-label": "Gráfico de Operar", tabindex: -1 },
    h("div", { class: "operate-chart-top" },
      h("div", { class: "toolbar" }, h("h2", {}, "Gráfico de consulta"),
        returnToData && h("button", { type: "button", onclick: () => {
          const query = source.value === "base" ? seriesQuery(chartSource(), dates.body()) : new URLSearchParams();
          query.set("retorno", "grafico");
          location.hash = "#/dados?" + query;
        } }, "Voltar à lista de Dados")),
      chartHeader, datesBox, h("div", { class: "operate-chart-context" }, meta, fullHistory)),
    chartScroll, angularReadout);
  fullscreen.attach(chartFrame);
  const historyBox = h("div");
  const simulation = simulationDetails(true);
  const desk = marketDesk(chartBox, () => candles, e => at(e), (data, first) => {
    const replay = data.quote.source === "base";
    if (first) {
      // O estudo original pode conter pontos futuros em relação ao cursor do replay.
      indicatorChart.reset();
      clear(indicatorStates);
      stateDetails.hidden = true;
      angularReadout.hidden = true;
      bars = data.history;
      decimals = chartPriceDecimals(bars);
      updatePrice();
      chart.timeScale().fitContent();
    } else {
      const bar = data.quote.bar;
      if (bar.time === bars.at(-1)?.time) bars[bars.length - 1] = bar;
      else if (bar.time > bars.at(-1)?.time) bars.push(bar);
      else throw new Error("A série mudou. Reabra o gráfico.");
      candles.update(chartType.value === "linha" ? { time: bar.time, value: bar.close } : bar);
    }
    meta.textContent = `${data.quote.symbol} · ${data.quote.timeframe} · ${replay ? "Reprodução da base" : "Mercado observado"} · SIM · indicadores suspensos durante o ensaio`;
  }, () => draw());

  clear(main, viewHeader("Operar", "Consulte o gráfico da base ou do terminal. O replay e os cenários SIM são separados; nenhuma ordem é enviada ao MT5."),
    h("div", { class: "chart-layout" },
      chartFrame,
      h("div", { class: "grid" },
        desk.panel,
        card("Indicadores",
          h("div", { class: "toolbar operate-indicator-controls" }, load, h("label", {}, auto, "Carregar automaticamente")),
          h("div", { class: "operate-indicator-controls" },
            h("label", {}, all, "Carregar todos"), h("label", {}, grouped, "Plotar agrupado")),
          pilot, selection, volumeNote, indicatorList, stateDetails),
        soonCard("Boleta do terminal", "Comprar, vender, zerar e pendentes dependem do executor MQL5 sobre a Safety. Execução nativa bloqueada nesta prévia.", "F6"))),
    h("section", { class: "operate-scenarios", "aria-label": "Cenários isolados e reprodução" },
      h("h2", {}, "Cenários e reprodução"),
      h("p", { class: "hint" }, "Escolha um cenário isolado ou uma reprodução específica. Os respectivos históricos permanecem independentes."),
      simulation.element, ultraReplay(), harmonicReplay()),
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
  let indicatorChart = null;
  let catalog = null;
  let plottable = [];
  const indicatorPicker = createIndicatorPicker(indicatorList, { idPrefix: "operate-indicators", selectIndicators });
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

  function candleColors(c) {
    return { upColor: c.up, downColor: c.down, borderUpColor: c.up, borderDownColor: c.down, wickUpColor: c.up, wickDownColor: c.down };
  }

  // Uma instância do gráfico por tela: consultas novas só trocam os dados e as séries de estudo.
  let bars = [];
  let decimals = 2;
  function makeMain() {
    const L = window.LightweightCharts;
    const c = chartColors();
    const previous = candles;
    const mode = chartType.value || "velas";
    const type = { linha: L.LineSeries, barras: L.BarSeries, velas: L.CandlestickSeries }[mode];
    const options = mode === "linha" ? { color: c.ink, lineWidth: 1.5 } : { ...candleColors(c), thinBars: false };
    candles = chart.addSeries(type, { ...options, priceScaleId: "right" }, previous?.getPane().paneIndex() ?? 0);
    indicatorChart?.setPriceSeries(candles);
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
    const c = chartColors();
    chart = window.LightweightCharts.createChart(chartBox, { autoSize: true, crosshair: { mode: 0 }, ...chartOptions(c) });
    makeMain();
    indicatorChart = createIndicatorChart({ chart, chartBox, chartScroll, paneJump, jumpControl, angularReadout, angularView, onLayout: endRuler });
    indicatorChart.setPriceSeries(candles);
  }

  function showMessage(text) {
    chartMsg.hidden = !text;
    clear(chartMsg);
    if (!text) return;
    const review = h("a", { href: "#/dados" }, "Conferir séries em Dados");
    chartMsg.append(h("div", { class: "grid" },
      h("p", { role: "status" }, text), review,
      source.value !== "base" && h("a", { href: connectionPath }, "Conferir terminal"),
      symbol.value && h("button", { onclick: () => draw() }, "Tentar carregar outra vez")));
  }

  function selectionStatus() {
    all.checked = plottable.length > 0 && selected.size === plottable.length;
    all.indeterminate = selected.size > 0 && !all.checked;
    indicatorPicker.update(selected);
    const real = loaded?.indicators.find(({ id }) => id === "volume.real");
    const note = real ? realVolumeStatus(real) : "";
    volumeNote.textContent = note;
    volumeNote.hidden = !note;
    const available = loaded?.indicators.filter((ind) => ind.points.length && !(ind === real && note)).length || 0;
    const shown = indicatorChart?.visibleCount() ?? 0;
    const missing = (loaded?.indicators.length || 0) - available;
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

  async function draw(indicators = auto.checked ? selected : applied, full = false) {
    clearTimeout(autoTimer);
    autoTimer = 0;
    if (!symbol.value || !count.reportValidity()) { meta.textContent = priceMeta; return; }
    desk.reset();
    fullHistory.hidden = true;
    applied = new Set(plottable.filter(({ id }) => indicators.has(id)).map(({ id }) => id));
    selectionStatus();
    localStorage.setItem("mt5p.symbol", symbol.value); localStorage.setItem("mt5p.tf", timeframe.value); localStorage.setItem("mt5p.count", count.value);
    localStorage.setItem("mt5p.indicators", JSON.stringify([...applied]));
    dates.useSource((catalog.coverage || []).filter(r => r.symbol === symbol.value && r.timeframe === timeframe.value),
      symbol.value, timeframe.value);
    if (exactBase) {
      localStorage.setItem("mt5p.source", source.value);
      const query = seriesQuery(chartSource(), dates.body());
      query.set("source", "base");
      if (returnToData) query.set("retorno", "dados");
      const url = source.value === "base" ? "#/operar?" + query : "#/operar";
      history.replaceState(history.state, "", url);
    }
    const mine = ++request;
    if (inFlight) inFlight.abort();
    inFlight = new AbortController();
    meta.textContent = "Carregando…";
    try {
      datesBox.hidden = source.value !== "base";
      const period = datesBox.hidden ? {} : dates.body();
      const context = JSON.stringify([symbol.value, timeframe.value, count.value, source.value, period]);
      // Mil barras mensais podem exigir décadas de sincronização no MT5.
      // A mesa abre sua janela operacional antes da consulta longa, sempre na mesma origem.
      const quick = !full && !applied.size && ["W1", "MN1"].includes(timeframe.value) &&
        Number(count.value) > 180 && (source.value === "terminal" || (source.value === "auto" && catalog.symbols_source === "terminal"));
      const params = new URLSearchParams({ symbol: symbol.value, timeframe: timeframe.value,
        count: quick ? 180 : count.value, source: quick || full ? "terminal" : source.value, indicators: [...applied].join(",") });
      for (const k of ["date_from", "date_to"]) if (period[k]) params.set(k, period[k]);
      const data = await api(`/api/chart/bars?${params}`, { signal: inFlight.signal });
      if (mine !== request) return;                       // chegou depois de uma seleção nova
      ensureChart();
      showMessage("");
      const range = loadedContext === context && loaded?.source === data.source ? chart.timeScale().getVisibleLogicalRange() : null;
      // Casas decimais só para exibir o preço como veio (nenhum valor é recalculado).
      decimals = chartPriceDecimals(data.bars);
      if (loadedContext !== context) indicatorChart.clearEvent();
      bars = data.bars;
      endRuler();
      updatePrice();
      indicatorChart.draw(data.indicators, bars, grouped.checked, decimals, styleOrder);
      if (range) chart.timeScale().setVisibleLogicalRange(range);
      else { chart.timeScale().fitContent(); chartScroll.scrollTop = 0; }
      loaded = data;
      desk.bind(data);
      loadedContext = context;
      capture.disabled = !bars.length;
      selectionStatus();
      const notes = data.indicators.map((ind) => {
        const states = Object.entries(ind.states).map(([k, v]) => `${k} ${v}`).join(", ");
        return `${ind.label} (v${ind.algorithm_version || "?"}: ${states}${ind.reason ? ` · ${ind.reason}` : ""}${ind.dropped_by_shift ? `; ${ind.dropped_by_shift} valor(es) além da última barra não desenhado(s)` : ""})`;
      });
      clear(indicatorStates, notes.map((note) => h("li", {}, note)));
      stateDetails.hidden = notes.length === 0;
      const originLabel = data.source === "base" ? "Base local" : data.source === "terminal" ? "Terminal" : data.source;
      const actualRequested = Number(quick ? 180 : count.value);
      meta.textContent = priceMeta = `${data.symbol} · ${data.timeframe} · ${originLabel} · ${fmt.int(data.bars.length)} de ${fmt.int(actualRequested)} barras · relógio do eixo: ${data.clock} · última barra: ${fmt.serverTime(data.bars.at(-1)?.time, true)}`;
      if (period.date_from || period.date_to) meta.textContent = priceMeta += " · personalizado " + from.value + " a " + to.value;
      if (revealIncoming) {
        revealIncoming = false;
        chartFrame.focus({ preventScroll: true });
        chartFrame.scrollIntoView({ block: "nearest", behavior: "instant" });
        window.scrollTo({ top: 0, behavior: "instant" });
      }
      if (quick) {
        meta.textContent = priceMeta += " · janela SIM parcial";
        fullHistory.textContent = "Solicitar " + count.value + " barras ao MT5 · pode sincronizar histórico";
        fullHistory.hidden = false;
      }
      chartBox.dataset.request = String(mine);
      chartBox.dataset.loaded = `${data.symbol}|${data.timeframe}`;
    } catch (error) {
      if (mine !== request || error.name === "AbortError") return;
      if (chart) { bars = []; candles.setData([]); indicatorChart.reset(); }
      loaded = null;
      capture.disabled = true;
      stateDetails.hidden = true;
      chartBox.style.removeProperty("--operate-chart-height");
      chartBox.style.removeProperty("--operate-full-height");
      selectionStatus();
      delete chartBox.dataset.loaded;
      meta.textContent = priceMeta = "";
      showMessage(`${symbol.value} · ${timeframe.value} · ${source.value === "base" ? "Base local" : source.value === "terminal" ? "Terminal" : "Origem automática"}. ${error.message}`);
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
  function redrawCurrent() {
    if (!loaded || desk.panel.open) return;
    const range = chart.timeScale().getVisibleLogicalRange();
    endRuler();
    indicatorChart.draw(loaded.indicators, bars, grouped.checked, decimals, styleOrder);
    selectionStatus();
    if (range) chart.timeScale().setVisibleLogicalRange(range);
  }
  grouped.addEventListener("change", () => {
    localStorage.setItem("mt5p.indicatorsGrouped", String(grouped.checked));
    redrawCurrent();
    chartScroll.scrollTop = 0;
  });
  chartType.addEventListener("change", () => { localStorage.setItem("mt5p.chartType", chartType.value); if (chart) { if (desk.panel.open) desk.panel.open = false; makeMain(); } });
  count.addEventListener("change", () => draw());

  // --- captura ---------------------------------------------------------------------------------------------
  function screenshot() {
    if (!loaded || !bars.length) return;
    const image = chart.takeScreenshot(true);
    const ctx = image.getContext("2d");
    const origin = chartBox.getBoundingClientRect();
    const surface = cssVar("surface"), ink = cssVar("ink");
    ctx.save();
    ctx.scale(image.width / chartBox.clientWidth, image.height / chartBox.clientHeight);
    indicatorChart.captureLinks(ctx);
    ctx.textBaseline = "middle";
    for (const label of chartBox.querySelectorAll(".operate-pane-legend-individual, .operate-pane-title, .operate-legend-item")) {
      const { left, top, width, height } = label.getBoundingClientRect();
      const x = left - origin.left - chartBox.clientLeft, y = top - origin.top - chartBox.clientTop;
      const header = label.classList.contains("operate-pane-legend-individual");
      ctx.fillStyle = header ? getComputedStyle(label).backgroundColor : surface;
      ctx.fillRect(x, y, width, height);
      if (header) continue;
      const style = getComputedStyle(label);
      ctx.font = `${style.fontWeight} ${style.fontSize} ${style.fontFamily}`;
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
    if (e.target.closest("a, button, input, select, textarea")) return;
    if (e.ctrlKey || e.altKey || e.metaKey || e.target.closest(".operate-legend-item, .chart-primary")) return;
    if (e.key === "Escape") { typed = ""; keyHint.hidden = true; endRuler(); return; }
    if (e.key === "Enter" && typed) {
      const minutes = Number(typed);
      const tf = TF_KEYS[typed] || (/^\d+$/.test(typed)
        ? (minutes >= 60 && minutes % 60 === 0 ? "H" + minutes / 60 : "M" + minutes)
        : typed);
      const ok = tf && [...timeframe.options].some((o) => o.value === tf);
      keyHint.textContent = ok ? `TF ${tf}` : `TF "${typed}" não existe aqui`;
      typed = "";
      if (ok) { timeframe.value = tf; timeframe.dispatchEvent(new Event("change")); }
      setTimeout(() => { if (!typed) keyHint.hidden = true; }, 1200);
      e.preventDefault();
      return;
    }
    if (/^[0-9]$/.test(e.key) || /^[dwmnhDWMNH]$/.test(e.key)) {
      typed = (typed + e.key.toUpperCase()).slice(-4);
      keyHint.textContent = `TF: ${typed}_`;
      keyHint.hidden = false;
      e.preventDefault();
    }
  });
  const at = (e) => {
    const pane = candles?.getPane().getHTMLElement()?.cells[1]?.getBoundingClientRect();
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
        h("p", { class: "hint" }, `Conta ${d.account.login_text ?? d.account.login} (${d.account.server}) · dia do servidor ${fmt.serverTime(d.day_start).slice(0, 10)} · ${t.operations} operação(ões): ${t.closed} fechada(s), ${t.open} aberta(s) · resultado líquido das fechadas ${fmt.signed(t.net)}`),
        d.clock_note ? h("p", { class: "notice" }, d.clock_note) : null,
        table([
          { label: "Posição", num: true, value: (o) => String(o.position_id_text ?? o.position_id) }, { label: "Ativo", value: (o) => o.symbol },
          { label: "Lado", value: (o) => o.side || "—" }, { label: "Volume", num: true, value: (o) => fmt.num(o.volume) },
          { label: "Entrada", value: (o) => `${time(o.entry_time)} · ${fmt.num(o.entry_price, decimals)}` },
          { label: "Saída", value: (o) => (o.exit_time ? `${time(o.exit_time)} · ${fmt.num(o.exit_price, decimals)}` : "—") },
          { label: "Líquido", num: true, value: (o) => (o.net === null ? "—" : fmt.signed(o.net)), cls: (o) => (o.net === null ? "" : fmt.signClass(o.net)) },
          { label: "Estado", value: (o) => o.status, cls: (o) => (o.status === "incompleta" ? "warn" : "") },
          { label: "Magic", num: true, value: (o) => (o.magic ? String(o.magic_text ?? o.magic) : "0 · manual") }],
          d.operations, { empty: "Nenhuma operação hoje nos fatos gravados.", maxHeight: "320px" }));
    } catch (e) { clear(historyBox, errorBox(e)); }
  }
  loadHistory();

  const fromBase = exactBase || localStorage.getItem("mt5p.source") === "base";
  api("/api/chart/catalog" + (fromBase ? "?fresh=true" : "")).then((data) => {
    if (disposed) return;
    catalog = data;
    const knownPlot = data.indicators.filter((ind) => ind.plot);
    plottable = knownPlot;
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
    // Uma série solicitada explicitamente nunca cai no primeiro período se a origem ficar indisponível.
    if (exactBase) {
      const target = incoming.get("symbol");
      if (!target?.trim() || target.length > 64 || !data.timeframes.some(tf => tf.name === incoming.get("tf"))) {
        showMessage("Série inválida. Abra Dados e confira o ativo e o período da base local.");
        return;
      }
      names.add(target);
    }
    clear(symbol, names.size ? [...names].map((name) => h("option", { value: name }, name)) : h("option", { value: "" }, "Sem ativos na base nem no terminal"));
    clear(timeframe, data.timeframes.map((tf) => h("option", { value: tf.name }, `${tf.name} · ${tf.label}`)));
    const savedSymbol = exactBase ? incoming.get("symbol") : localStorage.getItem("mt5p.symbol");
    if (names.has(savedSymbol)) symbol.value = savedSymbol;
    timeframe.value = exactBase ? incoming.get("tf") : localStorage.getItem("mt5p.tf") || "M5";
    const savedSource = exactBase ? "base" : localStorage.getItem("mt5p.source");
    if (["auto", "terminal", "base"].includes(savedSource)) source.value = savedSource;
    source.addEventListener("change", () => { localStorage.setItem("mt5p.source", source.value); draw(); });
    // Sem terminal, só existem as séries da base: escolhe um timeframe gravado para o ativo.
    const fitBase = () => {
      if (data.symbols_source !== "base") return;
      const tfs = data.base_series.filter((x) => x.symbol === symbol.value).map((x) => x.timeframe);
      if (tfs.length && !tfs.includes(timeframe.value)) timeframe.value = tfs[0];
    };
    const updateIndicatorContext = () => {
      const hasBase = data.base_series.some((row) => row.symbol === symbol.value && row.timeframe === timeframe.value);
      const forContext = (ind) => !ind.pilot || (hasBase && ind.pilot.symbol === symbol.value && ind.pilot.timeframe === timeframe.value);
      plottable = knownPlot.filter(forContext);
      pilot.hidden = !plottable.some((ind) => ind.angular_output);
      all.disabled = !plottable.length;
      indicatorPicker.render(catalog.indicators.filter(forContext));
      selectionStatus();
    };
    symbol.addEventListener("change", () => { fitBase(); updateIndicatorContext(); draw(); });
    timeframe.addEventListener("change", () => { updateIndicatorContext(); draw(); });
    if (!exactBase) fitBase();
    symbol.title = `Lista vinda de: ${data.symbols_source}`;
    updateIndicatorContext();
    auto.disabled = !symbol.value || !plottable.length;
    all.disabled = auto.disabled;
    load.disabled = auto.checked || auto.disabled;
    selectionStatus();
    if (symbol.value) draw(selected);
    else showMessage("Sem ativos: conecte o terminal ou extraia dados no MT5 Extração.");
  }).catch((error) => { if (!disposed) main.prepend(errorBox(error)); });

  const onTheme = () => {
    if (!chart) return;
    const c = chartColors();
    chart.applyOptions(chartOptions(c));
    candles.applyOptions(chartType.value === "linha" ? { color: c.ink } : candleColors(c));
    indicatorChart.theme();
  };
  document.addEventListener("mt5p:theme", onTheme);
  const offPositions = showAccountExposure(store, "positions", positionsBox, positionColumns, "Nenhuma posição aberta.");
  const offOrders = showAccountExposure(store, "orders", ordersBox, orderColumns, "Nenhuma ordem pendente.");
  return () => {
    desk.reset();
    simulation.dispose();
    disposed = true;
    request++;
    inFlight?.abort();
    clearTimeout(autoTimer);
    indicatorChart?.dispose();
    document.removeEventListener("mt5p:theme", onTheme);
    fullscreen.dispose();
    offPositions();
    offOrders();
    chart?.remove();
  };
}
