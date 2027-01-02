import { connectionPath, params as routeParams } from "../destination.js";
import { ultraReplay } from "./ultra_replay.js";
import { harmonicReplay } from "./harmonic.js";
import { marketDesk } from "./market_desk.js";
import { marketFlow } from "./market_flow.js";
import { candleInspector, detachablePrice, instrumentSearch, olderBars, resizeDesk } from "./market_layout.js";
import { dimensions, applyDimensions, savedDesks } from "./market_profiles.js";
import { chartMarket, stepDigits } from "./chart_market.js";
import { chartDrawings } from "./chart_drawings.js";
import { simulationDetails } from "./simulation.js";
// Operar (§11.4) em leitura: gráfico com indicadores do registro Python (INV-9), tipo de gráfico, captura PNG,
// atalhos de TF (dígitos + Enter, §11.11), régua no botão do meio, posições e ordens ao vivo e o histórico do dia
// (fatos gravados da conta). Boleta SIM local. Envio ao MT5 depende do executor MQL5 sobre a Safety (F6).
import { api, card, clear, cssVar, errorBox, fmt, h, soonCard, table, viewHeader } from "../core.js";
import { orderColumns, positionColumns, showAccountExposure } from "./overview.js";
import { indicatorPane, realVolumeStatus } from "./operate_visual.js";
import { createIndicatorChart, legendText } from "./indicator_chart.js";
import { createAngularView } from "./angular_view.js";
import { createIndicatorPicker, indicatorAppearance } from "./indicator_picker.js";
import { chartColors, chartOptions, chartPriceDecimals, fullscreenButton } from "../chart_frame.js";

// Atalho de TF (§11.11): o que se digita com o gráfico em foco, seguido de Enter.
import { periods, seriesQuery, sourceLinks } from "../periods.js";

const TF_KEYS = { D: "D1", W: "W1", M: "MN1", MN: "MN1" };
const CHART_TYPES = [["velas", "Velas"], ["barras", "Barras"], ["linha", "Linha"]];

export function render(main, { store }) {
  const incoming = routeParams();
  const training = incoming.get("treino") === "b3";
  const exactBase = !training && incoming.get("source") === "base";
  // Os controles do treino jamais substituem o último ativo ou os estudos da mesa de mercado.
  const prefs = training ? {
    getItem: key => sessionStorage.getItem("treino." + key),
    setItem: (key, value) => sessionStorage.setItem("treino." + key, value),
  } : localStorage;
  const returnToData = exactBase && incoming.get("retorno") === "dados";
  let revealIncoming = exactBase;
  const chartBox = h("div", { class: "chart-box", role: "region", "aria-label": "Gráfico de preço e indicadores" });
  const meta = h("p", { class: "chart-meta", role: "status" });
  const symbol = h("select", { "aria-label": "Ativo" });
  const round = h("select", { "aria-label": "Rodada do treino",
    title: "Repita a mesma sequência de preços em outro diário. A rodada anterior fica salva." });
  const instrument = () => training && Number(round.value) > 1 ? symbol.value + ".R" + round.value : symbol.value;
  const search = instrumentSearch(symbol);
  const profiles = savedDesks(snapshotLayout, applyLayout);
  const timeframe = h("select", { "aria-label": "Timeframe" });
  const count = h("input", { type: "number", min: "10", max: "5000", required: true, value: prefs.getItem("mt5p.count") || "1000", "aria-label": "Quantidade de candles", style: "width:90px" });
  const source = h("select", { "aria-label": "Origem das barras" }, h("option", { value: "auto" }, "Origem: automática"), h("option", { value: "terminal" }, "Terminal"), h("option", { value: "base" }, "Base"));
  if (training) {
    clear(source, h("option", { value: "treino" }, "Treino B3"));
    timeframe.disabled = count.disabled = source.disabled = true;
    count.hidden = source.hidden = true;
    profiles.button.hidden = search.button.hidden = true;
    count.title = "Barras iniciais do cenário";
    symbol.setAttribute("aria-description", "Escolha o contrato e o cenário de treino. Cada opção tem seu próprio diário.");
  }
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
  const appearance = indicatorAppearance(prefs, () => indicatorChart?.restyle(), training);
  const indicatorList = h("div", { class: "ind-list operate-indicator-list", "aria-label": "Indicadores por escala" });
  const positionsBox = h("div");
  const ordersBox = h("div");
  const load = h("button", { class: "primary", disabled: true, onclick: () => applySelection() }, "Carregar");
  const auto = h("input", { type: "checkbox", disabled: true, checked: prefs.getItem("mt5p.indicatorsAuto") !== "false" });
  const all = h("input", { type: "checkbox", disabled: true });
  const grouped = h("input", { type: "checkbox", checked: prefs.getItem("mt5p.indicatorsGrouped") !== "false" });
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
  chartType.value = prefs.getItem("mt5p.chartType") || "velas";
  const capture = h("button", { onclick: () => screenshot(), disabled: true }, "Captura (PNG)");
  const fullscreen = fullscreenButton({ onChange: () => endRuler(),
    onError: (message) => { meta.textContent = message; } });
  const paneJump = h("select");
  const jumpControl = h("label", { class: "operate-pane-jump", hidden: true }, "Ir para painel", paneJump);
  const angularView = createAngularView({ redraw: redrawCurrent,
    step: (direction) => indicatorChart?.stepEvent(direction), resetEvent: () => indicatorChart?.clearEvent(),
    updateMarkers: () => indicatorChart?.updateMarkers() });
  const fullHistory = h("button", { hidden: true, onclick: () => draw(applied, true) });
  const deskButton = h("button", { type: "button", class: "trade-open", disabled: true,
    "aria-expanded": "false", onclick: () => {
      auxiliary?.dock();
      desk.panel.open = !desk.panel.open;
      if (desk.panel.open) focusDesk();
    } }, "Mesa SIM");
  const expand = h("button", { type: "button", class: "trade-expand", "aria-pressed": "false",
    onclick: () => {
      const active = layout.classList.toggle("trade-expanded");
      expand.textContent = active ? "Restaurar painéis" : "Ampliar mesa";
      expand.setAttribute("aria-pressed", String(active));
      layout.scrollIntoView({ block: "start" });
    } }, "Ampliar mesa");
  const drawings = chartDrawings(chartBox, e => at(e), () => bars, () => decimals);
  const zoom = h("select", { "aria-label": "Enquadrar gráfico", disabled: true, title: "End volta ao preço. Home mostra a série." },
    h("option", { value: "", disabled: true, selected: true }, "Zoom"),
    h("option", { value: "last" }, "Último preço"),
    ...[60, 120, 240].map(n => h("option", { value: n }, "Últimas " + n)),
    h("option", { value: "all" }, "Série inteira"));
  zoom.onchange = () => {
    if (zoom.value === "earlier") historyReader?.read();
    else { historyReader?.gesture(); fit(zoom.value); }
    zoom.value = "";
  };
  const chartHeader = h("div", {}, h("div", { class: "toolbar operate-chart-header" },
    symbol, training && round, search.button, timeframe, count, source, chartType, zoom, drawings.toggle, profiles.button, capture, fullscreen.element, jumpControl),
    drawings.toolbar, angularView.element);
  chartBox.title = "Digite o TF + Enter (5, 15, 60, D…). End volta ao preço. Home enquadra a série. Botão do meio mede. Esc sai.";
  if (training) chartBox.title = "Treino M1 · End volta ao preço. Home enquadra a série. Botão do meio mede. Esc sai.";
  const chartScroll = h("div", { class: "operate-chart-scroll", tabindex: 0, "aria-label": "Área rolável dos painéis do gráfico" }, chartBox);
  const market = chartMarket();
  const flow = marketFlow({
    market, direct: incoming.get("destino") === "mesa" && !training,
    options: () => catalog.symbols.map(s => s.name),
    periods: () => catalog.timeframes.map(t => t.name),
    simOpen: () => desk.panel.open,
    change(name, tf) {
      if (training) return;
      symbol.value = name;
      if (tf) timeframe.value = tf;
      source.value = "terminal";
      localStorage.setItem("mt5p.source", source.value);
      symbol.dispatchEvent(new Event("change"));
    },
    onPrice(q, reason) {
      if (q && stepDigits(q.step) > decimals) {
        decimals = stepDigits(q.step);
        formatPrice();
      }
      market.update(q);
      if (desk.panel.open) { desk.onPrice(q, reason); return; }
      if (!q) {
        historyReader?.interrupt();
        readingStudies?.abort();
        if (consultation) consultation.requested = consultation.confirmed;
        return;
      }
      if (!loaded || !bars.length || q.bar.time < bars.at(-1).time) return;
      if (applied.size && !consultation) return; // investigação de angulação
      advance(q.bar);
      if (consultation && q.bar.time !== consultation.requested) refreshConsultation(q);
    },
  });
  const chartFrame = h("section", { class: "operate-chart-frame", "aria-label": "Gráfico de Operar", tabindex: -1 },
    h("div", { class: "operate-chart-top" },
      h("div", { class: "toolbar trade-title" }, h("h2", {}, "Gráfico de consulta"),
        training && h("strong", { class: "trade-training" }, "B3 · preços fictícios"),
        h("a", { href: training ? "#/operar?destino=mesa" : "#/operar?destino=mesa&treino=b3",
          title: training ? "Voltar à mesa de consulta" : "Praticar com WIN e WDO fictícios, em diários locais" },
          training ? "Sair do treino" : "Treino B3"),
        expand, deskButton,
        returnToData && h("button", { type: "button", onclick: () => {
          const query = source.value === "base" ? seriesQuery(chartSource(), dates.body()) : new URLSearchParams();
          query.set("retorno", "grafico");
          location.hash = "#/dados?" + query;
        } }, "Voltar à lista de Dados")),
      chartHeader, datesBox, h("div", { class: "operate-chart-context" }, meta, fullHistory, flow.archived), flow.ribbon),
    chartScroll, angularReadout, flow.dock);
  fullscreen.attach(chartFrame);
  const historyBox = h("div");
  const simulation = training ? null : simulationDetails(true);
  const desk = marketDesk(chartBox, () => candles, e => at(e), (data, first) => {
    if (first) {
      const replay = data.quote.source !== "terminal";
      readingStudies?.abort();
      // O estudo original pode conter pontos futuros em relação ao cursor do replay.
      indicatorChart.reset();
      clear(indicatorStates);
      stateDetails.hidden = true;
      angularReadout.hidden = true;
      bars = data.history;
      if (replay) drawings.bind(data.quote, true);
      decimals = Math.max(chartPriceDecimals(bars), stepDigits(data.quote.step));
      updatePrice();
      fit("120");
      deskSeries = { symbol: data.quote.symbol, timeframe: data.quote.timeframe, book: data.book, source: data.quote.source };
      deskIndicators = [];
      pilot.disabled = true;
    } else advance(data.history?.at(-1) ?? data.quote.bar);
    if (deskSeries && deskSeries.cursor !== data.quote.bar.time) {
      deskSeries.cursor = data.quote.bar.time;
      refreshStudies();
    }
  }, () => draw(undefined, false, undefined, false), flow);
  const historyReader = training ? null : olderBars({ box: chartBox, zoom, ticket: desk.panel,
    latest: flow.latest, apply: acceptEarlier });
  const auxiliary = training ? null : detachablePrice({ frame: chartFrame, scroll: chartScroll,
    chart: chartBox, toolbar: fullscreen.element, meta, ribbon: flow.ribbon, ticket: desk.panel });
  fullscreen.element.addEventListener("click", () => auxiliary?.dock(), { capture: true });
  desk.panel.addEventListener("toggle", () => {
    if (desk.panel.open) historyReader?.reset();
    deskButton.setAttribute("aria-expanded", String(desk.panel.open));
    deskButton.textContent = desk.panel.open ? "Sair da mesa SIM" : "Mesa SIM";
  });
  function advance(bar) {
    const prior = bars.at(-1);
    const same = bar.time === prior?.time;
    if (same) bars[bars.length - 1] = bar;
    else if (bar.time > bars.at(-1)?.time) bars.push(bar);
    else throw new Error("A série mudou. Reabra o gráfico.");
    // Um tick pode alterar apenas ask, carimbo ou contagem. Não mandar
    // repintar todos os painéis por uma vela de preço idêntica.
    const line = chartType.value === "linha";
    const ohlc = !same || bar.open !== prior.open || bar.high !== prior.high ||
      bar.low !== prior.low || bar.close !== prior.close;
    if (line ? !same || bar.close !== prior.close : ohlc) {
      candles.update(line ? { time: bar.time, value: bar.close } : bar);
    }
    if (ohlc || bar.volume !== prior.volume) inspector.refresh(bar);
  }

  function fit(selection) {
    if (!chart || !bars.length) return;
    endRuler();
    chartScroll.scrollTop = 0;
    candles.priceScale().applyOptions({ autoScale: true });
    const scale = chart.timeScale();
    if (selection === "all") scale.fitContent();
    else if (selection === "last") scale.scrollToPosition(6, false);
    else scale.setVisibleLogicalRange({ from: Math.max(0, bars.length - Number(selection)) - .5, to: bars.length + 5 });
  }

  let releaseJump;
  function focusDesk() {
    releaseJump?.();
    const summary = desk.panel.querySelector("summary");
    summary.focus({ preventScroll: true });
    if (!shortNav.offsetHeight) {
      desk.panel.scrollIntoView({ block: "nearest" });
      return;
    }
    // A primeira resposta da escada pode mudar a altura acima da boleta.
    // Ancorar só até a próxima interação, sem disputar a rolagem com a pessoa.
    const align = () => desk.panel.scrollIntoView({ block: "start", behavior: "instant" });
    align();
    const events = new AbortController();
    const observer = new ResizeObserver(() => {
      if (!desk.panel.open || !shortNav.offsetHeight || document.activeElement !== summary) {
        releaseJump?.();
        return;
      }
      const gap = desk.panel.getBoundingClientRect().top - shortNav.getBoundingClientRect().bottom;
      if (gap < 0 || gap > 28) align();
    });
    releaseJump = () => {
      observer.disconnect();
      events.abort();
      releaseJump = null;
    };
    // A boleta começa depois da borda e do preenchimento, que podem mudar
    // sem alteração das dimensões internas do gráfico.
    observer.observe(chartFrame, { box: "border-box" });
    summary.addEventListener("blur", releaseJump, { signal: events.signal });
    for (const event of ["wheel", "pointerdown", "keydown", "touchstart"]) {
      document.addEventListener(event, releaseJump, { capture: true, passive: true, signal: events.signal });
    }
  }
  const shortNav = h("nav", { class: "trade-jump", "aria-label": "Ir para uma área da mesa" },
    h("button", { type: "button", onclick: () => {
      auxiliary?.dock();
      chartBox.focus({ preventScroll: true });
      chartFrame.scrollIntoView({ block: "start" });
    } }, "Gráfico"),
    h("button", { type: "button", onclick: () => {
      const target = flow.dock.querySelector('.flow-menu [aria-pressed="true"]') || flow.dock.querySelector("button");
      target?.focus({ preventScroll: true });
      flow.dock.scrollIntoView({ block: "start" });
    } }, "Fluxo"),
    h("button", { type: "button", onclick: focusDesk }, "Boleta"));
  const layout = h("div", { class: "chart-layout trade-layout" },
      shortNav,
      chartFrame,
      h("div", { class: "grid trade-side" },
        desk.panel,
        card("Indicadores",
          h("div", { class: "toolbar operate-indicator-controls" }, load, h("label", {}, auto, "Carregar automaticamente")),
          h("div", { class: "operate-indicator-controls" },
            h("label", {}, all, "Carregar todos"), h("label", {}, grouped, "Plotar agrupado")),
          pilot, selection, volumeNote, appearance.toggle, appearance.panel, indicatorList, stateDetails),
        !training && soonCard("Boleta do terminal", "Comprar, vender, zerar e pendentes dependem do executor MQL5 sobre a Safety. Execução nativa bloqueada nesta prévia.", "F6")));
  const detachSizes = resizeDesk(layout, chartFrame, flow.dock);
  clear(main, viewHeader(training ? "Treino B3" : "Operar", training
    ? "WIN e WDO fictícios. Cada cenário tem diário próprio e avança um fechamento por vez. Nenhuma ordem é enviada ao MT5."
    : "Consulte a base ou o terminal. Entradas e saídas em SIM ficam no diário local. Nenhuma ordem é enviada ao MT5."),
    layout,
    !training && h("section", { class: "operate-scenarios", "aria-label": "Cenários isolados e reprodução" },
      h("h2", {}, "Cenários e reprodução"),
      h("p", { class: "hint" }, "Escolha um cenário isolado ou uma reprodução específica. Os respectivos históricos permanecem independentes."),
      simulation.element, ultraReplay(), harmonicReplay()),
    !training && h("div", { class: "grid two section" }, card("Posições abertas", positionsBox), card("Ordens pendentes", ordersBox)),
    !training && h("section", { class: "card section" }, h("h2", {}, "Histórico do dia"),
      h("p", { class: "hint" }, "Operações com entrada ou saída hoje (dia do servidor), dos fatos da conta já gravados. Para trazer os mais novos, sincronize em ",
        h("a", { href: "#/performance" }, "Performance"), "."),
      h("div", { class: "toolbar" }, h("button", { onclick: () => loadHistory() }, "Atualizar")), historyBox));
  // Atalho de leitura. Iniciar o diário exige a escolha explícita de Mesa SIM.
  if (incoming.get("destino") === "mesa") expand.click();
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
  let catalog = null, updateIndicatorContext;
  let plottable = [];
  const indicatorPicker = createIndicatorPicker(indicatorList, { idPrefix: "operate-indicators", selectIndicators });
  const styleOrder = new Map();
  let request = 0;
  let inFlight = null;
  let autoTimer = 0;
  let disposed = false;
  let loaded = null;
  let loadedContext = "";
  const closedWindows = new Map();
  let priceMeta = "";
  const selected = new Set(JSON.parse(prefs.getItem("mt5p.indicators") || "[]"));
  let applied = new Set();
  let deskSeries, deskIndicators, readingStudies, consultation;
  const chartMsg = h("div", { class: "empty chart-msg", hidden: true });
  chartBox.append(chartMsg);

  function candleColors(c) {
    return { upColor: c.up, downColor: c.down, borderUpColor: c.up, borderDownColor: c.down, wickUpColor: c.up, wickDownColor: c.down };
  }

  // Uma instância do gráfico por tela: consultas novas só trocam os dados e as séries de estudo.
  let bars = [];
  let decimals = 2;
  const inspector = candleInspector(chartBox, () => bars, () => decimals);
  function makeMain() {
    const L = window.LightweightCharts;
    const c = chartColors();
    const previous = candles;
    const mode = chartType.value || "velas";
    const type = { linha: L.LineSeries, barras: L.BarSeries, velas: L.CandlestickSeries }[mode];
    const options = mode === "linha" ? { color: c.ink, lineWidth: 1.5 } : { ...candleColors(c), thinBars: false };
    candles = chart.addSeries(type, { ...options, priceScaleId: "right" }, previous?.getPane().paneIndex() ?? 0);
    drawings.attach(chart, candles);
    market.attach(candles);
    indicatorChart?.setPriceSeries(candles);
    if (previous) chart.removeSeries(previous);
    candles.setSeriesOrder(0);
    updatePrice();
  }
  function formatPrice() {
    candles.applyOptions({ priceFormat: { type: "price", precision: decimals, minMove: 1 / 10 ** decimals } });
  }
  function updatePrice() {
    inspector.hide();
    formatPrice();
    candles.setData(chartType.value === "linha" ? bars.map(({ time, close }) => ({ time, value: close }))
      : bars.map(({ time, open, high, low, close }) => ({ time, open, high, low, close })));
  }
  function ensureChart() {
    if (chart) return;
    const c = chartColors();
    chart = window.LightweightCharts.createChart(chartBox, { autoSize: true, crosshair: { mode: 0 }, ...chartOptions(c) });
    chart.subscribeCrosshairMove(inspector.move);
    if (historyReader) chart.timeScale().subscribeVisibleLogicalRangeChange(historyReader.update);
    makeMain();
    indicatorChart = createIndicatorChart({ chart, chartBox, chartScroll, paneJump, jumpControl, angularReadout, angularView, appearance, onLayout: endRuler });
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
    const items = deskIndicators ?? loaded?.indicators ?? [];
    const real = items.find(({ id }) => id === "volume.real");
    const note = real ? realVolumeStatus(real) : "";
    volumeNote.textContent = note;
    volumeNote.hidden = !note;
    const available = items.filter((ind) => ind.points.length && !(ind === real && note)).length;
    const shown = indicatorChart?.visibleCount() ?? 0;
    const missing = items.length - available;
    const pending = !auto.checked && (selected.size !== applied.size || [...selected].some((id) => !applied.has(id)));
    selection.textContent = `${selected.size} selecionados · ${shown} no gráfico${missing ? ` · ${missing} sem valores` : ""}${pending ? " · use Carregar" : ""}`;
  }

  function describeIndicators(items) {
    const notes = items.map((ind) => {
      const states = Object.entries(ind.states).map(([k, v]) => `${k} ${v}`).join(", ");
      return `${ind.label} (v${ind.algorithm_version || "?"} · ${states}${ind.reason ? ` · ${ind.reason}` : ""}${ind.dropped_by_shift ? ` · ${ind.dropped_by_shift} além da última barra` : ""})`;
    });
    clear(indicatorStates, notes.map((note) => h("li", {}, note)));
    stateDetails.hidden = notes.length === 0;
  }

  function studyTime(cursor) {
    return cursor == null ? "aguardando primeira vela fechada"
      : "indicadores até a vela fechada de " + fmt.serverTime(cursor, true);
  }

  function describeSeries(data, actualRequested, period) {
    const originLabel = training ? "Treino B3 · fictício" : data.source === "base" ? "Base local" : data.source === "terminal" ? "Terminal" : data.source;
    const title = `${data.symbol} · ${data.timeframe} · ${originLabel} · ${fmt.int(data.bars.length)} de ${fmt.int(actualRequested)} barras · relógio do eixo: ${data.clock}`;
    meta.textContent = priceMeta = title + " · última barra: " + fmt.serverTime(data.bars.at(-1)?.time, true);
    if ("closed_through" in data) {
      const cursor = data.bars.at(-1)?.time;
      consultation = { title, count: actualRequested, confirmed: cursor, requested: cursor };
      meta.textContent = priceMeta += " · " + studyTime(data.closed_through);
    } else if (data.source === "terminal" && applied.size) {
      meta.textContent = priceMeta += " · estudos e velas na hora da consulta";
    }
    if (period.date_from || period.date_to) meta.textContent = priceMeta += " · personalizado " + from.value + " a " + to.value;
  }

  function acceptEarlier(data, requested, params) {
    const scale = chart.timeScale();
    const range = scale.getVisibleRange();
    const period = Object.fromEntries([...params].filter(([name]) => ["date_from", "date_to"].includes(name)));
    readingStudies?.abort();
    bars = data.bars;
    loaded = data;
    count.value = requested;
    loadedContext = JSON.stringify([instrument(), timeframe.value, count.value, source.value, period]);
    decimals = Math.max(decimals, chartPriceDecimals(bars));
    updatePrice();
    redrawCurrent();
    if (range) scale.setVisibleRange(range);
    describeIndicators(data.indicators);
    describeSeries(data, requested, period);
    toast("Histórico ampliado · " + fmt.int(bars.length) + " velas em " + data.timeframe);
  }

  async function refreshConsultation(q) {
    const series = consultation;
    if (!series || desk.panel.open || bars.at(-1)?.time !== q.bar.time) return;
    series.requested = q.bar.time;
    readingStudies?.abort();
    const reader = readingStudies = new AbortController();
    const active = () => !disposed && !reader.signal.aborted && !desk.panel.open &&
      consultation === series && bars.at(-1)?.time === q.bar.time;
    const title = series.title + " · última barra: " + fmt.serverTime(q.bar.time, true);
    meta.textContent = title + " · atualizando estudos…";
    try {
      const data = await api("/api/chart/indicators", { method: "POST", signal: reader.signal,
        body: { symbol: q.symbol, source: "terminal", timeframe: q.timeframe, book: q.book,
          cursor: q.bar.time, count: series.count, indicators: [...applied] } });
      if (!active() || data.book !== q.book || data.cursor !== q.bar.time) return;
      // Corrigir inclusive a última vela fechada e lacunas entre leituras.
      // O tick mais recente continua à frente da consulta do histórico.
      const latest = bars.at(-1);
      const range = chart.timeScale().getVisibleLogicalRange();
      bars = loaded.bars = data.history;
      bars[bars.length - 1] = latest;
      loaded.indicators = data.indicators;
      updatePrice();
      redrawCurrent();
      if (range) chart.timeScale().setVisibleLogicalRange(range);
      describeIndicators(data.indicators);
      series.confirmed = q.bar.time;
      meta.textContent = priceMeta = title + " · " + studyTime(data.last_open);
    } catch (error) {
      if (active()) clear(meta, title + " · estudos desatualizados · " + error.message + " ",
        h("button", { type: "button", onclick: () => refreshConsultation(q) }, "Recalcular indicadores"));
    }
  }

  async function refreshStudies() {
    readingStudies?.abort();
    if (!desk.panel.open || !deskSeries) return;
    const reader = readingStudies = new AbortController();
    const active = () => !disposed && !reader.signal.aborted && desk.panel.open;
    const origin = training ? "Treino B3 · fictício" : deskSeries.source === "base" ? "Reprodução da base" : "Mercado observado";
    const title = [deskSeries.symbol, deskSeries.timeframe, origin, "SIM"].join(" · ");
    const ids = plottable.filter(i => applied.has(i.id) && !i.angular_output).map(i => i.id);
    const omitted = ids.length === applied.size ? "" : " · angulação só na consulta";
    meta.textContent = title + (ids.length ? " · atualizando estudos…" : "") + omitted;
    let data;
    if (ids.length) {
      try {
        data = await api("/api/chart/indicators", { method: "POST", signal: reader.signal,
          body: { ...deskSeries, indicators: ids } });
        if (!active() || data.book !== deskSeries.book || data.cursor !== deskSeries.cursor) return;
        meta.textContent = title + " · " + studyTime(data.last_open) +
          " · " + data.count + " barras" + omitted;
      } catch (error) {
        if (!active()) return;
        clear(meta, title + " · " + error.message + " ",
          h("button", { type: "button", onclick: refreshStudies }, "Recalcular indicadores"));
      }
    }
    deskIndicators = data?.indicators ?? [];
    if (data || indicatorChart.visibleCount()) redrawCurrent();
    describeIndicators(deskIndicators);
    selectionStatus();
  }

  function applySelection() {
    clearTimeout(autoTimer);
    autoTimer = 0;
    if (!desk.panel.open) return draw(selected);
    applied = new Set(plottable.filter(({ id }) => selected.has(id)).map(({ id }) => id));
    prefs.setItem("mt5p.indicators", JSON.stringify([...applied]));
    return refreshStudies();
  }

  function scheduleAuto() {
    clearTimeout(autoTimer);
    // Invalida já na seleção para uma resposta antiga não aparecer durante a espera.
    request++;
    inFlight?.abort();
    inFlight = null;
    readingStudies?.abort();
    autoTimer = setTimeout(applySelection, 120);
    meta.textContent = "Carregando…";
  }

  function snapshotLayout() {
    if (!loaded || inFlight || !count.checkValidity() || loaded.symbol !== symbol.value ||
        loaded.timeframe !== timeframe.value) return null;
    const period = loaded.source === "base" && source.value === "base" ? dates.body() : {};
    return { symbol: loaded.symbol, timeframe: loaded.timeframe, source: loaded.source,
      count: Number(count.value), chart_type: chartType.value, indicators: [...applied], grouped: grouped.checked,
      expanded: layout.classList.contains("trade-expanded"), sizes: dimensions(layout), ...flow.layoutOptions(),
      date_from: period.date_from || null, date_to: period.date_to || null };
  }
  function applyLayout(settings) {
    const { symbol: name, timeframe: tf } = settings;
    const recorded = catalog.base_series.some(row => row.symbol === name && row.timeframe === tf);
    const terminal = catalog.symbols_source === "terminal" && catalog.symbols.some(row => row.name === name);
    if (!(settings.source === "base" ? recorded : terminal)) {
      throw new Error("Série indisponível na origem salva. Confira o catálogo e a conexão.");
    }
    if (settings.indicators.some(id => !catalog.indicators.some(i => i.id === id && i.plot &&
      (!i.pilot || (recorded && i.pilot.symbol === name && i.pilot.timeframe === tf))))) {
      throw new Error("Há estudos indisponíveis para a série desta mesa. Confira o catálogo.");
    }
    symbol.value = name;
    timeframe.value = tf;
    source.value = settings.source;
    count.value = String(settings.count);
    chartType.value = settings.chart_type;
    grouped.checked = settings.grouped;
    selected.clear();
    for (const id of settings.indicators) selected.add(id);
    updateIndicatorContext();
    localStorage.setItem("mt5p.source", source.value);
    localStorage.setItem("mt5p.chartType", chartType.value);
    localStorage.setItem("mt5p.indicatorsGrouped", String(grouped.checked));
    applyDimensions(layout, settings.sizes);
    if (layout.classList.contains("trade-expanded") !== settings.expanded) expand.click();
    draw(selected, false, settings);
  }

  function readWindow(data, params, query, known) {
    // O servidor sempre consulta o terminal. Só a parte fechada de uma série
    // já conferida fica nesta tela, sem cotação, boleta ou dados de conta.
    closedWindows.delete(query);
    if (data.current_bar) {
      if (!known || data.source !== "terminal" || known.revision !== data.closed_revision ||
          known.bars.length + 1 !== data.count || known.bars.at(-1)?.time !== data.closed_through ||
          data.symbol !== params.get("symbol") || data.timeframe !== params.get("timeframe") ||
          !(data.current_bar.time > data.closed_through)) {
        throw new Error("A série mudou. Carregue o gráfico novamente.");
      }
      closedWindows.set(query, known);
      const { current_bar, count, ...meta } = data;
      return { ...meta, bars: [...known.bars, current_bar], indicators: known.indicators };
    }
    if (data.source === "terminal" && data.closed_revision && data.bars.length > 1) {
      closedWindows.set(query, { revision: data.closed_revision, bars: data.bars.slice(0, -1), indicators: data.indicators });
      if (closedWindows.size > 4) closedWindows.delete(closedWindows.keys().next().value);
    }
    return data;
  }

  async function draw(indicators = auto.checked ? selected : applied, full = false, saved = undefined, openTraining = training) {
    clearTimeout(autoTimer);
    autoTimer = 0;
    if (!symbol.value || !count.reportValidity()) { meta.textContent = priceMeta; return; }
    readingStudies?.abort();
    deskSeries = deskIndicators = consultation = null;
    inspector.hide();
    pilot.disabled = false;
    desk.reset();
    zoom.disabled = true;
    deskButton.disabled = true;
    flow.reset();
    historyReader?.reset();
    drawings.reset();
    fullHistory.hidden = true;
    applied = new Set(plottable.filter(({ id }) => indicators.has(id)).map(({ id }) => id));
    selectionStatus();
    prefs.setItem("mt5p.symbol", symbol.value); prefs.setItem("mt5p.tf", timeframe.value); prefs.setItem("mt5p.count", count.value);
    prefs.setItem("mt5p.indicators", JSON.stringify([...applied]));
    dates.useSource((catalog.coverage || []).filter(r => r.symbol === symbol.value && r.timeframe === timeframe.value),
      symbol.value, timeframe.value, saved);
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
      const context = JSON.stringify([instrument(), timeframe.value, count.value, source.value, period]);
      // Mil barras mensais podem exigir décadas de sincronização no MT5.
      // A mesa abre sua janela operacional antes da consulta longa, sempre na mesma origem.
      const quick = !full && !applied.size && ["W1", "MN1"].includes(timeframe.value) &&
        Number(count.value) > 180 && (source.value === "terminal" || (source.value === "auto" && catalog.symbols_source === "terminal"));
      const params = new URLSearchParams({ symbol: instrument(), timeframe: timeframe.value,
        count: quick ? 180 : count.value, source: quick || full ? "terminal" : source.value, indicators: [...applied].join(",") });
      if (applied.size && !plottable.some(i => applied.has(i.id) && i.angular_output)) params.set("closed_only", "true");
      for (const k of ["date_from", "date_to"]) if (period[k]) params.set(k, period[k]);
      const query = params.toString();
      const known = closedWindows.get(query);
      const check = params.has("closed_only") ? "&closed_revision=" + (known?.revision || "") : "";
      const response = await api(`/api/chart/bars?${query}${check}`, { signal: inFlight.signal });
      if (mine !== request) return;
      const data = readWindow(response, params, query, known);                       // chegou depois de uma seleção nova
      if (saved && chart) makeMain();
      else ensureChart();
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
      else if (incoming.get("destino") === "mesa" && !exactBase && !training &&
               !data.indicators.some(ind => ind.angular_output) && bars.length > 240) {
        // Manter a série inteira disponível ao rolar ou usar Home. Ao abrir a mesa
        // cada vela recente precisa ter largura para ler corpo e pavios.
        const width = chartBox.clientWidth;
        fit(width < 650 ? "60" : width < 1400 ? "120" : "240");
      } else { chart.timeScale().fitContent(); chartScroll.scrollTop = 0; }
      loaded = data;
      desk.bind(data);
      zoom.disabled = false;
      deskButton.disabled = false;
      flow.bind(data);
      if (saved) flow.restoreLayout(saved);
      drawings.bind(data, training);
      loadedContext = context;
      capture.disabled = !bars.length;
      selectionStatus();
      describeIndicators(data.indicators);
      const actualRequested = Number(quick ? 180 : count.value);
      describeSeries(data, actualRequested, period);
      if (!quick) historyReader?.bind(data, params, actualRequested);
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
      if (openTraining) desk.panel.open = true;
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
    prefs.setItem("mt5p.indicatorsAuto", String(auto.checked));
    load.disabled = auto.checked || !symbol.value;
    selectionStatus();
    if (auto.checked) applySelection();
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
    applySelection();
  });
  function redrawCurrent() {
    if (!loaded || (desk.panel.open && !deskSeries)) return;
    const range = chart.timeScale().getVisibleLogicalRange();
    endRuler();
    indicatorChart.draw(deskIndicators ?? loaded.indicators, bars, grouped.checked, decimals, styleOrder);
    selectionStatus();
    if (range) chart.timeScale().setVisibleLogicalRange(range);
  }
  grouped.addEventListener("change", () => {
    prefs.setItem("mt5p.indicatorsGrouped", String(grouped.checked));
    redrawCurrent();
    chartScroll.scrollTop = 0;
  });
  chartType.addEventListener("change", () => { prefs.setItem("mt5p.chartType", chartType.value); if (chart) { if (desk.panel.open) desk.panel.open = false; makeMain(); } });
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
    if (!training && e.key === "/" && !e.repeat) {
      e.preventDefault();
      typed = "";
      keyHint.hidden = true;
      auxiliary?.dock();
      search.button.click();
      return;
    }
    if (e.key === "End" || e.key === "Home") {
      typed = ""; keyHint.hidden = true;
      e.preventDefault();
      fit(e.key === "End" ? "last" : "all");
      return;
    }
    if (training) return;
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
  chartBox.addEventListener("contextmenu", e => {
    if (chartBox.ownerDocument !== document) return;
    if (!loaded || e.shiftKey || chartBox.classList.contains("is-drawing") ||
        e.target.closest("button, input, select, a")) return;
    flow.atPrice(e, at(e)?.price);
  });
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
  if (!training) loadHistory();

  const fromBase = exactBase || localStorage.getItem("mt5p.source") === "base";
  api("/api/chart/catalog" + (training ? "?training=true" : fromBase ? "?fresh=true" : "")).then((data) => {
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
    const savedSymbol = exactBase ? incoming.get("symbol") : prefs.getItem("mt5p.symbol");
    if (names.has(savedSymbol)) symbol.value = savedSymbol;
    timeframe.value = training ? "M1" : exactBase ? incoming.get("tf") : prefs.getItem("mt5p.tf") || "M5";
    const savedSource = exactBase ? "base" : prefs.getItem("mt5p.source");
    if (["auto", "terminal", "base"].includes(savedSource)) source.value = savedSource;
    if (training) {
      count.value = data.default_count;
      clear(round, Array.from({ length: data.rounds }, (_, i) => h("option", { value: i+1 }, "Rodada " + (i+1))));
      const resume = () => {
        round.value = prefs.getItem("round." + symbol.value) || "1";
        if (round.selectedIndex < 0) round.selectedIndex = 0;
      };
      resume();
      symbol.addEventListener("change", resume);
      round.addEventListener("change", () => {
        prefs.setItem("round." + symbol.value, round.value);
        draw();
      });
      for (const option of symbol.options) option.title = data.symbols.find(s => s.name === option.value).description;
    } else source.addEventListener("change", () => { localStorage.setItem("mt5p.source", source.value); draw(); });
    // Sem terminal, só existem as séries da base: escolhe um timeframe gravado para o ativo.
    const fitBase = () => {
      if (data.symbols_source !== "base") return;
      const tfs = data.base_series.filter((x) => x.symbol === symbol.value).map((x) => x.timeframe);
      if (tfs.length && !tfs.includes(timeframe.value)) timeframe.value = tfs[0];
    };
    updateIndicatorContext = () => {
      const hasBase = data.base_series.some((row) => row.symbol === symbol.value && row.timeframe === timeframe.value);
      const forContext = (ind) => !ind.pilot || (hasBase && ind.pilot.symbol === symbol.value && ind.pilot.timeframe === timeframe.value);
      plottable = knownPlot.filter(forContext);
      pilot.hidden = training || !plottable.some((ind) => ind.angular_output);
      all.disabled = !plottable.length;
      indicatorPicker.render(catalog.indicators.filter(forContext));
      selectionStatus();
    };
    symbol.addEventListener("change", () => { fitBase(); updateIndicatorContext(); draw(); });
    timeframe.addEventListener("change", () => { updateIndicatorContext(); draw(); });
    if (!exactBase) fitBase();
    symbol.title = `Lista vinda de: ${data.symbols_source}`;
    if (!training) search.load(data);
    profiles.button.disabled = training;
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
    market.theme();
    indicatorChart.theme();
    appearance.paint();
  };
  document.addEventListener("mt5p:theme", onTheme);
  const offPositions = !training && showAccountExposure(store, "positions", positionsBox, positionColumns, "Nenhuma posição aberta.");
  const offOrders = !training && showAccountExposure(store, "orders", ordersBox, orderColumns, "Nenhuma ordem pendente.");
  return () => {
    releaseJump?.();
    historyReader?.reset();
    auxiliary?.dispose();
    profiles.close();
    detachSizes();
    readingStudies?.abort();
    desk.reset();
    flow.reset();
    drawings.reset();
    simulation?.dispose();
    disposed = true;
    request++;
    inFlight?.abort();
    clearTimeout(autoTimer);
    indicatorChart?.dispose();
    document.removeEventListener("mt5p:theme", onTheme);
    fullscreen.dispose();
    if (!training) { offPositions(); offOrders(); }
    chart?.remove();
  };
}
