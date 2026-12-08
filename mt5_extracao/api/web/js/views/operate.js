// Operar (§11.4) em leitura: gráfico com indicadores do registro Python (INV-9), posições e ordens ao vivo.
// A boleta aparece como "em breve": ordens dependem do executor MQL5 sobre a Safety (F6).
import { api, card, clear, cssVar, errorBox, h, soonCard, table, viewHeader } from "../core.js";
import * as ws from "../ws.js";
import { orderColumns, positionColumns } from "./overview.js";

const COLORS = ["series0", "series1", "series2", "accent", "warn", "good"];

export function render(main, { store }) {
  const chartBox = h("div", { class: "chart-box", role: "img", "aria-label": "Gráfico de preço" });
  const meta = h("p", { class: "chart-meta", role: "status" });
  const symbol = h("select", { "aria-label": "Ativo" });
  const timeframe = h("select", { "aria-label": "Timeframe" });
  const count = h("input", { type: "number", min: "50", max: "5000", step: "50", value: localStorage.getItem("mt5p.count") || "1000", "aria-label": "Quantidade de candles", style: "width:90px" });
  const source = h("select", { "aria-label": "Origem das barras" }, h("option", { value: "auto" }, "Origem: automática"), h("option", { value: "terminal" }, "Terminal"), h("option", { value: "base" }, "Base"));
  const indicatorList = h("div", { class: "ind-list" });
  const positionsBox = h("div");
  const ordersBox = h("div");
  const load = h("button", { class: "primary", onclick: () => draw() }, "Carregar");
  clear(main, viewHeader("Operar", "Gráfico em leitura com barras do terminal ou da base e indicadores calculados pelo registro Python. A boleta e a negociação pelo gráfico chegam com o executor MQL5 (F6/F7)."),
    h("div", { class: "toolbar" }, symbol, timeframe, count, source, load),
    h("div", { class: "chart-layout" },
      h("div", {}, chartBox, meta),
      h("div", { class: "grid" },
        card("Indicadores", h("p", { class: "hint muted" }, "Lista do registro de indicadores (manifesto). CCI fica bloqueado até IND-CCI-01."), indicatorList),
        soonCard("Boleta", "Comprar, vender, zerar e pendentes viram intenções executadas pelo executor MQL5 sobre a Safety, com auditoria. Nenhum botão de ordem existe nesta prévia.", "F6"))),
    h("div", { class: "grid two section" }, card("Posições abertas", positionsBox), card("Ordens pendentes", ordersBox)));

  let chart = null;
  let candles = null;
  let studies = [];
  let catalog = null;
  let request = 0;              // cada consulta tem um número; resposta de consulta antiga é descartada
  let inFlight = null;
  const selected = new Set(JSON.parse(localStorage.getItem("mt5p.indicators") || "[]"));
  const chartMsg = h("div", { class: "empty chart-msg", hidden: true });
  chartBox.append(chartMsg);

  function colors() {
    return { bg: cssVar("surface"), ink: cssVar("ink2"), grid: cssVar("grid"), border: cssVar("border"), up: cssVar("up"), down: cssVar("down") };
  }

  function chartOptions(c) {
    return {
      layout: { background: { color: c.bg }, textColor: c.ink, fontFamily: getComputedStyle(document.body).fontFamily, attributionLogo: true, panes: { separatorColor: c.border, separatorHoverColor: c.grid } },
      grid: { vertLines: { color: c.grid }, horzLines: { color: c.grid } },
      rightPriceScale: { borderColor: c.border }, timeScale: { borderColor: c.border, timeVisible: true, secondsVisible: false },
    };
  }

  function candleColors(c) {
    return { upColor: c.up, downColor: c.down, borderUpColor: c.up, borderDownColor: c.down, wickUpColor: c.up, wickDownColor: c.down };
  }

  // Uma instância do gráfico por tela: consultas novas só trocam os dados e as séries de estudo.
  function ensureChart() {
    if (chart) return;
    const c = colors();
    chart = window.LightweightCharts.createChart(chartBox, { autoSize: true, crosshair: { mode: 0 }, ...chartOptions(c) });
    candles = chart.addSeries(window.LightweightCharts.CandlestickSeries, candleColors(c));
  }

  function clearStudies() {
    for (const series of studies) chart.removeSeries(series);
    studies = [];
    while (chart.panes().length > 1) chart.removePane(chart.panes().length - 1);
  }

  function showMessage(text) {
    chartMsg.textContent = text;
    chartMsg.hidden = !text;
  }

  async function draw() {
    if (!symbol.value) return;
    localStorage.setItem("mt5p.symbol", symbol.value); localStorage.setItem("mt5p.tf", timeframe.value); localStorage.setItem("mt5p.count", count.value);
    localStorage.setItem("mt5p.indicators", JSON.stringify([...selected]));
    const mine = ++request;
    if (inFlight) inFlight.abort();
    inFlight = new AbortController();
    meta.textContent = "Carregando…";
    try {
      const params = new URLSearchParams({ symbol: symbol.value, timeframe: timeframe.value, count: count.value, source: source.value, indicators: [...selected].join(",") });
      const data = await api(`/api/chart/bars?${params}`, { signal: inFlight.signal });
      if (mine !== request) return;                       // chegou depois de uma seleção nova
      ensureChart();
      showMessage("");
      const L = window.LightweightCharts;
      // Casas decimais só para exibir o preço como veio (nenhum valor é recalculado).
      const decimals = Math.min(6, Math.max(0, ...data.bars.slice(-50).map((b) => (String(b.close).split(".")[1] || "").length)));
      candles.applyOptions({ priceFormat: { type: "price", precision: decimals, minMove: 1 / 10 ** decimals } });
      candles.setData(data.bars.map(({ time, open, high, low, close }) => ({ time, open, high, low, close })));
      clearStudies();
      let pane = 0;
      data.indicators.forEach((ind, i) => {
        const color = cssVar(COLORS[i % COLORS.length]);
        const paneIndex = ind.plot === "overlay" ? 0 : ++pane;
        const series = chart.addSeries(L.LineSeries, { color, lineWidth: 1.5, title: ind.label, priceLineVisible: false, lastValueVisible: true }, paneIndex);
        series.setData(ind.points);
        studies.push(series);
      });
      chart.timeScale().fitContent();
      const notes = data.indicators.map((ind) => {
        const states = Object.entries(ind.states).map(([k, v]) => `${k} ${v}`).join(", ");
        return `${ind.label} (v${ind.algorithm_version || "?"}: ${states}${ind.dropped_by_shift ? `; ${ind.dropped_by_shift} valor(es) além da última barra não desenhado(s)` : ""})`;
      });
      meta.textContent = `${data.symbol} · ${data.timeframe} · ${data.bars.length} barras · origem: ${data.source} · relógio do eixo: ${data.clock}` + (notes.length ? ` · ${notes.join(" · ")}` : "");
      chartBox.dataset.request = String(mine);
      chartBox.dataset.loaded = `${data.symbol}|${data.timeframe}`;
    } catch (error) {
      if (mine !== request || error.name === "AbortError") return;
      if (chart) { candles.setData([]); clearStudies(); }
      meta.textContent = "";
      showMessage(error.message);
    } finally {
      if (mine === request) inFlight = null;
    }
  }

  function renderIndicators() {
    clear(indicatorList, catalog.indicators.map((ind) => {
      const box = h("input", { type: "checkbox", disabled: !ind.plot, checked: selected.has(ind.id), onchange: (e) => { if (e.target.checked) selected.add(ind.id); else selected.delete(ind.id); } });
      return h("label", { class: ind.plot ? "" : "off", title: ind.plot ? `${ind.id} · ${ind.unit} · ${ind.plot === "overlay" ? "sobre o preço" : "painel inferior"}` : ind.reason },
        box, ind.label, ind.plot ? null : h("span", { class: "badge soon" }, ind.blocked ? "bloqueado" : "F5"));
    }));
  }

  api("/api/chart/catalog").then((data) => {
    catalog = data;
    for (const id of [...selected]) if (!data.indicators.find((i) => i.id === id && i.plot)) selected.delete(id);
    clear(symbol, data.symbols.length ? data.symbols.map((s) => h("option", { value: s.name }, s.name)) : h("option", { value: "" }, "Sem ativos na base nem no terminal"));
    clear(timeframe, data.timeframes.map((tf) => h("option", { value: tf.name }, `${tf.name} · ${tf.label}`)));
    const savedSymbol = localStorage.getItem("mt5p.symbol");
    if (savedSymbol && data.symbols.find((s) => s.name === savedSymbol)) symbol.value = savedSymbol;
    timeframe.value = localStorage.getItem("mt5p.tf") || "M5";
    const savedSource = localStorage.getItem("mt5p.source");      // "Abrir no gráfico" em Dados pede a base
    if (savedSource) { source.value = savedSource; localStorage.removeItem("mt5p.source"); }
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
    if (symbol.value) draw();
    else showMessage("Sem ativos: conecte o terminal ou extraia dados no MT5 Extração.");
  }).catch((error) => main.prepend(errorBox(error)));

  const onTheme = () => {
    if (!chart) return;
    const c = colors();
    chart.applyOptions(chartOptions(c));
    candles.applyOptions(candleColors(c));
    studies.forEach((series, i) => series.applyOptions({ color: cssVar(COLORS[i % COLORS.length]) }));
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
  return () => { request += 1; if (inFlight) inFlight.abort(); document.removeEventListener("mt5p:theme", onTheme); offPositions(); offOrders(); if (chart) chart.remove(); };
}
