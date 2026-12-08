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
  let catalog = null;
  const selected = new Set(JSON.parse(localStorage.getItem("mt5p.indicators") || "[]"));

  function colors() {
    return { bg: cssVar("surface"), ink: cssVar("ink2"), grid: cssVar("grid"), border: cssVar("border"), up: cssVar("up"), down: cssVar("down") };
  }

  function makeChart() {
    if (chart) chart.remove();
    const c = colors();
    chart = window.LightweightCharts.createChart(chartBox, {
      autoSize: true,
      layout: { background: { color: c.bg }, textColor: c.ink, fontFamily: getComputedStyle(document.body).fontFamily, attributionLogo: true, panes: { separatorColor: c.border, separatorHoverColor: c.grid } },
      grid: { vertLines: { color: c.grid }, horzLines: { color: c.grid } },
      rightPriceScale: { borderColor: c.border }, timeScale: { borderColor: c.border, timeVisible: true, secondsVisible: false },
      crosshair: { mode: 0 },
    });
    return c;
  }

  async function draw() {
    if (!symbol.value) return;
    localStorage.setItem("mt5p.symbol", symbol.value); localStorage.setItem("mt5p.tf", timeframe.value); localStorage.setItem("mt5p.count", count.value);
    localStorage.setItem("mt5p.indicators", JSON.stringify([...selected]));
    meta.textContent = "Carregando…";
    try {
      const params = new URLSearchParams({ symbol: symbol.value, timeframe: timeframe.value, count: count.value, source: source.value, indicators: [...selected].join(",") });
      const data = await api(`/api/chart/bars?${params}`);
      const c = makeChart();
      const L = window.LightweightCharts;
      // Casas decimais só para exibir o preço como veio (nenhum valor é recalculado).
      const decimals = Math.min(6, Math.max(0, ...data.bars.slice(-50).map((b) => (String(b.close).split(".")[1] || "").length)));
      const candles = chart.addSeries(L.CandlestickSeries, { priceFormat: { type: "price", precision: decimals, minMove: 1 / 10 ** decimals }, upColor: c.up, downColor: c.down, borderUpColor: c.up, borderDownColor: c.down, wickUpColor: c.up, wickDownColor: c.down });
      candles.setData(data.bars.map(({ time, open, high, low, close }) => ({ time, open, high, low, close })));
      let pane = 0;
      data.indicators.forEach((ind, i) => {
        const color = cssVar(COLORS[i % COLORS.length]);
        const paneIndex = ind.plot === "overlay" ? 0 : ++pane;
        const series = chart.addSeries(L.LineSeries, { color, lineWidth: 1.5, title: ind.label, priceLineVisible: false, lastValueVisible: true }, paneIndex);
        series.setData(ind.points);
      });
      chart.timeScale().fitContent();
      const notes = data.indicators.map((ind) => {
        const states = Object.entries(ind.states).map(([k, v]) => `${k} ${v}`).join(", ");
        return `${ind.label} (v${ind.algorithm_version || "?"}: ${states}${ind.dropped_by_shift ? `; ${ind.dropped_by_shift} valor(es) além da última barra não desenhado(s)` : ""})`;
      });
      meta.textContent = `${data.symbol} · ${data.timeframe} · ${data.bars.length} barras · origem: ${data.source} · relógio do eixo: ${data.clock}` + (notes.length ? ` · ${notes.join(" · ")}` : "");
    } catch (error) {
      if (chart) { chart.remove(); chart = null; }
      clear(chartBox);
      meta.textContent = "";
      chartBox.append(h("div", { class: "empty" }, error.message));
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
    else clear(chartBox, h("div", { class: "empty" }, "Sem ativos: conecte o terminal ou extraia dados no MT5 Extração."));
  }).catch((error) => main.prepend(errorBox(error)));

  const onTheme = () => { if (chart) draw(); };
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
  return () => { document.removeEventListener("mt5p:theme", onTheme); offPositions(); offOrders(); if (chart) chart.remove(); };
}
