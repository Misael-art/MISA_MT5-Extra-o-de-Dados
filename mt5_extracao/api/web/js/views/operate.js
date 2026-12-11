// Operar (§11.4) em leitura: gráfico com indicadores do registro Python (INV-9), tipo de gráfico, captura PNG,
// atalhos de TF (dígitos + Enter, §11.11), régua no botão do meio, posições e ordens ao vivo e o histórico do dia
// (fatos gravados da conta). A boleta aparece como "em breve": ordens dependem do executor MQL5 sobre a Safety (F6).
import { api, card, clear, cssVar, errorBox, fmt, h, soonCard, table, viewHeader } from "../core.js";
import * as ws from "../ws.js";
import { orderColumns, positionColumns } from "./overview.js";

const COLORS = ["series0", "series1", "series2", "accent", "warn", "good"];
// Atalho de TF (§11.11): o que se digita com o gráfico em foco, seguido de Enter.
const TF_KEYS = { 1: "M1", 5: "M5", 15: "M15", 30: "M30", 60: "H1", 240: "H4", D: "D1", W: "W1", M: "MN1", MN: "MN1" };
const CHART_TYPES = [["velas", "Velas"], ["barras", "Barras"], ["linha", "Linha"]];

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
  const chartType = h("select", { "aria-label": "Tipo de gráfico" }, CHART_TYPES.map(([v, l]) => h("option", { value: v }, l)));
  chartType.value = localStorage.getItem("mt5p.chartType") || "velas";
  const capture = h("button", { onclick: () => screenshot() }, "Captura (PNG)");
  const historyBox = h("div");
  clear(main, viewHeader("Operar", "Gráfico em leitura com barras do terminal ou da base e indicadores calculados pelo registro Python. A boleta e a negociação pelo gráfico chegam com o executor MQL5 (F6/F7)."),
    h("div", { class: "toolbar" }, symbol, timeframe, count, source, chartType, load, capture,
      h("span", { class: "hint" }, "Com o gráfico em foco: dígitos + Enter trocam o TF (5, 15, 60, D…); botão do meio mede; Esc sai.")),
    h("div", { class: "chart-layout" },
      h("div", {}, chartBox, meta),
      h("div", { class: "grid" },
        card("Indicadores", h("p", { class: "hint muted" }, "Lista do registro de indicadores (manifesto). CCI fica bloqueado até IND-CCI-01."), indicatorList),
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
  let bars = [];
  let decimals = 2;
  function makeMain() {
    const L = window.LightweightCharts;
    const c = colors();
    if (candles) chart.removeSeries(candles);
    candles = chartType.value === "linha" ? chart.addSeries(L.LineSeries, { color: c.ink, lineWidth: 1.5, priceLineVisible: true }, 0)
      : chart.addSeries(chartType.value === "barras" ? L.BarSeries : L.CandlestickSeries,
        chartType.value === "barras" ? { upColor: c.up, downColor: c.down, thinBars: false } : candleColors(c), 0);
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
      decimals = Math.min(6, Math.max(0, ...data.bars.slice(-50).map((b) => (String(b.close).split(".")[1] || "").length)));
      bars = data.bars;
      makeMain();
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
      if (chart) { bars = []; candles.setData([]); clearStudies(); }
      delete chartBox.dataset.loaded;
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

  chartType.addEventListener("change", () => { localStorage.setItem("mt5p.chartType", chartType.value); if (chart) makeMain(); });

  // --- captura ---------------------------------------------------------------------------------------------
  function screenshot() {
    if (!chart || !bars.length) return;
    const link = h("a", { href: chart.takeScreenshot().toDataURL("image/png"), download: `grafico_${symbol.value}_${timeframe.value}.png`.replace(/[^A-Za-z0-9._-]+/g, "_") });
    document.body.append(link); link.click(); link.remove();
  }

  // --- atalhos de TF e régua ---------------------------------------------------------------------------------
  let typed = "";
  let measuring = null;
  const point = () => 1 / 10 ** decimals;
  function endRuler() { measuring = null; ruler.hidden = true; clear(rulerLine); }
  chartBox.addEventListener("keydown", (e) => {
    if (e.ctrlKey || e.altKey || e.metaKey) return;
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
    const box = chartBox.getBoundingClientRect();
    const x = e.clientX - box.left, y = e.clientY - box.top;
    return { x, y, price: candles ? candles.coordinateToPrice(y) : null, logical: chart ? chart.timeScale().coordinateToLogical(x) : null };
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
    if (measuring.price === null || now.price === null) return;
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
    catalog = data;
    for (const id of [...selected]) if (!data.indicators.find((i) => i.id === id && i.plot)) selected.delete(id);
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
    if (symbol.value) draw();
    else showMessage("Sem ativos: conecte o terminal ou extraia dados no MT5 Extração.");
  }).catch((error) => main.prepend(errorBox(error)));

  const onTheme = () => {
    if (!chart) return;
    const c = colors();
    chart.applyOptions(chartOptions(c));
    makeMain();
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
