// A grade é uma consulta. Cada combinação ativa compartilha uma assinatura
// da janela, mesmo quando os vínculos tornam dois painéis iguais.
import { h } from "../core.js";
import { chartColors, chartOptions } from "../chart_frame.js";
import { subscribe } from "../ws.js";
import { stepDigits } from "./chart_market.js";

const select = (label, choices) => h("select", { "aria-label": label },
  choices.map(value => h("option", { value }, value)));

export function marketCharts({ host, current, favorites, symbols, periods, change, onClose, fresh }) {
  const count = select("Quantidade de gráficos", [2, 4, 6]);
  const asset = h("input", { type: "checkbox" }), period = h("input", { type: "checkbox" });
  const cursor = h("input", { type: "checkbox", checked: true });
  const grid = h("div", { class: "market-charts" });
  const dialog = h("dialog", { class: "market-grid", "aria-label": "Grade de gráficos" },
    h("div", { class: "toolbar" }, h("strong", {}, "Grade de gráficos"),
      h("label", {}, count, " painéis"), h("span", {}, "Vincular"),
      h("label", {}, asset, " Ativo"), h("label", {}, period, " Tempo gráfico"),
      h("label", {}, cursor, " Cruz"),
      h("button", { type: "button", onclick: () => dialog.close() }, "Fechar grade")),
    grid, h("div", { class: "flow-note" }, "MT5 · leitura a cada 500 ms · até 180 velas. ",
      "A cruz aponta a vela do mesmo horário no servidor. Abrir troca o gráfico principal e fecha a boleta SIM."));
  const available = symbols.filter(n => !n.includes(":"));
  const choices = [...new Set([current.symbol, ...favorites.filter(n => available.includes(n))])];
  const frames = [...new Set([current.timeframe, "M1", "M5", "M15", "H1", "D1", ...periods])].filter(n => periods.includes(n));
  const panels = [];
  let off = [], disposed = false, syncing = false;

  function point(source, t) {
    if (syncing) return;
    syncing = true;
    try {
      for (const p of panels) {
        if (p === source) continue;
        const bar = cursor.checked && t && p.bars.findLast(b => b.time <= t && t < b.until);
        if (bar) p.chart.setCrosshairPosition(bar.close, bar.time, p.series);
        else p.chart.clearCrosshairPosition();
      }
    } finally { syncing = false; }
  }
  function clearPanel(p, reason) {
    p.open.disabled = true;
    p.quote = null;
    p.bars = [];
    p.series.setData([]);
    p.readout.textContent = reason;
    p.readout.title = reason;
    p.element.removeAttribute("data-series");
  }
  function receive(p, message) {
    const q = message.data;
    if (!q?.available || !fresh(q) || q.account !== current.account ||
        q.timeframe !== p.tf.value || q.symbol !== p.symbol.value) {
      clearPanel(p, q?.reason || message.message || "Confira a conta e a cotação.");
      return;
    }
    if (p.quote && p.quote.book !== q.book) {
      clearPanel(p, "Contrato alterado. Reabra a grade.");
      return;
    }
    const precision = stepDigits(q.step);
    if (q.bars) {
      p.series.applyOptions({ priceFormat: { type: "price", precision, minMove: 10 ** -precision } });
      p.bars = q.bars;
      p.series.setData(p.bars);
      if (!p.quote) p.chart.timeScale().setVisibleLogicalRange({ from: p.bars.length - 65, to: p.bars.length + 3 });
    } else {
      if (p.bars.at(-1)?.time !== q.bar.time) {
        // O preço pode expirar na aba entre duas leituras válidas do servidor.
        // Após descartar a série, a última vela sozinha não recupera a janela.
        clearPanel(p, "Relendo as velas…");
        return false;
      }
      p.bars[p.bars.length - 1] = { ...q.bar, until: q.bar.time + q.duration };
      p.series.update(q.bar);
    }
    p.quote = q;
    p.element.dataset.series = q.symbol + "|" + q.timeframe;
    p.readout.textContent = "Bid " + (q.bid * q.step).toFixed(precision) + "  ·  Ask " + (q.ask * q.step).toFixed(precision);
    p.readout.title = p.readout.textContent;
    p.open.disabled = false;
  }
  function connect(source = panels[0]) {
    for (const stop of off) stop();
    off = [];
    const groups = new Map();
    for (const p of panels) {
      if (asset.checked) p.symbol.value = source.symbol.value;
      if (period.checked) p.tf.value = source.tf.value;
      const key = ["chart", "principal", p.symbol.value, p.tf.value].join(":");
      if (p.key !== key) clearPanel(p, "Lendo…");
      p.key = key;
      if (!groups.has(key)) groups.set(key, []);
      groups.get(key).push(p);
    }
    for (const [key, group] of groups) {
      off.push(subscribe(key, message => {
        if (!dialog.open || document.hidden) return;
        for (const p of group) {
          if (receive(p, message) === false) {
            connect();
            break;
          }
        }
      }));
    }
  }
  function add(i) {
    const symbol = select("Ativo do painel " + (i + 1), available);
    const tf = select("Tempo gráfico do painel " + (i + 1), periods);
    symbol.value = choices[i % choices.length];
    tf.value = frames[Math.floor(i / choices.length) % frames.length];
    const readout = h("span", { class: "num" });
    const canvas = h("div", { class: "market-canvas" });
    const open = h("button", { type: "button", disabled: true, "aria-label": "Abrir painel " + (i + 1) + " na mesa" }, "Abrir");
    const element = h("section", { "aria-label": "Gráfico " + (i + 1) },
      h("div", { class: "toolbar" }, symbol, tf, readout, open), canvas);
    grid.append(element);
    const c = chartColors();
    const chart = window.LightweightCharts.createChart(canvas, { ...chartOptions(c), autoSize: true, crosshair: { mode: 0 } });
    const series = chart.addSeries(window.LightweightCharts.CandlestickSeries, {
      upColor: c.up, downColor: c.down, wickUpColor: c.up, wickDownColor: c.down, borderVisible: false,
    });
    const p = { chart, series, element, symbol, tf, open, readout, bars: [] };
    panels.push(p);
    symbol.onchange = tf.onchange = () => connect(p);
    chart.subscribeCrosshairMove(e => { if (cursor.checked) point(p, e.time); });
    open.onclick = () => {
      if (!fresh(p.quote)) return;
      dispose();
      change(symbol.value, tf.value);
    };
  }
  function remove() {
    const p = panels.pop();
    p.chart.remove();
    p.element.remove();
  }
  function layout() {
    grid.dataset.count = count.value;
    while (panels.length > Number(count.value)) remove();
    while (panels.length < Number(count.value)) add(panels.length);
    connect();
  }
  function dispose() {
    if (disposed) return;
    disposed = true;
    for (const stop of off) stop();
    while (panels.length) remove();
    if (dialog.open) dialog.close();
    dialog.remove();
  }
  dialog.addEventListener("close", () => {
    if (disposed) return;
    dispose();
    onClose();
  });
  count.onchange = layout;
  asset.onchange = period.onchange = () => connect();
  cursor.onchange = () => point(null, null);
  host.append(dialog);
  dialog.showModal();
  layout();
  return { dispose, check() {
    for (const p of panels) if (p.quote && !fresh(p.quote)) clearPanel(p, "Cotação vencida.");
  } };
}
