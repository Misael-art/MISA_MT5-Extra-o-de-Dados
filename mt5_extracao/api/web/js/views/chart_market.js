// Camadas de leitura no eixo de preço da série. As linhas de gestão pertencem à boleta.
import { chartColors } from "../chart_frame.js";
import { cssVar, h } from "../core.js";

// A janela observada pode conter só preços redondos. Conservar a
// precisão necessária para o próximo incremento, inclusive em Forex.
export function stepDigits(step) {
  const [base, exponent] = String(step).split("e-");
  return (base.split(".")[1]?.length ?? 0) + Number(exponent || 0);
}

export function chartMarket() {
  let series, quote, feed, refresh, colors;
  let lines = [];
  let accountLines = [], levels = [];
  let alertLines = [], alerts = [];
  let history = [], executions;
  const profile = h("input", { type: "checkbox", checked: true, onchange: () => refresh?.() });
  const show = h("label", { title: "Maiores volumes da janela, alinhados ao preço no eixo do gráfico" },
    profile, " Perfil no gráfico");
  const bidAsk = h("button", { type: "button", "aria-pressed": "true", hidden: true,
    title: "Exibir as duas pontas no eixo de preço", onclick: () => {
      bidAsk.setAttribute("aria-pressed", String(bidAsk.getAttribute("aria-pressed") !== "true"));
      paint();
    } }, "Bid/Ask");

  function paint() {
    if (!series) return;
    const enabled = quote && bidAsk.getAttribute("aria-pressed") === "true";
    const pair = enabled && quote.bid !== quote.ask;
    const count = enabled ? (pair ? 2 : 1) : 0;
    const wasShowing = !!lines.length;
    while (lines.length > count) series.removePriceLine(lines.pop());
    if (wasShowing !== !!count) {
      series.applyOptions({ priceLineVisible: !count, lastValueVisible: !count });
    }
    for (let i = 0; i < count; ++i) {
      const price = (i ? quote.ask : quote.bid) * quote.step;
      const title = pair ? (i ? "Ask" : "Bid") : "Bid/Ask";
      const color = pair ? (i ? colors.down : colors.up) : colors.ink;
      if (!lines[i]) {
        lines.push(series.createPriceLine({ price, title, color, lineStyle: 2, lineWidth: 1,
          axisLabelVisible: true }));
      } else {
        const before = lines[i].options();
        if (before.price !== price || before.color !== color || before.title !== title) {
          lines[i].applyOptions({ price, title, color });
        }
      }
    }
  }

  function paintAccount() {
    if (!series) return;
    for (const line of accountLines) series.removePriceLine(line);
    accountLines = levels.map(([name, price, color]) => series.createPriceLine({
      price, title: "MT5 · " + name, color: colors[color], lineStyle: 1, lineWidth: 2, axisLabelVisible: true,
    }));
  }

  function paintAlerts() {
    if (!series) return;
    for (const line of alertLines) series.removePriceLine(line);
    alertLines = quote ? alerts.map(({ above, ticks }) => series.createPriceLine({
      price: ticks * quote.step, title: above ? "Alerta ≥" : "Alerta ≤", color: cssVar("warn"),
      lineStyle: 3, lineWidth: 1, axisLabelVisible: true,
    })) : [];
  }

  function paintHistory() {
    if (!series || !quote || !history.length) {
      executions?.detach();
      executions = null;
      return 0;
    }
    const bars = series.data();
    const marks = new Map();
    let count = 0;
    for (const op of history) {
      for (const [time, entry] of [[op.entry_time, true], [op.exit_time, false]]) {
        if (!time) continue;
        const bar = bars.findLast(b => b.time <= time);
        if (!bar) continue;
        const month = new Date(bar.time * 1000);
        const end = quote.timeframe === "MN1" ?
          Date.UTC(month.getUTCFullYear(), month.getUTCMonth()+1, 1)/1000 : bar.time + quote.duration;
        if (time >= end) continue;  // Lacuna da série. Nunca aproximar à vela vizinha.
        const buy = (op.side === "compra") === entry;
        const key = bar.time + "/" + buy;
        const mark = marks.get(key) || { time: bar.time, position: buy ? "belowBar" : "aboveBar",
          shape: buy ? "arrowUp" : "arrowDown", color: buy ? colors.up : colors.down,
          text: "MT5", size: 1 };
        mark.text += " " + (entry ? "E" : "S");
        marks.set(key, mark);
        count++;
      }
    }
    if (!executions) executions = window.LightweightCharts.createSeriesMarkers(series, [], { autoScale: false });
    executions.setMarkers([...marks.values()].sort((a, b) => a.time - b.time));
    return count;
  }

  function histogram(target) {
    if (!feed || !profile.checked || !series) return;
    const levels = feed.tape.levels;
    target.useMediaCoordinateSpace(({ context: ctx, mediaSize }) => {
      const width = Math.min(185, mediaSize.width * .26);
      if (width < 1 || !levels.length) return;
      const reference = levels[0].price * feed.step;
      const height = Math.min(16, Math.max(1, Math.abs(series.priceToCoordinate(reference) -
        series.priceToCoordinate(reference + feed.step)) - 1));
      const factor = width / levels[0].volume;
      ctx.save();
      ctx.globalAlpha = .48;
      for (const level of levels) {
        const y = series.priceToCoordinate(level.price * feed.step);
        if (y == null || y < 0 || y > mediaSize.height) continue;
        let x = 0;
        for (const [key, color] of [["buy", colors.up], ["unknown", colors.ink], ["sell", colors.down]]) {
          const size = level[key] * factor;
          ctx.fillStyle = color;
          ctx.fillRect(x, Math.round(y-height/2), size, height);
          x += size;
        }
      }
      ctx.restore();
    });
  }
  const view = { zOrder: () => "bottom", renderer: () => ({ draw: histogram }) };
  const layer = { attached({ requestUpdate }) { refresh = requestUpdate; },
    detached() { refresh = null; }, paneViews: () => [view] };
  return {
    bidAsk, show,
    options() { return { bid_ask: bidAsk.getAttribute("aria-pressed") === "true", profile: profile.checked }; },
    configure(settings) {
      bidAsk.setAttribute("aria-pressed", String(settings?.bid_ask ?? true));
      profile.checked = settings?.profile ?? true;
      paint();
      refresh?.();
    },
    attach(price) {
      executions?.detach();
      executions = null;
      series?.detachPrimitive(layer);
      series = price;
      lines = [];
      accountLines = [];
      alertLines = [];
      colors = chartColors();
      series.attachPrimitive(layer);
      paint();
      paintAlerts();
      paintAccount();
      paintHistory();
    },
    theme() { colors = chartColors(); paint(); paintAccount(); paintAlerts(); paintHistory(); refresh?.(); },
    update(q) {
      const changed = q?.book !== quote?.book;
      quote = q;
      paint();
      if (changed) paintAlerts();
    },
    alerts(items) { alerts = items.filter(a => !a.triggered); paintAlerts(); },
    volume(data) { feed = data; refresh?.(); },
    history(rows = []) { history = rows; return paintHistory(); },
    account(next = []) {
      if (JSON.stringify(levels) === JSON.stringify(next)) return;
      levels = next;
      paintAccount();
    },
    reset() {
      bidAsk.hidden = true;
      quote = feed = null;
      levels = [];
      alerts = [];
      history = [];
      paintHistory();
      paintAccount();
      paintAlerts();
      paint();
      refresh?.();
    },
  };
}
