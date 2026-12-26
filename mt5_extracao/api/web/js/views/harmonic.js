// A fita nunca entra na base do terminal. Uma impressão é uma oportunidade fictícia.
import { api, clear, confirmDialog, errorBox, h } from "../core.js";

const brl = value => (value / 100).toLocaleString("pt-BR", { style: "currency", currency: "BRL" });
const clock = t => t.slice(0, 2) + ":" + t.slice(2, 4) + ":" + t.slice(4, 6) + "." + t.slice(6);
const number = (name, value, step = 1) => h("input", { type: "number", "aria-label": name, value, step, min: 0 });
const field = (label, el) => h("label", {}, label, el);
const metric = (name, value) => h("div", {}, name, h("strong", {}, value));

function plot(canvas, s) {
  const ctx = canvas.getContext("2d");
  const points = s.history;
  const levels = s.orders.map(o => o.limit);
  if (levels.length) levels.unshift(s.orders[0].target);
  const range = points.map(r => r[1]).concat(levels);
  const lo = Math.min(...range) - 1, hi = Math.max(...range) + 1;
  const x = pos => 24 + 1100 * (pos - points[0][0]) / Math.max(30, points.length - 1);
  const y = price => 16 + 206 * (hi - price) / (hi - lo);
  ctx.fillStyle = "#10263d";
  ctx.fillRect(0, 0, canvas.width, canvas.height);
  ctx.font = "17px sans-serif";
  ctx.setLineDash([6, 5]);
  levels.forEach((price, i) => {
    ctx.strokeStyle = "#816bac";
    ctx.beginPath(); ctx.moveTo(18, y(price)); ctx.lineTo(1140, y(price)); ctx.stroke();
    ctx.fillStyle = "#e6d7ff";
    ctx.fillText("H" + i + "  " + brl(price), 1150, y(price) + 6);
  });
  ctx.setLineDash([]);
  ctx.strokeStyle = "#82d2ff"; ctx.lineWidth = 3; ctx.beginPath();
  points.forEach(([p, v]) => ctx.lineTo(x(p), y(v)));
  ctx.stroke();
  ctx.fillStyle = "#ffffff"; ctx.fillRect(x(s.cursor)-4, y(s.price)-4, 8, 8);
  for (const f of s.fills) {
    if (f.pos < points[0][0]) continue;
    const buy = f.side === "Compra";
    ctx.fillStyle = buy ? "#78f4c0" : "#ffbc79";
    const a = x(f.pos), b = y(f.price), sign = buy ? 1 : -1;
    ctx.beginPath(); ctx.moveTo(a, b); ctx.lineTo(a-9, b+sign*15); ctx.lineTo(a+9, b+sign*15); ctx.fill();
    ctx.fillText(buy ? "C" : "V", a-6, b+(buy ? 34 : -20));
  }
  ctx.fillStyle = "#c2d8ed";
  ctx.fillText("Negócios  " + points[0][0] + " – " + s.cursor + "      •      C   Compra       V   Venda", 20, 256);
}

export function harmonicReplay() {
  const key = "mt5p.harmonic.session";
  const file = h("input", { type: "file", accept: ".zip", "aria-label": "Fita B3" });
  const start = number("Negócio inicial", 1), low = number("Piso em reais", "", 0.01);
  const levels = number("Intervalos B3", 3), cash = number("Capital em reais", 30000, 0.01);
  const fee = number("Taxa por lote", 0.5, 0.01), sell = number("Vender percentual", 100);
  const box = h("div"), alert = h("div", { role: "alert" }), area = h("fieldset", { class: "cash-actions" });
  let state, playing = false;
  const pause = h("button", { type: "button", hidden: true, onclick: () => { playing = false; } }, "Pausar fita");
  const button = (label, onclick, main = false) => h("button", { type: "button", onclick, class: main ? "primary" : "" }, label);
  async function send(body) {
    if (area.disabled) return;
    area.disabled = true;
    clear(alert);
    try {
      state = await api("/api/simulation/harmonic", { method: "POST", body });
      localStorage.setItem(key, state.run);
      render(state);
      return state;
    } catch (e) { clear(alert, errorBox(e)); }
    finally { area.disabled = playing; }
  }
  async function play() {
    const count = state.fills.length;
    playing = true;
    pause.hidden = false;
    try {
      for (let n = 0; n < 500 && playing && area.isConnected && area.closest("details").open; n++) {
        area.disabled = false;
        const result = await send({ op: "next", run: state.run, seq: state.seq, count: 1 });
        if (!result || result.fills.length !== count || result.cursor === result.total) break;
        await new Promise(resolve => setTimeout(resolve, 140));
      }
    } finally {
      area.disabled = playing = false;
      pause.hidden = true;
    }
  }
  const reload = () => {
    const run = state?.run || localStorage.getItem(key);
    if (run) send({ op: "read", run });
    else send({ op: "latest" });
  };
  const load = async () => {
    const source = file.files[0];
    if (!source || source.size > 4194304) { clear(alert, "Selecione o ZIP diário da B3 de até 4 MiB."); return; }
    const reader = new FileReader();
    const first = start.valueAsNumber;
    area.disabled = true;
    reader.onload = () => {
      area.disabled = false;
      send({ op: "load", archive: reader.result.split(",")[1], start: first });
    };
    reader.onerror = () => { area.disabled = false; clear(alert, "Não foi possível ler o ZIP."); };
    reader.readAsDataURL(source);
  };
  function render(s) {
    const act = (op, extra = {}) => send({ op, run: s.run, seq: s.seq, ...extra });
    const arm = async () => {
      const cents = input => Math.round(input.valueAsNumber * 100);
      const plan = { low: cents(low), cash: cents(cash), fee: cents(fee), levels: levels.valueAsNumber, sell: sell.valueAsNumber };
      if (await confirmDialog(["Armar grade SIM de " + s.symbol, brl(plan.cash), plan.levels + " parcelas",
        "piso " + brl(plan.low), "teto " + brl(s.price), "venda " + plan.sell + "% na faixa superior",
        brl(plan.fee) + " por lote por lado", "sem envio ao MT5"].join(" · "))) act("arm", plan);
    };
    const flatten = async () => {
      if (await confirmDialog("Cancelar compras e vender o estoque SIM nos próximos negócios elegíveis?")) act("liquidate");
    };
    const chart = h("canvas", { width: 1320, height: 270, role: "img", "aria-label": "Preços da fita e execuções SIM" });
    const armed = !!s.orders.length, end = s.cursor === s.total;
    clear(box, h("div", { class: "market-status", role: "status" },
      s.symbol + "   ·   " + s.day + "   ·   " + clock(s.time) + "   ·   negócio " + s.ticket +
      "   ·   " + s.cursor + " / " + s.total + "   ·   SHA-256 " + s.digest.slice(0, 12) + "   ·   revisão " + s.seq),
      h("div", { class: "ultra-metrics" }, metric("Último preço", brl(s.price)),
        metric("Caixa SIM", armed ? brl(s.cash) : "—"), metric("Estoque", s.shares + " ações"),
        metric("Patrimônio", armed ? brl(s.equity) : "—"), metric("Variação marcada", armed ? brl(s.equity - s.initial) : "—")),
      h("div", { class: "harmonic-plot", tabindex: "0", role: "region", "aria-label": "Gráfico de negócios SIM" }, chart),
      !armed && !end && h("div", { class: "cash-form" }, field("Piso em R$", low), field("Intervalos", levels),
        field("Capital em R$", cash), field("Taxa por lote em R$", fee), field("Vender %", sell), button("Armar grade SIM", arm, true)),
      h("div", { class: "toolbar" }, end ? "Fim da fita. Estoque residual marcado, sem venda presumida." :
        [button("Próximo negócio", () => act("next", { count: 1 })),
          button("Reproduzir até execução", play),
          button("Avançar até execução · até 500", () => act("next", { count: 500 }), true),
          armed && !s.liquidate && button("Cancelar e liquidar SIM", flatten)],
        s.liquidate && (s.shares ? "Venda SIM aguardando volume" : "Estoque zerado"),
        s.price < s.low && "Preço abaixo do piso · estoque exposto"),
      armed && h("div", { class: "ultra-lanes" }, s.orders.map(o => h("div", { class: o.bought > o.sold ? "holding" : "" },
        h("strong", {}, "H" + o.level + "    " + brl(o.limit) + "  →  " + brl(o.target)),
        "Compradas " + o.bought + " / " + o.quantity + "   ·   vendidas " + o.sold,
        h("span", {}, "Pendentes " + o.remaining + "   ·   estoque " + (o.bought - o.sold))))),
      h("div", { class: "cash-log" }, [...s.fills].reverse().map(f => h("div", {},
        h("strong", {}, f.side + " SIM   " + f.amount + " × " + brl(f.price)),
        "   ·   H" + f.level + "   ·   " + clock(f.time) + "   ·   #" + f.ticket + "   ·   taxa " + brl(f.fee) +
        "   ·   caixa " + brl(f.cash) + "   ·   " + f.shares + " ações"))),
      armed && h("p", { class: "hint" }, "Parcela " + brl(s.budget) + " · venda de " + s.sell + "% em lotes inteiros · taxa por lote e lado " + brl(s.fee)));
    plot(chart, s);
  }
  area.append(h("div", { class: "toolbar" }, file, field("A partir do negócio nº", start),
    button("Abrir fita", load), button("Retomar sessão", reload)), alert, box);
  return h("details", { class: "card section harmonic-replay" },
    h("summary", {}, "Harmônico à vista · operar em replay SIM"),
    h("p", { class: "hint" }, "B3 · NEGOCIOSAVISTA diário em ZIP · origem declarada pelo arquivo. SIM isolada em BRL, sem envio. REAL bloqueada."),
    pause, area, h("p", { class: "hint" }, "Lote de 100 ações. Cada negócio limita a quantidade simulada, sem prova de fila. Uma compra por faixa, inclusive abaixo do piso. A venda na faixa acima cancela a sobra de compra. Sem reposição, proventos ou ajuste entre pregões."));
}
