import { stepDigits } from "./chart_market.js";
import { connectionPath } from "../destination.js";
import { openGradientDraft } from "../entry_modes.js";
// Toda execução neste gráfico é de SIM. Rascunhos do lote contêm somente parâmetros de estudo.
import { api, clear, confirmDialog, cssVar, errorBox, h, toast } from "../core.js";

const endpoint = "/api/simulation/market";
const select = (label, values) => h("select", { "aria-label": label },
  Object.entries(values).map(([value, text]) => h("option", { value }, text)));
const input = (name, value, min = 1, max = 1000000) =>
  h("input", { type: "number", min, max, value, step: 1, "aria-label": name });
const field = (name, node) => h("label", {}, name, node);
const button = (text, onclick) => h("button", { type: "button", onclick }, text);

// Gráfico e escada mostram os mesmos níveis e habilitam os mesmos movimentos.
function tradeLevels(items, groupProtection = false) {
  const rows = [], shared = new Set();
  for (const i of items) {
    const c = i.chart, p = i.protection;
    const add = (key, tick, title, color, fixed = false) => {
      if (!tick) return;
      const common = groupProtection && i.grid_id && (key === "stop" || key === "target");
      const identity = [i.grid_id, key, tick].join("/");
      if (common && shared.has(identity)) return;
      if (common) shared.add(identity);
      rows.push({ item: i, key, tick, title, color, fixed: !!(fixed || i.grid_id) });
    };
    if (i.open) add("position", i.entry_price, "Posição " + i.open, "accent", p?.legs);
    else {
      add("level", c.level, c.after_fill ? "Reposição" : i.triggered ? "Disparada" : "Pendente",
        "warn", i.triggered || c.kind === "market_next_open");
      add("limit_price", c.limit_price, "Limite", "warn");
    }
    if (p?.legs) {
      for (const leg of p.legs.filter(l => l.remaining)) {
        add("target", leg.price, "TP " + leg.number, "good", true);
        add("stop", leg.stop ?? p.stop, "SL " + leg.number, "bad", true);
      }
    } else {
      add("stop", p?.stop, "SL", "bad");
      add("target", p?.target, "TP", "good", c.method === "alvo_r");
    }
  }
  return rows;
}

export function marketDesk(box, series, at, showBars, restore, flow) {
  const host = h("div");
  const panel = h("details", { class: "market-desk", hidden: true },
    h("summary", {}, "Simular neste gráfico"), host);
  let selected, generation = 0, cleanup, receive;
  function stop() {
    generation++;
    cleanup?.();
    cleanup = receive = null;
    flow.update(null);
    clear(host);
  }
  panel.ontoggle = () => {
    stop();
    if (panel.open && selected) open(selected, generation);
    else if (selected) restore();
  };
  async function open(context, id) {
    const valid = () => generation === id && panel.open && panel.isConnected;
    const live = context.source === "terminal";
    const training = context.source === "treino";
    let question, quoteReview, receiptTimer;
    const lastReceipt = h("div", { class: "trade-receipt", role: "status", "aria-atomic": "true" });
    function clearReceipt() {
      clearTimeout(receiptTimer);
      lastReceipt.textContent = "";
    }
    function showReceipt(text) {
      clearReceipt();
      lastReceipt.textContent = "SIM · " + context.symbol + " · " + context.timeframe + " · Carteira " + own().wallet + " · " + text;
      lastReceipt.scrollTop = 0;
      receiptTimer = setTimeout(clearReceipt, 6000);
    }
    function checkReview(q) {
      if (!quoteReview || !q || q.stamp < quoteReview.quote.stamp || quoteReview.expired.signal.aborted) return;
      if (!samePrice(q, quoteReview.quote)) {
        changedPrice = true;
        quoteReview.expired.abort("Cotação alterada. Revise o preço e as proteções antes de confirmar.");
      }
    }
    async function confirmTrade(title, lines, quote) {
      question = new AbortController();
      try {
        if (live && quote) {
          quoteReview = { quote, expired: new AbortController() };
          checkReview(latest);
        }
        return await confirmDialog(title, lines, { signal: question.signal, className: "trade-review",
          expired: quoteReview?.expired.signal });
      } finally { question = quoteReview = null; }
    }
    const status = h("div", { role: "status", class: "market-status" }, "Conferindo origem…");
    const cadence = h("div", { title: live ? "Intervalo entre conferências do diário. O gráfico recebe as cotações separadamente." : "" },
      live ? "" : training ? "Treino B3 · preços fictícios · spread de um tick." :
        "Replay por fechamento · sem fila nem percurso dentro da vela.");
    let cycle = 0, previousRead = 0, readingNow = false, changedPrice = false, latest;
    const warning = h("div", { role: "alert" });
    const body = h("div");
    // Espaço estável na boleta. O recibo não desloca os botões de mercado
    // e deixa a escada, a fita e os preços livres durante a confirmação.
    const sourceDetails = h("div", { class: "trade-feed" }, status,
      h("div", { class: "trade-feedback" }, lastReceipt, cadence));
    clear(host, warning, body);
    let snapshot, busy = false, timer, expiry, frozen = true, lines = [], moving, frame;
    let playing = false;
    let markers, shownExecutions, tracking;
    const executions = h("input", { type: "checkbox", checked: true });
    executions.onchange = () => markTrades();
    const recolor = () => {
      shownExecutions = null;
      markTrades();
      if (snapshot && !busy && !frozen && moving == null) paint(snapshot.intents);
    };
    function markTrades() {
      if (!snapshot || !series() || !valid()) return;
      const key = [scope(), executions.checked, snapshot.deals.at(-1)?.ticket].join("/");
      if (key === shownExecutions) return;
      const own = new Set(snapshot.intents.filter(i => i.scope === scope()).map(i => i.intent_id));
      const rows = executions.checked ? snapshot.deals.filter(d => d.bar_time && own.has(d.intent_id)) : [];
      const grouped = new Map();
      for (const d of rows) {
        const id = d.bar_time + "/" + d.type;
        if (!grouped.has(id)) grouped.set(id, {
          time: d.bar_time, position: d.type ? "aboveBar" : "belowBar", shape: d.type ? "arrowDown" : "arrowUp",
          color: cssVar(d.type ? "bad" : "good"), text: "", size: 1,
        });
        const marker = grouped.get(id);
        marker.text += (marker.text ? " · " : "") + (d.entry ? "S" : "E") + d.volume;
      }
      if (!markers && grouped.size) markers = window.LightweightCharts.createSeriesMarkers(series(), [], { autoScale: false });
      markers?.setMarkers([...grouped.values()]);
      shownExecutions = key;
    }
    const unpaint = () => {
      if (tracking?.owner && tracking.owner === series()) tracking.owner.detachPrimitive(tracking.layer);
      tracking = null;
      cancelAnimationFrame(frame);
      frame = null;
      for (const { line, handle, owner } of lines) {
        if (line && owner === series()) owner.removePriceLine(line);
        handle?.remove();
      }
      lines = [];
    };
    const ghost = h("div", { class: "market-ghost", hidden: true });
    const clock = h("div", { class: "candle-clock", hidden: true });
    let clockSecond;
    const toggle = h("input", { type: "checkbox", checked: localStorage.getItem("mt5p.candle") !== "off" });
    toggle.onchange = () => {
      localStorage.setItem("mt5p.candle", toggle.checked ? "on" : "off");
      clock.hidden = !toggle.checked || frozen;
    };
    function candle(q) {
      if (clock.hidden !== !toggle.checked) clock.hidden = !toggle.checked;
      if (!live) { clear(clock, "Replay · vela fechada · 100%"); return; }
      const second = Math.floor(q.server_stamp / 1000);
      if (clockSecond === second) return;
      clockSecond = second;
      const seconds = q.duration;
      const elapsed = second - q.bar.time;
      const fmt = n => [Math.floor(n / 3600), Math.floor(n % 3600 / 60), n % 60].map(x => String(x).padStart(2, "0")).join(":");
      if (!(seconds > elapsed && elapsed >= 0)) { clear(clock, "Sem relógio confirmado"); return; }
      clear(clock, "No tick · " + fmt(elapsed) + " decorridos · faltam " + fmt(seconds - elapsed) +
        " · " + Math.floor(100 * elapsed / seconds) + "%");
    }
    box.append(ghost, clock);
    cleanup = () => {
      question?.abort();
      clearReceipt();
      clearTimeout(timer);
      clearTimeout(expiry);
      box.removeEventListener("click", pick, true);
      box.removeEventListener("keydown", keys);
      box.removeEventListener("pointerdown", pauseReplay, true);
      document.removeEventListener("visibilitychange", hideReplay);
      document.removeEventListener("mt5p:theme", recolor);
      markers?.detach();
      unpaint();
      ghost.remove();
      clock.remove();
    };
    const call = (op, extra = {}) => api(endpoint, { method: "POST",
      body: { ...context, op, ...(snapshot ? { book: snapshot.book } : {}), ...extra } });
    host.prepend(sourceDetails);
    let catalog;
    try {
      catalog = await api("/api/simulation/levels?chart=true");
      if (!valid()) return;
    } catch (error) { if (valid()) clear(warning, errorBox(error)); return; }
    const wallet = select("Carteira do gráfico", { 1: "Carteira 1", 2: "Carteira 2" });
    const scope = () => "sim-v1/isolada/QA/11/carteira-" + wallet.value + "/SIM";
    const side = select("Direção SIM", { compra: "Compra", venda: "Venda" });
    const kind = select("Tipo da ordem SIM", catalog.kinds);
    const mode = select("Conta de simulação", catalog.modes);
    const ttl = select("Validade SIM", catalog.validity);
    const volume = input("Unidades SIM", 1, 1, 5);
    const level = input("Preço de entrada SIM", "", 0, 1e12);
    const limit = input("Preço limite SIM", "", 0, 1e12);
    const method = select("Método de saída", Object.fromEntries(Object.entries(catalog.policies).map(
      ([k, [v]]) => [k, k === "trailing_atr" ? "Trailing ATR(14)" : v])));
    const parameter = input("Parâmetro da saída", 1, 1, 60);
    const stopTicks = input("Stop em ticks", 8, 0);
    const targetTicks = input("Alvo em ticks", 12, 0);
    const parts = h("input", { type: "text", placeholder: "50@8, 50@15", "aria-label": "Saídas parciais SIM" });
    const preset = select("Pré-configurações salvas", {});
    const name = h("input", { placeholder: "Nome da saída", maxLength: 40, "aria-label": "Nome da saída" });
    const grid = select("Grade de pesquisa", { none: "Sem grade", gradiente_dinamico: "Grade dinâmica · ATR(14)",
      gradiente_fixo: "Grade fixa · ticks", gradiente_direcional: "Direcional · a favor",
      gradiente_reposicao: "Direcional com reposição",
      gradiente_vetor: "Vetor de lotes · preço médio", gradiente_reancorado: "Reancoragem dinâmica · ATR" });
    const vector = h("input", { "aria-label": "Vetor de lotes", value: "1,2,1" });
    const bandChoice = select("Intervalos harmônicos", { off: "Ocultar faixas", three: "3 intervalos",
      five: "5 intervalos", eight: "8 intervalos", twelve: "12 intervalos" });
    const bandInfo = h("p", { class: "hint", role: "status" });
    const bands = h("details", {}, h("summary", {}, "Gradiente harmônico · geometria"),
      field("Faixas", bandChoice), bandInfo,
      h("p", { class: "hint" }, "Somente geometria sobre fechamentos anteriores. Compras bloqueadas. Para simular estoque, use Harmônico à vista no topo de Operar com uma fita B3."));
    const cashInfo = h("div", { role: "status" });
    const cashInputs = ["Piso em centavos", "Intervalos", "Capital em centavos", "Taxa por lote em centavos", "Vender %"]
      .map((name,i) => input(name, ["", 3, 3000000, 50, 100][i], i === 3 ? 0 : 1, [1e9, 12, 1e11, 1e5, 100][i]));
    const cashArm = button("Armar harmônico SIM", () => cashAction("cash_arm"));
    const cashExit = button("Liquidar estoque SIM", () => cashAction("cash_exit"));
    const cashView = h("details", {}, h("summary", {}, "Harmônico · ação B3 ao vivo"), cashInfo,
      h("div", { class: "market-form" }, cashInputs.map(el => field(el.getAttribute("aria-label"), el))),
      cashArm, cashExit, h("p", { class: "hint" }, "Conta SIM em BRL independente. Lotes de 100. Só negocia no último negócio amostrado, sem garantia de fila. Venda na faixa superior. Um pregão por ciclo."));
    async function cashAction(op) {
      if (busy || frozen || !valid() || !snapshot.cash) return;
      const payload = { revision: snapshot.cash.seq };
      const [low, levels, cash, fee, sell] = cashInputs.map(el => el.valueAsNumber);
      if (op === "cash_arm") payload.cash_plan = { low, levels, cash, fee, sell };
      setBusy(true);
      try {
        const text = op === "cash_arm" ? "Armar " + levels + " parcelas em " + context.symbol + " com R$ " +
          (cash/100).toFixed(2) + ", piso " + prices(low) + ", teto " + prices(snapshot.cash.price) +
          ", taxa por lote R$ " + (fee/100).toFixed(2) + " e venda de " + sell + "%?" :
          "Cancelar compras SIM e vender o estoque nos próximos negócios observados?";
        if (!await confirmTrade(text, []) || !valid() || frozen) return;
        const data = await call(op, payload);
        if (valid()) accept(data);
      } catch (error) {
        if (valid()) { clear(warning, errorBox(error)); block("Releia o mercado para conferir o estoque."); }
      } finally { setBusy(false); schedule(); }
    }
    function cashStatus(s) {
      cashArm.disabled = !s?.price || !!s.shares || !!s.orders?.some(o => o.remaining);
      cashExit.disabled = !s?.orders?.length || !!s.liquidate;
      if (!s?.price) {
        clear(cashInfo, s?.waiting ? "Aguardando um negócio confirmado com volume." :
          "Exige ação à vista da B3 em BRL com lote de 100 e passo de R$ 0,01.");
        return;
      }
      const money = value => "R$ " + (value/100).toFixed(2);
      clear(cashInfo, h("strong", {}, "Último negócio amostrado " + money(s.price)),
        h("p", {}, "Estoque " + s.shares + " · caixa " + money(s.cash) + " · patrimônio " + money(s.equity)),
        s.liquidate && (s.shares ? "Aguardando venda SIM" : "Estoque zerado"),
        s.orders.map(o => h("div", {}, "H" + o.level + " · " + money(o.limit) + " → " + money(o.target) +
          " · pendentes " + o.remaining)), s.fills.slice(-6).reverse().map(f => h("div", {}, f.side + " SIM " +
          f.amount + " × " + money(f.price) + " · taxa " + money(f.fee))));
    }
    const studying = () => !live && bandChoice.value !== "off";
    bandChoice.onchange = () => {
      if (snapshot && !busy && !frozen) { update(); paint(snapshot.intents); }
    };
    const adds = input("Adições da grade", 2, 1, 4);
    const spacing = input("Espaçamento da grade", 1, 1, 1000);
    const windowStart = h("input", { type: "time", value: "00:00", "aria-label": "Entrada UTC de SIM" });
    const windowEnd = h("input", { type: "time", value: "00:00", "aria-label": "Fim da entrada UTC de SIM" });
    const info = h("p", { class: "hint" }), orders = h("div");
    const auditSummary = h("strong"), grids = h("div"), receipts = h("div");
    const history = h("details", { ontoggle: renderReceipts }, h("summary", {}, "Recibos e negócios SIM"), receipts);
    const audit = h("div", {}, auditSummary, grids, history);
    const actions = h("fieldset", { class: "market-actions", disabled: true });
    const start = button("Conferir no gráfico", () => guarded(place));
    const study = button("Levar regras ao backtest", () => guarded(() => place(true)));
    study.hidden = true;
    const next = button("Próximo fechamento", () => sync("next"));
    const pace = select("Intervalo entre fechamentos", { 250: "0,25 s", 500: "0,5 s", 1000: "1 s", 2000: "2 s" });
    pace.value = "1000";
    const play = button("Reproduzir", () => {
      if (playing) return pauseReplay();
      if (live || busy || frozen || document.hidden || !valid() || moving != null || !snapshot?.remaining) return;
      playing = true;
      replayControls();
      schedule();
    });
    const playback = h("div", { class: "trade-replay" }, play, pace, next);
    function replayControls() {
      if (live) return;
      next.disabled = busy || frozen || !snapshot?.remaining || playing;
      play.disabled = !playing && next.disabled;
      play.textContent = playing ? "Pausar" : "Reproduzir";
      play.setAttribute("aria-pressed", String(playing));
      pace.disabled = playing || play.disabled;
    }
    function pauseReplay() {
      if (!playing) return;
      playing = false;
      clearTimeout(timer);
      replayControls();
    }
    function hideReplay() {
      if (!document.hidden) return;
      pauseReplay();
      disarm();
      question?.abort();
    }
    if (!live) {
      for (const event of ["pointerdown", "input", "focusin"]) actions.addEventListener(event, pauseReplay);
      box.addEventListener("pointerdown", pauseReplay, true);
      document.addEventListener("visibilitychange", hideReplay);
      replayControls();
    }
    const label = h("span");
    const levels = h("div", { class: "market-form" });
    const prices = n => (n * snapshot.quote.step).toFixed(digits());
    const reais = n => n == null ? "—" : n.toLocaleString("pt-BR", {
      style: "currency", currency: "BRL", minimumFractionDigits: 0, maximumFractionDigits: 2,
    }).replace(/\u00a0/g, " ");
    function trainingSummary(data, w) {
      if (!training) return [];
      return ["Treino · 1 tick = " + reais(data.brl.tick) + " por contrato · risco conjunto " +
        reais(data.brl.reserved_plan), "Carteira após a ação · realizado " + reais(w.brl.realized) +
        " · aberto " + reais(w.brl.floating) + " · total " + reais(w.brl.total)];
    }
    const digits = () => stepDigits(snapshot.quote.step);
    const ticks = raw => Math.round(raw / snapshot.quote.step);
    const action = (type, intent, values) => ({ action: type, intent_id: intent, ...values,
      scope: scope(), request_id: crypto.randomUUID(), expected_seq: snapshot.seq });
    const saved = () => snapshot.presets.filter(p => p.scope === scope());
    const risk = h("div", { class: "trade-risk" });
    const portfolio = h("div", { class: "trade-portfolio" });
    const quickKeys = h("input", { type: "checkbox" });
    const own = () => snapshot.wallets.find(w => w.scope === scope());
    const idle = () => live && snapshot && !snapshot.cash && !snapshot.wallets.some(w => w.open || w.pending);
    const displayed = () => idle() && latest && latest.stamp >= snapshot.quote.stamp ? latest : snapshot.quote;
    const samePrice = (a, b) => a.bid === b.bid && a.ask === b.ask && a.bar.time === b.bar.time &&
      a.bar.close === b.bar.close && a.bar.open === b.bar.open && a.bar.high === b.bar.high && a.bar.low === b.bar.low;
    const totals = (w) => w.sides.map(s => (s.side === "compra" ? "C" : "V") + " " + s.volume +
      " × " + (Number.isInteger(s.average) ? prices(s.average) :
        (s.average * snapshot.quote.step).toFixed(digits()+2))).join(" / ") || "Sem posição";
    const activate = buying => event => {
      if (event.detail > 1 || document.hidden) return;
      // Enter, espaço, leitor de tela e cliques programáticos sempre abrem a revisão.
      quick(buying, !event.isTrusted || event.detail !== 1);
    };
    const buy = button("Comprar a mercado", activate(true));
    const sell = button("Vender a mercado", activate(false));
    const buyPrice = h("strong"), sellPrice = h("strong");
    clear(buy, h("span", {}, "Comprar a mercado"), buyPrice);
    clear(sell, h("span", {}, "Vender a mercado"), sellPrice);
    buy.disabled = sell.disabled = true;
    let fastScope, directEntry = false;
    const fast = button("Um clique SIM · desligado", async () => {
      if (!valid() || busy || frozen) return;
      if (fastScope) { disarm(); return; }
      const key = scope();
      setBusy(true);
      try {
        const agree = await confirmTrade("Ativar um clique SIM · " + context.symbol + " · Carteira " + wallet.value, [
          "Um clique ou toque nos botões de mercado confirma a entrada local. O teclado mantém a revisão.",
          "Só vale para uma entrada simples, com saída fixa, stop maior que o spread e alvo positivo.",
          "A API valida o plano, a cotação, a revisão e o risco na confirmação. Nenhum envio ao MT5.",
          "Ao trocar de carteira ou série, perder a fonte ou sair desta mesa, o modo desliga.",
        ]);
        if (agree && valid() && scope() === key && !frozen) {
          fastScope = key;
          fast.textContent = "Um clique SIM · ATIVO · desligar";
          fast.setAttribute("aria-pressed", "true");
        }
      } finally { setBusy(false); schedule(); }
    });
    fast.className = "trade-fast";
    function disarm() {
      fastScope = null;
      fast.textContent = "Um clique SIM · desligado";
      fast.setAttribute("aria-pressed", "false");
    }
    disarm();
    const bid = button("Comprar no bid", () => guarded(() => propose(true, displayed().bid)));
    const ask = button("Vender no ask", () => guarded(() => propose(false, displayed().ask)));
    const flatten = button("Zerar + cancelar", () => group("chart.flatten"));
    const cancelAll = button("Cancelar pendentes", () => group("chart.cancel_all"));
    const reverse = button("Inverter", () => group("chart.reverse"));
    const reload = button("Reler mercado SIM", () => sync("sync"));
    buy.className = bid.className = "trade-buy";
    sell.className = ask.className = "trade-sell";
    flatten.className = "trade-flat";
    function quick(buying, keyboard = false) {
      guarded(() => {
        if (studying()) return;
        side.value = buying ? "compra" : "venda";
        kind.value = "market";
        update();
        directEntry = !keyboard && fastScope === scope() && grid.value === "none" && method.value === "ponto_fixo" &&
          !parts.value.trim() && stopTicks.valueAsNumber > (displayed().spread ?? snapshot.spread) && targetTicks.valueAsNumber > 0;
        try { place(); } finally { directEntry = false; }
      });
    }
    function keys(e) {
      if (!quickKeys.checked || !e.altKey || e.repeat || e.ctrlKey || e.metaKey || e.shiftKey ||
          document.hidden || e.target.closest("button,input,select,textarea,[contenteditable]") ||
          !valid() || frozen || busy || moving != null || document.querySelector("dialog[open]")) return;
      const target = { c: buy, v: sell, z: flatten, x: cancelAll }[e.key.toLowerCase()];
      if (!target || target.disabled) return;
      e.preventDefault();
      e.stopPropagation();
      if (target === buy || target === sell) quick(target === buy, true);
      else target.click();
    }
    function quoteButtons(q) {
      const valueBuy = prices(q.ask), valueSell = prices(q.bid);
      if (buyPrice.textContent !== valueBuy) buyPrice.textContent = valueBuy;
      if (sellPrice.textContent !== valueSell) sellPrice.textContent = valueSell;
      bid.disabled = ask.disabled = studying() || q.ask <= q.bid;
      if (kind.value === "market") level.value = prices(side.value === "compra" ? q.ask : q.bid);
    }
    function dashboard() {
      if (!valid() || !snapshot) return;
      const w = own();
      const items = snapshot.intents.filter(i => i.scope === scope() && (i.pending || i.open));
      markTrades();
      const amount = (name, key) => {
        const n = w[key];
        const title = training ? (n ?? "—") + " ticks · " + reais(snapshot.brl.tick) + " por tick e contrato" : "";
        return h("span", { title }, name, h("strong", { class: n > 0 ? "good" : n < 0 ? "bad" : "" },
          training ? reais(w.brl[key]) : n ?? "—"));
      };
      clear(portfolio, h("strong", {}, totals(w)), h("span", {}, w.pending + " pend."),
        amount("Aberto ", "floating"), amount("Realizado ", "realized"));
      clear(risk, h("span", {}, "Risco conjunto ", h("strong", {}, snapshot.reserved_plan + " / " + snapshot.risk_limit), " ticks"),
        h("span", {}, "Livre ", h("strong", {}, snapshot.available)),
        h("meter", { value: snapshot.reserved_plan, max: snapshot.risk_limit, min: 0, "aria-label": "Risco total reservado em ticks" }),
        h("span", {}, "Perda do dia ", h("strong", {}, snapshot.daily_loss), " ticks"),
        h("span", {}, "Risco ", h("strong", {}, snapshot.risk_pct.toLocaleString("pt-BR", { maximumFractionDigits: 3 }) + "%")));
      quoteButtons(displayed());
      buy.disabled = sell.disabled = studying() || frozen || busy;
      cancelAll.disabled = !w.pending;
      reverse.disabled = !!w.pending || w.sides.length !== 1 || items.some(i => i.grid_id) ||
        stopTicks.disabled || targetTicks.disabled ||
        method.value !== "ponto_fixo" || !!parts.value.trim() || grid.value !== "none" ||
        !(stopTicks.valueAsNumber > snapshot.spread && targetTicks.valueAsNumber > 0);
      reverse.title = "Exige um lado, sem pendentes ou grade, saída fixa, stop maior que o spread e alvo positivo.";
      flatten.disabled = !w.open && !w.pending;
      flow.update({ snapshot, wallet: w, locked: busy || frozen || studying(), checkReview,
        items, levels: tradeLevels(items, true), move: moveLevel,
        pick: (buying, n) => guarded(() => {
          propose(buying, n);
          level.focus();
        }),
        manage(number) {
          const row = orders.querySelector('[data-order="' + number + '"]');
          row?.focus();
          row?.scrollIntoView({ block: "center" });
        } });
    }
    async function group(operation) {
      if (busy || !valid() || frozen || moving != null) return;
      const command = { action: operation, request_id: crypto.randomUUID(), scope: scope(), expected_seq: snapshot.seq };
      const invert = operation === "chart.reverse";
      if (invert) {
        if (reverse.disabled || !stopTicks.reportValidity() || !targetTicks.reportValidity()) return;
        command.stop_ticks = stopTicks.valueAsNumber;
        command.target_ticks = targetTicks.valueAsNumber;
      }
      const title = { "chart.flatten": "Zerar e cancelar", "chart.cancel_all": "Cancelar pendentes", "chart.reverse": "Inverter posição" }[operation];
      setBusy(true);
      let submitted = false;
      try {
        const preview = await call("preview", { command });
        if (!valid() || frozen) return;
        const after = preview.wallets.find(w => w.scope === command.scope);
        const entry = invert ? preview.intents.find(i => i.scope === command.scope && i.open) : null;
        const prompt = [title + " em SIM", context.symbol, "Carteira " + own().wallet, "revisão " + command.expected_seq,
          totals(own()), own().pending + " unidades pendentes", "Depois da ação: " + totals(after),
          entry && "stop " + prices(entry.protection.stop) + " e alvo " + prices(entry.protection.target),
          "Bid " + prices(preview.quote.bid) + " / Ask " + prices(preview.quote.ask),
          "Realizado após a ação " + after.realized + " ticks (comissão de 1 tick por unidade e lado)",
          ...trainingSummary(preview, after),
          "Risco conjunto " + preview.reserved_plan + " / " + preview.risk_limit + " ticks", "Somente na carteira SIM selecionada."];
        if (!await confirmTrade(prompt.slice(0,3).join(" · "), prompt.slice(3).filter(Boolean), preview.quote) ||
            !valid() || frozen) return;
        submitted = true;
        const result = await call("confirm", { command });
        if (valid() && !frozen) {
          clear(warning);
          accept(result);
          showReceipt(title + " · revisão " + result.seq);
        }
      } catch (error) {
        if (valid()) {
          clear(warning, errorBox(error));
          if (submitted || error.status === 409) block("Confira a revisão antes de agir. Não haverá reenvio.");
        }
      } finally { setBusy(false); schedule(); }
    }
    function list() {
      clear(preset, h("option", { value: "" }, "Escolha uma saída salva"), saved().map((p, i) =>
        h("option", { value: String(i) }, p.name + " · v" + p.version)));
    }
    async function save() {
      const title = name.value.trim();
      if (!title) { clear(warning, "Dê um nome à pré-configuração."); return; }
      if (![stopTicks, targetTicks, parameter].every(el => el.value && el.reportValidity())) {
        clear(warning, "Confira o stop, alvo e parâmetro."); return;
      }
      const version = 1 + saved().filter(p => p.name === title).length;
      const draft = { scope: scope(), name: title, version, stop: stopTicks.valueAsNumber, target: targetTicks.valueAsNumber,
        method: method.value, parameter: parameter.valueAsNumber, parts: parts.value.trim() };
      setBusy(true);
      actions.disabled = true;
      try {
        clear(warning);
        const data = await call("save_exit", { preset: draft });
        if (!valid()) return;
        accept(data);
        preset.value = String(saved().findIndex(p => p.name === title && p.version === version));
        clear(info, "Pré-configuração salva no diário SIM · v" + version);
      } catch (error) {
        if (valid()) { clear(warning, errorBox(error)); block("Releia o diário para conferir a revisão."); }
      } finally { setBusy(false); schedule(); }
    }
    preset.onchange = () => {
      if (!preset.value) return;
      const p = saved()[Number(preset.value)];
      if (!p) return;
      name.value = p.name;
      method.value = p.method;
      parameter.value = p.parameter;
      stopTicks.value = p.stop;
      targetTicks.value = p.target;
      parts.value = p.parts;
      update();
    };
    function update() {
      if (!snapshot) return;
      const q = displayed();
      const market = ["market", "market_next_open"].includes(kind.value);
      level.disabled = market;
      if (market) level.value = prices(side.value === "compra" ? q.ask : q.bid);
      limit.parentNode.hidden = kind.value !== "stop_limit";
      ttl.disabled = kind.value === "market";
      label.textContent = method.value === "trailing_atr" ? "Múltiplo de ATR" : catalog.policies[method.value][1];
      parameter.parentNode.hidden = !label.textContent;
      targetTicks.disabled = method.value === "alvo_r" || !!parts.value.trim();
      stopTicks.disabled = method.value === "signal_guard";
      adds.parentNode.hidden = spacing.parentNode.hidden = grid.value === "none";
      vector.parentNode.hidden = grid.value !== "gradiente_vetor";
      dashboard();
      start.disabled = busy || frozen || studying();
      study.hidden = training || grid.value === "none" || studying();
      study.disabled = start.disabled;
      if (studying()) {
        clear(info, "Oculte as faixas harmônicas para criar uma nova entrada SIM.");
        return;
      }
      clear(info, grid.value === "none" ? "Shift + clique no preço para criar uma pendente. Arraste as linhas pelo rótulo."
        : "SIM · raiz a mercado ou pendente. As adições aguardam o preenchimento da raiz. " +
          "As parciais usam o saldo da cesta em unidades inteiras. Frações abaixo de uma unidade ficam no último alvo. " +
          "A primeira saída retira as adições pendentes. " + ({
          gradiente_fixo: "Adições contra. Distância fixa em ticks.",
          gradiente_dinamico: "Adições contra. ATR anterior congelado em " + snapshot.quote.atr + " ticks.",
          gradiente_direcional: "Adições a favor por stop. A proteção avança à entrada anterior.",
          gradiente_reposicao: "Até 2 stops a favor. Um retorno por stop, um passo atrás, só após execução.",
          gradiente_vetor: "Uma quantidade por nível, incluindo a entrada. Alvo pela média ponderada. Máximo de cinco unidades SIM.",
          gradiente_reancorado: "ATR inicial de " + snapshot.quote.atr + " ticks. A cada passo a favor, desloca limites e stop até a primeira adição."
        })[grid.value]);
    }
    function pick(e) {
      if (studying() || !valid() || !e.shiftKey || busy || frozen || moving || box.classList.contains("is-drawing")) return;
      const pt = at(e);
      if (!pt?.price) return;
      e.preventDefault();
      e.stopPropagation();
      propose(side.value === "compra", ticks(pt.price));
    }
    function propose(buy, n) {
      if (studying() || moving != null || n < 1) return;
      side.value = buy ? "compra" : "venda";
      const here = buy ? displayed().ask : displayed().bid;
      if (n === here) { clear(info, "Escolha um preço diferente da cotação."); return; }
      kind.value = (n > here) === buy ? (kind.value === "stop_limit" ? "stop_limit" : "stop") : "limit";
      level.value = prices(n);
      update();
      clear(info, "Rascunho · " + catalog.kinds[kind.value] + " a " + prices(n));
    }
    function moveLevel({ item, key, tick, fixed }, price) {
      if (!price || fixed || price === tick || item.scope !== scope()) return;
      const current = item.side === "compra" ? snapshot.quote.bid : snapshot.quote.ask;
      const field = key !== "position" ? key : (price > current) === (item.side === "compra") ? "target" : "stop";
      guarded(() => review(action("chart.move", item.intent_id, { field, price })));
    }
    function guarded(fn) {
      if (busy || frozen || !valid() || document.hidden) return;
      try { fn(); } catch (error) { clear(warning, errorBox(error)); }
    }
    function place(prepareStudy = false) {
      for (const el of [volume, parameter, stopTicks, targetTicks, level, limit, adds, spacing]) {
        if (!el.disabled && !el.parentNode.hidden && (!el.value || !el.reportValidity())) throw new Error("Confira os campos da proposta.");
      }
      const sign = side.value === "compra" ? 1 : -1;
      const entry = ticks(level.valueAsNumber);
      const back = kind.value === "stop_limit" ? ticks(limit.valueAsNumber) : null;
      const ref = back ?? entry;
      const params = { kind: kind.value, side: side.value, account_mode: mode.value, volume: volume.valueAsNumber,
        level: entry, limit_price: back, validity: ttl.disabled ? "gtc" : ttl.value,
        method: method.value, parameter: parameter.valueAsNumber,
        stop: stopTicks.disabled || !stopTicks.valueAsNumber ? null : ref - sign * stopTicks.valueAsNumber,
        target: targetTicks.disabled || !targetTicks.valueAsNumber ? null : ref + sign * targetTicks.valueAsNumber };
      if (parts.value.trim()) params.targets = parts.value.split(",").map(s => {
        const pair = s.trim().match(/^(\d+)@(\d+)(?:\/(\d+))?$/);
        if (!pair) throw new Error("Parciais em percentual@alvo ou percentual@alvo/stop, em ticks.");
        if (pair[3]) params.stop = null;
        return { percent: Number(pair[1]), price: ref + sign * Number(pair[2]),
          ...(pair[3] ? { stop: ref - sign * Number(pair[3]) } : {}) };
      });
      if (windowStart.value !== windowEnd.value) params.calendar = {
        ranges: [[windowStart.valueAsNumber / 60000, windowEnd.valueAsNumber / 60000]],
        weekdays: [0, 1, 2, 3, 4, 5, 6], month_days: Array.from({ length: 31 }, (_, i) => i + 1) };
      const plan = grid.value === "none" ? null : { mode: grid.value, levels: adds.valueAsNumber, distance: spacing.valueAsNumber };
      if (plan?.mode === "gradiente_vetor") plan.volumes = vector.value.split(",").map(Number);
      review(action("chart.place", crypto.randomUUID(), params), plan, prepareStudy);
    }
    function setBusy(value, playbackStep = false) {
      if (value && !playbackStep) pauseReplay();
      if (value) { cycle++; clearTimeout(timer); }
      busy = value;
      actions.disabled = value || frozen;
      reload.disabled = value;
      dashboard();
      next.disabled = value || frozen || live || !snapshot?.remaining;
      replayControls();
      bandChoice.disabled = value || frozen;
      start.disabled = value || frozen || studying();
      study.disabled = start.disabled;
    }
    async function review(command, plan, prepareStudy = false) {
      if (busy || !valid() || frozen) return;
      const started = performance.now();
      setBusy(true);
      const extra = { command, ...(plan ? { grid: plan } : {}) };
      if (command.action === "chart.place" && preset.value !== "") {
        const p = saved()[Number(preset.value)];
        extra.preset = { name: p.name, version: p.version };
      }
      const old = snapshot.intents.find(i => i.intent_id === command.intent_id);
      const instant = directEntry && command.action === "chart.place" && command.kind === "market" && !plan;
      let sent = false;
      async function submit() {
        if (!valid() || frozen || document.hidden || command.scope !== scope()) return;
        if (instant && (command.scope !== fastScope || command.expected_seq !== snapshot.seq)) return;
        const from = instant ? started : performance.now();
        sent = true;
        const data = await call("confirm", extra);
        const ms = Math.round(performance.now() - from);
        if (valid() && !frozen) {
          clear(warning);
          accept(data);
          const receipt = data.intents.find(i => i.intent_id === command.intent_id);
          if (receipt) showReceipt("Recibo #" + receipt.order + " · " + receipt.side + " · " +
            (receipt.reason || receipt.state.replaceAll("_", " ").toLowerCase()) + " · revisão " + data.seq +
            " · " + ms + " ms locais");
        }
      }
      try {
        if (prepareStudy) {
          const draft = await call("study_preview", extra);
          if (!valid() || frozen) return;
          const title = ["Abrir rascunho de backtest", draft.symbol, draft.timeframe].join(" · ");
          const details = [draft.summary, ...draft.notices,
            "Nenhuma ordem ou revisão é criada. O rascunho substitui o formulário do lote."];
          if (await confirmDialog(title, details) && valid() && !frozen) openGradientDraft(draft);
          return;
        }
        // Na mesa sem exposição, só gravamos a cotação observada ao precisar
        // de uma prévia. Nunca adaptar o comando a outro preço ou carteira.
        const seen = displayed();
        if (idle() && !samePrice(seen, snapshot.quote)) {
          const prior = snapshot.seq;
          const observed = await call("sync", { compact: true });
          if (!valid() || frozen) return;
          accept(observed);
          const singleMark = observed.seq === prior+1 && observed.events.at(-1)?.state === "COTACAO";
          if (!singleMark || !idle() || !samePrice(seen, observed.quote)) {
            clear(warning, "Cotação ou carteira alterada. Confira os novos valores antes de agir.");
            return;
          }
          command.expected_seq = observed.seq;
        }
        // O mesmo serviço valida o plano dentro da transação de confirmação.
        // Não pedir uma rodada de prévia descartável no clique já autorizado.
        if (instant) { await submit(); return; }
        const preview = await call("preview", extra);
        if (!valid() || frozen) return;
        const related = preview.intents.filter(i => i.intent_id === command.intent_id || i.grid_id === command.intent_id);
        paint(related, true);
        const summary = related.map(i => {
          const p = i.protection, c = i.chart;
          return [c.after_fill && "Reposição após execução", catalog.kinds[c.kind], i.side, i.open || i.pending || command.volume || old?.pending,
            "a " + prices(i.entry_price ?? c.level), c.limit_price && "limite " + prices(c.limit_price),
            p?.stop && "stop " + prices(p.stop), p?.target && "alvo " + prices(p.target),
            ...((p?.legs || []).map(t => "saída " + t.volume + " a " + prices(t.price) + " / SL " + prices(t.stop ?? p.stop)))].filter(Boolean).join(" · ");
        });
        const operation = { "chart.place": "Simular entrada", "chart.move": "Alterar nível",
          "chart.resize": "Alterar volume", "chart.close": old?.grid_id ? "Fechar grade inteira" : "Encerrar posição", cancel: "Cancelar pendente" };
        const title = [operation[command.action], context.symbol, context.timeframe, "Carteira " + wallet.value].join(" · ");
        const prompt = [(live ? "Mercado observado" : training ? "Treino B3 · preços fictícios" : "Reprodução") +
          " · SIM · revisão " + snapshot.seq,
          "Bid " + prices(preview.quote.bid) + " / Ask " + prices(preview.quote.ask) +
            " · spread " + preview.spread + (preview.spread === 1 ? " tick" : " ticks"),
          extra.preset ? "Saída " + extra.preset.name + " · v" + extra.preset.version : "Saídas do plano",
          ...(plan ? [grid.selectedOptions[0].textContent, info.textContent] : []), ...summary,
          "Risco conjunto estimado " + preview.reserved_plan + " / " + preview.risk_limit + " ticks · " +
            preview.risk_pct.toLocaleString("pt-BR", { maximumFractionDigits: 3 }) + "% do capital SIM",
          "Disponível " + preview.available + " · realizado após a ação " + preview.realized,
          ...trainingSummary(preview, preview.wallets.find(w => w.scope === command.scope)),
          "Comissão SIM 1 tick por unidade por lado. Saltos podem exceder o stop. Exclusivamente local."];
        if (await confirmTrade(title, prompt, preview.quote)) await submit();
      } catch (error) {
        if (valid()) {
          clear(warning, errorBox(error));
          if (sent || error.status === 409) block("Releia o diário. Nenhum comando será repetido.");
        }
      } finally {
        setBusy(false);
        if (valid() && !frozen) { paint(snapshot.intents); schedule(); }
      }
    }
    function paint(items, preview = false) {
      unpaint();
      const owner = series();
      const count = { three: 3, five: 5, eight: 8, twelve: 12 }[bandChoice.value];
      const band = snapshot.harmonic?.[count];
      clear(bandInfo);
      if (count && !band) clear(bandInfo, "Faixa insuficiente para separar os níveis.");
      if (band && owner) {
        clear(bandInfo, "Razão ideal " + band.ratio.toFixed(8) + " · arredondamento para baixo no passo observado.",
          h("div", { class: "harmonic-levels" }, band.levels.map((v, j) => h("span", {}, "H" + j + " · " + prices(v)))));
        band.levels.forEach((v, j) => {
          const line = owner.createPriceLine({ price: Number(prices(v)), color: "#9262cd", lineWidth: 1, lineStyle: 2,
            axisLabelVisible: true, title: "H" + j });
          lines.push({ owner, line });
        });
      }
      if (live && owner && !preview) {
        for (const o of snapshot.cash?.orders || []) {
          if (!o.remaining && o.bought === o.sold) continue;
          const line = owner.createPriceLine({ price: o.limit/100, color: "#9471e9", lineWidth: 2, lineStyle: 2,
            axisLabelVisible: true, title: "SIM H" + o.level });
          lines.push({ owner, line });
        }
      }
      const selected = items.filter(i => i.scope === scope() && (i.open || i.pending));
      const palette = Object.fromEntries(["accent", "good", "bad", "warn"].map(key => [key, cssVar(key)]));
      const levels = tradeLevels(selected);
      // Uma linha por preço compartilhado, um rótulo identificável por perna.
      // A escada agrega a proteção, o gráfico preserva todas as pernas.
      const coincident = new Map();
      for (const row of levels) {
        const key = row.key + "/" + row.tick;
        if (!coincident.has(key)) coincident.set(key, []);
        coincident.get(key).push(row);
      }
      for (const level of levels) {
        if (!owner) break;
        const { item: i, key, tick: n, title, fixed } = level;
        const color = palette[level.color];
        const value = Number(prices(n));
        const group = coincident.get(key + "/" + n);
        const index = group.indexOf(level);
        const shared = group.length > 1;
        const caption = (preview ? "Prévia " : "SIM ") + title + (shared ? " ×" + group.length : "");
        const line = index ? null : owner.createPriceLine({ price: value, color, lineWidth: 2,
          lineStyle: preview || group.every(r => r.item.pending) ? 2 : 0, axisLabelVisible: true, title: caption });
        const prefix = preview ? "Prévia · " : "";
        const handle = button(prefix + title + (shared ? " #" + i.order : " " + prices(n)), () => {});
        handle.title = prefix + "#" + i.order + " · " + title + " " + prices(n);
        handle.className = "market-handle";
        handle.dataset.stage = preview ? "preview" : "confirmed";
        handle.style.borderColor = color;
        handle.disabled = preview || fixed || frozen;
        const fraction = shared ? (index + .5) / group.length :
          ({ stop: .06, target: .43, limit_price: .57 }[key] ?? .88);
        box.append(handle);
        lines.push({ owner, line, handle, value, fraction });
        handle.onpointerdown = e => {
          if (e.button || busy || frozen) return;
          e.preventDefault();
          handle.setPointerCapture(e.pointerId);
          moving = e.pointerId;
        };
        handle.onpointermove = e => {
          if (moving !== e.pointerId) return;
          const point = at(e);
          if (!point?.price) return;
          ghost.hidden = false;
          ghost.style.top = point.y + "px";
          ghost.textContent = "Prévia " + prices(ticks(point.price));
        };
        handle.onlostpointercapture = () => { moving = null; ghost.hidden = true; };
        handle.onpointerup = e => {
          if (moving !== e.pointerId) return;
          moving = null;
          ghost.hidden = true;
          const p = at(e)?.price;
          if (p) moveLevel(level, ticks(p));
        };
      }
      const handles = lines.filter(row => row.handle);
      if (!handles.length) return;
      // Medir em conjunto, uma vez por pintura. A área de preços exclui o
      // eixo e os rótulos de bid/ask, mesmo quando a escada estreita a série.
      for (const row of handles) row.width = row.handle.offsetWidth;
      const track = () => {
        frame = null;
        if (!valid() || owner !== series()) return;
        const rect = owner.getPane().getHTMLElement()?.cells[1]?.getBoundingClientRect();
        if (rect) {
          const bounds = box.getBoundingClientRect();
          const offset = rect.top - bounds.top;
          const placed = [];
          for (const item of handles) {
            const y = owner.priceToCoordinate(item.value);
            const hidden = y == null || y < 0 || y > rect.height;
            if (item.handle.hidden !== hidden) item.handle.hidden = hidden;
            if (hidden) continue;
            const right = Math.max(0, rect.width - item.width - 58);
            const goal = item.fraction * right;
            const near = placed.filter(row => Math.abs(row.y - y) < 25);
            const candidates = [goal, 0, right, ...near.flatMap(row => [row.x - item.width - 4, row.end + 4])];
            const x = candidates.sort((a,b) => Math.abs(a-goal) - Math.abs(b-goal))
              .find(x => x >= 0 && x <= right && near.every(row => x > row.end || x + item.width < row.x)) ?? goal;
            placed.push({ x, y, end: x + item.width });
            const left = Math.round(rect.left - bounds.left + x);
            if (left !== item.left) {
              item.left = left;
              item.handle.style.left = left + "px";
            }
            if (item.top !== offset + y) {
              item.top = offset + y;
              item.handle.style.top = item.top + "px";
            }
          }
        }
      };
      // A biblioteca avisa sobre preço, rolagem, zoom e redimensionamento.
      // Sem alterações, não há leitura contínua da geometria da página.
      const layer = { updateAllViews() {
        if (tracking?.layer === layer && frame == null) frame = requestAnimationFrame(track);
      } };
      tracking = { owner, layer };
      owner.attachPrimitive(layer);
      track();
    }
    function renderOrders() {
      const rows = snapshot.intents.filter(i => i.scope === scope() && (i.pending || i.open));
      clear(orders, ...rows.map(i => {
        const qty = input("Volume da ordem " + i.order, i.pending || i.open, 1, i.pending ? 5 : i.open);
        qty.disabled = !!i.grid_id;
        const edit = (key, n, text) => {
          const boxPrice = input(text + " da ordem " + i.order, n ? prices(n) : "", 0, 1e12);
          boxPrice.step = snapshot.quote.step;
          return [boxPrice, button(text, () => guarded(() => {
            if (boxPrice.value && boxPrice.reportValidity()) review(action("chart.move", i.intent_id,
              { field: key, price: ticks(boxPrice.valueAsNumber) }));
          }))];
        };
        return h("section", { class: "market-order", tabindex: -1, dataset: { order: i.order } },
          h("strong", {}, "#" + i.order + " · " + i.side + " · " + (i.open ? "Posição " + i.open : "Pendente " + i.pending)),
          i.chart.after_fill && h("span", {}, snapshot.intents.some(o => o.intent_id === i.chart.after_fill && o.open)
            ? " · Reposição ativa" : " · Reserva condicional"),
          i.exit_preset && h("span", {}, " · Saída " + i.exit_preset.name + " · v" + i.exit_preset.version),
          h("span", {}, " · " + prices(i.entry_price ?? i.chart.level) + " · " + catalog.kinds[i.chart.kind] + (i.triggered ? " · disparada" : "")),
          h("div", { class: "toolbar" }, qty,
            i.pending && !i.grid_id && button("Mudar volume", () => review(action("chart.resize", i.intent_id, { volume: qty.valueAsNumber }))),
            i.pending ? button("Cancelar pendente", () => review(action("cancel", i.intent_id, {}))) :
              button(i.grid_id ? "Fechar grade" : "Encerrar SIM", () => review(action("chart.close", i.intent_id, { volume: qty.valueAsNumber })))),
          i.open > 0 && !i.grid_id && !i.protection?.legs && button("Stop na entrada", () =>
            guarded(() => review(action("chart.move", i.intent_id, { field: "stop", price: i.entry_price })))),
          !i.grid_id && h("details", {}, h("summary", {}, "Editar níveis"), h("div", { class: "market-form" },
            i.pending && !i.triggered && i.chart.kind !== "market_next_open" && edit("level", i.chart.level, "Entrada"),
            i.chart.limit_price && edit("limit_price", i.chart.limit_price, "Limite"),
            !i.protection?.legs && edit("stop", i.protection?.stop, "Stop"),
            !i.protection?.legs && i.chart.method !== "alvo_r" && edit("target", i.protection?.target, "Alvo"))));
      }));
    }
    function showQuote(q) {
      clearTimeout(expiry);
      if (live) expiry = setTimeout(() => block("Cotação vencida. Atualize para conferir a fonte."),
        Math.max(0, 10000 - (Date.now() - q.stamp)));
      status.dataset.stamp = String(q.stamp);
      clear(status, context.symbol + " · " + context.timeframe + (live ? " · Terminal · Bid " + prices(q.bid) + " / Ask " + prices(q.ask)
        : (training ? " · Treino B3 · " : " · Reprodução · ") + prices(q.bid) + " · faltam " + snapshot.remaining) +
        " · " + new Date(q.stamp).toISOString().slice(0, 19).replace("T", " ") + (live ? " UTC" : training ? " · hora fictícia" : " · eixo do servidor") +
        " · revisão " + snapshot.seq);
    }
    function accept(data) {
      const first = !snapshot;
      const changed = first || snapshot.seq !== data.seq;
      // A marcação a mercado muda o total, mas deve preservar a edição em andamento.
      const structure = rows => JSON.stringify(rows, (key, value) => key === "floating" ? undefined : value);
      const redraw = first || snapshot.cash?.seq !== data.cash?.seq || structure(snapshot.intents) !== structure(data.intents) || frozen;
      const refresh = first || snapshot.presets.length !== data.presets.length || (!snapshot.digest && data.digest);
      const prior = preset.value;
      if (data.observation) {
        if (!idle() || changed || snapshot.book !== data.book) {
          block("Simulação suspensa · confira a revisão e a conta."); return;
        }
        snapshot.presets = data.presets;
        if (refresh) { list(); preset.value = prior; }
        if (!latest || data.quote.stamp >= latest.stamp) {
          latest = data.quote;
          showBars(data, false);
          quoteButtons(latest);
          candle(latest);
        }
        showQuote(displayed());
        return;
      }
      snapshot = data;
      if (refresh) { list(); preset.value = prior; }
      frozen = false;
      const q = data.quote;
      if (live && latest && latest.book !== data.book) {
        block("Simulação suspensa · conta ou contrato diferente. Reabra o gráfico."); return;
      }
      if (first) {
        level.step = limit.step = q.step;
      }
      if (first || (changed && !(latest && latest.stamp > q.stamp))) showBars(data, first);
      candle(latest && latest.stamp > q.stamp ? latest : q);
      if (live) cashStatus(data.cash);
      actions.disabled = busy;
      next.disabled = busy || live || !data.remaining;
      showQuote(q);
      if (live && !changed && !redraw && !refresh) return;
      auditSummary.textContent = "Conta SIM · realizado " + data.realized + " · flutuante " + data.floating +
        " · risco " + data.reserved_plan + " / " + data.risk_limit + " ticks";
      if (redraw) clear(grids,
        data.intents.some(i => i.grid_id) && h("div", { class: "grid-receipt" },
          data.intents.filter(i => i.grid_id && i.grid_id === i.intent_id).map(root => {
            const group = data.intents.filter(i => i.grid_id === root.intent_id);
            const sum = k => group.reduce((a,i) => a+i[k], 0);
            return h("div", {}, h("strong", {}, grid.querySelector('option[value="' + root.plan.mode + '"]')?.textContent || "Grade"),
              " · abertas " + sum("open") + " · pendentes " + sum("pending"),
              sum("open") ? " · stop " + prices(root.protection.stop) + " · alvo " + prices(root.protection.target) : " · encerrada",
              h("div", {}, group.map(i => (i.open ? "● " : i.pending ? "○ " : "– ") +
                (i.open || i.pending || i.filled) + " × " + prices(i.entry_price ?? i.chart.level)).join("    /    ")));
          })));
      if (history.open) renderReceipts();
      if (changed || redraw) update();
      if (redraw) { renderOrders(); paint(data.intents); }
    }
    function renderReceipts() {
      if (!valid() || !snapshot || !history.open) return;
      const data = snapshot;
      if (!data.digest) {
        clear(receipts, "Conferindo o diário completo…");
        if (!busy && !readingNow && !frozen && moving == null) sync("sync", true);
        return;
      }
      clear(receipts,
          h("p", {}, "Revisão " + data.digest.slice(0, 12) + " · líquido fechado " + (data.net ?? "—")),
          data.intents.filter(i => i.exit_preset).map(i => h("div", {}, "#" + i.order + " · Saída " +
            i.exit_preset.name + " · v" + i.exit_preset.version)),
          data.deals.slice().reverse().map(d => h("div", {}, "#" + d.ticket + " · " + (d.entry ? "Saída" : "Entrada") +
            " · " + d.volume + " a " + prices(d.price) + " · bruto " + d.profit + " · comissão " + d.commission)),
          data.events.slice().reverse().map(e => h("div", {}, e.seq + " · " + (e.trigger || e.action) + " · " + e.state)));
    }
    function block(message) {
      cycle++;
      question?.abort();
      clearReceipt();
      disarm();
      latest = null;
      changedPrice = false;
      previousRead = 0;
      cadence.textContent = "";
      frozen = true;
      pauseReplay();
      replayControls();
      next.disabled = true;
      actions.disabled = true;
      clearTimeout(timer);
      clearTimeout(expiry);
      clock.hidden = true;
      clear(status, message);
      dashboard();
      unpaint();
    }
    // Apenas a vela e o relógio seguem a assinatura. O diário valida outra vez
    // fonte, revisão, saldo e cotação em cada prévia e em cada confirmação.
    receive = (q, reason) => {
      if (!live || !valid()) return;
      // Ocultar a aba durante a primeira leitura invalida inclusive a
      // resposta inicial. O retorno exige outra leitura explícita da mesa.
      if (document.hidden) { block("Simulação suspensa · página oculta. Use Reler mercado SIM."); return; }
      if (!snapshot || frozen) return;
      if (!q || q.book !== snapshot.book) {
        block("Simulação suspensa · " + (reason || "Conta ou contrato alterado.")); return;
      }
      if (q.stamp < snapshot.quote.stamp) return;
      const previous = latest || snapshot.quote;
      latest = q;
      // Conferir também a cotação recebida por outros caminhos da mesa.
      checkReview(q);
      if (!busy && moving == null) {
        if (q.bar.time >= previous.bar.time) showBars({ quote: q }, false);
        candle(q);
        if (idle() && (q.bid !== previous.bid || q.ask !== previous.ask)) quoteButtons(q);
      }
      if (idle() && q.bar.time === snapshot.quote.bar.time) return;
      if (!samePrice(q, previous) || snapshot.cash?.orders?.length) {
        changedPrice = true;
        if (!busy && moving == null && !readingNow) sync("sync", true);
      }
    };
    function schedule() {
      clearTimeout(timer);
      if (playing) {
        if (!valid() || busy || frozen || !snapshot?.remaining || document.hidden) return pauseReplay();
        timer = setTimeout(() => {
          if (!playing || !valid() || document.hidden || moving != null || document.querySelector("dialog[open]")) {
            pauseReplay();
            return;
          }
          sync("next", false, true);
        }, Number(pace.value));
        return;
      }
      if (valid() && live && !document.hidden && !frozen && !busy && !readingNow) {
        timer = setTimeout(() => sync("sync", true), changedPrice && moving == null ? 0 : 750);
      }
    }
    async function sync(op, automatic = false, playbackStep = false) {
      if (!valid()) return;
      if (live && document.hidden) { block("Simulação suspensa · página oculta. Use Reler mercado SIM."); return; }
      if (busy || moving != null || (automatic && readingNow)) { schedule(); return; }
      // Uma leitura por vez. A prévia do operador invalida qualquer resposta em trânsito.
      if (!automatic) setBusy(true, playbackStep);
      const reading = ++cycle;
      changedPrice = false;
      if (automatic) readingNow = true;
      try {
        const follow = live && snapshot && (idle() || !history.open) ? { follow_seq: snapshot.seq } : {};
        const data = await call(op, op === "next" ? { seq: snapshot.seq } : automatic ? { compact: true, ...follow } : {});
        if (!valid() || reading !== cycle || moving != null) return;
        if (!automatic) clear(warning);
        if (playing && data.seq > snapshot.seq + 1) {
          pauseReplay();
          toast("Replay pausado · confira a execução ou alteração de ordem nos recibos.");
        }
        accept(data);
        if (live) {
          const now = performance.now();
          const interval = automatic && previousRead ? Math.round(now - previousRead) + " ms" : "medindo";
          previousRead = now;
          cadence.textContent = "Intervalo do diário SIM " + interval + " · idade do tick nessa leitura " +
            Math.round(Date.now() - data.quote.stamp) + " ms";
        }
      } catch (error) {
        if (valid() && reading === cycle) {
          block(`Simulação suspensa · ${context.symbol} ${context.timeframe} · ${live ? "terminal" : training ? "treino B3" : "base local"}`);
          const d = error.data?.diagnostic;
          const inspect = h("a", { href: "#/dados?" + new URLSearchParams({
            symbol: context.symbol, tf: context.timeframe, abrir: "qualidade"
          }) }, "Inspecionar série");
          const stamp = sec => new Date(sec * 1000).toISOString().slice(0, 19).replace("T", " ");
          if (d?.code === "precision" && !live && d.symbol === context.symbol && d.timeframe === context.timeframe) {
            const label = { open: "Abertura", high: "Máxima", low: "Mínima", close: "Fechamento" }[d.field];
            clear(warning, h("div", { class: "notice bad precision-issue" },
              h("strong", {}, error.message),
              h("p", {}, `${label} · ${stamp(d.at)} · ${d.observed}`),
              "Não há precisão comum de 0 a 10 casas nos preços observados.",
              h("p", {}, d.last_compatible == null ? "Sem barra anterior confirmada no trecho." :
                `Última barra compatível em ${stamp(d.last_compatible)}. Horário da série.`),
              inspect, h("p", {}, "Confira a origem, as casas decimais e o passo do contrato. Após corrigir a fonte, use Reler mercado SIM.")));
          } else {
            clear(warning, errorBox(error), live ? h("a", { href: connectionPath }, "Conferir conexão e fuso") : !training && inspect,
              h("p", { class: "hint" }, "Confira a fonte e use Reler mercado SIM antes de agir. O gráfico continua disponível."));
          }
        }
      } finally {
        if (automatic) readingNow = false;
        if (!automatic) setBusy(false);
        schedule();
      }
    }
    for (const el of [kind, side, method, grid]) el.addEventListener("change", update);
    parts.oninput = update;
    for (const el of [method, parameter, parts, stopTicks, targetTicks, name]) {
      el.addEventListener("input", () => { preset.value = ""; });
    }
    wallet.onchange = () => {
      clearReceipt();
      disarm();
      name.value = parts.value = "";
      method.value = "ponto_fixo";
      parameter.value = 1;
      stopTicks.value = 8;
      targetTicks.value = 12;
      list(); update(); renderOrders(); paint(snapshot.intents);
    };
    for (const el of [stopTicks, targetTicks]) el.addEventListener("input", dashboard);
    levels.append(field("Lado", side), field("Ordem", kind), field("Entrada", level), field("Retorno", limit), field("Prazo", ttl));
    const sizes = h("div", { class: "trade-size", role: "group", "aria-label": "Quantidade rápida" },
      [1, 2, 3, 4, 5].map(n => button(String(n), () => {
        volume.value = n; volume.dispatchEvent(new Event("input"));
      })));
    volume.oninput = () => [...sizes.children].forEach((b, i) => b.setAttribute("aria-pressed", String(volume.valueAsNumber === i+1)));
    volume.oninput();
    actions.append(h("div", { class: "market-form" }, field("Carteira", wallet), field("Modo SIM", mode)),
      portfolio, risk, h("div", { class: "market-form trade-inputs" }, field("Unidades", volume),
        field("Stop · ticks", stopTicks), field("Alvo · ticks", targetTicks)), sizes,
      fast,
      h("div", { class: "trade-quick" }, buy, sell, ...(live || training ? [bid, ask] : [])),
      h("div", { class: "trade-exits" }, cancelAll, reverse, flatten));
    const exits = h("details", {}, h("summary", {}, "Pré-configurar saídas"),
      h("div", { class: "market-form" }, field("Método", method), h("label", {}, label, parameter)),
      h("p", { class: "hint" }, "Zero desliga o nível. Parciais em % @ ticks do alvo, separadas por vírgula. Acrescente /ticks para stop individual. Até cinco saídas."),
      parts, name, button("Salvar saída", () => guarded(save)), preset);
    actions.append(levels, exits, h("details", {}, h("summary", {}, "Janela de entrada"),
      field("De", windowStart), field("Até", windowEnd), "Horários iguais permitem o dia todo no relógio da fonte."),
        h("details", {}, h("summary", {}, live ? "Grades · SIM ao vivo" : "Grades · pesquisa"),
          grid, field("Adições", adds), field("Espaçamento · ticks ou múltiplo ATR", spacing), field("Unidades por nível · inicial, adições", vector)),
      ...(live ? [cashView] : [bands]), info, start, study, orders);
    start.className = "primary";
    clear(body, h("div", { class: "trade-mode" }, h("strong", {}, live ? "SIM · Sem envio ao MT5" :
      training ? "Treino B3 · SIM local" : "SIM · Replay"),
      h("span", {}, "REAL bloqueada")), !live && playback,
      actions, h("p", { class: "hint" }, live ?
      "SIM ao vivo · REAL bloqueada. Bid e ask amostrados com a tela aberta. Saltos entre amostras podem ultrapassar o stop." :
      training ? "Preços e volumes fictícios. A simulação usa só as pontas do fechamento. Sem fila ou execução intrabar." :
      "SIM · fechamentos da base. Passo inferido dos preços, sem spread nem trajetória intrabar. O histórico não é mercado ao vivo."),
      h("div", { class: "toolbar" }, reload, h("label", { class: "clock-toggle" }, toggle, "Tempo e % da vela")),
      h("label", { class: "clock-toggle" }, executions, "Marcar entradas (E) e saídas (S)"), h("br"),
      h("label", { class: "clock-toggle" }, quickKeys, "Atalhos com foco no gráfico"),
      h("p", { class: "hint" }, "Alt+C compra, Alt+V vende, Alt+X cancela pendentes e Alt+Z zera e cancela. Sempre com confirmação."),
      audit, h("p", { class: "hint" }, training ?
        "Treino B3 · 1 unidade SIM por contrato. Valores em R$ ilustrativos. Comissão fictícia de 1 tick por lado e contrato. Sem envio ao MT5." :
        "1 unidade SIM · comissão de 1 tick por lado. Saldo em ticks, sem conversão monetária. Sem envio ao MT5."));
    box.addEventListener("click", pick, true);
    box.addEventListener("keydown", keys);
    document.addEventListener("mt5p:theme", recolor);
    await sync("sync");
  }
  return { panel, onPrice: (q, reason) => receive?.(q, reason),
    reset() { selected = null; stop(); panel.open = false; panel.hidden = true; },
    bind(data) {
      selected = { source: data.source, symbol: data.symbol, timeframe: data.timeframe };
      panel.hidden = false;
    } };
}
