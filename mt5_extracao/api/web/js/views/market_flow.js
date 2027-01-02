// Uma estação de leitura por gráfico. O fluxo nunca cria uma intenção.
import { h, clear, api, confirmedPost, fmt, toast, downloadCsv, table as accountTable } from "../core.js";
import { orderColumns, positionColumns } from "./overview.js";
import { connectionPath } from "../destination.js";
import { setText } from "./market_layout.js";
import * as ws from "../ws.js";
import { stepDigits } from "./chart_market.js";
import { marketCharts } from "./market_charts.js";
import { bookHistory } from "./chart_book.js";

const button = (text, onclick, attrs = {}) => h("button", { type: "button", onclick, ...attrs }, text);
const note = text => h("div", { class: "flow-note" }, text);
const price = (n, step) => (n * step).toFixed(stepDigits(step));
const amount = n => n == null ? "—" : fmt.num(n, Number.isInteger(n) ? 0 : 2);
const time = stamp => new Date(stamp).toISOString().slice(11, 23);
const sides = { buy: "Compra", sell: "Venda", unknown: "Sem lado" };
const signed = n => n == null ? "—" : (n > 0 ? "+" : "") + amount(n);
const value = (text, cls = "") => h("strong", { class: "num " + cls }, text);
const td = (text, cls = "") => h("td", { class: cls }, text);
const table = (labels, rows, name) => h("table", { "aria-label": name },
  h("thead", {}, h("tr", {}, labels.map(text => h("th", { scope: "col" }, text)))), h("tbody", {}, rows));
const select = (label, options) => h("select", { "aria-label": label },
  Object.entries(options).map(([value, text]) => h("option", { value }, text)));

function readList() {
  try {
    const names = JSON.parse(localStorage.getItem("mt5p.watch") || "[]");
    if (Array.isArray(names)) return [...new Set(names.filter(n => typeof n === "string"))].slice(0, 8);
  } catch { /* Preferência local danificada. Recriar somente após a edição. */ }
  return [];
}

// O serviço ordena por lado, calcula os acumulados e os totais.
// Aqui só escalamos as barras de volume das colunas visíveis.
function bookColumns(levels, count, accumulated) {
  const book = new Map();
  let max = 0;
  for (const row of levels) {
    if (row.rank > count) continue;
    const side = row.bid != null ? "bid" : "ask";
    const size = accumulated ? row.cumulative : row[side];
    max = Math.max(max, size);
    book.set(row.price, { [side]: size });
  }
  return { book, max };
}

export function marketFlow({ onPrice, options, periods, simOpen, change, market, direct = false }) {
  const symbol = value(""), bid = value("—", "good"), ask = value("—", "bad"), spread = value("—");
  const age = value("—", "flow-age"), source = h("span", { class: "flow-source" });
  const status = h("div", { class: "flow-status" });
  const clockAction = button("Conferir fuso", openClock, { hidden: true, "aria-haspopup": "dialog" });
  const metric = (text, node, title) => h("span", { class: "flow-metric", title }, h("span", {}, text), node);
  const details = button("Tempos", () => toggle("times"));
  const close = value("—");
  const replayPrice = metric("Fechamento", close, "Preço da barra na reprodução SIM");
  const liveMetrics = [metric("Bid", bid, "Melhor compra observada"), metric("Ask", ask, "Melhor venda observada"),
    metric("Spread", spread, "Distância em ticks"), metric("Idade", age, "Idade do tick recebido, com o fuso configurado")];
  const ribbon = h("section", { class: "flow-ribbon", hidden: true, "aria-label": "Mercado do gráfico" },
    symbol, source, liveMetrics, replayPrice, market.bidAsk, details, status, clockAction);
  const menu = h("div", { class: "flow-menu", role: "group", "aria-label": "Ferramentas da mesa" });
  const controls = h("div", { class: "flow-controls" });
  const viewport = h("div", { class: "flow-viewport", tabindex: 0 });
  const info = h("div", { class: "flow-note" });
  const bidTotal = value("", "good"), askTotal = value("", "bad");
  const balance = h("div", { class: "book-balance", hidden: true,
    title: "Soma das quantidades nos níveis visíveis de cada lado do livro. Não inclui negócios nem ordens SIM." },
    bidTotal, askTotal);
  const content = h("div", { class: "flow-content" }, controls, info, balance, viewport);
  const stripControls = h("div", { class: "flow-controls" });
  const stripInfo = h("div", { class: "flow-note" });
  const stripTable = h("div", { class: "flow-viewport", tabindex: 0 });
  const strip = h("section", { class: "trade-tape", hidden: true, "aria-label": "Fita com escada" },
    stripControls, stripInfo, stripTable);
  const dock = h("section", { class: "flow-dock", hidden: true, "aria-label": "Fluxo e ordens" }, menu, content, strip);
  const priceMenu = h("div", { class: "trade-price-menu", popover: "auto", role: "group",
    "aria-label": "Ações no preço do gráfico" });
  if (priceMenu.showPopover) dock.append(priceMenu);
  const closePriceMenu = () => {
    if (priceMenu.isConnected && priceMenu.matches(":popover-open")) priceMenu.hidePopover();
  };
  const names = { depth: "Escada", tape: "Fita", volume: "Volume por preço", watch: "Cotações",
    alert: "Alertas", orders: "Posições e ordens", fills: "Execuções", account: "Conta MT5",
    estimate: "Risco e margem", times: "Tempos" };
  const tabs = {};
  for (const [key, name] of Object.entries(names)) {
    tabs[key] = button(name, () => toggle(key), { "aria-pressed": "false" });
    menu.append(tabs[key]);
  }
  let context, live = false, training = false, tab, current, owner, orders, quoteOff, linkOff, levelFeed, tapeFeed, lastTape, tapeOff;
  let unbind = [], samples = [], interval, frame, pending, paused, anchored, frozenPrice;
  let favorites = readList(), watching = new Map(), alerts = [];
  let charts, clockIssue, clockDialog;
  let estimateId = 0, drag;
  let lastLadder, hadOffers, lastAmounts;
  const offerCells = new Map(), ladderRows = new Map();
  const valid = () => !!context && dock.isConnected;
  const archived = h("span", { hidden: true });
  const recorded = bookHistory(() => !training && (live || !simOpen()) ? context?.symbol : null);
  const nowPrice = () => live ? current : orders?.snapshot.quote;
  const fresh = q => q && (!live || (Date.now() - q.stamp <= 10000 && Date.now() - q.stamp >= -1000));
  const token = (name, item = context.symbol) => [name, "principal", item, ...(name === "watch" ? [] : [context.timeframe])].join(":");
  const side = select("Agressor na fita", { all: "Todos os lados", ...sides });
  const duration = select("Janela dos negócios", { 5: "5 s", 15: "15 s", 30: "30 s", 60: "60 s" });
  const pace = select("Ritmo de leitura do MT5", { standard: "Padrão", fast: "Rápido", eco: "Econômico" });
  if (direct) pace.value = "fast";
  pace.onchange = () => {
    if (!live || tab !== "times") return;
    samples = [];
    cancelAnimationFrame(frame);
    pending = frame = null;
    resume();
    drawTimes();
  };
  duration.value = "60";
  duration.onchange = () => {
    if (tab === "depth") listenTape();
    else setTab(tab);
    duration.focus({ preventScroll: true });
  };
  const size = h("input", { "aria-label": "Volume mínimo na fita", type: "number", step: "any", min: 0, value: 0 });
  const large = h("input", { "aria-label": "Realçar volume a partir de", type: "number", min: 0, step: "any", value: 10 });
  const pause = button("Pausar fita", () => {
    paused = !paused;
    pause.textContent = paused ? "Retomar fita" : "Pausar fita";
    pause.setAttribute("aria-pressed", String(paused));
    if (!paused) lastTape = tapeFeed;
    drawTape();
  });
  const order = select("Ordenar cotações", { symbol: "Ativo", spread: "Menor spread", stamp: "Mais recente" });
  const picker = select("Incluir ativo na lista", {});
  const gridButton = button("Grade de gráficos", () => {
    if (!live || !fresh(current) || charts) return;
    stopTools();
    charts = marketCharts({ host: dock, current, favorites, symbols: options(), periods: periods(), fresh, change,
      onClose() {
        charts = null;
        listen();
        drawList();
        gridButton.focus();
      },
    });
  }, { "aria-haspopup": "dialog" });
  const exposure = new Map();
  const listScope = select("Exposição do terminal", { active: "Ativo do gráfico", all: "Todos os ativos" });
  listScope.onchange = () => drawAccount(true);
  const accountTicket = select("Ticket do MT5 no gráfico", {});
  const onChart = h("span", { class: "flow-native", role: "status" });
  accountTicket.onchange = () => drawAccount(true);
  const historyButton = button("Marcar operações do dia", showHistory, { "aria-pressed": "false" });
  const historyNote = h("span", { class: "flow-native", role: "status" });
  let historyRequest;
  const alertSide = select("Condição do alerta", { above: "Bid ≥", below: "Bid ≤" });
  const alertPrice = h("input", { "aria-label": "Preço do alerta", type: "number", min: 0 });
  const results = h("div", { role: "status" });
  const recenter = button("Centralizar", () => { anchored = null; drawDepth(true); });
  const depthLimit = select("Máximo de níveis por lado da escada", {
    1: "1 nível", 5: "5 níveis", 10: "10 níveis", 20: "20 níveis",
  });
  depthLimit.value = "20";
  depthLimit.onchange = () => drawDepth();
  const accumulated = button("Acumular", () => {
    accumulated.setAttribute("aria-pressed", String(accumulated.getAttribute("aria-pressed") !== "true"));
    drawDepth();
  }, { "aria-pressed": "false", title: "Somar o volume da melhor oferta até o preço de cada linha" });
  const combined = button("Fita e perfil", () => {
    strip.hidden = !strip.hidden;
    combined.setAttribute("aria-pressed", String(!strip.hidden));
    if (strip.hidden) {
      stopTape();
      clear(stripTable);
      clear(stripInfo);
    } else {
      clear(stripControls, !training && duration, side, pause, market.show,
        h("label", {}, "Mínimo ", size), h("label", {}, "Destaque ≥ ", large));
      listenTape();
    }
  }, { "aria-pressed": "false" });
  const pin = button("Fixar preços", () => {
    frozenPrice = !frozenPrice;
    pin.setAttribute("aria-pressed", String(frozenPrice));
    pin.textContent = frozenPrice ? "Seguir preço" : "Fixar preços";
    if (!frozenPrice) drawDepth(true);
  });
  function centerSpread() {
    const bid = viewport.querySelector(".best-bid"), ask = viewport.querySelector(".best-ask");
    if (!bid || !ask) return;
    const header = viewport.querySelector("thead").offsetHeight;
    const middle = (ask.offsetTop + bid.offsetTop + bid.offsetHeight) / 2;
    viewport.scrollTop = middle - (viewport.clientHeight + header) / 2;
  }
  const ladderSize = new ResizeObserver(() => {
    if (tab === "depth" && !frozenPrice && !drag && !viewport.matches(":active")) centerSpread();
  });
  side.onchange = size.oninput = large.oninput = () => drawTape();
  order.onchange = () => drawList();

  // O desvio é uma declaração do operador. Ticks antigos também podem
  // significar mercado fechado. Um instante observado não sugere o fuso.
  function openClock() {
    if (clockDialog || !clockIssue || !live) return;
    if (simOpen()) { toast("Feche a Mesa SIM antes de declarar o fuso."); return; }
    const { feed, server_stamp, offset } = clockIssue;
    const controller = new AbortController(), signal = controller.signal;
    const hours = h("input", { type: "number", min: -14, max: 14, step: .25, required: true,
      placeholder: "UTC ± horas", "aria-label": "Desvio confirmado do servidor em horas" });
    const message = h("p", { role: "status" });
    const apply = button("Declarar fuso", async () => {
      if (!hours.reportValidity() || signal.aborted || feed !== clockIssue?.feed || simOpen()) return;
      apply.disabled = true;
      try {
        const result = await confirmedPost("/api/terminal/connect",
          { action: "clock", feed, offset: hours.valueAsNumber }, { signal });
        if (!result || signal.aborted) return;
        dialog.close();
        toast("Fuso declarado nesta sessão · UTC" + (result.offset >= 0 ? "+" : "") + result.offset + " h.");
        clearQuote("Aguardando cotação com o fuso declarado.");
        resume();
      } catch (error) {
        if (!signal.aborted) message.textContent = error.message;
      } finally { apply.disabled = false; }
    }, { class: "primary" });
    const dialog = h("dialog", { class: "trade-profiles", "aria-label": "Fuso do servidor" },
      h("strong", {}, "Fuso do servidor · " + context.symbol),
      h("p", {}, "Carimbo MT5 observado · " + fmt.serverTime(server_stamp/1000, true) +
        " · fuso aplicado UTC" + (offset >= 0 ? "+" : "") + offset + " h."),
      h("p", {}, "Confira na corretora o desvio vigente em relação a UTC. Uma cotação antiga também pode indicar mercado fechado ou perda de conexão."),
      h("label", {}, "Desvio em horas, em passos de 15 min", hours),
      h("p", { class: "hint" }, "Vale para a leitura e a simulação desta conta até fechar a API. Não muda o relógio do terminal."),
      message, h("div", { class: "toolbar" }, apply, button("Fechar", () => dialog.close())));
    clockDialog = dialog;
    dialog.onclose = () => {
      controller.abort();
      if (clockDialog === dialog) clockDialog = null;
      dialog.remove();
    };
    document.body.append(dialog);
    dialog.showModal();
  }
  function clockState(next) {
    if (clockIssue?.feed !== next?.feed) clockDialog?.close();
    clockIssue = next;
    clockAction.hidden = !next;
  }

  function refreshRibbon() {
    const q = nowPrice();
    const ok = fresh(q);
    if (gridButton.disabled !== !ok) gridButton.disabled = !ok;
    ribbon.classList.toggle("is-stale", !ok);
    if (!live && !training) {
      close.textContent = ok ? price(q.bid, q.step) : "—";
      status.textContent = "Fechamentos · replay sem spread nem livro";
      return;
    }
    setText(bid, ok ? price(q.bid, q.step) : "—");
    setText(ask, ok ? price(q.ask, q.step) : "—");
    const ticks = q?.spread ?? orders?.snapshot.spread;
    setText(spread, ok ? ticks + (ticks === 1 ? " tick" : " ticks") : "—");
    if (training) {
      setText(status, "Ofertas e negócios fictícios · por fechamento");
      return;
    }
    setText(age, ok ? Math.round(Date.now() - q.stamp) + " ms" : "—");
    if (ok) setText(status, "");
  }

  function clearQuote(reason, clock) {
    closePriceMenu();
    clockState(clock);
    stopDrag();
    current = null;
    if (charts) {
      charts.dispose();
      charts = null;
      listen();
    }
    exposure.clear();
    watching.clear();
    levelFeed = null;
    tapeFeed = lastTape = null;
    pending = null;
    cancelAnimationFrame(frame);
    frame = null;
    samples = [];
    refreshRibbon();
    clear(status, reason, " ", h("a", { href: connectionPath }, clock ? "Conferir conexão" : "Conferir conexão e fuso"));
    if (tab === "estimate") {
      estimateId++;
      clear(controls, button("Consultar contrato", () => estimate()));
      clear(viewport);
      info.textContent = reason;
    }
    if (live) onPrice(null, reason);
    if (["depth", "tape", "volume", "watch", "account", "times"].includes(tab)) draw();
  }

  function receive(message) {
    if (!valid() || document.hidden) return;
    const received = Date.now(), before = performance.now();
    const q = message.data;
    if (!q?.available || !fresh(q)) {
      clearQuote(q?.reason || message.message || "Cotação vencida. Confira a fonte.", q?.clock);
      return;
    }
    if ((owner && q.book !== owner) || (orders && q.book !== orders.snapshot.book)) {
      clearQuote("Conta ou contrato alterado. Recarregue o gráfico.");
      return;
    }
    if (current && q.stamp < current.stamp) {
      clearQuote("Relógio retrocedeu. Recarregue o gráfico.");
      return;
    }
    owner = q.book;
    if (clockIssue) clockState();
    current = q;
    // Uma oferta pode mudar e voltar entre dois quadros. A revisão já
    // perdeu a validade mesmo quando só a última cotação será desenhada.
    orders?.checkReview(q);
    let hit = false;
    for (const alert of alerts) {
      if (alert.triggered || (alert.above ? q.bid < alert.ticks : q.bid > alert.ticks)) continue;
      alert.triggered = q.stamp;
      hit = true;
      toast("Alerta · " + q.symbol + " · Bid " + price(q.bid, q.step) + " · " + time(q.server_stamp));
    }
    if (hit) {
      market.alerts(alerts);
      if (tab === "alert") drawAlerts();
    }
    // A biblioteca já agrupa alterações no próximo quadro. Entregar agora
    // permite que a vela, as pontas e a boleta apareçam no mesmo quadro.
    // A medição e a faixa superior usam a última atualização do intervalo.
    onPrice(q);
    pending = { q, received, before };
    if (frame != null) return;
    frame = requestAnimationFrame(() => {
      frame = null;
      if (!valid() || !pending) return;
      const { q, received, before } = pending;
      pending = null;
      refreshRibbon();
      const transport = received - q.sent_at, elapsed = performance.now() - before;
      // Calcular a duração local por observação, antes dos percentis.
      samples.push({ stamp: q.stamp, read: q.read_ms, transport, frame: elapsed,
        local: q.read_ms + transport + elapsed, age: Date.now() - q.stamp });
      if (samples.length > 120) samples.shift();
      if (tab === "depth" && !levelFeed?.available) drawDepth();
    });
  }

  const exportTimes = button("Exportar tempos", () => {
    if (!samples.length) return;
    const part = (label, key) => ({ label, value: sample => Number(sample[key].toFixed(3)) });
    downloadCsv("tempos_mesa.csv", [
      { label: "tick_utc", value: sample => new Date(sample.stamp).toISOString() },
      part("leitura_ms", "read"), part("entrega_ms", "transport"), part("quadro_ms", "frame"),
      part("local_ms", "local"), part("idade_ms", "age"),
    ], samples);
  });
  // A janela de tempos é atualizada durante a leitura. Conservar tabela e
  // linhas evita invalidar a disposição da mesa inteira a cada amostra.
  const timings = [
    ["read", "Leitura e validação do MT5"], ["transport", "API → janela"],
    ["frame", "Recepção → quadro solicitado"], ["local", "Início da consulta → quadro"],
    ["age", "Idade do tick no quadro"],
  ].map(([key, label]) => ({ key, label, cells: [td(""), td(""), td("")] }));
  const timeTable = table(["Parcela", "p50", "p95", "p99"],
    timings.map(({ label, cells }) => h("tr", {}, td(label), cells)), "Tempos da cotação");
  const pingNote = note(""), intervalNote = note(""), waiting = note("Aguardando cotações do terminal.");
  function drawTimes() {
    exportTimes.disabled = !samples.length;
    const hours = current && (current.server_stamp - current.stamp) / 3600000;
    setText(info, "Últimas " + samples.length + " atualizações · ms · relógio local." +
      (current ? " Fuso aplicado UTC" + (hours >= 0 ? "+" : "") + hours + " h." : "") +
      " A idade inclui o fuso e a origem.");
    if (!samples.length) {
      if (waiting.parentNode !== viewport) clear(viewport, waiting);
      return;
    }
    for (const { key, cells } of timings) {
      const list = samples.map(s => s[key]).sort((a, b) => a-b);
      [.5, .95, .99].forEach((pct, i) => setText(cells[i], fmt.num(list[Math.ceil(pct * list.length)-1], 1)));
    }
    const pos = exposure.get("positions");
    const observed = pos?.data.scope;
    const ping = observed && current && observed.feed === current.account &&
      performance.now()-pos.received < 5000 ? observed.ping_ms : null;
    setText(pingNote, "Último ping do MT5 ao servidor de negociação · " + (ping ? fmt.num(ping, 2) + " ms" : "indisponível"));
    setText(intervalNote, "Alvo de " + current.interval_ms + " ms entre consultas de preço. O tempo local exclui a espera pela próxima consulta. " +
      "Monitor físico, aceite e execução na corretora ficam fora da medição.");
    if (timeTable.parentNode !== viewport) clear(viewport, timeTable, pingNote, intervalNote);
  }

  function stopDrag() {
    if (!drag) return;
    const { el, id, row } = drag;
    drag = null;
    row?.classList.remove("book-drop");
    el.classList.remove("book-moving");
    if (el.hasPointerCapture(id)) el.releasePointerCapture(id);
  }

  function levelButton(level) {
    const { item, title, key, tick, fixed } = level;
    const { snapshot, wallet } = orders;
    const entry = key === "level" || key === "position";
    const text = entry ? (item.open ? "Pos. " : "Ord. ") + (item.side === "compra" ? "C " : "V ") +
      (item.open || item.pending) : title;
    const name = "#" + item.order + " · " + title + " a " + price(tick, snapshot.quote.step);
    let moved = false;
    const el = button(text, () => {
      if (!moved && !orders?.locked) orders?.manage(item.order);
      moved = false;
    }, {
      class: "book-level " + level.color, disabled: orders.locked, "aria-label": name,
      title: name + (fixed ? " · gerir na boleta" : " · arrastar para outro preço ou gerir na boleta"),
      dataset: { level: key, order: item.order },
    });
    if (fixed) return el;
    el.classList.add("book-draggable");
    el.onpointerdown = e => {
      if (!e.isPrimary || e.button || orders?.locked || drag) return;
      moved = false;
      el.setPointerCapture(e.pointerId);
      drag = { el, id: e.pointerId, wallet: wallet.scope, seq: snapshot.seq };
    };
    const rowAt = e => {
      const row = document.elementFromPoint(e.clientX, e.clientY)?.closest("tr[data-tick]");
      return viewport.contains(row) ? row : null;
    };
    el.onpointermove = e => {
      if (drag?.id !== e.pointerId) return;
      const rect = viewport.getBoundingClientRect();
      if (e.clientY < rect.top + 32) viewport.scrollTop -= 12;
      if (e.clientY > rect.bottom - 16) viewport.scrollTop += 12;
      const row = rowAt(e);
      if (!row || Number(row.dataset.tick) !== tick) moved = true;
      el.classList.toggle("book-moving", moved);
      drag.row?.classList.remove("book-drop");
      drag.row = row;
      row?.classList.add("book-drop");
    };
    el.onpointerup = e => {
      if (drag?.id !== e.pointerId) return;
      const target = Number(rowAt(e)?.dataset.tick);
      stopDrag();
      if (!target || target === tick) return;
      moved = true;
      if (!orders || orders.locked || orders.snapshot.seq !== snapshot.seq || orders.wallet.scope !== wallet.scope ||
          !fresh(nowPrice())) {
        toast("A revisão mudou durante o arraste. Confira a ordem e o preço novamente.");
        drawDepth();
        return;
      }
      orders.move(level, target);
    };
    el.onlostpointercapture = () => { if (drag?.el === el) stopDrag(); };
    el.onkeydown = e => { if (e.key === "Escape") { moved = true; stopDrag(); } };
    return el;
  }

  function showBalance(totals) {
    balance.hidden = !totals;
    if (!totals) return;
    const portion = pct => pct == null ? "" : " · " + pct + "%";
    setText(bidTotal, "Compra " + amount(totals.bid) + portion(totals.bid_pct));
    setText(askTotal, "Venda " + amount(totals.ask) + portion(totals.ask_pct));
    balance.classList.toggle("both", totals.bid_pct != null);
    balance.style.setProperty("--share", (totals.bid_pct ?? 0) + "%");
  }

  function drawDepth(center = false) {
    if (drag && !orders?.locked && orders?.wallet.scope === drag.wallet && orders.snapshot.seq === drag.seq) return;
    if (drag) {
      stopDrag();
      toast("A carteira mudou. Arraste cancelado.");
    }
    const q = nowPrice();
    if (!fresh(q)) {
      showBalance(null);
      lastLadder = null;
      offerCells.clear();
      ladderRows.clear();
      clear(viewport, note("Sem cotação válida."));
      info.textContent = "";
      return;
    }
    const depth = (live || training) && levelFeed?.available && levelFeed.book === q.book && fresh(levelFeed) ? levelFeed : null;
    const own = orders?.levels || [];
    const description = training ? "Ofertas fictícias · " + time(q.stamp) + "." :
      depth ? "Ofertas MT5 · " + time(depth.sampled_at) + " UTC local." :
      live ? (levelFeed?.reason || "Aguardando ofertas.") + " Escada sem volume." : "Escada do replay · sem livro de ofertas.";
    setText(info, description + (orders ? " C ou V prepara o preço. Arraste para revisar." :
      " Abra a boleta para simular."));
    const cumulative = !!depth && accumulated.getAttribute("aria-pressed") === "true";
    const { book, max } = bookColumns(depth?.levels || [], Number(depthLimit.value), cumulative);
    showBalance(depth?.totals[depthLimit.value]);
    const updateOffer = (cell, n, buying) => {
      const qty = book.get(n)?.[buying ? "bid" : "ask"];
      setText(cell, qty == null ? (buying ? "C" : "V") : amount(qty));
      const width = (qty ? qty / max * 100 : 0) + "%";
      if (cell.style.getPropertyValue("--size") !== width) cell.style.setProperty("--size", width);
    };
    // Os preços adicionais são referências para a boleta. O volume
    // pertence só ao nível publicado, mesmo quando a melhor oferta muda.
    const needsCenter = center || anchored == null ||
      (!frozenPrice && (Math.abs(q.bid - anchored) > 4 || (depth && !hadOffers)));
    const anchor = needsCenter ? q.bid : anchored;
    const levels = new Set([...book.keys(), q.bid, q.ask]);
    for (let n = Math.max(1, anchor-6); n <= anchor+6; n++) levels.add(n);
    for (const i of own) levels.add(i.tick);
    const sorted = [...levels].sort((a,b) => b-a);
    const best = n => (n === q.bid ? "best-bid " : "") + (n === q.ask ? "best-ask" : "");
    const amounts = JSON.stringify([...book]);
    const layout = JSON.stringify([q.book, q.step, sorted, !!depth, cumulative, orders?.locked,
      orders?.wallet.scope, orders?.snapshot.seq, own.map(l => [l.item.order, l.tick, l.key, l.fixed])]);
    // Se o conjunto de preços e a revisão da carteira continuam iguais,
    // mover só o destaque e os volumes. Cada botão mantém o preço, o
    // foco e o alvo de clique durante o deslocamento do spread.
    if (!needsCenter && lastLadder === layout) {
      for (const [n, row] of ladderRows) {
        const name = best(n);
        if (row.className !== name) row.className = name;
      }
      if (amounts !== lastAmounts) {
        for (const [cell, [n, buying]] of offerCells) updateOffer(cell, n, buying);
        lastAmounts = amounts;
      }
      return;
    }
    if (!center && viewport.matches(":active")) return;
    anchored = anchor;
    center = needsCenter;
    offerCells.clear();
    ladderRows.clear();
    const offers = (n, buying) => {
      const label = (buying ? "Comprar" : "Vender") + " a " + price(n, q.step) + " em SIM";
      const cell = button("", () => {
        if (orders && fresh(nowPrice())) orders.pick(buying, n);
      }, { "aria-label": label, title: orders ? label + " · preparar na boleta" : "Abra a boleta SIM para preparar uma ordem",
        disabled: !orders || orders.locked, class: buying ? "book-buy" : "book-sell", dataset: { tick: n } });
      updateOffer(cell, n, buying);
      offerCells.set(cell, [n, buying]);
      return cell;
    };
    const rows = sorted.map(n => {
      const tags = own.filter(i => i.tick === n).map(levelButton);
      const row = h("tr", { class: best(n), dataset: { tick: n } },
        td(offers(n, true)), td(price(n, q.step), "num"), td(offers(n, false)), td(tags));
      ladderRows.set(n, row);
      return row;
    });
    const focus = viewport.contains(document.activeElement) ? document.activeElement.getAttribute("aria-label") : null;
    const previous = viewport.scrollTop;
    const fixed = !center && [...viewport.querySelectorAll("tr[data-tick]")].find(row =>
      row.offsetTop >= previous && levels.has(Number(row.dataset.tick)));
    const offset = fixed ? fixed.offsetTop - previous : 0;
    const prefix = cumulative ? "Σ " : "";
    clear(viewport, table([prefix + "Compra", "Preço", prefix + "Venda", "Minha SIM"], rows, "Escada de preços"));
    hadOffers = !!depth;
    lastLadder = layout;
    lastAmounts = amounts;
    const pinned = fixed && viewport.querySelector('tr[data-tick="' + fixed.dataset.tick + '"]');
    if (pinned) viewport.scrollTop = pinned.offsetTop - offset;
    else centerSpread();
    if (focus) [...viewport.querySelectorAll("button")].find(el => el.getAttribute("aria-label") === focus)?.focus({ preventScroll: true });
  }

  function drawTape() {
    if (tab !== "tape" && tab !== "volume" && strip.hidden) return;
    const feed = lastTape;
    const summary = strip.hidden ? info : stripInfo;
    const output = strip.hidden ? viewport : stripTable;
    if (!feed?.available || !feed.tape?.count || (!paused && !fresh(feed))) {
      market.volume(null);
      summary.textContent = feed?.reason || "Sem negócios confirmados com preço e volume na janela.";
      clear(output, note("O provedor precisa informar negócios. Mudanças no bid e ask não entram na fita."));
      return;
    }
    const t = feed.tape;
    summary.textContent = (paused ? "Pausada · " : "") + feed.window_seconds + " s até " + time(t.end) +
      (training ? " do cenário · " : " do servidor · ") +
      t.count + " negócios · " + amount(t.speed) + "/s · compra " + amount(t.buy) + " · venda " + amount(t.sell) +
      " · sem lado " + amount(t.unknown) + " · delta " + signed(t.delta);
    const p = n => price(n, feed.step);
    if (tab === "volume" || !strip.hidden) market.volume(feed);
    if (tab === "volume") {
      const rows = t.levels.map(r => {
        const total = h("span", { class: "flow-volume" }, amount(r.volume));
        total.style.setProperty("--size", (r.volume * 100 / t.levels[0].volume) + "%");
        return h("tr", {}, td(p(r.price)), td(total), td(amount(r.buy), "good"), td(amount(r.sell), "bad"),
          td(amount(r.unknown)), td(signed(r.delta), fmt.signClass(r.delta)));
      });
      clear(viewport, table(["Preço", "Volume", "Compra", "Venda", "Sem lado", "Delta"], rows, "Volume por preço"),
        note(training ? "Quantidades e agressores fictícios da última vela." :
          "Maiores " + rows.length + " de " + t.level_count + " preços · unidade do provedor. Delta usa só o lado informado."));
      return;
    }
    const minimum = Math.max(0, size.valueAsNumber || 0);
    const threshold = large.valueAsNumber;
    const rows = t.rows.filter(r => (side.value === "all" || r.side === side.value) && r.size >= minimum)
      .map(r => h("tr", { class: threshold > 0 && r.size >= threshold ? "flow-large" : "" },
        td(time(r.stamp)), td(p(r.price)), td(amount(r.size)), td(sides[r.side], r.side === "buy" ? "good" : r.side === "sell" ? "bad" : ""),
        td(signed(r.cumulative), fmt.signClass(r.cumulative))));
    clear(output, rows.length ? table([training ? "Treino" : "Servidor", "Preço", "Volume", "Agressor", "CVD"], rows,
      training ? "Negócios fictícios" : "Negócios do terminal") :
      note("Nenhum negócio atende aos filtros."), note(training ? "CVD da vela fictícia antes dos filtros." : "Filtro nos últimos " + t.rows.length +
        " registros. Volume na unidade do provedor. CVD acumula o delta da janela antes dos filtros."));
  }

  function drawList() {
    const list = favorites.map(name => [name, watching.get(name)]);
    list.sort(([a, x], [b, y]) => {
      if (order.value === "spread") return (x?.spread ?? Infinity)-(y?.spread ?? Infinity);
      if (order.value === "stamp") return (y?.stamp ?? 0)-(x?.stamp ?? 0);
      return a.localeCompare(b);
    });
    info.textContent = "Até oito ativos visíveis no MT5. Selecione o nome para abrir a série e sair da simulação atual.";
    const rows = list.map(([name, q]) => {
      const ok = !!current && fresh(q);
      const remove = button("Remover", () => {
        favorites = favorites.filter(item => item !== name);
        saveList();
      }, { "aria-label": "Remover " + name });
      return h("tr", {}, td(button(name, () => {
        if (current && fresh(watching.get(name))) change(name);
      }, { disabled: !ok || name === context.symbol })),
        td(ok ? price(q.bid, q.step) : "—", "good"), td(ok ? price(q.ask, q.step) : "—", "bad"),
        td(ok ? q.spread : "—"), td(ok ? time(q.server_stamp) : "Indisponível"), td(remove));
    });
    if (!viewport.matches(":active") && !viewport.contains(document.activeElement)) {
      clear(viewport, rows.length ? table(["Ativo", "Bid", "Ask", "Ticks", "Servidor", ""], rows, "Cotações observadas") :
        note("Adicione um ativo para acompanhar a cotação."));
    }
  }

  function saveList() {
    localStorage.setItem("mt5p.watch", JSON.stringify(favorites));
    setTab("watch");
  }

  function drawAlerts() {
    info.textContent = "O alerta segue o bid nesta aba visível e dispara uma vez. Clique com o botão direito no gráfico para marcar um preço. Não envia ordens.";
    clear(viewport, ...alerts.map((item,i) => h("div", { class: "flow-alert" },
      value("Bid " + (item.above ? "≥ " : "≤ ") + item.price),
      item.triggered ? "Atingido às " + time(item.triggered) + " UTC" : "Aguardando",
      button("Excluir", () => { alerts.splice(i, 1); market.alerts(alerts); clear(results); drawAlerts(); }))), results);
  }

  function registerAlert(q, ticks, above) {
    if (!live || document.hidden || !fresh(q) || !Number.isSafeInteger(ticks) || ticks <= 0 || alerts.length >= 12)
      return "Confira cotação, preço e limite de 12 alertas.";
    if (above ? ticks <= q.bid : ticks >= q.bid) return "O bid atual já atende à condição.";
    if (alerts.some(a => !a.triggered && a.ticks === ticks && a.above === above)) return "Esse alerta já está ativo.";
    alerts.push({ ticks, above, price: price(ticks, q.step) });
    market.alerts(alerts);
    return "Alerta criado.";
  }

  function addAlert() {
    const q = nowPrice();
    if (!fresh(q) || !alertPrice.value || !alertPrice.reportValidity() || alerts.length >= 12) {
      clear(results, "Confira cotação, preço e limite de 12 alertas."); return;
    }
    const ticks = Math.round(alertPrice.valueAsNumber / q.step), above = alertSide.value === "above";
    clear(results, registerAlert(q, ticks, above));
    drawAlerts();
  }

  // O menu só prepara um preço. Nunca usa os botões de mercado,
  // mesmo com um clique SIM ativo. Invalidar a ação ao mudar a série.
  function atPrice(event, raw) {
    const q = nowPrice();
    if (!priceMenu.showPopover || !fresh(q) || !valid() || document.hidden || !Number.isFinite(raw)) return;
    const n = Math.round(raw / q.step);
    if (!Number.isSafeInteger(n) || n <= 0) return;
    event.preventDefault();
    const source = context, wallet = orders?.wallet.scope;
    const label = price(n, q.step);
    const option = (text, action, disabled) => button(text, () => {
      closePriceMenu();
      const here = nowPrice();
      if (!valid() || document.hidden || context !== source || !fresh(here) || here.book !== q.book)
        return toast("O mercado mudou. Escolha o preço novamente.");
      action(here);
    }, { disabled });
    const plan = buying => option(buying ? "Preparar compra SIM" : "Preparar venda SIM", () => {
      if (!orders || orders.locked || orders.wallet.scope !== wallet) return toast("Confira a carteira SIM.");
      orders.pick(buying, n);
    }, orders?.locked || n === (buying ? q.ask : q.bid));
    const above = n > q.bid;
    clear(priceMenu, h("strong", {}, source.symbol + " · " + label),
      live && option("Alerta de bid " + (above ? "≥ " : "≤ ") + label, here => {
        const feedback = registerAlert(here, n, above);
        if (tab === "alert") { clear(results, feedback); drawAlerts(); }
        toast(feedback + " · " + label);
      }, n === q.bid),
      orders ? [plan(true), plan(false)] : note("Abra a boleta SIM para preparar uma pendente."),
      button("Fechar", closePriceMenu));
    priceMenu.showPopover();
    priceMenu.style.left = Math.max(4, Math.min(event.clientX, innerWidth - priceMenu.offsetWidth - 20)) + "px";
    priceMenu.style.top = Math.max(4, Math.min(event.clientY, innerHeight - priceMenu.offsetHeight - 12)) + "px";
    priceMenu.querySelector("button:enabled").focus({ preventScroll: true });
  }

  function drawOrders() {
    if (!orders) { info.textContent = "Abra Simular neste gráfico para ver sua carteira local."; clear(viewport); return; }
    const { snapshot, items, wallet } = orders;
    const p = n => n == null ? "—" : price(n, snapshot.quote.step);
    const own = new Set(snapshot.intents.filter(i => i.scope === wallet.scope).map(i => i.intent_id));
    info.textContent = "SIM · Carteira " + wallet.wallet + " · " + wallet.open + " em posição · " + wallet.pending + " pendentes · valores em ticks";
    if (tab === "orders") {
      const rows = items.map(i => h("tr", {}, td("#" + i.order), td(i.open ? "Posição" : "Pendente"), td(i.side),
        td(i.open || i.pending), td(p(i.entry_price ?? i.chart.level)), td(p(i.protection?.stop)), td(p(i.protection?.target)),
        td(signed(i.floating), fmt.signClass(i.floating)),
        td(button("Gerir", () => orders.manage(i.order), { disabled: orders.locked }))));
      clear(viewport, rows.length ? table(["ID", "Estado", "Lado", "Qtd.", "Preço", "Stop", "Alvo", "Aberto", ""], rows, "Minha carteira SIM") :
        note("Sem posições ou ordens pendentes nesta carteira."));
    } else {
      const rows = snapshot.deals.filter(d => own.has(d.intent_id)).reverse().map(d => h("tr", {}, td("#" + d.ticket),
        td(time(d.time_msc)), td(d.entry ? "Saída" : "Entrada"), td(d.type ? "Venda" : "Compra"), td(d.volume),
        td(p(d.price)), td(signed(d.profit)), td(signed(d.commission))));
      clear(viewport, rows.length ? table(["ID", live ? "UTC" : "Série", "Evento", "Lado", "Qtd.", "Preço", "Bruto", "Comissão"],
        rows, "Últimas execuções simuladas") : note("Sem execuções desta carteira nas últimas 50 da mesa."));
    }
  }

  function stopHistory() {
    historyRequest?.abort();
    historyRequest = null;
    historyButton.textContent = "Marcar operações do dia";
    historyButton.setAttribute("aria-pressed", "false");
    historyNote.textContent = "";
    market.history();
  }
  async function showHistory() {
    if (historyRequest) { stopHistory(); return; }
    const scope = exposure.get("positions")?.data.scope;
    if (simOpen() || !fresh(current) || scope?.feed !== current.account) return;
    const request = historyRequest = new AbortController();
    historyButton.textContent = "Ocultar operações do dia";
    historyButton.setAttribute("aria-pressed", "true");
    historyNote.textContent = "Conferindo fatos gravados…";
    try {
      const day = await api("/api/operate/history", { signal: request.signal });
      if (request.signal.aborted) return;
      if (day.available === false) throw new Error(day.error);
      if (simOpen() || !fresh(current) || scope.feed !== current.account ||
          scope.login_text !== String(day.account.login_text ?? day.account.login) || scope.server !== day.account.server) {
        throw new Error("A conta mudou. Confira o terminal.");
      }
      const rows = day.operations.filter(o => o.symbol === current.symbol && o.status !== "incompleta" && !o.reversal).slice(0, 50);
      const count = market.history(rows);
      historyNote.textContent = "MT5 · " + count + " marcas nas velas carregadas · " + rows.length +
        " de até 50 operações gravadas · primeira entrada (E) e saída final (S). " + (day.clock_note || "");
    } catch (e) {
      if (!request.signal.aborted) { stopHistory(); historyNote.textContent = e.message; }
    }
  }

  function showTicket(positions, pending) {
    const prices = new Map();
    if (!simOpen() && current) {
      for (const [name, rows] of [["Posição", positions], ["Ordem", pending]]) {
        for (const r of rows) {
          if (r.symbol !== current.symbol || !r.ticket_text || !(r.price_open > 0)) continue;
          const fields = [[name, r.price_open, "ink"], ["Stop", r.sl, "down"],
            ["Alvo", r.tp, "up"], ["Limite", r.price_stoplimit, "ink"]];
          prices.set(name + " #" + r.ticket_text, fields.filter(([,p]) => Number.isFinite(p) && p > 0));
        }
      }
    }
    const keys = [...prices.keys()];
    const prior = accountTicket.value;
    if (keys.length + 1 !== accountTicket.length || keys.some((k,i) => k !== accountTicket.options[i+1].value)) {
      clear(accountTicket, h("option", { value: "" }, "Sem linhas MT5"),
        keys.map(key => h("option", { value: key }, key)));
      if (prices.has(prior)) accountTicket.value = prior;
    }
    accountTicket.hidden = !keys.length;
    const selected = prices.get(accountTicket.value) || [];
    market.account(selected);
    onChart.textContent = simOpen() ? "Para ver as linhas MT5, saia da mesa SIM." :
      selected.length ? "MT5 · leitura · " + selected.map(([name,n]) => name + " " + n).join(" · ") : "";
  }

  function drawAccount(force = false) {
    const position = exposure.get("positions"), order = exposure.get("orders");
    const scope = position?.data.scope;
    const compatible = msg => msg?.data.available && msg.data.scope?.feed === current?.account &&
      msg.data.scope?.instance === "principal" && performance.now() - msg.received < 5000;
    if (!fresh(current) || !compatible(position) || !compatible(order) ||
        order.data.scope.observed_at_utc !== scope.observed_at_utc) {
      info.textContent = "Somente leitura · aguardando posições e ordens da mesma conta e do mesmo instante.";
      showTicket([], []);
      historyButton.disabled = true;
      stopHistory();
      clear(viewport);
      return;
    }
    if (!force && viewport.dataset.receipt === scope.observed_at_utc && viewport.childElementCount) return;
    viewport.dataset.receipt = scope.observed_at_utc;
    const items = msg => msg.data.items.filter(i => listScope.value === "all" || i.symbol === current.symbol);
    const positions = items(position), orders = items(order);
    showTicket(positions, orders);
    historyButton.disabled = simOpen();
    const ticket = { label: "Ticket", value: r => r.ticket_text ?? String(r.ticket) };
    info.textContent = [scope.trade_mode, scope.margin_mode, scope.currency, "Leitura do terminal",
      fmt.dateTime(scope.observed_at_utc) + " UTC", "Sem comandos sobre estas posições"].filter(Boolean).join(" · ");
    const block = (name, columns, rows, empty) => h("section", { class: "flow-account" },
      h("strong", {}, name + " · " + rows.length), accountTable([ticket, ...columns], rows, { empty }));
    const scroll = [...viewport.querySelectorAll(".flow-account > div")].map(el => el.scrollLeft);
    const field = (name, key) => h("span", {}, name + " ", h("strong", {}, fmt.money(scope[key], scope.currency)));
    const facts = h("div", { class: "flow-balance" }, field("Saldo", "balance"), field("Patrimônio", "equity"),
      field("Margem livre", "margin_free"), field("Resultado", "profit"));
    clear(viewport, facts, block("Posições no MT5", positionColumns(scope.currency), positions, "Nenhuma posição neste recorte."),
      block("Ordens no MT5", orderColumns(), orders, "Nenhuma ordem pendente neste recorte."));
    viewport.querySelectorAll(".flow-account > div").forEach((el,i) => { el.scrollLeft = scroll[i] || 0; });
  }

  async function estimate(order) {
    const id = ++estimateId;
    const q = current;
    const retry = button("Consultar contrato", () => estimate());
    if (!fresh(q)) {
      info.textContent = "Aguarde uma cotação válida para consultar o MT5.";
      clear(controls, retry);
      return;
    }
    const mode = order?.mode.value;
    const fields = order ? { side: order.side.value, [mode]: order[mode].valueAsNumber,
      stop_ticks: order.stop.valueAsNumber, target_ticks: order.target.valueAsNumber } : {};
    if (order && ![order[mode], order.stop, order.target].every(el => el.reportValidity())) return;
    const result = h("div", { role: "status" }, "Consultando o MT5…");
    clear(viewport, result);
    const pending = [...controls.querySelectorAll("input,button,select")];
    for (const el of pending) el.disabled = true;
    try {
      const data = await api("/api/chart/estimate", { method: "POST", body: { ...context, book: q.book, ...fields } });
      if (tab !== "estimate" || id !== estimateId || !valid() || current?.book !== q.book) return;
      info.textContent = [q.symbol, data.account_mode + " · leitura", "tick " + data.tick_size,
        "contrato " + data.contract_size, "volume " + data.volume_min + " a " + data.volume_max,
        "passo " + data.volume_step, "stop mín. " + data.stop_min + " ticks"].join(" · ");
      if (!order) {
        const input = (name, min, value, step = 1, max = 1e6) => h("input", {
          type: "number", "aria-label": name, min, max, value, step, required: true,
        });
        const form = { side: select("Lado da estimativa", { compra: "Compra", venda: "Venda" }),
          mode: select("Dimensionar por", { volume: "Volume MT5", risk_money: "Perda em " + data.currency, risk_pct: "% do saldo" }),
          volume: input("Volume no contrato MT5", data.volume_min, data.volume_min, data.volume_step, data.volume_max),
          risk_money: input("Limite de perda na moeda da conta", .000001, "", "any", 1e12),
          risk_pct: input("Limite de perda em percentual do saldo", .000001, "", "any", 100),
          stop: input("Stop estimado em ticks", 1, Math.max(8, data.stop_min)),
          target: input("Alvo estimado em ticks", 1, Math.max(12, data.target_min)) };
        const size = h("div", { class: "trade-budget" }, form.mode, form.volume);
        clear(controls, form.side, size, h("label", {}, "Stop ", form.stop),
          h("label", {}, "Alvo ", form.target), button("Estimar", () => estimate(form)));
        for (const field of Object.values(form)) field.oninput = () => clear(viewport, note("Parâmetros alterados. Estime novamente."));
        form.mode.onchange = () => {
          size.lastChild.replaceWith(form[form.mode.value]);
          clear(viewport, note(form.mode.value === "volume" ? "Informe o volume do contrato." :
            "Informe o limite de perda bruta no stop. O volume calculado segue o passo do contrato. Não inclui custos ou deslizamento."));
        };
        clear(viewport, note("Distâncias em ticks a partir do preço de entrada. O volume do contrato é independente das unidades SIM. Nenhuma ordem será criada."));
        return;
      }
      const cash = n => fmt.money(n, data.currency);
      const p = n => n.toFixed(data.digits);
      const loss = data.loss_pct_balance;
      const metrics = h("div", { class: "flow-balance" },
        data.risk_budget != null && h("span", {}, "Limite informado ", h("strong", {}, cash(data.risk_budget))),
        h("span", {}, "Perda no stop ", h("strong", {}, loss == null ? "Saldo indisponível" :
          (loss < .0001 ? "< 0,0001" : fmt.num(loss, 4)) + "% do saldo")),
        h("span", {}, "Ganho / perda ", h("strong", {}, data.gain_loss_ratio == null ? "—" : fmt.num(data.gain_loss_ratio, 2))),
        h("span", {}, "Margem livre ", h("strong", {}, data.margin_free == null ? "—" : cash(data.margin_free))));
      const exceeded = data.margin_free != null && data.margin > data.margin_free;
      clear(viewport, table(["Lado", "Entrada", "Stop", "Alvo", "No stop", "No alvo", "Margem"], [
        h("tr", {}, td(data.side + " × " + data.volume), td(p(data.entry)), td(p(data.stop)), td(p(data.target)),
          td(cash(-data.loss), "bad"), td(cash(data.gain), "good"), td(cash(data.margin))),
      ], "Estimativa do terminal"), metrics,
      exceeded && h("div", { class: "flow-note bad", role: "status" }, "A margem estimada supera a margem livre observada."),
      note("Cotação de " + time(data.stamp) + " UTC. Valores brutos em " + data.currency +
        ". Cálculo isolado, sem as demais posições, custos ou deslizamento. Não garante execução nem limita a perda."));
    } catch (error) {
      if (id !== estimateId || tab !== "estimate" || !valid()) return;
      clear(result, note(error.message));
      if (!order) clear(controls, retry);
    } finally {
      for (const el of pending) el.disabled = false;
    }
  }

  function draw() {
    if (!tab) return;
    if (tab === "depth") drawDepth();
    if (tab === "tape" || tab === "volume" || !strip.hidden) drawTape();
    if (tab === "watch") drawList();
    if (tab === "account") drawAccount();
    if (tab === "alert") drawAlerts();
    if (tab === "orders" || tab === "fills") drawOrders();
    if (tab === "times") drawTimes();
  }

  function stopTools() {
    stopHistory();
    market.account();
    accountTicket.value = "";
    onChart.textContent = "";
    charts?.dispose();
    charts = null;
    stopTape();
    lastLadder = lastAmounts = null;
    offerCells.clear();
    ladderRows.clear();
    showBalance(null);
    hadOffers = false;
    estimateId++;
    stopDrag();
    for (const off of unbind) off();
    unbind = [];
    watching.clear();
    exposure.clear();
    levelFeed = null;
  }

  function stopTape() {
    tapeOff?.();
    tapeOff = tapeFeed = lastTape = null;
    market.volume(null);
    paused = false;
    pause.textContent = "Pausar fita";
    pause.setAttribute("aria-pressed", "false");
  }
  function listenTape() {
    stopTape();
    if (training) tapeFeed = lastTape = orders?.snapshot.training;
    drawTape();
    if (!valid() || document.hidden || !live) return;
    tapeOff = ws.subscribe(token("tape"), message => {
      if (!valid() || document.hidden) return;
      const q = message.data;
      tapeFeed = !q?.available || q.book === current?.book ? q : null;
      if (!paused || !tapeFeed?.available) {
        lastTape = tapeFeed;
        drawTape();
      }
    }, { seconds: Number(duration.value) });
  }

  function trainingFrame() {
    levelFeed = tapeFeed = orders?.snapshot.training;
    if (!paused || !tapeFeed) lastTape = tapeFeed;
  }

  function listen() {
    if (training) return trainingFrame();
    if (!live || document.hidden || !valid()) return;
    if (tab === "tape" || tab === "volume" || !strip.hidden) listenTape();
    if (tab === "depth") {
      unbind.push(ws.subscribe(token("depth"), message => {
        if (!valid() || document.hidden) return;
        const q = message.data;
        levelFeed = !q?.available || q.book === current?.book ? q : null;
        drawDepth();
      }));
    } else if (tab === "account" || tab === "times") {
      // Estes tópicos já abastecem os cartões de Operar, sem uma segunda coleta.
      for (const name of (tab === "times" ? ["positions"] : ["positions", "orders"])) {
        unbind.push(ws.subscribe(name + ":principal", message => {
          if (message.type !== "state" || document.hidden) return;
          exposure.set(name, { data: message.data, received: performance.now() });
          if (tab !== "account") return;
          if (!message.data.available || exposure.get("positions")?.data.scope?.observed_at_utc ===
              exposure.get("orders")?.data.scope?.observed_at_utc) drawAccount();
        }));
      }
    } else if (tab === "watch") {
      const known = new Set(options());
      for (const name of favorites) {
        if (!known.has(name) || name.includes(":")) continue;
        unbind.push(ws.subscribe(token("watch", name), message => {
          const q = message.data;
          if (q?.available && current && q.account === current.account) watching.set(name, q);
          else watching.delete(name);
          drawList();
        }));
      }
    }
  }

  function setTab(key) {
    stopTools();
    ladderSize.disconnect();
    tab = key;
    strip.hidden = true;
    clear(stripTable);
    clear(stripInfo);
    clear(stripControls);
    combined.setAttribute("aria-pressed", "false");
    frozenPrice = false;
    anchored = null;
    pin.textContent = "Fixar preços";
    pin.setAttribute("aria-pressed", "false");
    for (const [k, b] of Object.entries(tabs)) {
      b.setAttribute("aria-pressed", String(k === tab));
      b.hidden = !live && !["depth", "orders", "fills"].includes(k) && !(training && ["tape", "volume"].includes(k));
    }
    dock.dataset.tool = key || "";
    clear(controls);
    clear(viewport);
    clear(info);
    viewport.hidden = info.hidden = content.hidden = !key;
    if (!key) return;
    if (key === "depth") {
      ladderSize.observe(viewport);
      controls.append(recenter, pin);
      if (live) controls.append(combined, recorded.open, depthLimit, accumulated);
      if (training) controls.append(combined, depthLimit, accumulated);
    }
    if (key === "times") controls.append(h("label", { title: "O modo rápido usa mais recursos. Vale até sair da tela." },
      "Ritmo ", pace), button("Reiniciar medição", () => { samples = []; drawTimes(); }), exportTimes);
    if (key === "estimate") estimate();
    if (key === "account") controls.append(listScope, accountTicket, historyButton, onChart, historyNote);
    if (!training && (key === "tape" || key === "volume")) controls.append(h("label", {}, "Janela ", duration));
    if (key === "volume") controls.append(market.show);
    if (key === "tape") controls.append(side, h("label", {}, "Mínimo ", size), h("label", {}, "Destaque ≥ ", large), pause);
    if (key === "watch") {
      const choices = options().filter(n => !favorites.includes(n) && !n.includes(":"));
      clear(picker, choices.map(n => h("option", { value: n }, n)));
      if (choices.includes(context.symbol)) picker.value = context.symbol;
      controls.append(picker, button("Adicionar", () => {
        if (favorites.length < 8 && picker.value && !favorites.includes(picker.value)) {
          favorites.push(picker.value);
          saveList();
        }
      }, { disabled: !choices.length || favorites.length >= 8 }), order, gridButton);
    }
    if (key === "alert") {
      const q = nowPrice();
      alertPrice.step = q?.step || "any";
      if (q && !alertPrice.value) alertPrice.value = price(q.bid + 5, q.step);
      controls.append(alertSide, alertPrice, button("Criar alerta", addAlert));
    }
    listen();
    draw();
  }
  function toggle(key) {
    setTab(tab === key ? null : key);
    if (tab) content.scrollIntoView({ block: "nearest" });
  }
  function resume() {
    quoteOff?.();
    stopTools();
    if (document.hidden) {
      clearQuote("Leitura em pausa enquanto a página está oculta.");
      return;
    }
    quoteOff = ws.subscribe(token("quote"), receive, { pace: pace.value });
    listen();
  }
  function reset() {
    closePriceMenu();
    clockState();
    recorded.dispose();
    archived.hidden = true;
    market.reset();
    document.removeEventListener("visibilitychange", resume);
    clearInterval(interval);
    cancelAnimationFrame(frame);
    quoteOff?.();
    linkOff?.();
    quoteOff = linkOff = null;
    live = training = false;
    context = orders = owner = current = pending = frame = null;
    samples = [];
    alerts = [];
    depthLimit.value = "20";
    accumulated.setAttribute("aria-pressed", "false");
    alertPrice.value = "";
    clear(results);
    setTab(null);
    ribbon.hidden = dock.hidden = true;
  }
  function bind(data) {
    reset();
    context = { symbol: data.symbol, timeframe: data.timeframe };
    live = data.source === "terminal";
    training = data.source === "treino";
    ribbon.classList.toggle("is-training", training);
    symbol.textContent = context.symbol;
    source.textContent = live ? "MT5 · leitura" : training ? "Treino B3 · SIM" : "Replay SIM";
    liveMetrics.forEach((metric, i) => { metric.hidden = !live && (!training || i === 3); });
    market.bidAsk.hidden = !live && !training;
    replayPrice.hidden = live || training;
    details.hidden = !live;
    if (training) { setTab(null); return; }
    if (!live) {
      archived.append(recorded.open);
      archived.hidden = simOpen();
      return;
    }
    ribbon.hidden = dock.hidden = false;
    setTab(null);
    refreshRibbon();
    status.textContent = "Aguardando cotação…";
    if (data.symbol.includes(":")) {
      status.textContent = "Símbolo incompatível com o canal de cotações.";
      return;
    }
    document.addEventListener("visibilitychange", resume);
    linkOff = ws.onStatus(({ connected }) => {
      if (!connected && current) clearQuote("Conexão interrompida. Aguardando o terminal.");
    });
    resume();
    interval = setInterval(() => {
      if (!valid() || document.hidden) return;
      if (current && !fresh(current)) clearQuote("Cotação vencida. Aguardando o terminal.");
      charts?.check();
      if (current) age.textContent = Math.round(Date.now() - current.stamp) + " ms";
      if (["times", "watch", "account"].includes(tab) || (levelFeed?.available && !fresh(levelFeed)) ||
          (!paused && tapeFeed?.available && !fresh(tapeFeed))) draw();
    }, 500);
  }
  function update(next) {
    const opening = !orders && !!next;
    orders = next;
    if (!context) return;
    if (tab === "account" && simOpen() && (!accountTicket.hidden || !historyButton.disabled)) {
      showTicket([], []);
      historyButton.disabled = true;
      stopHistory();
    }
    ribbon.hidden = dock.hidden = !live && !orders;
    if (training) {
      market.update(nowPrice() || null);
      refreshRibbon();
      if (!orders) return setTab(null);
      if (opening) {
        setTab("depth");
        if (matchMedia("(min-width: 1200px)").matches) combined.click();
      } else {
        const changed = tapeFeed?.stamp !== orders.snapshot.training?.stamp;
        trainingFrame();
        if (tab === "depth") drawDepth();
        if (changed && !paused) drawTape();
        if (["orders", "fills"].includes(tab)) drawOrders();
      }
      return;
    }
    if (!live) {
      archived.hidden = simOpen() || !!orders;
      if (archived.hidden) recorded.dispose();
      refreshRibbon();
    }
    if (tab === "depth") drawDepth();
    else if (["orders", "fills"].includes(tab)) draw();
  }
  function layoutOptions() {
    const tool = live && ["depth", "tape", "volume", "watch", "times"].includes(tab) ? tab : "";
    const layout = { tool, watch: [...favorites], seconds: Number(duration.value), combined: tool === "depth" && !strip.hidden };
    if (live) layout.reading = {
      ...market.options(), levels: Number(depthLimit.value), cumulative: accumulated.getAttribute("aria-pressed") === "true",
      aggressor: side.value, minimum: size.valueAsNumber || 0, highlight: large.valueAsNumber || 0, watch_sort: order.value,
    };
    return layout;
  }
  function restoreLayout(settings) {
    favorites = [...settings.watch];
    localStorage.setItem("mt5p.watch", JSON.stringify(favorites));
    duration.value = String(settings.seconds);
    if (!live) return;
    const r = settings.reading;
    market.configure(r);
    depthLimit.value = String(r?.levels ?? 20);
    accumulated.setAttribute("aria-pressed", String(r?.cumulative ?? false));
    side.value = r?.aggressor ?? "all";
    size.value = r?.minimum ?? 0;
    large.value = r?.highlight ?? 10;
    order.value = r?.watch_sort ?? "symbol";
    setTab(settings.tool || null);
    if (settings.combined && tab === "depth" && strip.hidden) combined.click();
  }
  return { ribbon, dock, archived, bind, reset, update, atPrice, layoutOptions, restoreLayout,
    latest: () => live && !document.hidden && fresh(current) ? current : null };
}
