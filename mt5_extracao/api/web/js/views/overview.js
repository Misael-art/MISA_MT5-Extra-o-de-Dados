// Visão geral (cockpit, §11.3): terminal, conta, posições e ordens ao vivo, carteira com risco até o stop
// (mt5x portfolio, pela ponte ou pelo retrato do guardião), alertas e a trava PARAR TUDO, robôs, trabalhos,
// atividade e base. Tudo em leitura: nada aqui envia, altera ou cancela ordens.
import { connectionPath, params, reveal } from "../destination.js";
import { collectorLabel, equityPlot } from "./equity.js";
import { api, card, clear, fmt, h, metric, table, viewHeader } from "../core.js";
import { deploymentMonitor } from "./simulation.js";
import * as ws from "../ws.js";

export function positionColumns(currency) {
  return [
    { label: "Ativo", value: (r) => r.symbol },
    { label: "Lado", value: (r) => (r.type === 0 ? "Compra" : r.type === 1 ? "Venda" : String(r.type)) },
    { label: "Volume", num: true, value: (r) => fmt.num(r.volume, 2) },
    { label: "Preço de entrada", num: true, value: (r) => fmt.num(r.price_open, 5) },
    { label: "Preço atual", num: true, value: (r) => fmt.num(r.price_current, 5) },
    { label: "SL", num: true, value: (r) => (r.sl ? fmt.num(r.sl, 5) : "sem SL") , cls: (r) => (r.sl ? "" : "warn") },
    { label: "TP", num: true, value: (r) => (r.tp ? fmt.num(r.tp, 5) : "—") },
    { label: `Resultado ${currency || ""}`, num: true, value: (r) => fmt.signed(r.profit), cls: (r) => fmt.signClass(r.profit) },
    { label: "Swap", num: true, value: (r) => fmt.num(r.swap) },
    { label: "Magic", num: true, value: (r) => r.magic === 0 ? "0 · manual" : String(r.magic_text ?? r.magic ?? "—") },
    { label: "Aberta em (servidor)", value: (r) => fmt.serverTime(r.time) },
  ];
}

export const ORDER_TYPES = ["Compra", "Venda", "Compra limite", "Venda limite", "Compra stop", "Venda stop", "Compra stop-limit", "Venda stop-limit", "Fechar por"];
export function orderColumns() {
  return [
    { label: "Ativo", value: (r) => r.symbol },
    { label: "Tipo", value: (r) => ORDER_TYPES[r.type] || String(r.type) },
    { label: "Volume", num: true, value: (r) => fmt.num(r.volume_current, 2) },
    { label: "Preço", num: true, value: (r) => fmt.num(r.price_open, 5) },
    { label: "SL", num: true, value: (r) => (r.sl ? fmt.num(r.sl, 5) : "—") },
    { label: "TP", num: true, value: (r) => (r.tp ? fmt.num(r.tp, 5) : "—") },
    { label: "Magic", num: true, value: (r) => String(r.magic_text ?? r.magic ?? "—") },
    { label: "Criada (servidor)", value: (r) => fmt.serverTime(r.time_setup) },
  ];
}

export function showAccountExposure(store, topic, box, columns, empty) {
  let snapshot = null;
  let drawn;
  function paint() {
    const account = store.terminal?.account;
    const scope = snapshot?.scope;
    const valid = snapshot?.available && scope && account?.login_text === scope.login_text && account?.server === scope.server;
    const displayed = valid ? snapshot : !snapshot ? "Aguardando dados atuais do terminal."
      : snapshot.reason === "identidade_alterada" || snapshot.available ? "Aguardando dados da conta atual."
      : "Leitura indisponível para esta conta.";
    if (displayed === drawn) return;
    drawn = displayed;
    clear(box, valid ? table(columns(scope.currency), snapshot.items, { empty })
      : h("p", { class: "muted", role: "status" }, displayed));
  }
  const offStore = store.on(paint);
  const offTopic = ws.subscribe(`${topic}:principal`, (message) => {
    if (message.type === "state") {
      snapshot = message.data;
      paint();
    }
  });
  const offConnection = ws.onStatus(({ connected }) => {
    if (!connected) {
      snapshot = null;
      paint();
    }
  });
  paint();
  return () => { offStore(); offTopic(); offConnection(); };
}

export function render(main, { store }) {
  const terminalBox = h("div");
  const accountBox = h("div", { class: "grid cards" });
  const positionsBox = h("div");
  const ordersBox = h("div");
  const activityBox = h("div");
  const monitor = deploymentMonitor(true);
  const robotsBox = h("div");
  const baseBox = h("div");
  const portfolioBox = h("div", {}, h("p", { class: "muted" }, "Carregando a carteira…"));
  const alertsBox = h("div", {}, h("p", { class: "muted" }, "Carregando…"));
  const jobsBox = h("div", {}, h("p", { class: "muted" }, "Carregando…"));
  let timer = null;
  let alive = true;
  const freshness = h("div");
  let cockpit = null;
  const link = (href, label) => h("a", { href }, label);
  const opening = params().get("abrir") === "pendentes";
  const pending = card("Ordens pendentes", ordersBox,
    h("p", { class: "hint" }, "Somente da conta ao vivo. ", link("#/performance?aba=ordens", "Ordens finalizadas")));
  const exposure = h("div", { class: "grid two section home-live" }, card("Posições abertas", positionsBox), pending);
  const service = h("span"), collector = h("span", {}, collectorLabel(null)), checked = h("span"), terminalTitle = h("h2", { role: "status" });
  const actions = h("div", { class: "toolbar" },
    h("a", { class: "btn primary", href: connectionPath }, "Conectar ao MT5"),
    h("a", { class: "btn", href: "#/dados" }, "Explorar base local"),
    link("#/performance?aba=conta", "Consultar histórico"));
  const daily = h("div"), recent = h("div");
  const protection = card("Proteções", alertsBox, link("#/atividade?abrir=auditoria", "Conferir auditoria de segurança"));
  const risk = card("Carteira e risco até o stop", portfolioBox, link(connectionPath, "Verificar instância"));
  const offline = h("p", { class: "hint" }, "Sem leitura da conta, das posições e das ordens pendentes. O risco e a margem atuais não podem ser confirmados.");
  const desk = h("section", { class: "card recovery" },
    h("div", { class: "channel-status" }, service, checked), terminalTitle, terminalBox, actions);
  const history = card("Patrimônio e resultado do dia", daily, recent,
    link("#/performance?aba=patrimonio", "Conferir patrimônio e coleta"));
  const live = h("div", { class: "home-live" }, accountBox);
  const source = h("div", { class: "grid two section" },
    card("Séries locais", baseBox, freshness, link("#/dados", "Conferir cobertura e qualidade")), protection);
  const other = h("div", { class: "grid two section" }, risk, history);
  clear(main, viewHeader("Visão geral"), desk,
    h("div", { class: "channel-status home-stream" }, collector,
      link("#/performance?aba=patrimonio", "Ver coleta"), link("#/performance?aba=simulacao", "SIM · diário local separado")),
    live, source, exposure, other,
    h("div", { class: "grid two section" }, card("Robôs", robotsBox, monitor.element), card("Trabalhos", jobsBox)),
    h("div", { class: "section" }, card("Atividade recente", activityBox)));

  let key, sequence = 0, plot = null, revision = 0;
  const accountKey = a => a?.login_text && a?.server ? JSON.stringify([a.login_text, a.server, a.currency]) : "";
  const offHealth = ws.subscribe("health", message => {
    if (message.type === "state") clear(collector, collectorLabel(message.data.collector));
  });
  const offConnection = ws.onStatus(({ connected }) => {
    service.className = connected ? "good" : "warn";
    clear(service, connected ? "Serviço local conectado." : "Serviço local sem confirmação. Reconectando…");
    if (!connected) {
      revision++;
      cockpit = null;
      clear(collector, collectorLabel(null));
      clear(alertsBox, "Proteções sem confirmação. Aguarde o serviço local.");
      clear(portfolioBox, "Aguardando leitura atual da carteira.");
    }
  });
  async function refreshDay(a) {
    const mine = ++sequence;
    if (!a) return;
    clear(daily, "Consultando fechamentos gravados…");
    const query = new URLSearchParams({ login: a.login_text, server: a.server, period: "today" });
    try {
      const d = await api(`/api/performance?${query}`);
      if (!alive || sequence !== mine) return;
      const today = d.cards?.today;
      const label = today ? "Saídas de " + fmt.isoDate(today.date) : "Saídas do dia";
      const clock = d.window?.offset;
      const reason = d.error || (clock == null ? "Fuso do servidor sem confirmação." : !today?.n ?
        "Sem fechamentos confirmados no período." : null);
      clear(daily, reason ? h("p", { class: "warn" }, reason) : metric(label,
        fmt.signed(today.net), `${d.account_currency || "Moeda sem confirmação"} · ${today.n} fechadas · UTC${clock >= 0 ? "+" : ""}${clock}`,
        fmt.signClass(today.net)),
        h("p", { class: "hint" }, d.last_sync ? "Última leitura gravada em " + fmt.dateTime(d.last_sync.observed_at_utc) + " UTC." :
          "Histórico sem recibo confirmado.", " Cobertura do dia em aberto. ", link("#/performance?aba=conta", "Investigar saídas")),
        h("button", { onclick: () => refreshDay(a) }, "Reler resultado do dia"));
    } catch (error) {
      if (alive && sequence === mine) clear(daily, "Histórico sem leitura. ", error.message,
        h("button", { onclick: () => refreshDay(a) }, "Reler resultado do dia"));
    }
  }
  let sampleReady = false, reading = false;
  async function refreshSamples() {
    if (reading || !key || !alive) return;
    const requested = key, mine = revision;
    reading = true;
    try {
      const d = await api("/api/equity");
      if (!alive || requested !== key || mine !== revision) return;
      if (!d.available || JSON.stringify([d.scope.login, d.scope.server, d.scope.currency]) !== key) {
        plot?.(); plot = null; sampleReady = false;
        clear(recent, d.reason || "Aguardando confirmação da conta.");
        return;
      }
      const points = d.items.filter(r => r.instance === d.scope.instance);
      const last = points.at(-1);
      if (last?.received_ms === sampleReady) return;
      sampleReady = last?.received_ms;
      plot?.(); plot = null;
      clear(recent, last ? h("p", { class: "hint" },
        `Última amostra da principal na janela · ${new Date(last.received_ms).toISOString().slice(0, 19).replace("T", " ")} UTC · ${fmt.money(last.equity, d.scope.currency)}`) :
        h("p", {}, "Nenhuma amostra da principal entre os registros recentes."));
      if (last) plot = equityPlot(recent, points);
    } catch (error) {
      if (alive && requested === key && mine === revision) {
        plot?.(); plot = null; sampleReady = false;
        clear(recent, "Amostras sem leitura. ", error.message);
      }
    } finally {
      reading = false;
      if (alive && key && requested !== key) refreshSamples();
    }
  }
  const renderTerminal = (t) => {
    const ok = t?.state === "conectado", a = ok ? t.account : null;
    const next = accountKey(a);
    const title = !t ? "Conferindo a instância principal…" : !ok ? "Terminal indisponível" :
      next ? "Terminal conectado · somente leitura" : "Terminal conectado · conta sem identificação";
    if (title !== terminalTitle.textContent) {
      clear(terminalTitle, title);
      actions.firstChild.textContent = ok ? "Conferir conexão" : "Conectar ao MT5";
      clear(terminalBox, !next ? offline : h("p", {}, "As informações ao vivo vêm da instância principal."));
      desk.classList.toggle("online", !!next);
    }
    clear(checked, t ? "Principal · " + fmt.dateTime(t.checked_at) + " UTC" : "Principal · sem atualização");
    exposure.hidden = !next && !opening;
    live.hidden = !next;
    if (next !== key) {
      key = next;
      revision++; sequence++; sampleReady = false;
      plot?.(); plot = null;
      clear(recent); clear(daily);
      if (cockpit?.portfolio?.source === "bridge" || next) {
        cockpit = null; clear(portfolioBox, "Conferindo nova leitura…");
        clear(alertsBox, "Conferindo as proteções…");
      }
      if (next) { refreshDay(a); refreshSamples(); }
      else clear(daily, "A coleta requer conta, servidor e moeda confirmados.");
    }
    if (!next) { clear(accountBox); return; }
    clear(accountBox,
      metric("Saldo", fmt.money(a.balance, a.currency)),
      metric("Patrimônio", fmt.money(a.equity, a.currency), "Leitura do terminal (account_info)."),
      metric("Resultado flutuante", fmt.signed(a.profit), a.currency, fmt.signClass(a.profit)),
      metric("Margem livre", fmt.money(a.margin_free, a.currency), a.margin_level ? `Nível de margem ${fmt.num(a.margin_level, 0)}%` : ""),
      metric("Conta", `${a.login_text ?? a.login}`, `${a.server} · ${a.trade_mode} · ${a.margin_mode}`));
  };
  renderTerminal(store.terminal);
  const offStore = store.on((s, keys) => { if (keys.includes("terminal")) renderTerminal(s.terminal); });
  if (opening) reveal(pending.querySelector("h2"), "start");

  const offPositions = showAccountExposure(store, "positions", positionsBox, positionColumns, "Nenhuma posição aberta.");
  const offOrders = showAccountExposure(store, "orders", ordersBox, orderColumns, "Nenhuma ordem pendente.");
  const events = [];
  let activityIncomplete = false;
  const drawActivity = () => clear(activityBox,
    activityIncomplete ? h("p", { class: "muted", role: "status" }, "Há uma lacuna no histórico da sessão.") : null,
    events.length ? h("ul", {}, events.map((e) => h("li", {}, h("span", { class: "muted" }, e.time.slice(11), " "),
      `${e.kind}: ${e.message}`))) : h("p", { class: "muted" }, "Aguardando eventos…"));
  const offActivity = ws.subscribe("activity", (m) => {
    if (m.gap || m.type === "gap") {
      events.length = 0;
      activityIncomplete = true;
    }
    if (m.type === "event" && !events.some((x) => x.seq === m.data.seq)) {
      events.unshift(m.data);
      events.length = Math.min(events.length, 8);
    }
    drawActivity();
  });
  drawActivity();
  api("/api/activity?limit=10").then((d) => {
    if (activityIncomplete) return;
    for (const e of d.events.slice(-8).reverse()) if (!events.some((x) => x.seq === e.seq)) events.push(e);
    events.sort((a, b) => b.seq - a.seq);
    events.length = Math.min(events.length, 8);
    drawActivity();
  }).catch(() => {});

  clear(robotsBox, h("p", { class: "muted" }, "Carregando catálogo…"));
  const loadStatus = () => api("/api/activity/status").then((st) => {
    clear(freshness,
      st.base.stale.length > 0 && h("details", { class: "warn" },
        h("summary", {}, `Séries desatualizadas (${fmt.int(st.base.stale.length)}) · revisar`),
        h("p", { class: "hint" }, "Confira a janela antes de testar. Abra a qualidade da série para preparar a atualização."),
        h("ul", {}, st.base.stale.map(i => h("li", {}, link("#/dados?" + new URLSearchParams({
          abrir: "qualidade", symbol: i.symbol, tf: i.timeframe }), `${i.symbol} ${i.timeframe}`))))),
      st.specs_missing.length > 0 && h("p", { class: "hint" },
        link("#/atividade?abrir=contratos", `Contratos ausentes (${fmt.int(st.specs_missing.length)})`),
        " · lotes e valores podem ser aproximados."));
    const r = st.robots;
    clear(robotsBox,
      h("p", {}, `${r.total} robô(s) no catálogo (${r.mql5} MQL5, ${r.python} Python). `, h("a", { href: "#/robos" }, "Abrir Robôs")),
      h("p", {}, "Por estágio: " + (Object.entries(r.by_stage).map(([k, n]) => `${k} ${n}`).join(", ") || "—") + `. Validações: ${st.validations.total} gravada(s), ${st.validations.approved} aprovada(s).`),
      h("p", { class: "hint muted" }, "Robôs em operação no terminal chegam na F8."));
    drawAlerts();
  }).catch((e) => clear(robotsBox, h("p", { class: "bad" }, e.message)));
  loadStatus();
  let hadActive = false;

  // --- carteira (mt5x portfolio) e alertas ---------------------------------------------------------------------
  const money = (v, cur) => (v === null || v === undefined ? "—" : fmt.money(v, cur));
  function drawPortfolio() {
    const c = cockpit.portfolio;
    if (!c.available) {
      clear(portfolioBox, h("p", { class: "muted" }, c.source === "bridge" ?
        "O terminal não confirmou a exposição. A leitura será repetida." : "Sem retrato local do guardião."),
        h("p", { class: "hint" }, "O limite diário e a perda usada pela proteção exigem o serviço de risco."));
      return;
    }
    const p = c.portfolio;
    const guardian = c.source === "guardian";
    const cur = p.currency || "";
    const t = guardian ? { balance: p.balance, equity: p.equity, floating: p.floating, risk_open: p.risk_open, risk_pending: p.risk_pending,
      risk_complete: p.risk_complete, positions: (p.positions || []).length, orders: (p.orders || []).length } : p.totals;
    const total = c.risk_money;
    const limit = c.limit_pct;
    clear(portfolioBox,
      h("p", { class: "hint" }, guardian ? `Retrato gravado da conta ${c.login_text} · ${p.updated || "horário desconhecido"} (servidor). Pode estar desatualizado.` :
        `Ponte · conta ${c.login_text} · ${p.server} · ${p.demo ? "DEMO" : "REAL"} · ${p.hedging ? "hedging" : "netting"}`),
      h("p", { class: "hint" }, "Consulta em " + fmt.dateTime(cockpit.checked_at) + " UTC."),
      !guardian && h("p", {}, limit && c.risk_pct != null ? [
        h("meter", { min: 0, max: limit, value: c.risk_pct, "aria-label": "Risco observado até o stop em relação ao limite" }),
        ` ${fmt.num(c.risk_pct)}% do saldo · limite de referência ${fmt.num(limit)}%`] :
        limit ? "Risco sem confirmação para comparar ao limite." : "Sem limite agregado informado."),
      h("p", { class: "hint" }, "A comparação até o stop é informativa. Perda e bloqueio pelo limite diário dependem da integração de risco."),
      h("div", { class: "grid cards" },
        metric("Estado", p.state || "—", p.reason || "", p.state && p.state !== "NORMAL" ? "warn" : ""),
        metric("Risco até o stop", money(total, cur), `${money(t.risk_open, cur)} nas posições e ${money(t.risk_pending, cur)} nas ordens` +
          (c.risk_pct != null ? ` · ${fmt.num(c.risk_pct, 2)}% do saldo` : "") + (t.risk_complete ? "" : " · INCOMPLETO"), t.risk_complete ? "" : "warn"),
        metric("Flutuante", fmt.signed(t.floating), cur, fmt.signClass(t.floating)),
        metric("Posições e ordens", `${t.positions} · ${t.orders}`, guardian ? "" : `${t.without_stop} sem stop · ${t.manual} manual(is) ou sem dono`, !guardian && t.without_stop ? "bad" : "")),
      !guardian && p.exposures?.length ? table([
        { label: "Exposição", value: x => x.symbol },
        { label: "Lotes de compra", num: true, value: x => fmt.num(x.buy_volume) },
        { label: "Lotes de venda", num: true, value: x => fmt.num(x.sell_volume) },
        { label: "Posições C / V", value: x => `${x.buy_positions} / ${x.sell_positions}` },
        { label: "Pendentes C / V", value: x => `${x.buy_orders} / ${x.sell_orders}` },
      ], p.exposures, { maxHeight: "15rem" }) : null,
      !guardian && p.by_owner && p.by_owner.length ? table([
        { label: "Dono", value: (g) => g.owner }, { label: "Posições", num: true, value: (g) => String(g.positions) },
        { label: "Ordens", num: true, value: (g) => String(g.orders) }, { label: "Lotes", num: true, value: (g) => fmt.num(g.volume) },
        { label: "Ativos", value: (g) => g.symbols.join(", ") }, { label: "Resultado", num: true, value: (g) => fmt.signed(g.profit), cls: (g) => fmt.signClass(g.profit) },
        { label: "Risco", num: true, value: (g) => t.risk_complete ? money(g.risk_money, cur) : "incompleto" }], p.by_owner, { maxHeight: "260px" }) : null);
  }
  function drawAlerts() {
    const items = [];
    if (cockpit) {
      const k = cockpit.kill_switch;
      items.push([k.active ? "bad" : k.known ? "good" : "warn", k.known ? k.message :
        "Trava PARAR TUDO sem confirmação. Confira a instalação e a pasta compartilhada do MT5."]);
      const c = cockpit.portfolio;
      if (c.available) {
        const p = c.portfolio;
        if (p.state && p.state !== "NORMAL") items.push(["warn", `Carteira em ${p.state}${p.reason ? `: ${p.reason}` : ""}.`]);
        const t = p.totals || {};
        if (t.without_stop) items.push(["bad", `${t.without_stop} posição(ões) ou ordem(ns) sem stop.`]);
        if (p.risk_complete === false || t.risk_complete === false) items.push(["warn", "Risco até o stop incompleto: exposição ou cálculo indisponível."]);
        for (const [symbol, who] of Object.entries(p.shared_symbols || {})) items.push(["warn", `${symbol} tem mais de um dono (${who.join(", ")})${p.hedging ? "." : ": em conta netting eles dividem uma posição."}`]);
        if (c.source === "guardian") items.push(["warn", "Carteira vinda do retrato do guardião, não da ponte ao vivo."]);
      }
    }
    if (!cockpit) items.push(["warn", "Proteções aguardando confirmação."]);
    clear(alertsBox, h("ul", {}, items.map(([cls, text]) => h("li", { class: cls }, text))),
      h("p", { class: "hint" }, "REAL bloqueada no Plus. A emergência SIM atua só no simulador."),
      cockpit && h("p", { class: "hint" }, "Consulta em " + fmt.dateTime(cockpit.checked_at) + " UTC."));
  }
  async function loadCockpit() {
    const mine = revision;
    try {
      const d = await api("/api/cockpit");
      if (!alive) return;
      const c = d.portfolio;
      if (mine === revision) {
        if (c.available && c.source === "bridge" && JSON.stringify([c.login_text, c.portfolio.server, c.portfolio.currency]) !== key) {
          d.portfolio = { available: false, source: "bridge" };
        }
        cockpit = d; drawPortfolio(); drawAlerts();
      }
    } catch (e) {
      if (alive && mine === revision) {
        cockpit = null; drawAlerts();
        clear(portfolioBox, h("p", { class: "bad" }, "A carteira não pôde ser relida. ", e.message));
      }
    }
    refreshSamples();
    try {
      const jobs = (await api("/api/activity/jobs")).items;
      const active = jobs.filter((j) => j.active);
      if (hadActive && !active.length) loadStatus();       // um trabalho terminou: validações e estágios mudam
      hadActive = active.length > 0;
      clear(jobsBox, active.length
        ? h("ul", {}, active.map((j) => h("li", {}, h("a", { href: j.link }, j.kind_label), ` · ${j.title} · ${j.total ? `${j.current ?? 0}/${j.total}` : j.stage}`)))
        : h("p", { class: "muted" }, `Nenhum trabalho em andamento${jobs.length ? ` (${jobs.length} terminado(s) nesta sessão)` : ""}.`),
        h("p", { class: "hint" }, h("a", { href: "#/atividade" }, "Abrir a fila em Atividade")));
    } catch (e) { clear(jobsBox, h("p", { class: "bad" }, e.message)); }
    if (alive) timer = setTimeout(loadCockpit, 5000);
  }
  loadCockpit();
  async function loadBase() {
    clear(baseBox, "Conferindo a base…");
    try {
      const inv = await api("/api/data/inventory");
      if (!alive) return;
      if (!inv.available) throw new Error(inv.message);
      const symbols = new Set(inv.items.map(i => i.symbol));
      clear(baseBox, inv.items.length ? [
        h("p", { class: "hint" }, `${fmt.int(symbols.size)} ativos · ${fmt.int(inv.items.length)} séries · fim em ${inv.time_basis === "utc" ? "UTC" : "hora do servidor"}`),
        h("ul", { class: "series-index" }, inv.items.slice(0, 5).map(i =>
          h("li", {}, link("#/dados?" + new URLSearchParams({ abrir: "qualidade", symbol: i.symbol, tf: i.timeframe_name }),
            `${i.symbol} ${i.timeframe_name || i.timeframe}`),
            h("span", {}, fmt.int(i.rows) + " barras"), h("span", {}, fmt.dateTime(i.end)))))
      ] : "Base sem séries de barras. Abra Dados para conferir as fontes.");
    } catch (error) {
      clear(baseBox, error.message, h("button", { onclick: loadBase }, "Reler séries"));
    }
  }
  loadBase();
  return () => { plot?.(); offConnection(); offHealth(); monitor.dispose(); alive = false; clearTimeout(timer); offStore(); offPositions(); offOrders(); offActivity(); };
}
