// Visão geral (cockpit, §11.3): terminal, conta, posições e ordens ao vivo, carteira com risco até o stop
// (mt5x portfolio, pela ponte ou pelo retrato do guardião), alertas e a trava PARAR TUDO, robôs, trabalhos,
// atividade e base. Tudo em leitura: nada aqui envia, altera ou cancela ordens.
import { api, card, clear, fmt, h, metric, soonCard, table, viewHeader } from "../core.js";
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
    { label: "Magic", num: true, value: (r) => (r.magic ? String(r.magic) : "0 · manual") },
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
  let status = null;
  let cockpit = null;
  clear(main, viewHeader("Visão geral", "Cockpit da instância conectada, em leitura. Dados ao vivo chegam pelo canal em tempo real; quando o terminal está indisponível, a tela diz isso em vez de mostrar números antigos como atuais."),
    terminalBox, accountBox,
    h("div", { class: "grid two section" }, card("Posições abertas", positionsBox), card("Ordens pendentes", ordersBox)),
    h("div", { class: "grid two section" },
      card("Carteira e risco até o stop", h("p", { class: "hint" }, "O mesmo de mt5x portfolio: todas as posições e ordens, de quem são e quanto arriscam até o stop."), portfolioBox),
      card("Alertas e travas", alertsBox)),
    h("div", { class: "grid two section" }, card("Robôs", robotsBox, monitor.element), card("Trabalhos", jobsBox)),
    h("div", { class: "grid two section" }, card("Atividade recente", activityBox),
      soonCard("Patrimônio do dia", "Curva de 1 s por instância a partir do coletor residente (MP-PERF-01). Perda do dia × limite e stop global chegam com a Safety (MP-RSK-01, F3/F6).", "F3")),
    h("div", { class: "section" }, card("Base de dados", baseBox)));

  const renderTerminal = (t) => {
    if (!t) {
      clear(terminalBox, h("p", { class: "muted", role: "status" }, "Aguardando o estado atual do terminal."));
      clear(accountBox, metric("Conta", "—", "Aguardando atualização."));
      return;
    }
    const ok = t.state === "conectado";
    clear(terminalBox, h("div", { class: `notice ${ok ? "info" : ""}`, role: "status" },
      ok ? h("strong", {}, "Terminal conectado · ") : null, t.message,
      !ok ? h("span", {}, " ", h("a", { href: "#/configuracoes" }, "Conectar em Configurações → Conexão")) : null));
    const a = t.account;
    if (!a) {
      clear(accountBox, metric("Conta", "—", "Sem conta lida agora."));
      return;
    }
    clear(accountBox,
      metric("Saldo", fmt.money(a.balance, a.currency)),
      metric("Patrimônio", fmt.money(a.equity, a.currency), "Leitura do terminal (account_info)."),
      metric("Resultado flutuante", fmt.signed(a.profit), a.currency, fmt.signClass(a.profit)),
      metric("Margem livre", fmt.money(a.margin_free, a.currency), a.margin_level ? `Nível de margem ${fmt.num(a.margin_level, 0)}%` : ""),
      metric("Conta", `${a.login_text ?? a.login}`, `${a.server} · ${a.trade_mode} · ${a.margin_mode}`));
  };
  renderTerminal(store.terminal);
  const offStore = store.on((s) => renderTerminal(s.terminal));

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
    status = st;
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
    if (!c.available) { clear(portfolioBox, h("p", { class: "muted" }, `Indisponível: ${c.message}`)); return; }
    const p = c.portfolio;
    const guardian = c.source === "guardian";
    const cur = p.currency || "";
    const t = guardian ? { balance: p.balance, equity: p.equity, floating: p.floating, risk_open: p.risk_open, risk_pending: p.risk_pending,
      risk_complete: p.risk_complete, positions: (p.positions || []).length, orders: (p.orders || []).length } : p.totals;
    const total = t.risk_open === null || t.risk_open === undefined || t.risk_pending === null || t.risk_pending === undefined ? null : t.risk_open + t.risk_pending;
    clear(portfolioBox,
      h("p", { class: "hint" }, guardian ? c.message : `Pela ponte, ao vivo: conta ${p.login} (${p.server}, ${p.demo ? "DEMO" : "REAL"}, ${p.hedging ? "hedging" : "netting"}).`),
      h("div", { class: "grid cards" },
        metric("Estado", p.state || "—", p.reason || "", p.state && p.state !== "NORMAL" ? "warn" : ""),
        metric("Risco até o stop", money(total, cur), `${money(t.risk_open, cur)} nas posições e ${money(t.risk_pending, cur)} nas ordens` +
          (t.risk_pct !== undefined && t.risk_pct !== null ? ` · ${fmt.num(t.risk_pct, 2)}% do saldo` : "") + (t.risk_complete ? "" : " · INCOMPLETO"), t.risk_complete ? "" : "warn"),
        metric("Flutuante", fmt.signed(t.floating), cur, fmt.signClass(t.floating)),
        metric("Posições e ordens", `${t.positions} · ${t.orders}`, guardian ? "" : `${t.without_stop} sem stop · ${t.manual} manual(is) ou sem dono`, !guardian && t.without_stop ? "bad" : "")),
      !guardian && p.by_owner && p.by_owner.length ? table([
        { label: "Dono", value: (g) => g.owner }, { label: "Posições", num: true, value: (g) => String(g.positions) },
        { label: "Ordens", num: true, value: (g) => String(g.orders) }, { label: "Lotes", num: true, value: (g) => fmt.num(g.volume) },
        { label: "Ativos", value: (g) => g.symbols.join(", ") }, { label: "Resultado", num: true, value: (g) => fmt.signed(g.profit), cls: (g) => fmt.signClass(g.profit) },
        { label: "Risco", num: true, value: (g) => money(g.risk_money, cur) }], p.by_owner, { maxHeight: "260px" }) : null);
  }
  function drawAlerts() {
    const items = [];
    if (cockpit) {
      const k = cockpit.kill_switch;
      items.push([k.active ? "bad" : k.known ? "good" : "muted", k.active ? k.message : k.known ? k.message : `Trava PARAR TUDO não verificada: ${k.message}`]);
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
    if (status) {
      if (status.base.stale.length) items.push(["warn", `${status.base.stale.length} série(s) desatualizada(s): testes usariam dados velhos.`]);
      if (status.specs_missing.length) items.push(["warn", `${status.specs_missing.length} ativo(s) sem especificação de contrato: lotes e valores aproximados.`]);
    }
    clear(alertsBox, items.length ? h("ul", {}, items.map(([cls, text]) => h("li", { class: cls }, text))) : h("p", { class: "muted" }, "Carregando…"),
      h("p", { class: "hint" }, "Auditoria de segurança completa em ", h("a", { href: "#/atividade" }, "Atividade › Auditoria"), "."));
  }
  async function loadCockpit() {
    try { cockpit = await api("/api/cockpit"); drawPortfolio(); drawAlerts(); }
    catch (e) { clear(portfolioBox, h("p", { class: "bad" }, e.message)); }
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
  api("/api/data/inventory").then((inv) => {
    const symbols = new Set(inv.items.map((i) => i.symbol));
    clear(baseBox, inv.available
      ? h("p", {}, `${symbols.size} ativo(s) e ${inv.items.length} série(s) na base (relógio: ${inv.time_basis}). `, h("a", { href: "#/dados" }, "Abrir Dados"))
      : h("p", { class: "warn" }, inv.message));
  }).catch((e) => clear(baseBox, h("p", { class: "bad" }, e.message)));

  return () => { monitor.dispose(); alive = false; clearTimeout(timer); offStore(); offPositions(); offOrders(); offActivity(); };
}
