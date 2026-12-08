// Visão geral (cockpit, §11.3): terminal, conta, posições e ordens ao vivo, robôs, atividade e base.
import { api, card, clear, fmt, h, metric, soonCard, table, viewHeader } from "../core.js";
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
    { label: "Magic", num: true, value: (r) => String(r.magic ?? "—") },
    { label: "Criada (servidor)", value: (r) => fmt.serverTime(r.time_setup) },
  ];
}

export function render(main, { store }) {
  const terminalBox = h("div");
  const accountBox = h("div", { class: "grid cards" });
  const positionsBox = h("div");
  const ordersBox = h("div");
  const activityBox = h("div");
  const robotsBox = h("div");
  const baseBox = h("div");
  clear(main, viewHeader("Visão geral", "Cockpit da instância conectada, em leitura. Dados ao vivo chegam pelo canal em tempo real; quando o terminal está indisponível, a tela diz isso em vez de mostrar números antigos como atuais."),
    terminalBox, accountBox,
    h("div", { class: "grid two section" }, card("Posições abertas", positionsBox), card("Ordens pendentes", ordersBox)),
    h("div", { class: "grid two section" },
      soonCard("Risco ao vivo", "Perda do dia × limite, exposição por ativo e carteira, margem livre e distância ao stop global, com valores da Safety (MP-RSK-01).", "F3/F6"),
      soonCard("Patrimônio do dia", "Curva de 1 s por instância a partir do coletor residente (MP-PERF-01).", "F3")),
    h("div", { class: "grid two section" }, card("Robôs", robotsBox), card("Atividade recente", activityBox)),
    h("div", { class: "section" }, card("Base de dados", baseBox)));

  let currency = "";
  const renderTerminal = (t) => {
    if (!t) return;
    const ok = t.state === "conectado";
    clear(terminalBox, h("div", { class: `notice ${ok ? "info" : ""}`, role: "status" },
      ok ? h("strong", {}, "Terminal conectado · ") : null, t.message,
      !ok ? h("span", {}, " ", h("a", { href: "#/configuracoes" }, "Conectar em Configurações → Conexão")) : null));
    const a = t.account;
    currency = a ? a.currency : "";
    if (!a) {
      clear(accountBox, metric("Conta", "—", "Sem conta lida agora."));
      return;
    }
    clear(accountBox,
      metric("Saldo", fmt.money(a.balance, a.currency)),
      metric("Patrimônio", fmt.money(a.equity, a.currency), "Leitura do terminal (account_info)."),
      metric("Resultado flutuante", fmt.signed(a.profit), a.currency, fmt.signClass(a.profit)),
      metric("Margem livre", fmt.money(a.margin_free, a.currency), a.margin_level ? `Nível de margem ${fmt.num(a.margin_level, 0)}%` : ""),
      metric("Conta", `${a.login}`, `${a.server} · ${a.trade_mode} · ${a.margin_mode}`));
  };
  renderTerminal(store.terminal);
  const offStore = store.on((s) => renderTerminal(s.terminal));

  const offPositions = ws.subscribe("positions:principal", (m) => {
    if (m.type !== "state") return;
    clear(positionsBox, m.data.available ? table(positionColumns(currency), m.data.items, { empty: "Nenhuma posição aberta." })
      : h("p", { class: "muted" }, "Indisponível: terminal sem conexão."));
  });
  const offOrders = ws.subscribe("orders:principal", (m) => {
    if (m.type !== "state") return;
    clear(ordersBox, m.data.available ? table(orderColumns(), m.data.items, { empty: "Nenhuma ordem pendente." })
      : h("p", { class: "muted" }, "Indisponível: terminal sem conexão."));
  });
  const events = [];
  const offActivity = ws.subscribe("activity", (m) => {
    if (m.type !== "event") return;
    if (events.find((x) => x.seq === m.data.seq)) return;
    events.unshift(m.data); events.sort((a, b) => b.seq - a.seq); events.length = Math.min(events.length, 8);
    clear(activityBox, h("ul", {}, events.map((e) => h("li", {}, h("span", { class: "muted" }, e.time.slice(11), " "), `${e.kind}: ${e.message}`))));
  });
  clear(activityBox, h("p", { class: "muted" }, "Aguardando eventos…"));
  api("/api/activity?limit=10").then((d) => {
    for (const e of d.events.slice(-8).reverse()) if (!events.find((x) => x.seq === e.seq)) events.push(e);
    events.sort((a, b) => b.seq - a.seq);
    if (events.length) clear(activityBox, h("ul", {}, events.map((e) => h("li", {}, h("span", { class: "muted" }, e.time.slice(11), " "), `${e.kind}: ${e.message}`))));
  }).catch(() => {});
  clear(positionsBox, h("p", { class: "muted" }, "Carregando…"));
  clear(ordersBox, h("p", { class: "muted" }, "Carregando…"));

  clear(robotsBox, h("p", { class: "muted" }, "Carregando catálogo…"));
  api("/api/robots").then((r) => clear(robotsBox,
    h("p", {}, r.available ? `${r.items.length} robô(s) no catálogo. ` : "Catálogo indisponível. ", h("a", { href: "#/robos" }, "Abrir Robôs")),
    h("p", { class: "hint muted" }, "Robôs em operação (estado, sinal de vida e resultado do dia) chegam na F8."))).catch((e) => clear(robotsBox, h("p", { class: "bad" }, e.message)));
  api("/api/data/inventory").then((inv) => {
    const symbols = new Set(inv.items.map((i) => i.symbol));
    clear(baseBox, inv.available
      ? h("p", {}, `${symbols.size} ativo(s) e ${inv.items.length} série(s) na base (relógio: ${inv.time_basis}). `, h("a", { href: "#/dados" }, "Abrir Dados"))
      : h("p", { class: "warn" }, inv.message));
  }).catch((e) => clear(baseBox, h("p", { class: "bad" }, e.message)));

  return () => { offStore(); offPositions(); offOrders(); offActivity(); };
}
