// Utilitários do MT5 Plus: DOM sem innerHTML, chamadas à API, formatação pt-BR, avisos e confirmações.
// O frontend não calcula métricas, indicadores nem custos (INV-9): só formata o que a API devolve.

export function h(tag, attrs = {}, ...children) {
  const el = document.createElement(tag);
  for (const [key, value] of Object.entries(attrs || {})) {
    if (value === undefined || value === null || value === false) continue;
    if (key === "class") el.className = value;
    else if (key === "text") el.textContent = value;
    else if (key.startsWith("on") && typeof value === "function") el.addEventListener(key.slice(2), value);
    else if (key === "dataset") Object.assign(el.dataset, value);
    else el.setAttribute(key, value === true ? "" : String(value));
  }
  for (const child of children.flat(Infinity)) {
    if (child === undefined || child === null || child === false) continue;
    el.append(child instanceof Node ? child : document.createTextNode(String(child)));
  }
  return el;
}

export function clear(el, ...children) { el.replaceChildren(...children.flat(Infinity).filter((c) => c !== null && c !== undefined && c !== false)); return el; }

export class ApiError extends Error {
  constructor(status, data) { super((data && (data.error || data.detail || data.message)) || `Erro ${status}`); this.status = status; this.data = data; }
}

export async function api(path, { method = "GET", body, signal } = {}) {
  const watchBacktest = method === "POST" && /^\/api\/(backtests\/(strategy|batches(?:\/[^/]+\/resume)?)|robots\/[^/]+\/backtest|data\/battery(?:\/[^/]+\/resume)?|campaigns\/runs)$/.test(path.split("?")[0]);
  if (watchBacktest) window.dispatchEvent(new Event("backtest-request"));
  const response = await fetch(path, {
    method, credentials: "same-origin", cache: "no-store", signal,
    headers: body ? { "Content-Type": "application/json" } : {}, body: body ? JSON.stringify(body) : undefined,
  });
  const data = await response.json().catch(() => ({}));
  if (!response.ok) throw new ApiError(response.status, data);
  // O preparo pode levar mais que o primeiro ciclo de consulta. Sondar também
  // após o aceite da fila, inclusive quando o cadastro do trabalho ainda está em curso.
  if (watchBacktest) window.dispatchEvent(new Event("backtest-request"));
  // A leitura do lote e o monitor têm cadências diferentes. O encerramento
  // invalida uma resposta antiga do monitor mesmo que ainda esteja em trânsito.
  if (method === "GET" && data?.job_id && !path.includes("offset=") &&
      /^\/api\/(backtests\/batches|data\/battery)\/[^/]+$/.test(path.split("?")[0]) &&
      ["concluido", "cancelado", "interrompido", "parcial", "erro"].includes(data.state))
    window.dispatchEvent(new Event("backtest-finished"));
  return data;
}

// Ação que exige confirmação explícita: a API responde 428 com a mensagem; a janela pergunta e repete.
export async function confirmedPost(path, body = {}, { signal } = {}) {
  try { return await api(path, { method: "POST", body, signal }); }
  catch (error) {
    if (error.status !== 428) throw error;
    const ok = await confirmDialog(error.message, [], { signal });
    if (!ok) return null;
    return api(path, { method: "POST", body: { ...body, confirm: true }, signal });
  }
}

export function confirmDialog(message, details = [], { signal, className, expired } = {}) {
  return new Promise((resolve) => {
    if (signal?.aborted) { resolve(false); return; }
    const ok = h("button", { class: "primary", value: "ok", onclick: () => dialog.close("ok") }, "Confirmar");
    const cancel = h("button", { value: "cancel", onclick: () => dialog.close("cancel") }, "Cancelar");
    const notice = expired && h("span", { role: "alert", hidden: true });
    const dialog = h("dialog", { "aria-label": "Confirmação", class: className },
      h("p", { text: message }),
      Array.isArray(details) && details.length > 0 && h("ul", {}, details.map(text => h("li", { text }))),
      h("div", { class: "toolbar" }, notice, ok, cancel));
    const abort = () => dialog.close("cancel");
    const expire = () => {
      ok.disabled = true;
      notice.textContent = expired.reason;
      notice.hidden = false;
      cancel.textContent = "Voltar e conferir";
      cancel.focus();
    };
    signal?.addEventListener("abort", abort, { once: true });
    expired?.addEventListener("abort", expire, { once: true });
    dialog.addEventListener("close", () => {
      signal?.removeEventListener("abort", abort);
      expired?.removeEventListener("abort", expire);
      dialog.remove();
      resolve(dialog.returnValue === "ok" && !signal?.aborted && !expired?.aborted);
    });
    document.body.append(dialog);
    dialog.showModal();
    if (expired?.aborted) expire();
  });
}

export function toast(message, kind = "") {
  const area = document.getElementById("toasts");
  const item = h("div", { class: `toast ${kind}` }, message);
  area.append(item);
  setTimeout(() => item.remove(), 6000);
  return item;
}

const numberCache = new Map();
function formatter(digits) {
  if (!numberCache.has(digits)) numberCache.set(digits, new Intl.NumberFormat("pt-BR", { minimumFractionDigits: digits, maximumFractionDigits: digits }));
  return numberCache.get(digits);
}
export const fmt = {
  num(value, digits = 2) { return value === null || value === undefined || Number.isNaN(value) ? "—" : formatter(digits).format(value); },
  int(value) { return value === null || value === undefined ? "—" : formatter(0).format(value); },
  money(value, currency) { return value === null || value === undefined ? "—" : `${currency ? currency + " " : ""}${formatter(2).format(value)}`; },
  pct(value, digits = 1) { return value === null || value === undefined ? "—" : `${formatter(digits).format(value * 100)}%`; },
  signClass(value) { return value > 0 ? "good" : value < 0 ? "bad" : ""; },
  signed(value, digits = 2) { return value === null || value === undefined ? "—" : (value > 0 ? "+" : "") + formatter(digits).format(value); },
  // Epoch em segundos no relógio do servidor (o MT5 grava o horário do servidor como se fosse UTC).
  serverTime(epoch, withSeconds = false) {
    if (!epoch) return "—";
    const d = new Date(epoch * 1000);
    const pad = (n) => String(n).padStart(2, "0");
    return `${pad(d.getUTCDate())}/${pad(d.getUTCMonth() + 1)}/${d.getUTCFullYear()} ${pad(d.getUTCHours())}:${pad(d.getUTCMinutes())}${withSeconds ? ":" + pad(d.getUTCSeconds()) : ""}`;
  },
  isoDate(text) { if (!text) return "—"; const [y, m, d] = text.slice(0, 10).split("-"); return `${d}/${m}/${y}`; },
  dateTime(text) { return text ? text.replace("T", " ").slice(0, 19) : "—"; },
};

export function table(columns, rows, { empty = "Sem dados.", maxHeight, rowAttrs } = {}) {
  const head = h("thead", {}, h("tr", {}, columns.map((c) => h("th", { class: [c.num?"num":"",c.sticky||""].join(" ").trim(), scope: "col","aria-sort":c.ariaSort }, c.header??c.label))));
  const body = h("tbody");
  if (!rows.length) body.append(h("tr", {}, h("td", { class: "empty", colspan: columns.length }, empty)));
  for (const row of rows) {
    body.append(h("tr", rowAttrs?.(row) || {}, columns.map((c) => {
      const value = c.value(row);
      const cell = h("td", { class: [c.num ? "num" : "", c.wrap ? "wrap" : "", c.cls ? c.cls(row) : "",c.sticky||""].join(" ").trim() });
      cell.append(value instanceof Node ? value : document.createTextNode(value ?? "—"));
      return cell;
    })));
  }
  const wrap = h("div", { class: "table-wrap" }, h("table", {}, head, body));
  if (maxHeight) wrap.style.maxHeight = maxHeight;
  return wrap;
}

export function card(title, ...children) { return h("section", { class: "card" }, h("h2", {}, title), ...children); }
export function soonCard(title, text, phase) {
  return h("section", { class: "card soon", "aria-label": `${title}: em breve` }, h("h2", {}, title),
    h("p", { class: "muted" }, text), phase ? h("p", { class: "hint" }, `Fase prevista: ${phase}`) : null);
}
export function metric(label, value, hint, cls = "") {
  return h("div", { class: "card" }, h("div", { class: "label" }, label), h("div", { class: `value ${cls}` }, value), hint ? h("div", { class: "hint" }, hint) : null);
}
export function viewHeader(title, subtitle) {
  return [h("h1", { class: "view-title" }, title), subtitle ? h("p", { class: "view-sub" }, subtitle) : null];
}
export function errorBox(error) { return h("div", { class: "notice bad", role: "alert" }, error.message || String(error)); }

export function downloadCsv(filename, columns, rows) {
  const escape = (v) => { const s = v === null || v === undefined ? "" : String(v); return /[;"\n]/.test(s) ? `"${s.replace(/"/g, '""')}"` : s; };
  const lines = [columns.map((c) => escape(c.label)).join(";"), ...rows.map((r) => columns.map((c) => escape(c.csv ? c.csv(r) : c.value(r))).join(";"))];
  const blob = new Blob(["﻿" + lines.join("\n")], { type: "text/csv;charset=utf-8" });
  const link = h("a", { href: URL.createObjectURL(blob), download: filename });
  document.body.append(link); link.click(); link.remove();
  setTimeout(() => URL.revokeObjectURL(link.href), 1000);
}

export function cssVar(name) { return getComputedStyle(document.documentElement).getPropertyValue(`--${name}`).trim(); }


// Estado observado. Estes campos não autorizam o executor nem alteram a boleta SIM.
export function platformFlags(t) {
  if (t?.state !== "conectado" || !t.terminal) {
    return h("p", { class: "warn" }, "Plataforma sem leitura confirmada · instância principal.");
  }
  const account = t.account;
  const observed = t.terminal.trade_allowed;
  const identity = account && (account.login_text || account.login) && account.server
    ? `Instância principal · ${account.login_text || account.login} · ${account.server}`
    : "Instância principal · conta não identificada";
  return h("div", {},
    h("strong", {}, identity),
    h("p", { class: observed === true ? "hint" : "warn" },
      observed === false ? "Plataforma bloqueada · negociação algorítmica desligada. Confira a configuração no MT5."
        : observed === true ? "Negociação algorítmica ligada no terminal. O Plus continua em leitura."
        : "Estado da negociação algorítmica indisponível. Confira a conexão no MT5."),
    account?.trade_allowed === false
      ? h("p", { class: "warn" }, "A conta informa bloqueio de negociação.")
      : account?.trade_allowed !== true && h("p", { class: "warn" }, "Permissão da conta sem confirmação."));
}
