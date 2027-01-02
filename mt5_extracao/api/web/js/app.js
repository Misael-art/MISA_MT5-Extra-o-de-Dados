import { startMonitor } from "./backtest_monitor.js";
import { reveal } from "./destination.js";
import { openSimulationEmergency } from "./views/simulation.js";
import { collectorLabel } from "./views/equity.js";
// Casca do MT5 Plus: tema, barra global, navegação (§11.1–11.2), rodapé e roteamento por hash.
import { api, clear, fmt, h } from "./core.js";
import * as ws from "./ws.js";
import * as overview from "./views/overview.js";
import * as operate from "./views/operate.js";
import * as performance from "./views/performance.js";
import * as calendar from "./views/calendar.js";
import * as data from "./views/data.js";
import * as laboratory from "./views/laboratory.js";
import * as backtests from "./views/backtests.js";
import * as robots from "./views/robots.js";
import * as dossier from "./views/dossier.js";
import * as activity from "./views/activity.js";
import * as settings from "./views/settings.js";

export const NAV = [
  { id: "visao-geral", label: "Visão geral", icon: "◉", view: overview },
  { id: "operar", label: "Operar", icon: "▤", view: operate },
  { id: "performance", label: "Performance", icon: "▲", view: performance },
  { id: "calendario", label: "Calendário", icon: "▦", view: calendar },
  { id: "dados", label: "Dados", icon: "⛁", view: data },
  { id: "laboratorio", label: "Laboratório", icon: "⚗", view: laboratory },
  { id: "backtests", label: "Backtests", icon: "↻", view: backtests },
  { id: "robos", label: "Robôs", icon: "🤖", view: robots },
  { id: "dossie", label: "Dossiê", icon: "▣", view: dossier },
  { id: "atividade", label: "Atividade", icon: "☰", view: activity },
  { id: "configuracoes", label: "Configurações", icon: "⚙", view: settings },
];

const PERIODS = [["today", "Hoje"], ["7", "Últimos 7 dias"], ["30", "Últimos 30 dias"], ["24h", "Últimas 24 horas"],
  ["year", "Ano até hoje"], ["365", "Últimos 365 dias"], ["0", "Todo o histórico"]];
const previousPeriod = localStorage.getItem("mt5p.period");
const initialPeriod = previousPeriod === "1" ? "today" : PERIODS.some(([v]) => v === previousPeriod) ? previousPeriod : "0";

// Estado compartilhado da janela (contexto global: instância, período).
export const store = {
  terminal: null, period: initialPeriod, tokens: null, listeners: new Set(),
  set(patch) { Object.assign(this, patch); const keys = Object.keys(patch); for (const fn of this.listeners) fn(this, keys); },
  on(fn) { this.listeners.add(fn); return () => this.listeners.delete(fn); },
};

// --- tema: tokens de ui/visual_tokens.py ---------------------------------------------------------------
export function applyTheme() {
  const tokens = store.tokens;
  const mode = localStorage.getItem("mt5p.theme") || "sistema";
  const dark = mode === "escuro" || (mode === "sistema" && matchMedia("(prefers-color-scheme: dark)").matches);
  const root = document.documentElement;
  root.dataset.theme = dark ? "dark" : "light";
  root.dataset.density = localStorage.getItem("mt5p.density") || "confortavel";
  root.dataset.motion = localStorage.getItem("mt5p.motion") || "on";
  const scale = localStorage.getItem("mt5p.scale");
  root.style.setProperty("--scale", ["1", "1.15", "1.3"].includes(scale) ? scale : "1");
  if (!tokens) return;
  // Reforço de contraste do Plus sobre cartões, preenchimentos mistos e linhas selecionadas.
  const palette = dark ? { ...tokens.dark, muted: "#B2C1D1", axis: "#8398AE" } :
    { ...tokens.light, muted: "#47596C", axis: "#748599", good: "#0C623B", bad: "#A41D16",
      accent: "#164F92", warn: "#774900", series: ["#175CA2", "#A2410E", "#09694F"] };
  for (const [name, value] of Object.entries(palette)) {
    if (Array.isArray(value)) value.forEach((v, i) => root.style.setProperty(`--${name}${i}`, v));
    else root.style.setProperty(`--${name}`, value);
  }
  if (tokens.fonts) root.style.setProperty("--font", tokens.fonts.map((f) => `"${f}"`).join(", ") + ", sans-serif");
  document.dispatchEvent(new CustomEvent("mt5p:theme"));
}
matchMedia("(prefers-color-scheme: dark)").addEventListener("change", applyTheme);

// --- barra global ---------------------------------------------------------------------------------------
function changePeriod(value) {
  localStorage.setItem("mt5p.period", value);
  store.set({ period: value });
}

// Destinos declarativos: abrem preparação ou leitura, jamais confirmam operação.
const DIRECT = [
  ["Mesa de negociação", "#/operar?destino=mesa", "Operar"],
  ["Treino B3 local · WIN e WDO", "#/operar?destino=mesa&treino=b3", "Operar"],
  ["Conexão e instâncias", "#/configuracoes?aba=conexao", "Configurações"],
  ["Recursos e recuperação", "#/configuracoes?aba=recursos", "Configurações"],
  ["Diagnóstico", "#/configuracoes?aba=diagnostico", "Configurações"],
  ["Aparência", "#/configuracoes?aba=aparencia", "Configurações"],
  ["Estudos salvos", "#/laboratorio?destino=estudos-salvos", "Laboratório"],
  ["Compor estratégias", "#/laboratorio?destino=compor", "Laboratório"],
  ["Validar e comparar", "#/laboratorio?destino=validar", "Laboratório"],
  ["Matriz de resultados", "#/laboratorio?destino=matriz", "Laboratório"],
  ["Relações salvas", "#/laboratorio?destino=relacoes", "Laboratório"],
  ["Histórico de testes", "#/backtests?destino=historico-testes", "Backtests"],
  ["Preparar backtest", "#/backtests?destino=preparar-backtest", "Backtests"],
  ["Minha base local", "#/dados?destino=base", "Dados"],
  ["Patrimônio da conta", "#/performance?aba=patrimonio", "Performance"],
  ["Ordens históricas", "#/performance?aba=ordens", "Performance"],
  ["Livro dos robôs", "#/performance?aba=livro", "Performance"],
  ["Resultado simulado", "#/performance?aba=simulacao", "Performance"],
];
const destinationSelector = {
  "laboratorio:estudos-salvos": '[aria-label="Estudos salvos"] h2',
  "laboratorio:compor": "#lab-compose h2",
  "laboratorio:validar": "#lab-validate h2",
  "laboratorio:matriz": "#lab-matrix h2",
  "laboratorio:relacoes": "#lab-relations h2",
  "backtests:historico-testes": "#individual-history h2",
  "backtests:preparar-backtest": "#individual-prepare h2",
  "dados:base": '[aria-label="Minha base local"] h2',
};

function openCommands() {
  if (document.querySelector("dialog[open]")) return;
  const previous = document.activeElement;
  const entries = [
    ...NAV.map(({ id, label }) => ({ label, group: "Tela", run: () => { location.hash = "#/" + id; } })),
    ...DIRECT.map(([label, target, group]) => ({label, group, run:()=>{location.hash=target;}})),
    ...(!frozenDossier() ? PERIODS.map(([value, label]) => ({ label, group: "Período", run: () => changePeriod(value) })) : []),
  ];
  const normalize = text => text.normalize("NFD").replace(/\p{M}/gu, "").toLowerCase().trim();
  const input = h("input", { id: "command-query", role: "combobox", autocomplete: "off",
    "aria-expanded": "true", "aria-autocomplete": "list", "aria-controls": "command-results" });
  const list = h("div", { id: "command-results", role: "listbox", "aria-label": "Comandos" });
  const feedback = h("span", { class: "hint", role: "status" });
  const dialog = h("dialog", { class: "commands", "aria-label": "Paleta de comandos" },
    h("div", { class: "toolbar" }, h("label", { for: input.id }, "Buscar tela ou período (inclui subtelas)"),
      h("button", { onclick: () => dialog.close() }, "Fechar")), input, list, feedback);
  let results, active;
  function choose(index) {
    if (!results[index]) return;
    dialog.close();
    results[index].run();
  }
  function highlight(index) {
    if (!results.length) {
      input.removeAttribute("aria-activedescendant");
      return;
    }
    active = (index + results.length) % results.length;
    Array.from(list.children).forEach((option, i) => option.setAttribute("aria-selected", String(i === active)));
    input.setAttribute("aria-activedescendant", list.children[active].id);
    list.children[active].scrollIntoView({ block: "nearest" });
  }
  function filter() {
    const terms = normalize(input.value).split(/\s+/);
    results = entries.filter(item => terms.every(term => normalize(item.group + " " + item.label).includes(term)));
    clear(list, results.map((item, i) => h("div", { id: "command-" + i, role: "option",
      onclick: () => choose(i) }, item.label, h("small", {}, item.group))));
    feedback.textContent = results.length ? "↑ ↓ para escolher · Enter para abrir · Esc para voltar" : "Nenhum comando encontrado";
    highlight(0);
  }
  input.oninput = filter;
  input.onkeydown = e => {
    if (e.isComposing || e.altKey || e.ctrlKey || e.metaKey) return;
    if (e.key === "Enter") choose(active);
    else if (e.key === "ArrowDown" || e.key === "ArrowUp") highlight(active + (e.key === "ArrowUp" ? -1 : 1));
    else return;
    e.preventDefault();
  };
  dialog.onclose = () => {
    dialog.remove();
    if (document.activeElement === document.body) {
      (previous?.isConnected && previous !== document.body ? previous : document.getElementById("open-commands"))?.focus();
    }
  };
  document.body.append(dialog);
  dialog.showModal();
  input.focus();
  filter();
}

function frozenDossier() { return location.hash.startsWith("#/dossie?") && new URLSearchParams(location.hash.split("?")[1]).has("sim_seq"); }

const inTraining = () => location.hash.startsWith("#/operar?") &&
  new URLSearchParams(location.hash.split("?")[1]).get("treino") === "b3";
let terminalView, offTerminal, initialReading;

// Entrar no treino suspende o vínculo desta janela com a instância principal.
// As outras janelas e seus coletores permanecem independentes.
function followTerminal() {
  const enabled = !inTraining();
  if (terminalView === enabled) return;
  terminalView = enabled;
  initialReading?.abort();
  offTerminal?.();
  offTerminal = initialReading = null;
  footerState.checked = null;
  if (store.terminal) store.set({ terminal: null });
  renderTopbar();
  renderFooter();
  if (!enabled) return;
  const reader = initialReading = new AbortController();
  offTerminal = ws.subscribe("terminal", (m) => {
    if (m.type !== "state") return;
    reader.abort();
    store.set({ terminal: m.data });
    footerState.checked = m.data.checked_at;
    renderFooter();
  });
  api("/api/terminal", { signal: reader.signal }).then((t) => {
    if (!reader.signal.aborted && footerState.ws) store.set({ terminal: t });
  }).catch(() => {});
}

function renderTopbar() {
  const bar = document.getElementById("topbar");
  const training = inTraining();
  const t = training ? null : store.terminal;
  const account = t && t.account;
  const state = t ? t.state : "carregando";
  const dotClass = state === "conectado" ? "ok" : state === "carregando" ? "" : "bad";
  const stateText = { conectado: "conectado", terminal_desconectado: "terminal indisponível", backend_ausente: "terminal indisponível", carregando: "verificando…" }[state] || state;
  const mode = account && account.trade_mode;
  const modeBadge = mode ? h("span", { class: `badge ${mode === "REAL" ? "real" : "demo"}` }, mode) : null;
  const period = h("select", { "aria-label": "Período global", disabled: frozenDossier(), onchange: e => changePeriod(e.target.value) },
    PERIODS.map(([value, label]) => h("option", { value, selected: value === store.period }, label)));
  clear(bar,
    h("span", { class: "brand" }, "MT5 Plus", h("small", {}, "prévia · sem negociação")),
    training ? h("span", { class: "chip trade-training" }, h("strong", {}, "Treino B3 local"), "Sem conexão com a corretora") :
    h("span", { class: "chip", title: t ? t.message : "" }, h("span", { class: `dot ${dotClass}`, "aria-hidden": "true" }),
      h("strong", {}, "Instância principal"), stateText, modeBadge),
    account ? h("span", { class: "chip", title: "Conta lida do terminal" },
      h("strong", {}, `${account.login_text ?? account.login}`), `${account.server || ""} · ${account.currency || ""} · ${account.margin_mode || ""}`) : null,
    !training && h("label", { class: "chip history-period", title: "Período de Performance › Conta e Calendário. SIM usa o diário inteiro." }, "Histórico", period),
    h("button", { id: "open-commands", class: "chip", "aria-haspopup": "dialog",
      "aria-keyshortcuts": "Control+K", onclick: openCommands }, "Paleta de comandos", h("kbd", {}, "Ctrl+K")),
    h("span", { class: "spacer" }),
    !training && h("button", { class: "emergency-sim", "aria-haspopup": "dialog", onclick: openSimulationEmergency,
      title: "Somente o simulador. A parada do terminal está indisponível no Plus." }, "Emergência SIM"));
}

// --- navegação ------------------------------------------------------------------------------------------
function renderNav(active) {
  const nav = document.getElementById("nav");
  const shell = nav.closest(".shell");
  const toggle = h("button", {class:"nav-toggle", "aria-expanded":String(shell?.hasAttribute("data-nav-expanded") ?? false),
    onclick:()=>{
      const expanded=shell.toggleAttribute("data-nav-expanded");
      toggle.setAttribute("aria-expanded",String(expanded));
      toggle.setAttribute("aria-label",expanded?"Recolher menu":"Expandir menu");
      toggle.title=toggle.getAttribute("aria-label");
    }}, h("span", {"aria-hidden":"true"}, "☰"), h("span", {class:"label"}, "Menu"));
  toggle.setAttribute("aria-label",shell?.hasAttribute("data-nav-expanded")?"Recolher menu":"Expandir menu");
  toggle.title=toggle.getAttribute("aria-label");
  clear(nav, toggle, NAV.map((item, i) => h("a", { href: `#/${item.id}`, "aria-label":item.label, title:item.label,
    "aria-current": item.id === active ? "page" : false },
    h("span", { class: "ico", "aria-hidden": "true" }, item.icon), h("span", { class: "label" }, item.label),
    i < 9 ? h("span", { class: "key", "aria-hidden": "true" }, `Ctrl+${i + 1}`) : null)));
}

let cleanup = null;
function route() {
  const id = (location.hash.replace(/^#\//, "") || "visao-geral").split("?")[0];
  const item = NAV.find((n) => n.id === id) || NAV[0];
  const destination = new URLSearchParams(location.hash.split("?")[1] || "").get("destino");
  if (typeof cleanup === "function") cleanup();
  followTerminal();
  const period = document.querySelector(".history-period select");
  if (period) period.disabled = frozenDossier();
  renderNav(item.id);
  const main = document.getElementById("main");
  clear(main);
  document.title = `${inTraining() ? "Treino B3 local" : item.label} · MT5 Plus`;
  try { cleanup = item.view.render(main, { store }) || null; }
  catch (error) { main.append(h("div", { class: "notice bad" }, `Falha ao abrir a tela: ${error.message}`)); cleanup = null; }
  const target = destinationSelector[item.id + ":" + destination];
  if (target && main.querySelector(target)) reveal(main.querySelector(target), "start");
  else if (!main.contains(document.activeElement)) main.focus({ preventScroll: true });
}

// --- rodapé ---------------------------------------------------------------------------------------------
const footerState = { ws: false, rss: null, checked: null, appSha: null };
function renderFooter() {
  const now = new Date();
  clear(document.getElementById("footer"),
    h("span", {}, h("span", { class: `dot ${footerState.ws ? "ok" : "warn"}`, style: "display:inline-block;margin-right:6px" }), footerState.ws ? "Serviço local conectado" : "Serviço local · reconectando…"),
    !inTraining() && h("span", {}, `Terminal verificado: ${footerState.checked ? footerState.checked.slice(11, 19) + " UTC" : "—"}`),
    h("span", {}, `Relógio local: ${now.toLocaleTimeString("pt-BR")}`),
    h("span", {}, `API: ${footerState.rss ? fmt.num(footerState.rss, 0) + " MiB" : "—"}`),
    h("span", { title: footerState.collector?.error || "Abra Performance e escolha Patrimônio para iniciar ou parar a coleta." },
      collectorLabel(footerState.collector), footerState.collector?.error ? " · " + footerState.collector.error : ""),
    footerState.appSha ? h("span", { title: footerState.appSha }, `Versão ${footerState.appSha.slice(0, 12)}`) : null,
    h("span", { class: "spacer" }),
    h("span", {}, h("span", { class: "badge ro" }, "SEM NEGOCIAÇÃO"), " nenhuma ordem é enviada pelo MT5 Plus"));
}

// --- início ---------------------------------------------------------------------------------------------
async function boot() {
  applyTheme();
  renderTopbar();
  const bar = document.querySelector(".global-header");
  function sizeHeader() {
    const height = Math.ceil(bar.getBoundingClientRect().height);
    // A tabela aberta tem rolagem própria. Sem descontá-la o clique soltava o cabeçalho
    // e o monitor desaparecia acima da tela quando a página já estava rolada.
    const grid = bar.querySelector("#bt-details:not([hidden]) .bt-scroll");
    const controls = height - (grid?.offsetHeight || 0);
    // Preservar pelo menos um terço da tela e liberar os controles em zoom alto.
    const release = controls > innerHeight * .34 || height > innerHeight * 2 / 3;
    bar.toggleAttribute("data-static", release);
    document.documentElement.style.setProperty("--topbar-height", `${release ? 0 : height}px`);
  }
  new ResizeObserver(sizeHeader).observe(bar);
  window.addEventListener("resize", sizeHeader);
  sizeHeader();
  try { store.tokens = await api("/api/tokens"); applyTheme(); } catch { /* tema padrão do CSS */ }
  ws.start();
  startMonitor();
  ws.onStatus((s) => {
    const disconnected = footerState.ws && !s.connected;
    footerState.ws = s.connected;
    if (disconnected) {
      // Descartar também a consulta HTTP iniciada antes do primeiro retrato do canal.
      initialReading?.abort();
      footerState.checked = null;
      footerState.collector = null;
      store.set({ terminal: null });
    }
    renderFooter();
  });
  ws.subscribe("health", (m) => {
    if (m.type !== "state") return;
    footerState.rss = m.data.rss_mib;
    footerState.collector = m.data.collector;
    footerState.appSha = m.data.app_sha;
    renderFooter();
  });
  // A verificação periódica não deve destruir o controle que está em uso.
  let identity = "";
  store.on((state, keys) => {
    const t = state.terminal, a = t?.account;
    const next = JSON.stringify([t?.state, t?.message, a?.login_text, a?.server, a?.currency, a?.trade_mode, a?.margin_mode]);
    if (identity !== next) {
      identity = next;
      const focused = document.querySelector("#topbar :focus");
      const index = [...document.querySelectorAll("#topbar select, #topbar button")].indexOf(focused);
      renderTopbar();
      if (index >= 0) document.querySelectorAll("#topbar select, #topbar button")[index]?.focus({ preventScroll: true });
    } else if (keys.includes("period") && !inTraining()) {
      document.querySelector(".history-period select").value = state.period;
    }
  });
  window.addEventListener("hashchange", route);
  document.addEventListener("keydown", (e) => {
    if (e.defaultPrevented || e.isComposing || e.metaKey || !e.ctrlKey || e.shiftKey || e.altKey) return;
    if (e.key.toLowerCase() === "k") {
      e.preventDefault();
      if (!e.repeat) openCommands();
      return;
    }
    if (!document.querySelector("dialog[open]") && /^[1-9]$/.test(e.key)) {
      const item = NAV[Number(e.key) - 1];
      if (item) { location.hash = `#/${item.id}`; e.preventDefault(); }
    }
  });
  setInterval(renderFooter, 1000);
  route();
}

boot();
