// Configurações (§11.12): aparência, conexão, instâncias, configuração em leitura, diagnóstico e sessão.
import { api, card, clear, confirmedPost, errorBox, fmt, h, soonCard, table, toast, viewHeader } from "../core.js";
import { applyTheme } from "../app.js";

const TABS = [["aparencia", "Aparência"], ["conexao", "Conexão e instâncias"], ["configuracao", "Configuração"], ["diagnostico", "Diagnóstico"], ["sobre", "Sobre e sessão"]];

export function render(main, { store }) {
  const panel = h("div");
  const tabs = h("div", { class: "tabs", role: "tablist" });
  let active = sessionStorage.getItem("mt5p.settingsTab") || "aparencia";
  const show = (id) => {
    active = id; sessionStorage.setItem("mt5p.settingsTab", id);
    clear(tabs, TABS.map(([key, label]) => h("button", { role: "tab", "aria-selected": key === active ? "true" : "false", onclick: () => show(key) }, label)));
    clear(panel);
    ({ aparencia, conexao, configuracao, diagnostico, sobre })[id](panel, store);
  };
  clear(main, viewHeader("Configurações", "Preferências desta janela e leitura da configuração do projeto. Alterar o config.ini, instâncias, custos, carteiras e atalhos chega nas próximas fases."), tabs, panel);
  show(active);
}

function choice(label, key, options, fallback) {
  const select = h("select", { "aria-label": label, onchange: () => { localStorage.setItem(key, select.value); applyTheme(); } },
    options.map(([value, text]) => h("option", { value, selected: (localStorage.getItem(key) || fallback) === value }, text)));
  return h("label", { class: "chip" }, label, select);
}

function aparencia(panel) {
  clear(panel,
    card("Aparência", h("p", { class: "muted" }, "Cores, tipografia e espaçamento vêm de ui/visual_tokens.py, os mesmos tokens da interface Tk."),
      h("div", { class: "toolbar" },
        choice("Tema", "mt5p.theme", [["sistema", "Do sistema"], ["claro", "Claro"], ["escuro", "Escuro"]], "sistema"),
        choice("Densidade", "mt5p.density", [["confortavel", "Confortável"], ["compacta", "Compacta"]], "confortavel"),
        choice("Escala", "mt5p.scale", [["1", "100%"], ["1.15", "115%"], ["1.3", "130%"]], "1"),
        choice("Animações", "mt5p.motion", [["on", "Ligadas"], ["off", "Desligadas"]], "on"))),
    h("div", { class: "grid two section" },
      soonCard("Atalhos", "Atalhos configuráveis (§11.11). Hoje: Ctrl+1…9 para as seções.", "F2"),
      soonCard("Layouts salvos", "Janelas, painéis, abas e filtros restaurados (MP-LAY-01).", "F2/F5")));
}

function conexao(panel, store) {
  const status = h("div");
  const instances = h("div");
  const connect = h("button", { class: "primary", onclick: async () => {
    connect.disabled = true;
    try {
      const result = await confirmedPost("/api/terminal/connect");
      if (result) toast(result.connected ? "Terminal conectado (somente leitura)." : `Não conectou: ${result.error || result.mode || "veja Atividade"}`, result.connected ? "" : "bad");
      refresh();
    } catch (error) { toast(error.message, "bad"); }
    connect.disabled = false;
  } }, "Conectar ao terminal");
  const refresh = () => {
    api("/api/terminal").then((t) => {
      store.set({ terminal: t });
      clear(status, h("dl", { class: "kv" }, h("dt", {}, "Estado"), h("dd", {}, t.state), h("dt", {}, "Mensagem"), h("dd", {}, t.message),
        h("dt", {}, "Verificado em"), h("dd", {}, fmt.dateTime(t.checked_at) + " UTC"),
        t.terminal ? [h("dt", {}, "Terminal"), h("dd", {}, `${t.terminal.name || ""} · build ${t.terminal.build ?? "?"} · negociação algorítmica ${t.terminal.trade_allowed ? "ligada" : "desligada"}`)] : null));
    }).catch((e) => clear(status, errorBox(e)));
    api("/api/instances").then((data) => clear(instances, table([
      { label: "Instância", value: (r) => r.name }, { label: "Estado", value: (r) => r.state },
      { label: "Conta", value: (r) => (r.login ? `${r.login} · ${r.server}` : "—") },
      { label: "Tipo", value: (r) => r.trade_mode || "—" }, { label: "Modo", value: (r) => r.margin_mode || "—" },
      { label: "Ponte", value: (r) => (r.bridge.enabled ? `porta ${r.bridge.port}` : "não usada") },
      { label: "Terminal", value: (r) => r.terminal_path || "—" }], data.instances),
      h("p", { class: "hint muted" }, data.instances[0] ? data.instances[0].registry : ""))).catch((e) => clear(instances, errorBox(e)));
  };
  clear(panel,
    card("Terminal", status, h("div", { class: "toolbar section" }, connect,
      h("span", { class: "muted" }, "Conectar usa o conector do MT5 Extração; pode iniciar a ponte e abrir o terminal no Wine. Nenhuma ordem é enviada."))),
    h("div", { class: "section" }, card("Instâncias", instances)),
    h("div", { class: "grid two section" },
      soonCard("Cadastro de instâncias", "Detecção de terminais, nome, cor, prefixo e porta por instância, coletor por instância (MP-INS-01/02/07).", "F3"),
      soonCard("Custos, carteiras e rótulos de magic", "Regras de custo por mercado, carteiras operacionais e rótulos (MP-CST, MP-CAR, MP-TAG).", "F4/F6")));
  refresh();
}

function configuracao(panel) {
  clear(panel, h("p", { class: "muted" }, "Carregando…"));
  api("/api/settings").then((data) => clear(panel,
    h("div", { class: "notice info" }, data.note),
    h("p", { class: "muted" }, `Arquivo: ${data.config_path}`),
    h("div", { class: "grid two" }, data.sections.map((s) => card(`[${s.name}]`, h("dl", { class: "kv" }, s.items.map((i) => [h("dt", {}, i.key), h("dd", {}, i.value)]))))))).catch((e) => clear(panel, errorBox(e)));
}

function diagnostico(panel) {
  const health = h("div"); const topics = h("div"); const parity = h("div");
  clear(panel, h("div", { class: "grid two" }, card("Saúde da API", health), card("Tópicos do tempo real", topics)), h("div", { class: "section" }, card("Matriz de paridade com o app atual", parity)));
  api("/api/health").then((d) => clear(health, h("dl", { class: "kv" }, Object.entries(d).map(([k, v]) => [h("dt", {}, k), h("dd", {}, String(v))])))).catch((e) => clear(health, errorBox(e)));
  api("/api/topics").then((d) => clear(topics, table([{ label: "Tópico", value: (t) => t.name + (t.params.length ? ":" + t.params.map((p) => `<${p}>`).join(":") : "") },
    { label: "Classe", value: (t) => t.class }, { label: "Disponível", value: (t) => (t.available ? "sim" : `fase ${t.phase}`) }, { label: "Descrição", value: (t) => t.description }], d.topics))).catch((e) => clear(topics, errorBox(e)));
  clear(parity, h("p", { class: "muted" }, "Varrendo ações do Tk, do painel e da CLI…"));
  api("/api/parity").then((d) => clear(parity,
    h("p", {}, `${d.scanned} ação(ões) encontradas nesta composição; ${d.rows} linha(s) na matriz; ${d.missing.length} problema(s).`),
    d.missing.length ? h("ul", { class: "bad" }, d.missing.slice(0, 20).map((m) => h("li", {}, m))) : null,
    table([{ label: "Tela no MT5 Plus", value: (s) => s.screen }, { label: "Ações", num: true, value: (s) => fmt.int(s.total) },
      { label: "Presentes aqui", num: true, value: (s) => fmt.int(s.present) }, { label: "Estados", value: (s) => Object.entries(s.states).map(([k, v]) => `${k}: ${v}`).join(", ") },
      { label: "Fase", value: (s) => s.phase }, { label: "Hoje no MT5 Plus", value: (s) => s.now || "—" }], d.screens))).catch((e) => clear(parity, errorBox(e)));
}

function sobre(panel) {
  const stop = h("button", { onclick: async () => {
    try { const r = await confirmedPost("/api/shutdown"); if (r) { toast("MT5 Plus encerrado. Pode fechar esta aba."); } }
    catch (error) { toast(error.message, "bad"); }
  } }, "Encerrar o MT5 Plus");
  clear(panel,
    card("MT5 Plus · prévia sem negociação", h("p", {}, "Centro de controle do MT5X (especificação docs/propostas/MT5_PLUS_ESPECIFICACAO.md). Esta prévia lê o terminal, a base e os registros do projeto; não envia, altera nem cancela ordens e não controla robôs. A sincronização do histórico da conta grava deals na base local."),
      h("p", { class: "muted" }, "Gráficos: TradingView Lightweight Charts™, Copyright (c) 2025 TradingView, Inc. — ", h("a", { href: "https://www.tradingview.com/", target: "_blank", rel: "noopener noreferrer" }, "tradingview.com"), " (Apache-2.0).")),
    h("div", { class: "section" }, card("Sessão", h("p", { class: "muted" }, "A API fica em 127.0.0.1 com chave por sessão e encerra sozinha depois de um tempo sem janela aberta."), stop)));
}
