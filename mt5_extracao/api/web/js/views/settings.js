// Configurações (§11.12): aparência, conexão, instâncias, recursos (mt5x resources), configuração em leitura, diagnóstico
// e sessão.
import { api, card, clear, confirmedPost, errorBox, fmt, h, soonCard, table, toast, viewHeader } from "../core.js";
import { applyTheme } from "../app.js";

const TABS = [["aparencia", "Aparência"], ["conexao", "Conexão e instâncias"], ["recursos", "Recursos"], ["configuracao", "Configuração"], ["diagnostico", "Diagnóstico"], ["sobre", "Sobre e sessão"]];

export function render(main, { store }) {
  const panel = h("div");
  const tabs = h("div", { class: "tabs", role: "tablist" });
  let active = sessionStorage.getItem("mt5p.settingsTab") || "aparencia";
  const show = (id) => {
    active = id; sessionStorage.setItem("mt5p.settingsTab", id);
    clear(tabs, TABS.map(([key, label]) => h("button", { role: "tab", "aria-selected": key === active ? "true" : "false", onclick: () => show(key) }, label)));
    clear(panel);
    ({ aparencia, conexao, recursos, configuracao, diagnostico, sobre })[id](panel, store);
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

// Recursos: mesmos serviços de mt5x resources. Ações pedem confirmação (HTTP 428), como o --yes da CLI.
const bytes = (n) => {
  if (n === null || n === undefined) return "—";
  const units = ["B", "KB", "MB", "GB", "TB"]; let v = Number(n), i = 0;
  while (Math.abs(v) >= 1024 && i < units.length - 1) { v /= 1024; i += 1; }
  return `${v.toFixed(i ? 1 : 0).replace(".", ",")} ${units[i]}`;
};

function recursos(panel) {
  const kpis = h("div"), alerts = h("div"), tablesBox = h("div"), scanBox = h("div"), archiveBox = h("div"), backupBox = h("div"), filesBox = h("div"), historyBox = h("div"), orphansBox = h("div"), trimBox = h("div");
  const act = async (path, body, done) => {
    try { const r = await confirmedPost(`/api/resources/${path}`, body); if (r) { toast(done(r), r.ok === false ? "bad" : ""); load(); } }
    catch (error) { toast(error.message, "bad"); }
  };
  clear(panel,
    card("Espaço e saúde da base", kpis, alerts, h("div", { class: "toolbar section" },
      h("button", { onclick: () => act("vacuum", {}, (r) => (r.ok ? `Base: ${bytes(r.bytes_before)} → ${bytes(r.bytes_after)}` : `Não otimizada: ${r.error}`)) }, "Otimizar"),
      h("button", { onclick: () => load() }, "Medir de novo"))),
    h("div", { class: "grid two section" }, card("Maiores tabelas", tablesBox),
      card("Aparar séries", h("p", { class: "hint muted" }, "As linhas mais velhas que os dias escolhidos vão para o arquivo e saem da base; a tabela fica com o período recente e Restaurar devolve as linhas (mt5x resources trim)."), trimBox)),
    h("div", { class: "section" }, card("Higienização", h("p", { class: "hint muted" }, "Séries candidatas a sair da base pelas regras de [RESOURCES]. Arquivar guarda os dados num arquivo e retira a tabela da base; Restaurar devolve."), scanBox)),
    h("div", { class: "grid two section" }, card("Arquivo", archiveBox), card("Cópias de segurança", backupBox)),
    h("div", { class: "grid two section" }, card("Logs e exportações antigos", filesBox), card("Registros órfãos", orphansBox)),
    h("div", { class: "grid two section" }, card("Histórico de ações", historyBox),
      soonCard("Automação, sessões e Google Drive", "Ciclo automático opt-in, quarentena de sessões e cópia cifrada no Drive seguem no MT5 Extração.", "F9")));
  async function load() {
    clear(kpis, h("p", { class: "muted" }, "Medindo a base e o disco…"));
    try {
      const s = await api("/api/resources/status");
      const g = s.growth;
      clear(kpis, h("dl", { class: "kv" },
        h("dt", {}, `Base (${s.dialect})`), h("dd", {}, `${bytes(s.db_bytes)} · recuperável ao otimizar ${bytes(s.reclaimable_bytes)}`),
        s.disk ? [h("dt", {}, "Disco"), h("dd", {}, `${bytes(s.disk.free)} livres de ${bytes(s.disk.total)} (${s.disk.free_pct.toFixed(1).replace(".", ",")}%) · ${s.disk.path}`)] : null,
        h("dt", {}, "Crescimento"), h("dd", {}, g ? `${bytes(g.bytes_per_day)}/dia${g.days_to_full ? ` · disco cheio em ~${Math.round(g.days_to_full)} dias` : ""}` : "ainda sem medições suficientes"),
        Object.entries(s.dirs).map(([label, info]) => [h("dt", {}, label), h("dd", {}, `${bytes(info.bytes)} · ${info.path}`)]),
        h("dt", {}, "Automação"), h("dd", {}, s.automation.enabled ? `ligada · último ciclo ${s.automation.last_cycle || "—"}` : "desligada ([RESOURCES] auto_enabled)")));
      clear(alerts, [...s.alerts.map((a) => h("p", { class: a.level === "info" ? "hint" : "notice" }, `[${a.level}] ${a.text}`)), ...s.warnings.map((w) => h("p", { class: "notice" }, w))]);
      clear(tablesBox, table([{ label: "Tabela", value: (t) => t.table }, { label: "Tipo", value: (t) => t.kind }, { label: "Linhas", num: true, value: (t) => fmt.int(t.rows) },
        { label: "Tamanho", num: true, value: (t) => bytes(t.bytes) + (t.estimated ? "*" : "") }], s.tables.slice(0, 15), { empty: "Base vazia." }));
      const series = s.tables.filter((t) => ["barras", "ticks", "book"].includes(t.kind));   // só séries com coluna de tempo
      const trimTable = h("select", { "aria-label": "Tabela a aparar" }, series.map((t) => h("option", { value: t.table }, t.table)));
      const trimDays = h("input", { type: "number", min: 1, step: 1, value: 365, size: 5, "aria-label": "Dias a manter" });
      clear(trimBox, h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Tabela", trimTable), h("label", { class: "chip" }, "Manter os últimos", trimDays, "dias"),
        h("button", { disabled: !series.length, onclick: () => act("trim", { tables: [trimTable.value], days: Number(trimDays.value) }, trimDone) }, "Aparar série…")),
        h("div", { class: "toolbar" }, h("button", { onclick: () => act("trim", {}, trimDone) }, "Aparar pela retenção de [RESOURCES]…")));
      function trimDone(r) { return r.results.map((x) => `${x.table}: ${x.ok ? `${fmt.int(x.rows)} linha(s) aparada(s)` : `não aparada (${x.error})`}`).join(" · "); }
    } catch (error) { clear(kpis, errorBox(error)); }
    api("/api/resources/scan").then((d) => {
      const marks = new Map();
      const protectedBox = h("div");
      const setAll = (value) => { for (const box of marks.values()) box.checked = value; };
      let showing = false;
      const toggleProtected = h("button", { onclick: () => {
        showing = !showing;
        toggleProtected.textContent = showing ? "Esconder protegidas" : "Mostrar protegidas";
        clear(protectedBox, showing ? table([{ label: "Tabela", value: (c) => c.table }, { label: "Cairia em", wrap: true, value: (c) => Object.keys(c.reasons).map((k) => d.labels[k] || k).join(", ") },
          { label: "Protegida por", wrap: true, value: (c) => c.protections.join("; ") }], d.protected, { empty: "Nenhuma protegida." }) : null);
      } }, "Mostrar protegidas");
      clear(scanBox, d.candidates.length ? h("div", { class: "toolbar" }, h("button", { onclick: () => setAll(true) }, "Marcar todas"), h("button", { onclick: () => setAll(false) }, "Desmarcar todas")) : null,
        table([
        { label: "", value: (c) => { const box = h("input", { type: "checkbox", "aria-label": `Marcar ${c.table}` }); marks.set(c.table, box); return box; } },
        { label: "Tabela", value: (c) => c.table }, { label: "Tamanho", num: true, value: (c) => bytes(c.bytes) },
        { label: "Motivos", wrap: true, value: (c) => Object.entries(c.reasons).map(([k, v]) => `${d.labels[k] || k}: ${v}`).join("; ") },
      ], d.candidates, { empty: "Nenhuma candidata pelas regras atuais." }),
        h("p", { class: "hint muted" }, `${d.candidates.length} candidata(s) · ${d.protected.length} protegida(s) apesar de cair em alguma regra.`),
        d.candidates.length ? h("button", { onclick: () => {
          const chosen = [...marks].filter(([, box]) => box.checked).map(([name]) => name);
          if (!chosen.length) { toast("Marque ao menos uma tabela.", "bad"); return; }
          act("archive", { tables: chosen }, (r) => `${r.results.filter((x) => x.ok).length} de ${r.results.length} tabela(s) arquivada(s).`);
        } }, "Arquivar marcadas") : null, d.protected.length ? toggleProtected : null, protectedBox);
    }).catch((e) => clear(scanBox, errorBox(e)));
    api("/api/resources/archives").then((d) => clear(archiveBox, table([
      { label: "Tabela", value: (a) => a.table }, { label: "Linhas", num: true, value: (a) => fmt.int(a.rows) }, { label: "Tamanho", num: true, value: (a) => bytes(a.bytes) },
      { label: "Arquivado em", value: (a) => a.archived_at || "—" },
      { label: "", value: (a) => h("button", { class: "link", onclick: () => act("restore", { path: a.path }, (r) => (r.ok ? `${r.table}: restaurada (${fmt.int(r.rows)} linhas)` : `Não restaurada: ${r.error}`)) }, "Restaurar") },
    ], d.archives, { empty: "Nenhum arquivo." }))).catch((e) => clear(archiveBox, errorBox(e)));
    api("/api/resources/backups").then((d) => clear(backupBox, table([{ label: "Cópia", value: (b) => b.path.split(/[\\/]/).pop() }, { label: "Tamanho", num: true, value: (b) => bytes(b.bytes) },
      { label: "Criada em", value: (b) => fmt.dateTime(b.created_at) },
      { label: "", value: (b) => h("button", { class: "link", onclick: () => act("restore-backup", { path: b.path }, (r) => (r.ok ? `Base trocada pela cópia. Estado anterior guardado em ${r.safety_copy.split(/[\\/]/).pop()}.` : `Nada foi trocado: ${r.error}`)) }, "Voltar a esta cópia…") }],
      d.backups, { empty: "Nenhuma cópia." }),
      h("div", { class: "toolbar section" }, h("button", { onclick: () => act("backup", {}, (r) => (r.ok ? `Cópia criada (${bytes(r.bytes)})` : `Cópia não feita: ${r.error}`)) }, "Fazer cópia agora"),
        h("span", { class: "hint muted" }, "Voltar a uma cópia guarda antes o estado atual numa cópia nova; pare backtests e validações antes.")))).catch((e) => clear(backupBox, errorBox(e)));
    api("/api/resources/files").then((d) => clear(filesBox, table([{ label: "Pasta", value: (f) => f.folder }, { label: "Arquivo", value: (f) => f.path.split("/").pop() },
      { label: "Tamanho", num: true, value: (f) => bytes(f.bytes) }, { label: "Modificado", value: (f) => fmt.dateTime(f.modified).slice(0, 10) }], d.files,
      { empty: "Nada mais velho que a retenção de [RESOURCES] (ou limpeza desligada).", maxHeight: "260px" }),
      d.files.length ? h("div", { class: "toolbar section" }, h("button", { onclick: () => act("files", {}, (r) => `${r.removed} arquivo(s) apagado(s), ${bytes(r.bytes)} liberados${r.errors.length ? `; ${r.errors.length} erro(s)` : ""}.`) }, "Apagar arquivos antigos…")) : null)).catch((e) => clear(filesBox, errorBox(e)));
    api("/api/resources/orphans").then((d) => {
      const o = d.orphans;
      const total = o.symbol_tables.length + o.extraction_log.length;
      clear(orphansBox, h("p", { class: "hint muted" }, "Registros de controle (_symbol_tables e _extraction_log) que apontam para tabelas que não existem mais."),
        h("dl", { class: "kv" }, h("dt", {}, "_symbol_tables"), h("dd", {}, o.symbol_tables.join(", ") || "nenhum"), h("dt", {}, "_extraction_log"), h("dd", {}, o.extraction_log.join(", ") || "nenhum")),
        total ? h("div", { class: "toolbar section" }, h("button", { onclick: () => act("orphans", {}, (r) => `Removidos: ${JSON.stringify(r.removed)}`) }, "Limpar registros órfãos…")) : null);
    }).catch((e) => clear(orphansBox, errorBox(e)));
    api("/api/resources/history").then((d) => clear(historyBox, table([{ label: "Quando", value: (a) => String(a.at).slice(0, 19) }, { label: "Ação", value: (a) => a.action },
      { label: "Alvo", value: (a) => a.target || "—" }, { label: "Origem", value: (a) => a.origin }, { label: "", value: (a) => (a.ok ? "ok" : "falhou"), cls: (a) => (a.ok ? "" : "bad") }],
      d.actions.slice(0, 30), { empty: "Nenhuma ação registrada.", maxHeight: "260px" }))).catch((e) => clear(historyBox, errorBox(e)));   // o serviço já entrega o mais novo primeiro
  }
  load();
}

function configuracao(panel) {
  clear(panel, h("p", { class: "muted" }, "Carregando…"));
  api("/api/settings").then((data) => clear(panel,
    h("div", { class: "notice info" }, data.note),
    h("p", { class: "muted" }, `Arquivo: ${data.config_path}`),
    h("div", { class: "grid two" }, data.sections.map((s) => card(`[${s.name}]`, h("dl", { class: "kv" }, s.items.map((i) => [h("dt", {}, i.key), h("dd", {}, i.value)]))))))).catch((e) => clear(panel, errorBox(e)));
}

function diagnostico(panel) {
  const health = h("div"); const topics = h("div"); const parity = h("div"); const doctorBox = h("div");
  const runDoctor = h("button", { class: "primary", onclick: () => doctor() }, "Rodar diagnóstico");
  clear(panel, card("Diagnóstico do ambiente", h("p", { class: "hint muted" }, "O mesmo de mt5x doctor: Python, ambiente virtual, dependências, configuração, ponte do MT5 e conta. Só lê; a ponte é apenas consultada."),
      h("div", { class: "toolbar" }, runDoctor), doctorBox),
    h("div", { class: "grid two section" }, card("Saúde da API", health), card("Tópicos do tempo real", topics)), h("div", { class: "section" }, card("Matriz de paridade com o app atual", parity)));
  async function doctor() {
    runDoctor.disabled = true;
    clear(doctorBox, h("p", { class: "muted" }, "Diagnosticando…"));
    try {
      const d = await api("/api/doctor");
      const s = d.summary;
      clear(doctorBox, h("p", { class: s.FALHA ? "notice bad" : s.AVISO ? "notice" : "notice info" }, `Resumo: ${s.OK} OK, ${s.AVISO} aviso(s), ${s.FALHA} falha(s).`),
        table([{ label: "Estado", value: (c) => c.status, cls: (c) => (c.status === "FALHA" ? "bad" : c.status === "AVISO" ? "warn" : "good") },
          { label: "Verificação", value: (c) => c.name },
          { label: "Detalhe e o que fazer", wrap: true, value: (c) => h("div", {}, c.detail, c.hint && c.status !== "OK" ? h("div", { class: "hint" }, `→ ${c.hint}`) : null) }], d.checks, { maxHeight: "520px" }));
    } catch (e) { clear(doctorBox, errorBox(e)); }
    finally { runDoctor.disabled = false; }
  }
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
