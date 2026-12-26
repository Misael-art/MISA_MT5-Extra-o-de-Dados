import { selectTab, tabChoice } from "../destination.js";
import { readingLayouts } from "../reading_layout.js";
import { instanceRegistry } from "./instances.js";
// Configurações (§11.12): aparência, conexão, instâncias, recursos (mt5x resources), configuração em leitura, diagnóstico
// e sessão.
import { platformFlags, api, card, clear, confirmedPost, errorBox, fmt, h, soonCard, table, toast, viewHeader } from "../core.js";
import * as ws from "../ws.js";
import { applyTheme } from "../app.js";

const TABS = [["aparencia", "Aparência"], ["conexao", "Conexão e instâncias"], ["recursos", "Recursos"], ["configuracao", "Configuração"], ["diagnostico", "Diagnóstico"], ["sobre", "Sobre e sessão"]];

export function render(main, { store }) {
  const panel = h("div");
  const tabs = h("div", { class: "tabs", role: "tablist" });
  const choice = tabChoice(TABS, "mt5p.settingsTab");
  let cleanup;
  const show = (id, focus = true) => {
    cleanup?.();
    clear(tabs, TABS.map(([key, label]) => h("button", { role: "tab", "aria-selected": key === id ? "true" : "false", onclick: () => show(key) }, label)));
    selectTab(tabs, "mt5p.settingsTab", id, focus);
    clear(panel);
    cleanup = ({ aparencia, conexao, recursos, configuracao, diagnostico, sobre })[id](panel, store);
  };
  clear(main, viewHeader("Configurações", "Personalize a leitura, confira a conexão e consulte os recursos desta sessão."), tabs, panel);
  show(choice.id, choice.explicit);
  return () => cleanup?.();
}

function choice(label, key, options, fallback) {
  const select = h("select", { "aria-label": label, onchange: () => { localStorage.setItem(key, select.value); applyTheme(); } },
    options.map(([value, text]) => h("option", { value, selected: (localStorage.getItem(key) || fallback) === value }, text)));
  return h("label", { class: "chip" }, label, select);
}

function aparencia(panel, store) {
  clear(panel,
    card("Aparência", h("p", { class: "muted" }, "O tema e a densidade mudam o contraste e os espaços entre controles. A escala amplia textos, tabelas, eixos e legendas. O zoom do navegador continua disponível."),
      h("div", { class: "toolbar" },
        choice("Tema", "mt5p.theme", [["sistema", "Do sistema"], ["claro", "Claro"], ["escuro", "Escuro"]], "sistema"),
        choice("Densidade", "mt5p.density", [["confortavel", "Confortável"], ["compacta", "Compacta"]], "confortavel"),
        choice("Escala", "mt5p.scale", [["1", "100%"], ["1.15", "115%"], ["1.3", "130%"]], "1"),
        choice("Animações", "mt5p.motion", [["on", "Ligadas"], ["off", "Desligadas"]], "on"))),
    readingLayouts(store, () => {
      applyTheme();
      for (const [key, label] of [["scale", "Escala"], ["density", "Densidade"], ["theme", "Tema"], ["motion", "Animações"]]) {
        panel.querySelector(`select[aria-label="${label}"]`).value = localStorage.getItem("mt5p." + key);
      }
    }),
    h("details", { class: "section" }, h("summary", {}, "Atalhos do teclado"),
      h("p", {}, "Ctrl+K abre a paleta. Ctrl+1 a Ctrl+9 acessam as primeiras seções.")));
}

function conexao(panel, store) {
  const status = h("div");
  const service = h("span");
  const observed = h("span", { class: "muted" });
  const details = h("details", {}, h("summary", {}, "Detalhes técnicos da conexão"));
  const raw = h("div");
  details.append(raw);
  const offService = ws.onStatus(({ connected }) => {
    service.className = connected ? "good" : "warn";
    clear(service, connected ? "Serviço local conectado." : "Serviço local sem confirmação. Reconectando…");
  });
  const instances = h("div");
  const { refresh: updateInstances, showPrincipal } = instanceRegistry(instances);
  const hidden = h("input", { type: "checkbox", checked: true });
  const offset = h("input", { type: "number", min: -14, max: 14, step: 0.25, placeholder: "UTC ± horas", "aria-label": "Fuso do servidor para SIM" });
  const message = h("p", { role: "status" });
  function operation(label, action) {
    return h("button", { onclick: async e => {
      const el = e.currentTarget;
      if (action === "clock" && (!offset.value || !offset.reportValidity())) {
        clear(message, "Confira o fuso vigente informado pelo servidor."); return;
      }
      el.disabled = true;
      try {
        const result = await confirmedPost("/api/terminal/connect", { action, ...(action === "clock" ? { offset: offset.valueAsNumber } : {}) });
        if (result) clear(message, action === "clock" ? "Fuso UTC " + result.offset + " h declarado para esta sessão SIM." :
          action === "show" ? "Visualização local solicitada." : "Visualização ocultada. A conexão continua ativa.");
      } catch (error) { clear(message, errorBox(error)); }
      finally { el.disabled = false; }
    } }, label);
  }
  const connect = h("button", { class: "primary", onclick: async () => {
    connect.disabled = true;
    try {
      const result = await confirmedPost("/api/terminal/connect", { action: hidden.checked ? "background" : "connect" });
      if (result) clear(message, result.connected ? "Terminal conectado para leitura." :
        ["O terminal não respondeu. Confira a instalação principal e sua sessão. ",
          h("a", { href: "#/dados" }, "Consultar a base local"), " ou ", h("a", { href: "#/atividade" }, "ver o registro"),
          h("p", { class: "hint" }, result.error || "")]);
      refresh();
    } catch (error) { toast(error.message, "bad"); }
    connect.disabled = false;
  } }, "Conectar ao terminal");
  const paint = (t) => {
    showPrincipal(t);
    const ok = t?.state === "conectado";
    clear(observed, t ? "Verificação em " + fmt.dateTime(t.checked_at) + " UTC" : "Aguardando verificação.");
    clear(status, h("strong", { class: ok ? "good" : "warn" },
      ok ? "Terminal conectado." : t ? "Terminal indisponível." : "Consultando o terminal…"),
      ok ? platformFlags(t) : h("p", {}, t?.state === "terminal_desconectado" ?
        "A ponte respondeu. Confira se o terminal principal está aberto e a conta foi conectada." :
        "Verifique se o MT5 está instalado e se a ponte local está ativa. A conta ao vivo ainda não foi identificada."),
      h("a", { href: "#/dados" }, "Explorar base local"));
    clear(raw, t && h("dl", { class: "kv" },
      h("dt", {}, "Estado interno"), h("dd", {}, t.state), h("dt", {}, "Mensagem"), h("dd", {}, t.message),
      t.terminal && [h("dt", {}, "Terminal"), h("dd", {}, `${t.terminal.name || ""} · build ${t.terminal.build ?? "?"}`)]));
  };
  const refresh = () => {
    paint(store.terminal);
    updateInstances();
  };
  clear(panel,
    card("Terminal · instância principal", h("div", { class: "toolbar" }, service, observed), status, h("div", { class: "toolbar section" }, h("label", {}, hidden, " Segundo plano"), connect,
      operation("Ver MT5", "show"), operation("Ocultar MT5", "hide")),
      h("p", { class: "hint" }, "Conectar inicia ou reutiliza a sessão principal para leitura. Ver mostra a janela local. Ocultar mantém a conexão. O Plus preserva as sessões em uso."), details,
      h("details", { class: "section" }, h("summary", {}, "Fuso do servidor para SIM"),
      h("div", { class: "toolbar section" }, offset, operation("Declarar fuso para SIM", "clock")),
      h("p", { class: "hint" }, "Declare apenas o desvio confirmado do servidor em relação a UTC, em horas. A declaração vale para a conta conectada enquanto a API estiver aberta.")), message),
    h("div", { class: "section" }, card("Instâncias", instances)),
    h("div", { class: "grid two section" },
      card("Rótulos de magic", h("p", {}, "Em Performance, abra Conta e escolha Editar rótulos por magic. O nome e a cor são exclusivos da conta e do servidor.")),
      soonCard("Custos e carteiras operacionais", "Regras de custo por mercado e carteiras para operação (MP-CST, MP-CAR).", "F4/F6")));
  refresh();
  const offStore = store.on((state, keys) => { if (keys.includes("terminal")) paint(state.terminal); });
  return () => { offStore(); offService(); };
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
  const limitsBox = h("div"), autoBox = h("div");
  let spaceSort = { column: "Tamanho", reverse: true };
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
    h("div", { class: "grid two section" }, card("Limites e retenção por ativo", limitsBox), card("Automação (opt-in)", autoBox)),
    h("div", { class: "grid two section" }, card("Histórico de ações", historyBox),
      soonCard("Sessões e Google Drive", "Quarentena de sessões e cópia cifrada no Google Drive seguem no MT5 Extração.", "F9")));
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
      spaceTable(s.tables);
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
    const folders = api("/api/resources/folders");
    const folderList = (name) => {
      const out = h("div");
      const box = h("details", { class: "section" }, h("summary", {}, "Ver a pasta"), out);
      folders.then((f) => { const d = f[name]; clear(out, h("p", { class: "hint muted mono" }, d.path + (d.exists ? "" : " (ainda não existe)")),
        table([{ label: "Arquivo", value: (x) => x.name }, { label: "Tamanho", num: true, value: (x) => bytes(x.bytes) }, { label: "Modificado", value: (x) => fmt.dateTime(x.modified) }],
          d.files, { empty: "Pasta vazia.", maxHeight: "200px" })); }).catch((e) => clear(out, errorBox(e)));
      return box;
    };
    api("/api/resources/archives").then((d) => clear(archiveBox, folderList("arquivo"), table([
      { label: "Tabela", value: (a) => a.table }, { label: "Linhas", num: true, value: (a) => fmt.int(a.rows) }, { label: "Tamanho", num: true, value: (a) => bytes(a.bytes) },
      { label: "Arquivado em", value: (a) => a.archived_at || "—" },
      { label: "", value: (a) => h("button", { class: "link", onclick: () => act("restore", { path: a.path }, (r) => (r.ok ? `${r.table}: restaurada (${fmt.int(r.rows)} linhas)` : `Não restaurada: ${r.error}`)) }, "Restaurar") },
    ], d.archives, { empty: "Nenhum arquivo." }))).catch((e) => clear(archiveBox, errorBox(e)));
    api("/api/resources/backups").then((d) => clear(backupBox, table([{ label: "Cópia", value: (b) => b.path.split(/[\\/]/).pop() }, { label: "Tamanho", num: true, value: (b) => bytes(b.bytes) },
      { label: "Criada em", value: (b) => fmt.dateTime(b.created_at) },
      { label: "", value: (b) => h("button", { class: "link", onclick: () => act("restore-backup", { path: b.path }, (r) => (r.ok ? `Base trocada pela cópia. Estado anterior guardado em ${r.safety_copy.split(/[\\/]/).pop()}.` : `Nada foi trocado: ${r.error}`)) }, "Voltar a esta cópia…") }],
      d.backups, { empty: "Nenhuma cópia." }),
      h("div", { class: "toolbar section" }, h("button", { onclick: () => act("backup", {}, (r) => (r.ok ? `Cópia criada (${bytes(r.bytes)})` : `Cópia não feita: ${r.error}`)) }, "Fazer cópia agora"),
        h("span", { class: "hint muted" }, "Voltar a uma cópia guarda antes o estado atual numa cópia nova; pare backtests e validações antes.")), folderList("copias"))).catch((e) => clear(backupBox, errorBox(e)));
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
    api("/api/resources/settings").then(drawSettings).catch((e) => clear(limitsBox, errorBox(e)));
  }

  // Tabelas da base, ordenáveis pelo cabeçalho como a guia Espaço do Tk (números começam do maior).
  function spaceTable(rows) {
    const columns = [["Tabela", (t) => t.table], ["Tipo", (t) => t.kind], ["Linhas", (t) => t.rows], ["Tamanho", (t) => t.bytes]];
    const draw = () => {
      const [, key] = columns.find(([c]) => c === spaceSort.column);
      const sorted = [...rows].sort((a, b) => { const x = key(a), y = key(b); return (x > y ? 1 : x < y ? -1 : 0) * (spaceSort.reverse ? -1 : 1); });
      clear(tablesBox, h("div", { class: "table-wrap", style: "max-height:360px" }, h("table", {},
        h("thead", {}, h("tr", {}, columns.map(([c]) => h("th", { scope: "col", class: c === "Linhas" || c === "Tamanho" ? "num" : "", "aria-sort": c === spaceSort.column ? (spaceSort.reverse ? "descending" : "ascending") : "none" },
          h("button", { class: "link", onclick: () => { spaceSort = { column: c, reverse: c === spaceSort.column ? !spaceSort.reverse : c === "Linhas" || c === "Tamanho" }; draw(); } },
            c + (c === spaceSort.column ? (spaceSort.reverse ? " ▾" : " ▴") : "")))))),
        h("tbody", {}, sorted.length ? sorted.map((t) => h("tr", {}, h("td", {}, t.table), h("td", {}, t.kind), h("td", { class: "num" }, fmt.int(t.rows)),
          h("td", { class: "num" }, bytes(t.bytes) + (t.estimated ? "*" : "")))) : h("tr", {}, h("td", { class: "empty", colspan: 4 }, "Base vazia."))))),
        h("p", { class: "hint muted" }, `${rows.length} tabela(s); clique no cabeçalho para ordenar (o segundo clique inverte).`));
    };
    draw();
  }

  // Limites, retenção por ativo e automação: os mesmos campos e validações do Tk, gravados em [RESOURCES] do config.ini.
  function drawSettings(st) {
    const disk = h("input", { type: "text", value: st.limits.block_disk_free_pct, size: 5, "aria-label": "Parar extrações com disco livre abaixo de (%)" });
    const dbgb = h("input", { type: "text", value: st.limits.block_db_gb, size: 7, "aria-label": "Parar extrações com a base acima de (GB)" });
    const overrides = h("input", { type: "text", value: st.limits.retention_overrides, size: 28, placeholder: "WIN$N:30, PETR4:0", "aria-label": "Retenção por ativo" });
    const limitsMsg = h("p", { class: "hint", role: "status" });
    clear(limitsBox, h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Parar extrações com disco livre abaixo de (%)", disk), h("label", { class: "chip" }, "ou base acima de (GB)", dbgb)),
      h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Retenção por ativo", overrides),
        h("button", { class: "primary", onclick: async () => {
          try { const r = await api("/api/resources/limits", { method: "POST", body: { block_disk_free_pct: disk.value, block_db_gb: dbgb.value, retention_overrides: overrides.value } });
            limitsMsg.className = "hint good"; limitsMsg.textContent = `Gravado em ${r.saved}. Vale nas próximas extrações.`; }
          catch (error) { limitsMsg.className = "hint bad"; limitsMsg.textContent = error.message; }
        } }, "Salvar limites")),
      h("p", { class: "hint muted" }, "ATIVO:dias separados por vírgula vale sobre a retenção da Automação; 0 = guarda tudo desse ativo. 0 nos dois limites = nunca para a extração."), limitsMsg,
      st.errors.length ? h("ul", { class: "notice" }, st.errors.map((e) => h("li", {}, e))) : null);

    const a = st.automation;
    const master = h("input", { type: "checkbox", checked: a.auto_enabled });
    const flagBoxes = st.flags.map((f) => [f.key, h("input", { type: "checkbox", checked: a[f.key] }), f]);
    const ruleBoxes = st.rules.map((r) => [r.code, h("input", { type: "checkbox", checked: a.auto_archive_rules.includes(r.code) }), r.label]);
    const numberInputs = st.numbers.map((n) => [n.key, h("input", { type: "text", value: a.numbers[n.key], size: 7, "aria-label": n.label }), n]);
    const format = h("select", { "aria-label": "Formato do arquivo de séries" }, st.formats.map((f) => h("option", { value: f, selected: f === a.archive_format }, f)));
    const feedback = h("p", { class: "hint", role: "status" });
    const sync = () => { for (const [, box] of [...flagBoxes, ...ruleBoxes]) box.disabled = !master.checked; };
    master.addEventListener("change", sync); sync();
    const cycleOut = h("div");
    const cycle = h("button", { onclick: async () => {
      cycle.disabled = true; clear(cycleOut, h("p", { class: "hint muted" }, "Rodando um ciclo…"));
      try { const r = await api("/api/resources/cycle", { method: "POST", body: {} });
        clear(cycleOut, h("p", { class: "hint" }, `Ciclo às ${fmt.dateTime(r.ran_at)}: base ${bytes(r.db_bytes)}; automação ${r.automation.enabled ? "ligada" : "desligada (só mediu e avaliou os alertas)"}.`),
          r.alerts.length ? h("ul", {}, r.alerts.map((x) => h("li", { class: x.level === "info" ? "" : "warn" }, `[${x.level}] ${x.text}`))) : h("p", { class: "hint muted" }, "Nenhum alerta."),
          r.actions.length ? h("ul", {}, r.actions.map((x) => h("li", {}, `Ação automática: ${x.action}`))) : null);
        load();
      } catch (error) { clear(cycleOut, errorBox(error)); }
      finally { cycle.disabled = false; }
    } }, "Rodar um ciclo agora");
    clear(autoBox, h("label", { class: "check" }, master, "Ligar monitoramento e automação (opt-in)"),
      h("p", { class: "hint muted" }, "Desligado, nada roda sozinho. Ligado, cada ciclo mede a base, avisa e executa só as ações marcadas. Sem o MT5 Extração aberto, agende \"mt5x resources auto\" no sistema (cron ou Agendador de Tarefas); ele segue as mesmas opções."),
      h("div", { class: "auto-flags" }, flagBoxes.map(([key, box, f]) => [h("label", { class: "check", title: f.hint }, box, f.label),
        key === "auto_archive" ? h("div", { class: "toolbar auto-rules" }, ruleBoxes.map(([, rb, label]) => h("label", { class: "check" }, rb, label))) : null])),
      h("div", { class: "auto-numbers" }, numberInputs.map(([, input, n]) => h("label", {}, h("span", {}, n.label), input)), h("label", {}, h("span", {}, "Formato do arquivo de séries"), format)),
      h("div", { class: "toolbar section" }, h("button", { class: "primary", onclick: async () => {
        try {
          const r = await api("/api/resources/automation", { method: "POST", body: { flags: Object.fromEntries([["auto_enabled", master.checked], ...flagBoxes.map(([k, b]) => [k, b.checked])]),
            rules: ruleBoxes.filter(([, b]) => b.checked).map(([c]) => c), archive_format: format.value, numbers: Object.fromEntries(numberInputs.map(([k, i]) => [k, i.value])) } });
          feedback.className = "hint good"; feedback.textContent = `Salvo em ${r.saved}. ${r.values.auto_enabled === "true" ? `Ligada: ciclo a cada ${r.values.monitor_interval_minutes} min quando agendado.` : "Automação desligada: nada roda sozinho."}`;
        } catch (error) { feedback.className = "hint bad"; feedback.textContent = error.message; }
      } }, "Salvar"), cycle), feedback, cycleOut);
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
  const status = h("p", { role: "status" });
  const stop = h("button", { onclick: async () => {
    stop.disabled = true;
    clear(status);
    let accepted = false;
    try {
      const receipt = await confirmedPost("/api/shutdown");
      if (!receipt) return;
      accepted = receipt.state === "encerramento_solicitado";
      clear(status, accepted ? "Encerramento solicitado. As abas desta sessão podem perder a conexão."
        : "A API não confirmou o pedido de encerramento. Confira a sessão.");
    } catch (error) {
      clear(status, error.message);
    } finally {
      stop.disabled = accepted;
    }
  } }, "Encerrar o MT5 Plus");
  clear(panel,
    card("MT5 Plus · prévia sem negociação", h("p", {}, "Centro de controle do MT5X (especificação docs/propostas/MT5_PLUS_ESPECIFICACAO.md). Esta prévia lê o terminal, a base e os registros do projeto; não envia, altera nem cancela ordens e não controla robôs. A sincronização salva negócios e, quando solicitadas, ordens históricas na base local."),
      h("p", { class: "muted" }, "Gráficos: TradingView Lightweight Charts™, Copyright (c) 2025 TradingView, Inc. — ", h("a", { href: "https://www.tradingview.com/", target: "_blank", rel: "noopener noreferrer" }, "tradingview.com"), " (Apache-2.0).")),
    h("div", { class: "section" }, card("Sessão", h("p", { class: "muted" }, "A API fica em 127.0.0.1 com chave por sessão e encerra sozinha depois de um tempo sem janela aberta."), stop, status)));
}
