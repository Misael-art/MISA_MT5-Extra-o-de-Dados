import { params, reveal } from "../destination.js";
import { collectorLabel } from "./equity.js";
// Atividade (§11.9): trabalhos desta sessão com progresso e cancelamento, eventos ao vivo, logs filtráveis,
// retrato do projeto (mt5x status), auditoria (mt5x audit) e catálogo de comandos (mt5x commands).
import { api, card, clear, errorBox, fmt, h, table, toast, viewHeader } from "../core.js";
import * as ws from "../ws.js";

const levelCls = (level) => (level === "WARNING" ? "warn" : level === "ERROR" ? "bad" : "");
const STATE = { na_fila: "Na fila", executando: "Executando", concluido: "Concluído", cancelado: "Cancelado", erro: "Erro" };
const stateCls = (s) => (s === "concluido" ? "good" : s === "erro" ? "bad" : s === "cancelado" ? "warn" : "");
const markCls = { falha: "bad", ok: "good" };
// Comandos longos (listas de ativos) quebram em qualquer ponto em vez de estourar a coluna.
const code = (text) => { const el = h("code", {}, text); el.style.overflowWrap = "anywhere"; return el; };

export function render(main) {
  const monitor = h("p", { class: "hint" });
  const offHealth = ws.subscribe("health", m => {
    if (m.type !== "state") return;
    const c = m.data.collector;
    clear(monitor, collectorLabel(c),
      c?.last_ms ? " · Última gravação " + new Date(c.last_ms).toISOString() : "",
      c?.scope ? ` · ${c.restarts} reinícios · ${c.count} gravações` : "", c?.error ? " · " + c.error : "");
  });
  let monitorOnline = null;
  const offMonitor = ws.onStatus(s => {
    if (monitorOnline === s.connected) return;
    monitorOnline = s.connected;
    clear(monitor, s.connected ? "Aguardando a próxima leitura do coletor…" : "Sem conexão. Estado do coletor desconhecido.");
  });
  const jobsNotice = h("p", { class: "hint", role: "status" }, "Aguardando a fila desta sessão…");
  const jobsTable = h("div");
  const eventsBox = h("div");
  const jobQuery = h("input", {type:"search", placeholder:"Tipo, título ou ID…", "aria-label":"Buscar trabalhos"});
  const eventQuery = h("input", {type:"search", placeholder:"Mensagem, corte ou identificador…", "aria-label":"Buscar eventos"});
  const eventCount = h("p", {class:"hint", role:"status"});
  const jobCount = h("p", {class:"hint", role:"status"});
  const includes = (q, ...items) => !q.value.trim() || items.some(x => String(x ?? "").toLocaleLowerCase().includes(q.value.trim().toLocaleLowerCase()));
  const nextLinks = {extrair:"#/dados", atualizar:"#/dados", especificacoes:"#/atividade?abrir=contratos", validar:"#/laboratorio?destino=validar", compilar:"#/robos", auditar:"#/atividade?abrir=auditoria"};
  const showReference = r => {
    if (!r?.id) return null;
    const id = encodeURIComponent(r.id);
    let href, label;
    if (r.type === "dossier") {href = "/api/dossier/"+id+".html?plus_layout=true"; label="Abrir fotografia do corte";}
    else if (r.type === "study" && Number.isInteger(r.revision)) {href="#/laboratorio?destino=estudos-salvos&study="+id+"&revision="+r.revision;label="Reabrir estudo r"+r.revision;}
    else if (r.type === "individual") {href="#/backtests?individual="+id;label="Reabrir resultado individual";}
    else if (r.type === "job") {return h("p",{class:"hint"},"ID do trabalho: ",code(r.id));}
    else return null;
    return h("div", {class:"activity-reference"}, h("p", {class:"hint"}, "ID: ",code(r.id), r.cut ? " · Corte UTC: "+r.cut : ""),
      h("a",{href,dataset:{eventAction:"ref/"+r.type+"/"+r.id}, ...(r.type==="dossier"?{target:"_blank",rel:"noopener"}:{})},label),
      r.type==="dossier" && h("p",{class:"hint"},"Documento da fotografia nesta sessão. Se expirou, o resultado não pode ser reaberto por este link."));
  };
  const logBox = h("div");
  const statusBox = h("div", {}, h("p", { class: "muted" }, "Carregando o retrato do projeto…"));
  const auditBox = h("div", {}, h("p", { class: "muted" }, "Rode a auditoria para ver os achados de segurança, patrimônio e capital."));
  const commandsBox = h("div");
  const level = h("select", { "aria-label": "Nível do log" }, ["", "INFO", "WARNING", "ERROR"].map((l) => h("option", { value: l }, l || "Todos os níveis")));
  const module = h("input", { type: "search", placeholder: "Filtrar módulo…", "aria-label": "Filtrar módulo" });
  const failOn = h("select", { "aria-label": "Gravidade mínima que bloqueia" }, ["crítico", "alto", "médio", "baixo"].map((s) => h("option", { value: s, selected: s === "alto" }, `Bloqueia a partir de ${s}`)));
  const withMt5 = h("input", { type: "checkbox", id: "audit-mt5" });
  const auditBtn = h("button", { class: "primary", onclick: () => runAudit() }, "Rodar auditoria");
  const commandQuery = h("input", { type: "search", placeholder: "Filtrar comando ou argumento…", "aria-label": "Filtrar comandos" });

  clear(main, viewHeader("Atividade", "Trabalhos desta sessão, eventos ao vivo, logs, o retrato do projeto, a auditoria e os comandos da CLI. Nada aqui envia ordem."),
    card("Patrimônio da instância principal", monitor,
      h("p", { class: "hint" }, "Saúde medida a cada 5 s. O consumo de CPU é a média do processo dedicado desde o início. Para iniciar ou parar, abra Performance e escolha Patrimônio.")),
    card("Trabalhos", h("p", { class: "hint" }, "Cancelar não desfaz gravações nem retoma automaticamente. Pausa e retomada individuais ficam no monitor."),
      h("div",{class:"toolbar"},jobQuery,jobCount,h("a",{href:"#/backtests?destino=historico-testes"},"Revisar testes individuais e resultados salvos")),jobsNotice,jobsTable),
    card("Eventos da sessão (tempo real)",h("p",{class:"hint"},"Hora local do evento com fuso quando disponível; corte do resultado em UTC. A trilha é da sessão, não um arquivo permanente."),h("div",{class:"toolbar"},eventQuery,eventCount),eventsBox),
    card("Retrato do projeto", h("p", { class: "hint" }, "O mesmo de mt5x status: base, robôs, validações e próximas ações. Atalhos apenas abrem a revisão; não executam comandos."),
        h("div", { class: "toolbar" }, h("button", { onclick: () => loadStatus() }, "Atualizar")), statusBox),
    h("section", { class: "card section" }, h("h2", {}, "Auditoria"),
      h("p", { class: "hint" }, "O mesmo de mt5x audit: segredos e permissões, ponte, ordens em Python, dependências, conta, robôs, capital e validações."),
      h("div", { class: "toolbar" }, failOn, h("label", { for: "audit-mt5" }, withMt5, " Consultar a conta conectada (somente leitura)"), auditBtn), auditBox),
    h("section", { class: "card section" }, h("h2", {}, "Logs"), h("div", { class: "toolbar" }, level, module, h("button", { onclick: () => loadLog() }, "Atualizar")), logBox),
    h("section", { class: "card section" }, h("h2", {}, "Comandos da CLI"),
      h("p", { class: "hint" }, "O mesmo de mt5x commands, lido do próprio analisador da CLI."), h("div", { class: "toolbar" }, commandQuery), commandsBox));

  // --- trabalhos ---------------------------------------------------------------------------------------------
  let jobs = [];
  let jobsFresh = false;
  const canceling = new Set();
  const keyOf = (job) => `${job.kind}/${job.job_id}`;
  const expandedJobs = new Set();
  const progress = (j) => (j.total ? `${fmt.int(j.current ?? 0)}/${fmt.int(j.total)}` : "—");
  function drawJobs() {
    const focused = jobsTable.contains(document.activeElement) ? document.activeElement.dataset.jobAction : null;
    const scroll = jobsTable.querySelector(".table-wrap");
    const previousScroll=scroll?[scroll.scrollLeft,scroll.scrollTop]:null;
    const columns = [
      { label: "Tipo", value: (j) => h("a", { href: j.link, title: j.where, dataset: { jobAction: `open/${keyOf(j)}` } }, j.kind_label) },
      { label: "Trabalho", wrap:true, value: (j) => {
        const key=keyOf(j);
        return h("details",{open:expandedJobs.has(key),ontoggle:e=>{if(e.target.isConnected){if(e.target.open)expandedJobs.add(key);else expandedJobs.delete(key);}}},
          h("summary",{dataset:{jobAction:"detail/"+key}},j.title),
          h("div",{class:"activity-reference"}, "ID: ",code(j.job_id),j.message&&h("p",{},j.message),
            h("a",{href:j.link,dataset:{jobAction:"review/"+key}},"Revisar em "+j.where)));
      } },
      { label: "Estado", value: (j) => STATE[j.state] || j.state, cls: (j) => stateCls(j.state) },
      { label: "Etapa", wrap: true, value: (j) => (j.message || (j.active ? j.stage : "")) || "—" },
      { label: "Progresso", num: true, value: progress },
      { label: "Tempo", num: true, value: (j) => j.elapsed_s == null ? "—" : `${fmt.num(j.elapsed_s, 1)} s` },
      { label: "", value: (j) => j.active ? h("button", { dataset: { jobAction: `cancel/${keyOf(j)}` },
        disabled: !jobsFresh || j.cancel_requested || canceling.has(keyOf(j)), onclick: () => cancelJob(j) },
      j.cancel_requested || canceling.has(keyOf(j)) ? "Cancelamento pedido" : "Cancelar") : "" },
    ];
    const visible=jobs.filter(j=>includes(jobQuery,j.kind_label,j.title,j.job_id,j.message,j.state,j.stage));
    jobCount.textContent=`${visible.length} de ${jobs.length} trabalho(s)`;
    clear(jobsTable, jobs.length?table(columns, visible, { empty: "Nenhum trabalho com esse filtro.", maxHeight: "420px" }):h("p",{class:"hint"},"Nenhum trabalho nesta sessão."));
    if (previousScroll) jobsTable.querySelector(".table-wrap")?.scrollTo(...previousScroll);
    if (focused) [...jobsTable.querySelectorAll("[data-job-action]")].find(el => el.dataset.jobAction === focused)?.focus();
  }
  jobQuery.addEventListener("input",drawJobs);
  const offJobStatus = ws.onStatus(({ connected }) => {
    if (connected) return;
    if (jobsFresh) {
      jobsFresh = false;
      drawJobs();
    }
    jobsNotice.hidden = false;
    jobsNotice.textContent = jobs.length ? "Fila desconectada. O último estado fica visível até reconectar."
      : "Aguardando a conexão com a fila desta sessão…";
  });
  const offJobs = ws.subscribe("jobs", (message) => {
    if (message.type === "unavailable" || message.type === "error") {
      jobsFresh = false;
      jobsNotice.hidden = false;
      jobsNotice.textContent = "Fila de trabalhos indisponível nesta sessão.";
      drawJobs();
      return;
    }
    if (message.type !== "state") return;
    const wasActive = jobs.some((j) => j.active);
    jobs = message.data.items;
    jobsFresh = true;
    jobsNotice.hidden = true;
    for (const key of canceling) {
      if (!jobs.some(j => keyOf(j) === key && j.active)) canceling.delete(key);
    }
    drawJobs();
    if (wasActive && !jobs.some(j => j.active)) loadStatus();
  });
  async function cancelJob(job) {
    const key = keyOf(job);
    if (!jobsFresh || canceling.has(key)) return;
    canceling.add(key);
    drawJobs();
    try {
      await api(`/api/activity/jobs/${job.kind}/${job.job_id}`, { method: "DELETE" });
      toast("Cancelamento pedido.");
    } catch (e) {
      canceling.delete(key);
      drawJobs();
      toast(e.message, "bad");
    }
  }

  // --- eventos e logs ----------------------------------------------------------------------------------------
  const events = [];
  let activityGeneration = 0;
  const expandedEvents = new Set();
  const drawEvents = () => {
    const visible=events.filter(e=>includes(eventQuery,e.kind,e.message,e.time,e.level,e.reference?.id,e.reference?.cut));
    eventCount.textContent=`${visible.length} de ${events.length} evento(s)`;
    const focused=eventsBox.contains(document.activeElement)?document.activeElement.dataset.eventAction:null;
    const scroll=eventsBox.querySelector(".table-wrap");
    const previousScroll=scroll?[scroll.scrollLeft,scroll.scrollTop]:null;
    clear(eventsBox,
    activityGeneration ? h("p", { class: "muted", role: "status" },
      "Parte do histórico da sessão ficou indisponível. Exibindo os eventos disponíveis.") : null,
    table([
    { label: "Seq", num: true, value: (e) => String(e.seq) }, { label: "Hora local", value: (e) => e.time.replace("T"," ") },
    { label: "Tipo", value: (e) => e.kind }, { label: "Nível", value: (e) => e.level, cls: (e) => levelCls(e.level) },
    { label: "Mensagem", wrap: true, value: (e) => h("details", {open:expandedEvents.has(e.seq),ontoggle:x=>{if(x.target.isConnected){if(x.target.open)expandedEvents.add(e.seq);else expandedEvents.delete(e.seq);}}},
      h("summary",{dataset:{eventAction:"event/"+e.seq}},e.message), showReference(e.reference) || h("p",{class:"hint"},"Sem referência exata de resultado neste evento.")) }], visible,
      { empty: events.length?"Nenhum evento com esse filtro.":"Sem eventos ainda.", maxHeight: "420px" }));
    if(previousScroll)eventsBox.querySelector(".table-wrap")?.scrollTo(...previousScroll);
    if(focused)[...eventsBox.querySelectorAll("[data-event-action]")].find(el=>el.dataset.eventAction===focused)?.focus({preventScroll:true});
  };
  eventQuery.addEventListener("input",drawEvents);
  drawEvents();
  const off = ws.subscribe("activity", (m) => {
    if (m.gap || m.type === "gap") {
      activityGeneration += 1;
      events.length = 0;
      expandedEvents.clear();
    }
    if (m.type === "event" && !events.some((e) => e.seq === m.data.seq)) events.unshift(m.data);
    events.length = Math.min(events.length, 200);
    drawEvents();
  });
  let entries = [];
  const drawLog = () => {
    const q = module.value.trim().toLowerCase();
    const rows = entries.filter((e) => !q || e.module.toLowerCase().includes(q)).slice().reverse();
    clear(logBox, table([
      { label: "Hora", value: (e) => e.time }, { label: "Nível", value: (e) => e.level, cls: (e) => levelCls(e.level) },
      { label: "Módulo", value: (e) => e.module }, { label: "Arquivo", value: (e) => e.file }, { label: "Mensagem", wrap: true, value: (e) => e.message }],
      rows, { empty: "Nenhuma linha de log.", maxHeight: "560px" }));
  };
  async function loadLog() {
    const generation = activityGeneration;
    try {
      const data = await api(`/api/activity?limit=400&level=${encodeURIComponent(level.value)}`);
      entries = data.log;
      // Eventos já recebidos antes desta tela abrir vêm da API; os novos chegam pelo tempo real.
      if (generation === activityGeneration) {
        for (const e of data.events) if (!events.some((x) => x.seq === e.seq)) events.push(e);
        events.sort((a, b) => b.seq - a.seq);
      }
      drawEvents(); drawLog();
    }
    catch (e) { clear(logBox, errorBox(e)); }
  }
  level.addEventListener("change", loadLog);
  module.addEventListener("input", drawLog);

  // --- retrato do projeto (mt5x status) ------------------------------------------------------------------------
  let needContracts = params().get("abrir") === "contratos";
  async function loadStatus() {
    try {
      const s = await api("/api/activity/status");
      const r = s.robots;
      const v = s.validations;
      const specs = s.next_actions.find(row => row.id === "especificacoes");
      const contracts = needContracts ? h("div", { class: "notice" }, h("strong", {}, "Especificações de contrato"),
        h("p", {}, specs ? s.specs_missing.join(" · ") : "A verificação não apontou contratos ausentes."),
        specs && [h("p", {}, "Requer o terminal conectado. Confira os ativos antes de obter as especificações com o comando sugerido."),
          code(specs.command), h("p", {}, h("a", { href: "#/configuracoes?aba=conexao" }, "Conferir conexão"))]) : null;
      clear(statusBox, contracts,
        h("ul", {},
          h("li", {}, `Base: ${fmt.int(s.base.symbols)} ativo(s), ${fmt.int(s.base.series)} série(s), ${fmt.int(s.base.bars)} barras; ${fmt.int(s.base.stale.length)} série(s) desatualizada(s).`),
          h("li", {}, `Robôs: ${fmt.int(r.total)} (${fmt.int(r.mql5)} MQL5, ${fmt.int(r.python)} Python); por estágio: ${Object.entries(r.by_stage).map(([k, n]) => `${k} ${n}`).join(", ") || "—"}.`),
          h("li", {}, `Validações: ${fmt.int(v.total)} gravada(s), ${fmt.int(v.approved)} aprovada(s).`)),
        h("h3", {}, "Próximas ações sugeridas"),
        table([
          { label: "#", num: true, value: (a) => String(a.priority) },
          { label: "Por quê e comando", wrap: true, value: (a) => h("div", {}, h("div", {}, a.why), code(a.command), nextLinks[a.id]&&h("div",{},h("a",{href:nextLinks[a.id]},"Abrir revisão (sem executar)"))) },
          { label: "Requer", value: (a) => [a.needs_mt5 ? "MT5" : "", a.requires_human ? "decisão humana" : ""].filter(Boolean).join(", ") || "—" }],
          s.next_actions, { empty: "Nenhuma ação sugerida.", maxHeight: "320px" }));
      if (needContracts) { reveal(contracts, "start"); needContracts = false; }
    }
    catch (e) { clear(statusBox, errorBox(e)); }
  }

  // --- auditoria (mt5x audit) ----------------------------------------------------------------------------------
  async function runAudit() {
    auditBtn.disabled = true;
    clear(auditBox, h("p", { class: "muted" }, "Auditando…"));
    try {
      const a = await api(`/api/activity/audit?fail_on=${encodeURIComponent(failOn.value)}&mt5=${withMt5.checked}`);
      const s = a.summary;
      const blocking = new Set(a.blocking);
      clear(auditBox,
        h("p", { class: a.blocking.length ? "notice bad" : "notice info" },
          `${s.failed} achado(s) em ${s.total} verificações (${s.skipped} não verificada(s)). Bloqueiam (≥ ${a.fail_on}): ${a.blocking.length}.`),
        a.account_note ? h("p", { class: "hint" }, `Conta não consultada: ${a.account_note}`) : null,
        table([
          { label: "Estado", value: (f) => f.status, cls: (f) => markCls[f.status] || "" },
          { label: "Área", value: (f) => f.area }, { label: "Gravidade", value: (f) => f.severity, cls: (f) => (blocking.has(f.id) ? "bad" : "") },
          { label: "Id", value: (f) => f.id }, { label: "Verificação", wrap: true, value: (f) => f.title },
          { label: "Detalhe e como corrigir", wrap: true, value: (f) => h("div", {}, f.detail || "—",
            f.status === "falha" && f.fix ? h("div", { class: "hint" }, `Como corrigir: ${f.fix}`) : null) }],
          a.findings, { maxHeight: "480px" }));
    }
    catch (e) { clear(auditBox, errorBox(e)); }
    finally { auditBtn.disabled = false; }
  }

  // --- comandos (mt5x commands) --------------------------------------------------------------------------------
  let commands = [];
  const argText = (a) => `${a.flags.join(", ") || a.dest}${a.required ? " (obrigatório)" : ""}${a.choices ? ` {${a.choices.join(", ")}}` : ""}${a.help ? ` — ${a.help}` : ""}`;
  const flatten = (items, prefix = "mt5x") => items.flatMap((c) => {
    const name = `${prefix} ${c.command}`;
    return [{ name, help: c.help || "", args: c.arguments.map(argText) }, ...flatten(c.subcommands || [], name)];
  });
  const drawCommands = () => {
    const q = commandQuery.value.trim().toLowerCase();
    const rows = commands.filter((c) => !q || c.name.toLowerCase().includes(q) || c.help.toLowerCase().includes(q) || c.args.some((a) => a.toLowerCase().includes(q)));
    clear(commandsBox, h("p", { class: "hint" }, `${rows.length} de ${commands.length} comando(s). Saída: 0 sucesso, 1 falha, 2 uso incorreto.`),
      table([
        { label: "Comando", value: (c) => code(c.name) }, { label: "Para quê", wrap: true, value: (c) => c.help || "—" },
        { label: "Argumentos", wrap: true, value: (c) => (c.args.length ? h("ul", {}, c.args.map((a) => h("li", {}, a))) : "—") }],
        rows, { empty: "Nenhum comando com esse filtro.", maxHeight: "560px" }));
  };
  async function loadCommands() {
    try { commands = flatten((await api("/api/activity/commands")).commands); drawCommands(); }
    catch (e) { clear(commandsBox, errorBox(e)); }
  }
  commandQuery.addEventListener("input", drawCommands);

  if (params().get("abrir") === "auditoria") reveal(auditBtn.closest("section").querySelector("h2"), "start");
  loadLog(); loadStatus(); loadCommands();
  return () => { offHealth(); offMonitor(); offJobs(); offJobStatus(); off(); };
}
