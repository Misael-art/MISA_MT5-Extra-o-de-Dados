// Atividade (§11.9): eventos da sessão da API ao vivo (trilha com seq) e logs do projeto filtráveis.
import { api, card, clear, errorBox, h, soonCard, table, viewHeader } from "../core.js";
import * as ws from "../ws.js";

export function render(main) {
  const eventsBox = h("div");
  const logBox = h("div");
  const level = h("select", { "aria-label": "Nível do log" }, ["", "INFO", "WARNING", "ERROR"].map((l) => h("option", { value: l }, l || "Todos os níveis")));
  const module = h("input", { type: "search", placeholder: "Filtrar módulo…", "aria-label": "Filtrar módulo" });
  clear(main, viewHeader("Atividade", "Eventos desta sessão do MT5 Plus e as últimas linhas dos logs do projeto (mt5_plus.log e mt5_extracao.log)."),
    h("div", { class: "grid two" }, card("Eventos da sessão (tempo real)", eventsBox),
      soonCard("Trabalhos", "Fila com progresso e cancelamento (backtests, campanhas, extrações) e eventos de execução por instância.", "F6/F9")),
    h("section", { class: "card section" }, h("h2", {}, "Logs"), h("div", { class: "toolbar" }, level, module, h("button", { onclick: () => loadLog() }, "Atualizar")), logBox));
  const events = [];
  const drawEvents = () => clear(eventsBox, table([
    { label: "Seq", num: true, value: (e) => String(e.seq) }, { label: "Hora", value: (e) => e.time.slice(11) },
    { label: "Tipo", value: (e) => e.kind }, { label: "Nível", value: (e) => e.level, cls: (e) => (e.level === "WARNING" ? "warn" : e.level === "ERROR" ? "bad" : "") },
    { label: "Mensagem", wrap: true, value: (e) => e.message }], events, { empty: "Sem eventos ainda.", maxHeight: "320px" }));
  drawEvents();
  const off = ws.subscribe("activity", (m) => {
    if (m.type !== "event") return;
    if (!events.find((e) => e.seq === m.data.seq)) events.unshift(m.data);
    events.length = Math.min(events.length, 200);
    drawEvents();
  });
  let entries = [];
  const drawLog = () => {
    const q = module.value.trim().toLowerCase();
    const rows = entries.filter((e) => !q || e.module.toLowerCase().includes(q)).slice().reverse();
    clear(logBox, table([
      { label: "Hora", value: (e) => e.time }, { label: "Nível", value: (e) => e.level, cls: (e) => (e.level === "WARNING" ? "warn" : e.level === "ERROR" ? "bad" : "") },
      { label: "Módulo", value: (e) => e.module }, { label: "Arquivo", value: (e) => e.file }, { label: "Mensagem", wrap: true, value: (e) => e.message }],
      rows, { empty: "Nenhuma linha de log.", maxHeight: "560px" }));
  };
  async function loadLog() {
    try {
      const data = await api(`/api/activity?limit=400&level=${encodeURIComponent(level.value)}`);
      entries = data.log;
      // Eventos já recebidos antes desta tela abrir vêm da API; os novos chegam pelo tempo real.
      for (const e of data.events) if (!events.find((x) => x.seq === e.seq)) events.push(e);
      events.sort((a, b) => b.seq - a.seq);
      drawEvents(); drawLog();
    }
    catch (e) { clear(logBox, errorBox(e)); }
  }
  level.addEventListener("change", loadLog);
  module.addEventListener("input", drawLog);
  loadLog();
  return off;
}
