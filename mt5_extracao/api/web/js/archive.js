// Matrizes do laboratório. Cada ação aqui é consulta. Não reivindicar a fila nem iniciar um terminal.
import { api, clear, fmt, h, table } from "./core.js";
import { reveal } from "./destination.js";
import { ultraReplay } from "./views/ultra_replay.js";

const RESULTS = {
  attention: "Conferir", all: "Todas", interrupted: "Interrompida", failed: "Falha",
  owner_unconfirmed: "Executor ainda sem baixa", conflict: "Registros divergentes", unverified: "Sem prova",
  pending: "Pendente", completed: "Concluída", reused: "Reaproveitada", ineligible: "Sem cobertura",
};
const REASONS = { compile: "Compilação", interruption: "Interrupção ou ticks", other: "Outra falha" };

function tickLink(row) {
  if (row.cause !== "interruption" || !row.start || !row.end || row.start >= row.end) return null;
  // Dias do relógio do servidor, fim exclusivo. Evitar o fuso local do computador.
  const date_from = row.start.slice(0,10);
  let date_to = row.end.slice(0,10);
  if (/^[T ]00:00:00(?:\.0+)?$/.test(row.end.slice(10))) {
    const end = Date.parse(date_to+"T00:00:00Z");
    if (!Number.isFinite(end)) return null;
    date_to = new Date(end-86400000).toISOString().slice(0,10);
  }
  const query = new URLSearchParams({ symbol: row.symbol, tf: row.timeframe, abrir: "ticks", date_from, date_to });
  return h("p", {}, h("a", {href:"#/dados?"+query}, "Conferir período de ticks em Dados"));
}

export function campaignArchive() {
  const box = h("div");
  const section = h("details", { class: "section campaign-archive" },
    h("summary", {}, "Histórico nativo · Matrizes e carteiras do Tester"), box);
  let rev = 0;
  const base = "/api/campaigns/archive/matrices";
  const notice = text => h("p", { role: "status", class: "hint" }, text);
  const pass = h("div", { role:"region", "aria-label":"Conciliação da carteira" });

  async function load() {
    const mine = ++rev;
    clear(box, notice("Consultando matrizes…"));
    try {
      const x = await api(base);
      if (mine !== rev || !section.isConnected) return;
      const select = h("select", { "aria-label": "Matriz salva" },
        x.items.map(row => h("option", { value: row.matrix_id }, row.matrix_id + " · " + row.updated_at)));
      const content = h("div");
      clear(box, notice("Consulta das últimas 50 matrizes. A fila original permanece preservada. Sem retomada automática."),
        x.items.length ? h("div", { class: "toolbar" }, select, h("button", { onclick: () => show() }, "Atualizar histórico")) :
          notice("Nenhuma matriz nativa registrada nesta base."), content);
      select.onchange = () => show();
      if (x.items.length) show();

      async function show(offset = 0, state = "attention") {
        const current = ++rev;
        clear(content, notice("Conferindo vínculos, resultados e responsáveis pelos lotes…"));
        clear(pass);
        try {
          const d = await api(base + "/" + encodeURIComponent(select.value) + "?offset=" + offset + "&state=" + encodeURIComponent(state));
          if (current !== rev || !section.isConnected) return;
          const top = h("p", {}, h("strong", {}, d.recorded + " de " + d.planned + " com resultado"),
            " · " + d.empty + " sem operação · " + d.ticks + " com cobertura declarada de 100% de ticks reais.");
          const controls = h("div", { class: "toolbar" },
            ["attention", "all", ...Object.keys(d.results)].map(k =>
              h("button", { "aria-pressed": String(k === state),
                onclick: () => show(0, k) }, RESULTS[k] + (k in d.results ? " · " + d.results[k] : ""))));
          const rows = table([
            { label: "Expert e variante", value: r => h("div", {title: r.robot}, r.robot.replace(/^mql5:/,""),
              h("div", { class:"muted", title:r.combo }, r.combo.slice(0, 12))) },
            { label: "Série", value: r => r.symbol + " " + r.timeframe },
            { label: "Estado", value: r => RESULTS[r.result], cls: r => ["failed", "interrupted", "conflict"].includes(r.result) ? "warn" : "" },
            { label: "Conferência", wrap:true, value: r =>
              h("details", {}, h("summary", {}, REASONS[r.cause] || (r.owner === "ended" ? "Executor encerrado" : "Conferir")),
                h("p", {}, r.action), h("p", { class:"hint" }, (r.start || "Início da base") + " a " + (r.end || "fim da base")),
                r.cause === "interruption" || r.result === "ineligible" ?
                  h("a", {href:"#/dados?"+new URLSearchParams({symbol:r.symbol,tf:r.timeframe,abrir:"coleta"})}, "Localizar série em Dados") : null,
                tickLink(r)) },
            { label: "Operações", num:true, value: r => r.trades ?? "—" },
            { label: "Lote e execução", value:r => h("details", {class:"archive-ids"},
              h("summary", {}, r.batch_id.slice(0, 12)),
              h("p", {}, "Lote ", r.batch_id), h("p", {}, "Variante ", r.combo),
              h("p", {}, "Trabalho ", r.job_key), h("p", {}, "Execução ", r.run || "Sem registro")) },
          ], d.rows, { empty: "Sem itens neste filtro.", maxHeight: "340px" });
          const paging = h("div", { class: "toolbar" },
            h("button", { disabled: !offset, onclick: () => show(offset - 50, state) }, "Anterior"),
            d.total ? (offset + 1) + "–" + (offset + d.rows.length) + " de " + d.total : "0 itens",
            h("button", { disabled: offset + d.rows.length >= d.total, onclick: () => show(offset + 50, state) }, "Próxima"));
          clear(content, top, controls, notice(Object.entries(d.reasons).map(([k, v]) => REASONS[k] + " · " + v).join(" / ") +
            (d.pending_definitions ? " · Definições pendentes fora do plano " + d.pending_definitions : "")),
            d.planned > d.recorded ? h("p", {}, h("a", {href:base+"/"+encodeURIComponent(d.id)+"/pending",
              download:"pendencias-de-campanha.json"}, "Baixar pendências da matriz · " + (d.planned-d.recorded) + " · JSON"),
              " · Expanda o motivo para conferir a ação indicada. Não inicia nenhuma repetição.") : null,
            rows, paging, passes(d.passes), pass);
        } catch (error) { if (current === rev) clear(content, notice(error.message)); }
      }
    } catch (error) { if (mine === rev) clear(box, notice(error.message)); }
  }

  function passes(list) {
    if (!list.length) return null;
    return h("section", {},
      h("h3", {}, "Passes de carteira"),
      notice("Líquidos na moeda de cada passe. Uma conclusão técnica não habilita a carteira para operar."),
      table([{ label: "Passe", value: r => r.id.slice(0, 10) },
        { label: "Plano", value: r => r.plan.slice(0, 10) },
        { label: "Binário", value: r => r.binary?.slice(0, 10) || "—" },
        { label: "Registro", value: r => r.state === "aprovado" ? "Concluído" : r.conclusion ? "Incompleto · conclusão vinculada" : "Incompleto" },
        { label: "Rotas", value: r => r.members || "—" },
        ...[["Estudo", "study"], ["Tester", "native"], ["Diferença", "gap"]].map(([label, key]) =>
          ({ label, value: r => r[key] == null ? "—" : fmt.num(r[key]), cls: r => key === "gap" ? fmt.signClass(r[key]) : "" })),
        { label: "Evidência", value: r => (r.state === "aprovado" || r.conclusion) ?
          h("button", { onclick: () => {
            clear(pass, ultraReplay(r.conclusion || r.id));
            reveal(pass, "start");
          } }, r.conclusion ? "Ver conclusão" : "Conciliar") : "Sem encerramento" },
      ], list));
  }
  section.ontoggle = () => {
    if (section.open) {
      load();
      reveal(section.querySelector("summary"), "start");
    } else {
      ++rev;
      clear(box);
    }
  };
  return section;
}
