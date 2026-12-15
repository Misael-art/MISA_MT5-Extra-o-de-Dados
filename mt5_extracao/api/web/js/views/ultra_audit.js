import { clear, fmt, h, table } from "../core.js";

const factor = m => m.profit_factor_status === "no_losses" ? "Sem perdas" : fmt.num(m.profit_factor);
const badge = (label, text) => h("div", {}, h("span", {}, label), h("strong", {}, text));

export function ultraAudit() {
  const upload = h("input", { type: "file", accept: ".json", "aria-label": "Relatório de presets da campanha" });
  const status = h("p", { class: "hint", role: "status" }, "Abra o relatório de presets da matriz ou campanha. O Plus reutiliza as métricas salvas.");
  const body = h("div");
  const panel = h("details", { class: "card ultra-history ultra-review" },
    h("summary", {}, "Ultra · Conferir candidatos da carteira"), h("div", { class: "toolbar" }, upload, status), body);
  let revision = 0;
  upload.onchange = async () => {
    const id = ++revision;
    clear(body);
    const file = upload.files[0];
    if (!file) { clear(status, "Escolha um relatório."); return; }
    try {
      if (file.size > 16 * 1024 * 1024) throw new Error("O relatório excede 16 MiB.");
      clear(status, "Conferindo os vínculos das execuções…");
      const response = await fetch("/api/laboratory/ultra-audit", { method: "POST", body: file,
        credentials: "same-origin", cache: "no-store", headers: { "Content-Type": "application/json" } });
      const data = await response.json();
      if (id !== revision || !panel.isConnected) return;
      if (!response.ok) throw new Error(data.error);
      clear(status, data.asset + " · SHA-256 " + data.sha.slice(0, 12) + " · somente análise");
      const group = h("select", { "aria-label": "Grupo comparável" }, data.groups.map((g, i) =>
        h("option", { value: i }, [g.engine, g.model, g.currency, fmt.isoDate(g.start), fmt.isoDate(g.end)].join(" · "))));
      const content = h("div");
      group.onchange = () => draw(content, data, data.groups[group.value]);
      clear(body, h("div", { class: "toolbar" }, group, h("span", { class: "hint" },
        "Planejados " + data.planned + " · " + Object.entries(data.coverage).map(([k,v]) => ({"failed":"falhas", "running":"em curso no registro", "reaproveitado":"dos quais reaproveitados"}[k] || k) + " " + v).join(" · "))),
        content, data.excluded.length > 0 && h("details", {}, h("summary", {}, "Exclusões registradas · " + data.excluded.length),
          data.excluded.map(x => h("p", {}, [x.robot, x.timeframe, x.reason].join(" · ")))));
      group.onchange();
    } catch (e) { if (id === revision) clear(status, e.message); }
  };
  return panel;
}

function draw(node, data, group) {
  if (!group) { clear(node, "Sem grupo comparável."); return; }
  const accepted = row => ["membro", "alternativa"].includes(row.status);
  const list = h("div");
  const query = h("input", { type: "search", placeholder: "Expert, período ou revisão", "aria-label": "Filtrar candidatos" });
  const filter = h("select", { "aria-label": "Critério da carteira" },
    [["positive", "Procura e validação"], ["alternativa", "Fora da carteira"], ["amostra curta", "Amostra curta"],
      ["all", "Todos os resultados"]].map(([value, text]) => h("option", { value }, text)));
  const detail = h("div");
  const show = row => {
    const stages = [["Procura", row.search], ["Validação", row.validation], ["Reserva", row.holdout], ["Total", row.full]];
    clear(detail, h("p", {}, h("strong", {}, row.robot + " · " + row.timeframe), " · execução " + row.id),
      table([{label:"Etapa", value:r=>r[0]}, {label:"Operações", value:r=>r[1].n}, {label:"Líquido", value:r=>fmt.signed(r[1].net)},
        {label:"PF", value:r=>factor(r[1])}, {label:"Drawdown", value:r=>fmt.pct(r[1].max_drawdown_pct,2)},
        {label:"Acerto", value:r=>fmt.pct(r[1].win_rate)}], stages),
      h("p", { class: "hint" }, "SHA do relatório individual · " + (row.report_sha256 || "ausente")),
      h("details", {}, h("summary", {}, "Parâmetros da execução"), h("pre", {}, JSON.stringify(row.parameters,null,2))),
      h("p", { class:"hint" }, "Métodos observados · " + (Object.keys(row.methods).join(", ") || "sem atestado individual")));
  };
  let page = 0;
  function refresh() {
    const rows = group.rows.filter(r => (filter.value === "all" || (filter.value === "positive" ? accepted(r) : r.status === filter.value))
      && [r.robot,r.timeframe,r.id,r.config].join(" ").toLowerCase().includes(query.value.trim().toLowerCase()));
    const begin = page * 50;
    clear(detail);
    clear(list, table([
      { label: "Expert · TF", value: r => h("button", { onclick: () => show(r), title:r.id }, r.robot + " · " + r.timeframe) },
      { label: "Revisão", value: r => r.config.slice(0,8) },
      { label: "Seleção", value: r => r.status, cls:r=>accepted(r)?"good":"muted" },
      { label: "N val.", num:true, value: r => r.validation.n },
      { label: "Líq. val.", num:true, value: r => fmt.signed(r.validation.net), cls:r=>fmt.signClass(r.validation.net) },
      { label: "PF val.", num:true, value: r => factor(r.validation) },
      { label: "DD val.", num:true, value: r => fmt.pct(r.validation.max_drawdown_pct,2) },
      { label: "Reserva", value:r=>r.holdout_ok?"Positiva":r.holdout.n<data.minimum?"Amostra curta":"Sem confirmação",
        cls:r=>r.holdout_ok?"good":"warn" }
    ], rows.slice(begin,begin+50), {maxHeight:"330px",empty:"Sem resultados neste filtro."}),
    h("div", {class:"toolbar"}, h("button",{disabled:!page,onclick:()=>{page--;refresh();}},"Anterior"),
      (rows.length ? begin+1 : 0) + "–" + Math.min(rows.length,begin+50) + " de " + rows.length,
      h("button",{disabled:begin+50>=rows.length,onclick:()=>{page++;refresh();}},"Próxima")));
  }
  filter.onchange = query.oninput = () => { page=0; refresh(); };
  const save = h("button", {onclick:()=>{
    const out = {schema:"mt5x-ultra-study/1", source:data.sha, asset:data.asset, minimum:data.minimum, group,
      activation_authorized:false};
    const url = URL.createObjectURL(new Blob([JSON.stringify(out)],{type:"application/json"}));
    h("a",{download:"Estudo-"+data.sha.slice(0,12)+".json",href:url}).click();
    setTimeout(()=>URL.revokeObjectURL(url),1000);
  }},"Exportar estudo completo");
  clear(node, h("div", {class:"ultra-metrics"}, badge("Grupo", group.rows.length), badge("Positivas com amostra",group.retained),
    badge("Alternativas preservadas",group.alternatives),badge("Capital · "+group.currency,fmt.num(group.capital))),
    h("p",{class:"hint"},"Mínimo de "+ data.minimum +" operações por etapa. A reserva é exibida separadamente. A aprovação individual não qualifica a carteira."),
    sharedBooks(group), h("div",{class:"toolbar"},filter,query,save),list,detail,
    h("p",{class:"hint"},"Atestado por método na campanha · "+(group.observed.join(", ") || "sem comprovação por método") +
      (group.pending.length ? " · Pendências por rota · "+group.pending.join(", "):"")+
      " · Sem validação de exposição intrabar ou de custos ausentes. A assinatura confere a integridade interna."));
  refresh();
}

function sharedBooks(group) {
  if (!group.portfolios.length) return null;
  const title = r => r.name === "portfolio" ? "Ultra" : "Experimental";
  const cost = m => m.n ? fmt.signed(m.net) : "Sem operações";
  const dd = m => m.n ? fmt.pct(m.max_drawdown_pct, 2) : "—";
  const section = h("details", { class: "ultra-books" },
    h("summary", {}, "Capital compartilhado · Carteiras e métodos observados"),
    h("p", { class: "hint" }, "Período integral · " + group.currency + " · Resultado dos livros conciliados, com limites pelo saldo fechado. A exposição flutuante e a margem não foram simuladas."),
    table([
      {label:"Carteira", value:title}, {label:"Rotas", value:r=>r.members, num:true},
      {label:"Aceitas", value:r=>r.accepted, num:true}, {label:"Pico posições", value:r=>r.peak, num:true},
      {label:"Teto", value:r=>fmt.num(r.cap)+"%", num:true},
      {label:"Barradas pelo teto", value:r=>r.blocked, num:true},
      {label:"Outros limites", value:r=>r.limits, num:true},
      {label:"Líquido", value:r=>cost(r.full), num:true, cls:r=>fmt.signClass(r.full.net)},
      {label:"PF", value:r=>factor(r.full), num:true}, {label:"DD", value:r=>dd(r.full), num:true}
    ], group.portfolios),
    group.portfolios.map(r => h("p", { class: "hint" }, h("strong", {}, title(r) + " · "), r.warnings.join(" ") || "Conferir o passe nativo.")));
  if (group.comparisons.length) {
    const cases = group.comparisons;
    section.append(h("h3", {}, "Efeito de incluir as alternativas"),
      h("p", { class:"hint" }, "Somente procura e validação · Mesmo capital e teto · A reserva ficou fora da comparação. Bloqueios acumulados até o corte."),
      table([
        {label:"Adição ao Ultra", value:r=>r.added.length ? r.added.map(x=>x.replace(/^mql5:hdk_/,"")).join(" + ") : "Controle"},
        {label:"Líq. procura", value:r=>cost(r.search), num:true, cls:r=>fmt.signClass(r.search.net)},
        {label:"DD procura", value:r=>dd(r.search), num:true},
        {label:"N val.", value:r=>r.validation.n, num:true},
        {label:"Líq. val.", value:r=>cost(r.validation), num:true, cls:r=>r.validation.n?fmt.signClass(r.validation.net):"warn"},
        {label:"PF val.", value:r=>factor(r.validation), num:true},
        {label:"DD val.", value:r=>dd(r.validation), num:true},
        {label:"Por queda máxima", value:r=>r.reasons["queda máxima"] || 0, num:true,
          cls:r=>r.reasons["queda máxima"]?"bad":""}
      ], cases),
      h("p", {class:"hint"}, "Comparação de registros de estudo. Mais rotas podem disputar o mesmo limite. Nenhuma composição foi promovida."));
  }
  const columns = { market:"A mercado", pending:"Pendentes", stop_limit:"Stop-limit", gradient:"Gradiente", trailing:"Trailing", target:"Alvo", stop:"SL", expert:"Saída Expert" };
  section.append(h("h3", {}, "Pilar Operacional · Ocorrências nos livros"),
    table([{label:"Carteira", value:title}, ...Object.entries(columns).map(([key,label]) =>
      ({ label, value:r=>r.observed[key], num:true })), {label:"Sem registro de grade", value:r=>r.unknown_gradient, num:true}], group.portfolios),
    h("p", {class:"hint"}, "Zero indica ausência de ocorrência identificada. Uma saída Expert não identifica o gatilho. SL reúne as saídas por stop. Categorias podem se sobrepor."));
  return section;
}
