import { ultraAudit } from "./ultra_audit.js";
import { reveal } from "../destination.js";
// Laboratório (§11.7, §7): Analisar com estudo persistido (laboratory.service) e manifesto federado de capacidades.
// Compor (presets Default/Manual) pelos serviços de presets; Validar e comparar tem a triagem A/B/C
// (strategies.research), o journal de experimentos, campanhas por ativos × TFs (robots.backtest_scope) e a matriz de
// resultados (robots.matrix) e campanhas de padrões T13.4; Características é o store de mt5x analytics features;
// carteira e Qualificar seguem no MT5 Extração (F9).
import { api, clear, errorBox, fmt, h, soonCard, table, viewHeader } from "../core.js";
import { methodDetail } from "./method_fields.js";
import { renderStudy } from "./study.js";
import { renderCompose } from "./compose.js";
import { renderValidate } from "./validate.js";
import { renderExperiments } from "./experiments.js";
import { renderCampaigns } from "./campaigns.js";
import { renderResultsMatrix } from "./results_matrix.js";
import { renderPatterns } from "./patterns.js";
import { renderFeatures } from "./features.js";
import { renderLabQueries } from "./lab_queries.js";
import { renderSavedRelations } from "./saved_relations.js";

export function render(main) {
  const body = h("div");
  const detail = h("div");
  const family = h("select", { "aria-label": "Família" }, h("option", { value: "" }, "Todas as famílias"));
  const stage = h("select", { "aria-label": "Estágio" }, h("option", { value: "" }, "Todos os estágios"));
  const search = h("input", { type: "search", placeholder: "Buscar método…", "aria-label": "Buscar método" });
  const studyBox = h("div", { class:"section",id:"lab-study" });
  const composeBox = h("div", { class: "section", id:"lab-compose" });
  const validateBox = h("div", { class: "section", id:"lab-validate" });
  const experimentsBox = h("div", { class:"section",id:"lab-experiments" });
  const campaignsBox = h("div", { class:"section",id:"lab-campaigns" });
  const matrixBox = h("div", { class: "section", id:"lab-matrix" });
  const patternsBox = h("div", { class:"section",id:"lab-patterns" });
  const featuresBox = h("div", { class:"section",id:"lab-features" });
  const queriesBox = h("div", { class:"section",id:"lab-queries" });
  const relationsBox = h("div", { class: "section", id:"lab-relations" });
  const manifest = h("section",{class:"card section",id:"lab-manifest"},
    h("h2", {}, "Manifesto de capacidades"), h("div",{class:"toolbar"},search,family,stage),
    h("p",{class:"hint"},"Abra uma chave para consultar a versão, os parâmetros e as restrições do método."),detail,body);
  const tabs=h("div",{class:"tabs",role:"tablist","aria-label":"Etapas do Laboratório"});
  const contextBar=h("section",{class:"card lab-context","aria-label":"Contexto compartilhado do estudo"});
  const contextText=h("div",{role:"status"},"Carregando a série…");
  const contextActions=h("div",{class:"toolbar"});
  clear(contextBar,h("h2",{},"Contexto do estudo"),contextText,contextActions);
  const definitions=[
    ["analisar","Analisar",studyBox,patternsBox,featuresBox,queriesBox,relationsBox],
    ["compor","Compor",composeBox,manifest],
    ["validar","Validar e comparar",validateBox,experimentsBox,campaignsBox,matrixBox,ultraAudit()],
    ["qualificar","Qualificar",soonCard("Carteira · Qualificar","Campanha operacional com variantes, pares de preset, ações do painel vivo, carteira de campeões e qualificação para execução (§18.1.8). Hoje seguem no MT5 Extração. Nenhuma operação é autorizada por esta tela.","F9"),
      h("section",{class:"card"},h("h2",{},"Preparação sem execução"),h("p",{},"Consulte a composição e os resultados registrados antes de qualificar. A decisão de implantação e as travas continuam no MT5 Extração."))]
  ];
  const panels=new Map(definitions.map(([id,label,...children])=>[id,h("section",{id:"lab-panel-"+id,role:"tabpanel","aria-labelledby":"lab-tab-"+id,hidden:true},children)]));
  const quick=[
    ["Estudos salvos","analisar",'[aria-label="Estudos salvos"] h2'],
    ["Fontes e fatos","analisar","#lab-features h2"],
    ["Relações salvas","analisar","#lab-relations h2"],
    ["Manifesto de capacidades","compor","#lab-manifest h2"],
    ["Matriz de resultados","validar","#lab-matrix h2"],
    ["Campanhas e resultados","validar","#lab-campaigns h2"]
  ];
  const destinations={"estudos-salvos":"analisar",relacoes:"analisar",compor:"compor",validar:"validar",matriz:"validar"};
  const query=new URLSearchParams(location.hash.split("?")[1]||"");
  let active=destinations[query.get("destino")] || query.get("aba") || "analisar";
  if(!panels.has(active))active="analisar";
  let studyContext=null, stopStudy=null, stopCompose=null, stopValidate=null;
  const controls=new Map();
  function drawContext(){
    const c=studyContext=stopStudy?.context?.() || null;
    clear(contextText,c ? [h("strong",{},`${c.symbol} · ${c.timeframe} · ${c.state}`),
      h("p",{class:"hint"},`${c.requested} barras pedidas · ${c.rows??"—"} ${c.state==="Preparação"?"barras na base":"barras fechadas"} · ${fmt.dateTime(c.start)} → ${fmt.dateTime(c.end)} · ${c.clock||"relógio não declarado"} · ${c.source||"base local"}`),
      h("p",{class:"hint"},`Corte ${c.cut||"não congelado"} · ${c.identity||"sem fotografia salva"}`)] : "Selecione uma série gravada em Analisar.");
    stopCompose?.context?.(c);
    stopValidate?.context?.(c);
  }
  function choose(id,focus=false,target=null) {
    if(!panels.has(id))return;
    active=id;
    for(const [key,panel] of panels)panel.hidden=key!==id;
    for(const [key,button] of controls) {
      button.setAttribute("aria-selected",String(key===id));
      button.tabIndex=key===id?0:-1;
    }
    drawContext();
    if(target) reveal(main.querySelector(target),"start");
    else if(focus) controls.get(id)?.focus({preventScroll:true});
    // A região conserva os formulários e resultados; o ResizeObserver do gráfico
    // recebe a área útil quando Analisar volta a ficar visível.
  }
  for(const [id,label] of definitions){
    const button=h("button",{id:"lab-tab-"+id,role:"tab","aria-controls":"lab-panel-"+id,
      onclick:()=>choose(id,true)},label);
    controls.set(id,button);tabs.append(button);
  }
  tabs.addEventListener("keydown",e=>{
    if(!["ArrowLeft","ArrowRight","Home","End"].includes(e.key))return;
    const ids=definitions.map(x=>x[0]), index=ids.indexOf(active);
    const next=e.key==="Home"?0:e.key==="End"?ids.length-1:(index+(e.key==="ArrowLeft"?-1:1)+ids.length)%ids.length;
    e.preventDefault();choose(ids[next],true);
  });
  clear(contextActions,quick.map(([label,id,target])=>h("button",{class:"link",onclick:()=>choose(id,false,target)},label)));
  clear(main,viewHeader("Laboratório","Quatro etapas, contexto explícito e resultados preservados ao alternar. Nenhuma consulta autoriza negociação."),tabs,contextBar,[...panels.values()]);
  choose(active);
  let data = null;
  const columns = [
    { label: "Chave canônica", value: (r) => {
      const button = h("button", { dataset: { method: r.key }, "aria-label": `Ver método ${r.key}`, onclick: () => {
        const panel = methodDetail(r, data.families[r.family] || r.family, () => {
          clear(detail);
          button.focus();
        });
        clear(detail, panel.section);
        panel.heading.focus();
      } }, r.key);
      return button;
    } },
    { label: "Nome", value: (r) => r.label },
    { label: "Família", value: (r) => data.families[r.family] || r.family },
    { label: "Classe", value: (r) => r.class },
    { label: "Estágio", value: (r) => r.stage, cls: (r) => (r.blocked ? "bad" : r.stage === "Pesquisa" ? "" : "muted") },
    { label: "Implementações", value: (r) => r.implementations.map((i) => `${i.registry}:${i.key}`).join(" · ") || "nenhuma nesta composição" },
    { label: "Parâmetros", value: (r) => r.params.map((p) => p.name).join(", ") },
    { label: "Primitivas", value: (r) => r.visual.join(", ") },
    { label: "Motivo do estágio", wrap: true, value: (r) => r.stage_reason },
  ];
  const draw = () => {
    if (!data) return;
    clear(detail);
    const q = search.value.trim().toLowerCase();
    const rows = data.entries.filter((e) => (!family.value || e.family === family.value) && (!stage.value || e.stage === stage.value)
      && (!q || e.key.toLowerCase().includes(q) || e.label.toLowerCase().includes(q)));
    clear(body,
      h("div", { class: "seal" }, data.sources.map((s) => h("span", { class: s.status === "presente" ? "" : "warn" }, `${s.registry}: ${s.status} (${s.count})`)),
        h("span", {}, `tabela de correspondência v${data.aliases_version}`), data.unmapped.length ? h("span", { class: "bad" }, `${data.unmapped.length} chave(s) sem correspondência`) : null),
      h("p", { class: "muted" }, `${rows.length} de ${data.entries.length} entradas`),
      table(columns, rows, { maxHeight: "640px" }));
  };
  [family, stage].forEach((el) => el.addEventListener("change", draw));
  search.addEventListener("input", draw);
  clear(body, h("p", { class: "muted" }, "Carregando manifesto…"));
  const inventoryRequest = api("/api/data/inventory?fresh=true");
  stopStudy = renderStudy(studyBox, inventoryRequest);
  const manifestRequest = api("/api/capabilities");
  stopCompose = renderCompose(composeBox, inventoryRequest, manifestRequest.catch(() => null));
  stopValidate = renderValidate(validateBox);
  const observation = new MutationObserver(drawContext);
  const seriesStatus=studyBox.querySelector('[aria-label="Série selecionada"]');
  if(seriesStatus)observation.observe(seriesStatus,{childList:true,subtree:true,characterData:true});
  const banner=studyBox.querySelector("#lab-study-status");
  if(banner)observation.observe(banner,{childList:true,subtree:true,characterData:true});
  studyBox.addEventListener("change",drawContext);
  studyBox.addEventListener("input",drawContext);
  drawContext();
  const stopExperiments = renderExperiments(experimentsBox, inventoryRequest);
  const stopCampaigns = renderCampaigns(campaignsBox, inventoryRequest);
  const stopMatrix = renderResultsMatrix(matrixBox);
  const stopPatterns = renderPatterns(patternsBox);
  const stopFeatures = renderFeatures(featuresBox);
  const stopQueries = renderLabQueries(queriesBox);
  const stopRelations = renderSavedRelations(relationsBox);
  manifestRequest.then((manifest) => {
    data = manifest;
    for (const [key, label] of Object.entries(data.families)) family.append(h("option", { value: key }, label));
    for (const s of data.stages) stage.append(h("option", { value: s }, s));
    draw();
  }).catch((e) => clear(body, errorBox(e)));
  return () => { observation.disconnect(); stopStudy(); stopCompose(); stopValidate(); stopExperiments(); stopCampaigns(); stopMatrix(); stopPatterns(); stopFeatures(); stopQueries(); stopRelations(); };
}
