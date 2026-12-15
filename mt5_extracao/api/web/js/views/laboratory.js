// Laboratório (§11.7, §7): Analisar com estudo persistido (laboratory.service) e manifesto federado de capacidades.
// Compor (presets Default/Manual) pelos serviços de presets; Validar e comparar tem a triagem A/B/C
// (strategies.research), o journal de experimentos, campanhas por ativos × TFs (robots.backtest_scope) e a matriz de
// resultados (robots.matrix) e campanhas de padrões T13.4; Características é o store de mt5x analytics features;
// carteira e Qualificar seguem no MT5 Extração (F9).
import { api, clear, errorBox, h, soonCard, table, viewHeader } from "../core.js";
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
  const studyBox = h("div");
  const composeBox = h("div", { class: "section" });
  const validateBox = h("div", { class: "section" });
  const experimentsBox = h("div", { class: "section" });
  const campaignsBox = h("div", { class: "section" });
  const matrixBox = h("div", { class: "section" });
  const patternsBox = h("div", { class: "section" });
  const featuresBox = h("div", { class: "section" });
  const queriesBox = h("div", { class: "section" });
  const relationsBox = h("div", { class: "section" });
  clear(main, viewHeader("Laboratório", "Analisar: escolha uma série gravada, calcule pelo mesmo serviço do MT5 Extração, salve o estudo e reabra-o com a identidade original. Compor abre presets Default/Manual; Validar faz a triagem A/B/C com os vereditos gravados, registra experimentos no journal, roda campanhas por ativos × TFs com checkpoint, mostra a matriz de resultados e registra campanhas de padrões. Características consulta e materializa o store de características; Consultas da base mostra catálogo, inventário, fontes, derivadas, execuções e preset × ativos. Relações e aderência lista os recibos já gravados, sem recalcular. Abaixo, as capacidades lidas dos registros existentes; o estágio só sobe com evidência."),
    studyBox, composeBox, validateBox, experimentsBox, campaignsBox, matrixBox, patternsBox, featuresBox, queriesBox, relationsBox,
    soonCard("Carteira · Qualificar", "Campanha operacional com variantes, pares de preset, ações do painel vivo, carteira de campeões e qualificação para execução (§18.1.8). Hoje seguem no MT5 Extração.", "F9"),
    h("h2", { class: "section" }, "Manifesto de capacidades"),
    h("div", { class: "toolbar" }, search, family, stage),
    h("p", { class: "hint" }, "Abra uma chave para consultar a versão, os parâmetros e as restrições do método."), detail, body);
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
  const stopStudy = renderStudy(studyBox, inventoryRequest);
  const manifestRequest = api("/api/capabilities");
  const stopCompose = renderCompose(composeBox, inventoryRequest, manifestRequest.catch(() => null));
  const stopValidate = renderValidate(validateBox);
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
  return () => { stopStudy(); stopCompose(); stopValidate(); stopExperiments(); stopCampaigns(); stopMatrix(); stopPatterns(); stopFeatures(); stopQueries(); stopRelations(); };
}
