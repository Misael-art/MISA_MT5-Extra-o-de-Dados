// Laboratório › Relações e aderência › Relações salvas.
// O mesmo leitor de mt5x analytics features relation-list / relation-result (sdk.query_saved_relations e
// sdk.load_feature_relation). A tela só formata o recibo já gravado. Não recalcula, não abre backtest e não exporta.
import { api, clear, fmt, h, table } from "../core.js";

const PAGE = 25;
const FILTERS = "mt5p.savedRelations.filters";
const SELECTED = "mt5p.savedRelations.selected";

function storedFilters() {
  try { return JSON.parse(sessionStorage.getItem(FILTERS) || "{}"); } catch { return {}; }
}

function effectText(value) {
  return value === null || value === undefined ? "Indisponível" : fmt.signed(value, 4);
}

function sideLabel(item) {
  const name = item.definition?.name || item.feature_id;
  const unit = item.unit || "unidade não declarada";
  return `${name} · versão ${item.algorithm_version} [${unit}]`;
}

function temporalText(dto) {
  const window = dto.scope?.decision_window;
  const lag = dto.scope?.lag_bars;
  if (window) {
    return `Janela UTC ${window.start_inclusive_utc} → ${window.end_inclusive_utc} · defasagem ${lag} nominal.`;
  }
  return `Corte UTC ${dto.provenance?.as_of_utc || "—"} · esquerda antecede a direita em ${lag} períodos nominais.`;
}

export function renderSavedRelations(root) {
  const remembered = storedFilters();
  const symbol = h("input", { type: "text", placeholder: "ativo", size: 12, "aria-label": "Ativo", value: remembered.symbol || "" });
  const timeframe = h("input", { type: "text", placeholder: "TF", size: 6, "aria-label": "Timeframe", value: remembered.timeframe || "" });
  const analysis = h("input", { type: "text", placeholder: "identificador", size: 18, "aria-label": "Identificador", value: remembered.analysisId || "" });
  const status = h("p", { class: "hint", role: "status" }, "Carregando relações salvas…");
  const list = h("div");
  const detail = h("div", { "aria-live": "polite" });
  const previous = h("button", { type: "button", disabled: true }, "Anterior");
  const next = h("button", { type: "button", disabled: true }, "Próxima");
  const pageLabel = h("span", { class: "hint muted" });
  const cursors = [""];
  let page = 0;
  // Um detalhe só pode atualizar o recorte que apresentou a linha.
  let listGeneration = 0;
  let detailGeneration = 0;
  let openId = sessionStorage.getItem(SELECTED) || "";

  const filters = () => ({
    symbol: symbol.value.trim(),
    timeframe: timeframe.value.trim(),
    analysisId: analysis.value.trim(),
  });

  const remember = () => sessionStorage.setItem(FILTERS, JSON.stringify(filters()));

  function showUnavailable(message) {
    clear(detail, h("div", { class: "notice warn", role: "alert" }, message || "Consulta indisponível."));
  }

  function showDetail(dto) {
    const relation = dto.relation || {};
    const population = dto.population || {};
    const exclusions = population.exclusions || {};
    const excluded = Object.values(exclusions).reduce((sum, value) => sum + Number(value || 0), 0);
    const reason = relation.reason || (relation.effect === null || relation.effect === undefined
      ? "Resultado insuficiente: o coeficiente não foi estimado."
      : "amostra numérica disponível");
    const lines = [
      `ID: ${dto.provenance?.analysis_id || "—"}`,
      `Snapshot: ${dto.provenance?.snapshot_manifest_id || "—"}`,
      `Esquerda: ${dto.left?.feature_id || "—"}`,
      `Direita: ${dto.right?.feature_id || "—"}`,
      `Estado: ${dto.synthetic_fixture ? "referência sintética" : "recibo gravado"} · ${relation.effect === null || relation.effect === undefined ? "coeficiente indisponível" : "coeficiente gravado"}`,
      `Motivo: ${reason}`,
      `Suporte temporal: ${temporalText(dto)}`,
      `Cobertura: pares ${relation.n_pairs ?? "—"} · fontes distintas ${population.n_distinct_source_pairs ?? "—"} · sessões ${relation.n_sessions ?? "—"} · excluídos ${excluded} de ${population.n_total ?? "—"}`,
      `Exclusões: ${JSON.stringify(exclusions)}`,
      `Intervalo do efeito: ${effectText(relation.effect_ci_low)} a ${effectText(relation.effect_ci_high)}`,
      `p bruto: ${effectText(relation.p_raw)}; p ajustado: ${effectText(relation.p_adjusted)}`,
      `Origens conferidas: ${(dto.provenance?.lineage_manifests || []).join(", ") || "—"}`,
      `Gerado em UTC: ${dto.generated_at_utc || "—"}`,
      "Contagem de fontes não é amostra independente certificada; resultado original, sem recalcular.",
    ];
    if (dto.scope?.decision_window) lines.push(`Janela: ${JSON.stringify(dto.scope.decision_window)}`);
    clear(detail,
      h("h3", {}, `${effectText(relation.effect)} · ${relation.method || "método não gravado"}`),
      h("p", {}, `${dto.scope?.symbol || "—"} / ${dto.scope?.timeframe || "—"} · ${dto.left ? sideLabel(dto.left) : "—"} × ${dto.right ? sideLabel(dto.right) : "—"}`),
      h("p", { class: "hint" }, temporalText(dto)),
      h("p", {}, `Pares: ${relation.n_pairs ?? "—"} · fontes distintas: ${population.n_distinct_source_pairs ?? "—"} · sessões: ${relation.n_sessions ?? "—"} · excluídos: ${excluded} de ${population.n_total ?? "—"}.`),
      h("p", { class: "hint muted" }, `${dto.synthetic_fixture ? "Referência sintética · " : ""}Exploratório; sem causalidade ou utilidade financeira comprovadas.${relation.effect === null || relation.effect === undefined ? " Resultado insuficiente: consulte o motivo nos detalhes." : ""}`),
      h("pre", { class: "code" }, lines.join("\n")));
  }

  function mark(analysisId) {
    for (const button of list.querySelectorAll("button[data-analysis-id]")) {
      button.setAttribute("aria-pressed", button.dataset.analysisId === analysisId ? "true" : "false");
    }
  }

  async function open(analysisId, listToken) {
    if (listToken !== listGeneration) return;
    const token = ++detailGeneration;
    clear(detail, h("p", { class: "muted" }, "Conferindo resultado e origens…"));
    try {
      const dto = await api(`/api/lab/saved-relations/${encodeURIComponent(analysisId)}`);
      if (token !== detailGeneration || listToken !== listGeneration) return;
      openId = analysisId;
      sessionStorage.setItem(SELECTED, analysisId);
      showDetail(dto);
      mark(analysisId);
    } catch (error) {
      if (token !== detailGeneration || listToken !== listGeneration) return;
      showUnavailable(`Resultado não exibido: ${error.message}`);
    }
  }

  async function load(target) {
    const token = ++listGeneration;
    const remembered = openId;
    remember();
    const chosen = filters();
    const params = new URLSearchParams({ page_size: String(PAGE) });
    if (chosen.symbol) params.set("symbol", chosen.symbol);
    if (chosen.timeframe) params.set("tf", chosen.timeframe);
    if (chosen.analysisId) params.set("analysis_id", chosen.analysisId);
    if (cursors[target]) params.set("cursor", cursors[target]);
    previous.disabled = next.disabled = true;
    pageLabel.textContent = "";
    for (const button of list.querySelectorAll("button[data-analysis-id]")) button.disabled = true;
    status.textContent = "Carregando relações salvas…";
    clear(detail, h("p", { class: "muted" }, "Aguarde a consulta do recorte selecionado."));
    try {
      const result = await api(`/api/lab/saved-relations?${params}`);
      if (token !== listGeneration) return;
      if (result.status !== "ok") {
        const message = (result.errors || []).map((item) => item.message).join("; ") || "Consulta indisponível.";
        status.textContent = `Consulta indisponível: ${message}`;
        cursors.length = 1;
        previous.disabled = next.disabled = true;
        pageLabel.textContent = "";
        clear(list);
        showUnavailable(`Consulte novamente após corrigir a causa. ${message}`);
        return;
      }
      page = target;
      cursors[page + 1] = result.page?.next_cursor || "";
      previous.disabled = page === 0;
      next.disabled = !result.page?.next_cursor;
      pageLabel.textContent = `página ${page + 1}`;
      const items = result.items || [];
      status.textContent = items.length
        ? `${fmt.int(result.matched)} relações salvas · página ${page + 1} · selecione uma linha para conferir as origens.`
        : (result.reasons || []).join("; ") || "Nenhuma relação corresponde ao recorte atual.";
      const visible = items.some((row) => row.analysis_id === remembered) ? remembered : (items[0] ? items[0].analysis_id : "");
      clear(list, table([
        { label: "Ativo / TF", value: (row) => `${row.symbol} / ${row.timeframe}` },
        { label: "Série esquerda · versão", value: (row) => `${row.left?.name || "—"} · ${row.left?.algorithm_version || "—"}` },
        { label: "Série direita · versão", value: (row) => `${row.right?.name || "—"} · ${row.right?.algorithm_version || "—"}` },
        { label: "Método", value: (row) => row.relation?.method || "—" },
        { label: "Defasagem", num: true, value: (row) => fmt.int(row.lag_bars) },
        { label: "Coeficiente", num: true, value: (row) => effectText(row.relation?.effect) },
        { label: "Pares", num: true, value: (row) => fmt.int(row.relation?.n_pairs) },
        { label: "Estado", value: (row) => row.synthetic_fixture ? "sintético" : "gravado" },
        { label: "", value: (row) => h("button", {
          type: "button",
          dataset: { analysisId: row.analysis_id },
          "aria-pressed": row.analysis_id === visible ? "true" : "false",
          onclick: () => open(row.analysis_id, token),
        }, "Conferir") },
      ], items, { maxHeight: "320px", empty: "Nenhuma relação corresponde ao recorte atual." }));
      if (!items.length) {
        sessionStorage.removeItem(SELECTED);
        openId = "";
        clear(detail, h("p", { class: "hint" }, "Nenhuma relação corresponde ao recorte atual."));
        return;
      }
      await open(visible, token);
    } catch (error) {
      if (token !== listGeneration) return;
      status.textContent = "Consulta indisponível.";
      clear(list);
      showUnavailable(error.message);
    }
  }

  previous.addEventListener("click", () => { if (page > 0) load(page - 1); });
  next.addEventListener("click", () => { if (cursors[page + 1]) load(page + 1); });
  const consult = h("button", { class: "primary", type: "button", onclick: () => { cursors.length = 1; load(0); } }, "Consultar");
  for (const field of [symbol, timeframe, analysis]) {
    field.addEventListener("keydown", (event) => {
      if (event.key === "Enter") { cursors.length = 1; load(0); }
    });
  }

  clear(root, h("section", { class: "card", "aria-label": "Relações e aderência" },
    h("h2", {}, "Relações e aderência", h("span", { class: "right" }, "recibos gravados")),
    h("h3", {}, "Relações salvas"),
    h("p", { class: "hint muted" }, "Resultados exploratórios já gravados na base. Filtros vazios mostram o recorte inteiro. Selecionar uma linha lê o recibo original; a consulta não recalcula o par, não abre backtest e não grava fato. Associação não comprova ganho."),
    h("div", { class: "toolbar" },
      h("label", { class: "chip" }, "Ativo", symbol),
      h("label", { class: "chip" }, "Timeframe", timeframe),
      h("label", { class: "chip" }, "Identificador", analysis),
      consult, previous, next, pageLabel),
    status, list, detail));
  load(0);
  return () => { listGeneration += 1; detailGeneration += 1; };
}
