// Laboratório › Compor: presets Default/Manual por Expert × ativo × TF, pelos serviços do percurso de presets do Tk.
// Abrir cria o Default imutável do perfil efetivo (como o Tk); detalhe, comparação e pacote só leem. Nada aqui executa
// o MT5, aplica preset em conta ou envia ordem.
import { api, clear, h, table } from "../core.js";

export function renderCompose(container) {
  const robotSel = h("select", { "aria-label": "Expert", style: "min-width:260px" }, h("option", { value: "" }, "Carregando catálogo…"));
  const seriesSel = h("select", { "aria-label": "Ativo / TF do preset", style: "min-width:220px" }, h("option", { value: "" }, "Carregando inventário…"));
  const openButton = h("button", { class: "primary", onclick: () => openPresets() }, "Abrir presets");
  const status = h("p", { class: "hint muted", role: "status" });
  const eligibility = h("div");
  const listBox = h("div");
  const detailBox = h("div");
  const compareBox = h("div");
  const start = h("input", { type: "date", "aria-label": "Início do teste" });
  const end = h("input", { type: "date", "aria-label": "Fim do teste" });
  const deposit = h("input", { type: "number", min: "1", step: "100", placeholder: "Depósito", "aria-label": "Depósito simulado", style: "width:120px" });
  const packageLink = h("a", { class: "btn", hidden: true, download: "" }, "Baixar pacote (.set + manifesto)");
  clear(container, h("section", { class: "card", "aria-label": "Compor" },
    h("h2", {}, "Compor · presets Default e Manual", h("span", { class: "right" }, "presets.defaults/manual · mesmos serviços do MT5 Extração")),
    h("p", { class: "hint muted" }, "Default é o padrão do código para o perfil aprovado do Expert, imutável; Manual é uma cópia nomeada com revisões. Abrir cria o Default deste contexto quando ainda não existe. Compare antes de aplicar; o pacote é o mesmo de Exportar pacote do MT5 Extração. Backtest e replay nativos seguem no MT5 Extração (exigem o terminal)."),
    h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Expert", robotSel), h("label", { class: "chip" }, "Ativo / TF", seriesSel), openButton),
    eligibility, status, listBox, compareBox, detailBox,
    h("div", { class: "toolbar section" }, h("strong", {}, "Pacote do preset em detalhe:"), h("label", { class: "chip" }, "Início", start),
      h("label", { class: "chip" }, "Fim", end), h("label", { class: "chip" }, "Depósito", deposit), packageLink),
    h("p", { class: "hint muted" }, "Sem datas e depósito, o pacote sai como rascunho de teste (Default mantém a janela gravada, se houver). Datas ISO e depósito positivo vão para o contexto de teste do manifesto; não alteram conta.")));

  let robots = [], items = [], opened = null, shown = null, compareA = null, compareB = null, alive = true;

  function robotRow() { return robots.find((r) => r.key === robotSel.value) || null; }
  function renderEligibility() {
    const r = robotRow();
    clear(eligibility, !r ? null : h("p", { class: r.eligible ? "hint muted" : "notice" }, r.eligible
      ? `Perfil nativo aprovado · versão ${r.version} · nível ${r.profile_level} · revisão HADOUKEN ${r.hadouken_revision ? r.hadouken_revision.slice(0, 12) : "não publicada"}`
      : `Expert fora do perfil aprovado: ${r.reason}`));
    openButton.disabled = !r || !r.eligible;
  }

  async function openPresets() {
    const r = robotRow();
    const [symbol, timeframe] = (seriesSel.value || "|").split("|");
    if (!r || !symbol) { status.textContent = "Escolha Expert e Ativo / TF."; return; }
    status.textContent = "Abrindo presets (cria o Default deste contexto se ainda não existir)…";
    try {
      const data = await api("/api/presets/open", { method: "POST", body: { robot: r.key, symbol, timeframe } });
      if (!alive) return;
      opened = data; items = data.items; compareA = compareB = null; clear(compareBox);
      renderList();
      status.textContent = `${items.length} preset(s) de ${r.name} em ${symbol} ${timeframe}. Selecionado no MT5 Extração: ${(items.find((i) => i.preset_id === data.selected) || items[0]).label}.`;
      showDetail(items.find((i) => i.preset_id === data.selected) || items[0]);
    } catch (error) { status.textContent = `Presets indisponíveis: ${error.message}`; }
  }

  function renderList() {
    clear(listBox, table([
      { label: "Categoria", value: (i) => i.category }, { label: "Nome", value: (i) => i.label },
      { label: "Revisão", num: true, value: (i) => `v${i.revision}` }, { label: "Configuração", value: (i) => i.config_hash.slice(0, 12) },
      { label: "Arquivo", value: (i) => i.filename },
      { label: "Fonte", value: (i) => (i.source_compatible ? "compatível" : `outra fonte (${i.source_version}) · só consulta`) },
      { label: "", value: (i) => h("span", {},
        h("button", { class: "link", onclick: () => showDetail(i) }, "Detalhe"), " ",
        h("button", { class: "link", "aria-pressed": String(compareA === i), onclick: () => { compareA = i; renderList(); runCompare(); } }, "Comparar A"), " ",
        h("button", { class: "link", "aria-pressed": String(compareB === i), onclick: () => { compareB = i; renderList(); runCompare(); } }, "B")) },
    ], items, { empty: "Nenhum preset neste contexto." }));
  }

  async function showDetail(item) {
    if (!opened) return;
    try {
      const d = await api(`/api/presets/${encodeURIComponent(item.preset_id)}?${new URLSearchParams({ robot: opened.robot, revision: String(item.revision) })}`);
      shown = d;
      const comp = d.composition;
      const section = (name, value) => [h("dt", {}, name), h("dd", { class: "mono" }, typeof value === "string" ? value : JSON.stringify(value))];
      clear(detailBox, h("h3", { class: "section" }, `${d.category} · ${d.label} · v${d.revision}`),
        h("dl", { class: "kv" },
          section("Contexto", comp.context), section("Estratégia", comp.strategy), section("Orientação", comp.orientation),
          section("Dimensionamento", comp.sizing), section("Proteção", comp.protection), section("Saída de lucro", comp.profit_exit),
          section("Parciais", comp.partial_exit_plan), section("Filtros", comp.filters), section("Política condicional", comp.conditional_policy),
          section("Configuração (hash)", d.config_hash), section("Contexto de teste gravado", d.test_context || "nenhum (rascunho)"),
          section("Arquivo .set", `${d.filename} · sha256 ${String(d.parameters_sha256).slice(0, 16)}`)),
        h("details", {}, h("summary", {}, "Parâmetros nativos do .set"), h("pre", { class: "mono" }, d.set_text)));
      updatePackageLink();
    } catch (error) { clear(detailBox, h("p", { class: "muted" }, `Detalhe indisponível: ${error.message}`)); }
  }

  async function runCompare() {
    if (!opened || !compareA || !compareB) { clear(compareBox, compareA ? h("p", { class: "hint muted" }, `A = ${compareA.label} v${compareA.revision}; escolha B.`) : null); return; }
    try {
      const params = new URLSearchParams({ robot: opened.robot, a: compareA.preset_id, ra: String(compareA.revision), b: compareB.preset_id, rb: String(compareB.revision) });
      const c = await api(`/api/presets/compare?${params}`);
      clear(compareBox, h("h3", { class: "section" }, `Comparação antes de aplicar · A ${c.left.label} v${c.left.revision} × B ${c.right.label} v${c.right.revision}`),
        h("p", { class: "hint muted" }, c.same_configuration ? "Mesma configuração (hash igual)." : `${c.differences.length} diferença(s); "ausente" não é zero.`),
        c.differences.length ? table([
          { label: "Seção", value: (r) => r.section }, { label: "Campo", value: (r) => r.path },
          { label: "A", value: (r) => JSON.stringify(r.left) }, { label: "B", value: (r) => JSON.stringify(r.right) },
        ], c.differences) : null);
    } catch (error) { clear(compareBox, h("p", { class: "muted" }, `Comparação indisponível: ${error.message}`)); }
  }

  function updatePackageLink() {
    packageLink.hidden = !shown;
    if (!shown || !opened) return;
    const params = { robot: opened.robot, revision: String(shown.revision) };
    if (start.value) params.start = start.value;
    if (end.value) params.end = end.value;
    if (deposit.value) params.deposit = deposit.value;
    packageLink.href = `/api/presets/${encodeURIComponent(shown.preset_id)}/package.zip?${new URLSearchParams(params)}`;
  }
  [start, end, deposit].forEach((el) => el.addEventListener("change", updatePackageLink));
  robotSel.addEventListener("change", renderEligibility);

  Promise.all([api("/api/presets/robots"), api("/api/data/inventory")]).then(([cat, inv]) => {
    if (!alive) return;
    robots = cat.items || [];
    clear(robotSel, robots.length ? robots.map((r) => h("option", { value: r.key }, `${r.name} (${r.key})${r.eligible ? "" : " · fora do perfil"}`))
      : h("option", { value: "" }, "Nenhum Expert MQL5 na biblioteca ([ROBOTS] library_dirs)"));
    const rows = (inv.items || []).filter((r) => r.timeframe_name);
    clear(seriesSel, rows.length ? rows.map((r) => h("option", { value: `${r.symbol}|${r.timeframe_name}` }, `${r.symbol} · ${r.timeframe_name}`)) : h("option", { value: "" }, "Nenhuma série gravada"));
    renderEligibility();
  }).catch((error) => { status.textContent = `Catálogo indisponível: ${error.message}`; });
  return () => { alive = false; };
}
