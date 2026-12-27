// Laboratório › Validar e comparar › Campanhas: plano de ativos × TFs com prévia, checkpoint e comparação, pelos
// serviços de mt5x robots backtest-plan/-show/-run/-compare e do diálogo "Ativos e tempos gráficos" do Tk.
// Executar exige confirmar a assinatura do plano revisado; aqui só robôs Python (o Tester nativo segue no
// MT5 Extração). Nada aqui envia ordem.
import { api, clear, confirmDialog, h, table } from "../core.js";

import { campaignArchive } from "../archive.js";

const STATE = { completed: "Concluído", pending: "Pendente", running: "Executando", failed: "Falha", interrupted: "Interrompido",
  excluded: "Excluído", missing_result: "Resultado ausente", inconsistent: "Vínculo divergente",
  executando: "Executando", concluido: "Concluído", falhou: "Falha", interrompido: "Interrompido" };
const num = (v, d = 2) => (v === null || v === undefined || Number.isNaN(Number(v)) ? "—" : Number(v).toFixed(d).replace(".", ","));
const pct = (v) => (v === null || v === undefined ? "—" : `${num(Number(v) * 100, 1)}%`);
import { periods } from "../periods.js";

export function renderCampaigns(container, inventoryRequest) {
  const robotSel = h("select", { "aria-label": "Robô da campanha", style: "min-width:240px" }, h("option", { value: "" }, "Carregando catálogo…"));
  const symbols = h("input", { type: "text", list: "campanha-ativos", placeholder: "ativos separados por vírgula", "aria-label": "Ativos da campanha", style: "min-width:220px" });
  const symbolList = h("datalist", { id: "campanha-ativos" });
  const allSymbols = h("input", { type: "checkbox", "aria-label": "Todos os ativos da base" });
  const scope = h("select", { "aria-label": "Tempos gráficos" }, h("option", { value: "Todos" }, "Todos os TFs"));
  const start = h("input", { type: "date", "aria-label": "De" });
  const end = h("input", { type: "date", "aria-label": "Até" });
  const dates = periods(start, end, "Período da campanha", () => { if (!busy && plan) resetPlan(); });
  let inventory = [];
  const prepareButton = h("button", { class: "primary", onclick: () => prepare() }, "Preparar plano");
  const methods = h("button", { onclick: () => {
    if (busy || !robotSel.value) return;
    const query = new URLSearchParams({ destino: "metodos", robot: robotSel.value, scope: scope.value });
    if (allSymbols.checked) query.set("all", "1");
    else for (const item of symbols.value.split(",").map(s => s.trim()).filter(Boolean)) query.append("asset", item);
    const range = dates.body();
    for (const k of ["date_from", "date_to"]) if (range[k]) query.set(k, range[k]);
    location.hash = "#/backtests?" + query;
  } }, "Comparar métodos em Backtests");
  const runButton = h("button", { hidden: true, onclick: () => execute() }, "Executar plano");
  const stopButton = h("button", { hidden: true, onclick: () => stop() }, "Parar");
  const compareButton = h("button", { hidden: true, onclick: () => compare() }, "Comparar resultados");
  const progress = h("progress", { hidden: true, max: "1", value: "0", "aria-label": "Andamento da campanha", style: "width:200px" });
  const status = h("p", { class: "hint muted", role: "status" });
  const planBox = h("div");
  const compareBox = h("div");
  const savedBox = h("div");
  clear(container, h("section", { class: "card", "aria-label": "Campanhas" },
    h("h2", {}, "Validar e comparar · Campanhas por ativos × TFs", h("span", { class: "right" }, "robots.backtest_scope · mesmos serviços de mt5x robots backtest-plan")),
    h("p", { class: "hint muted" }, "Preparar congela um snapshot por ativo × TF elegível e grava o plano pendente, sem executar. Executar confere o plano (código, capital, custos e dados) e retoma pelo checkpoint: o que já foi gravado não é recalculado. Comparar mostra a matriz do lote com as métricas gravadas, sem escolher melhor run. A campanha executa robôs Python. Para conferir um ensaio com um Expert compatível, use o livro em Backtests."),
    h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Robô", robotSel), h("label", { class: "chip" }, "Ativos", symbols), symbolList,
      h("label", { class: "chip" }, allSymbols, " Todos da base"), h("label", { class: "chip" }, "TFs", scope), dates.controls,
      h("label", { class: "chip" }, "De", start), h("label", { class: "chip" }, "Até", end), prepareButton, methods), dates.hint,
    h("div", { class: "toolbar" }, runButton, stopButton, progress, compareButton), status, planBox, compareBox,
    h("details", { class: "section" }, h("summary", {}, "Planos salvos"), savedBox), campaignArchive()));

  let alive = true, robots = [], plan = null, job = null, timer = null;
  const robotOf = (key) => robots.find((r) => r.key === key);

  let selection = 0, savedRevision = 0, comparing = 0, busy = false;
  const fields = [robotSel, symbols, allSymbols, scope, start, end, dates.select];
  function sync() {
    const requested = symbols.value.split(",").map(s => s.trim()).filter(Boolean);
    const tf = robotOf(robotSel.value)?.source_timeframe || scope.value;
    dates.sync(inventory.filter(r => r.timeframe_name && (allSymbols.checked || !requested.length || requested.includes(r.symbol)) &&
      (tf === "Todos" || tf === r.timeframe_name)));
  }
  for (const el of [robotSel, symbols, allSymbols, scope]) {
    el.addEventListener("input", sync);
    el.addEventListener("change", sync);
  }
  function lock(value) {
    busy = value;
    methods.disabled = value;
    for (const field of fields) field.disabled = value;
    prepareButton.disabled = value;
    for (const button of savedBox.querySelectorAll("button")) button.disabled = value;
    runButton.disabled = value;
    compareButton.disabled = value;
  }

  function resetPlan() {
    selection++;
    plan = null;
    clear(planBox);
    clear(compareBox);
    runButton.hidden = compareButton.hidden = true;
    status.textContent = "Prepare ou reabra o plano para conferir a seleção.";
  }
  for (const field of fields) {
    field.addEventListener("input", () => { if (!busy && plan) resetPlan(); });
    field.addEventListener("change", () => { if (!busy && plan) resetPlan(); });
  }

  function showPlan(p, cells = {}) {
    plan = p;
    const id = p.preset_identity || {};
    const heads = Object.fromEntries((p.executions || []).map((e) => [`${e.symbol}|${e.timeframe}`, e.status]));
    clear(planBox, h("h3", { class: "section" }, `${p.robot_name} · plano ${p.batch_id.slice(0, 12)} · ${STATE[p.status] || p.status}`),
      h("dl", { class: "kv" },
        h("dt", {}, "Combinações"), h("dd", {}, `${p.eligible} elegível(is) · ${p.excluded} excluída(s)`),
        h("dt", {}, "Ativos"), h("dd", {}, p.symbols.join(", ")),
        h("dt", {}, "Janela"), h("dd", {}, `${p.start} a ${p.end}`),
        h("dt", {}, "Preset"), h("dd", {}, `${id.label || id.id} · revisão ${id.revision || "por conteúdo"} · ${String(id.content_hash || "").slice(0, 16)}`),
        h("dt", {}, "Capital e modelo"), h("dd", {}, `${num(p.settings.initial_equity)} · ${p.model === "python_bar_backtest" ? "barras da base local" : `Tester modelo ${p.model}`}`),
        h("dt", {}, "Assinatura"), h("dd", { class: "mono" }, p.signature),
        h("dt", {}, "Recursos"), h("dd", {}, `até ${p.resource_limits_at_review.max_workers} execução(ões) Python; fila regulada por CPU/RAM e orçamento de tempo/disco`)),
      p.native_download_notice ? h("p", { class: "notice" }, p.native_download_notice) : h("p", { class: "hint muted" }, "Dados e parâmetros congelados neste plano; base atualizada exige outro plano."),
      table([
        { label: "Ativo · TF", value: (r) => `${r.symbol} · ${r.timeframe}` },
        { label: "Barras", num: true, value: (r) => r.bars },
        { label: "Estado", value: (r) => { const s = cells[`${r.symbol}|${r.timeframe}`] || heads[`${r.symbol}|${r.timeframe}`]; return r.eligible ? STATE[s] || "Elegível" : "Excluído"; },
          cls: (r) => (r.eligible ? "" : "muted") },
        { label: "Motivo / limitações", wrap: true, value: (r) => r.reason || r.limitations.join(" · ") || "—" },
      ], p.rows, { maxHeight: "360px" }));
    const executable = (robotOf(p.robot) || {}).executable;
    const done = (p.executions || []).filter((e) => e.status === "completed").length;
    runButton.hidden = !p.eligible || !executable || done >= p.eligible;
    runButton.textContent = done ? `Retomar plano (${done}/${p.eligible} gravado(s))` : "Executar plano";
    compareButton.hidden = false;
    if (!executable) status.textContent = "Plano nativo disponível para consulta. Para comparar um ensaio Python com o Tester DEMO, abra o livro em Backtests.";
  }

  async function prepare() {
    if (busy) return;
    resetPlan();
    const list = symbols.value.split(",").map((s) => s.trim()).filter(Boolean);
    if (!robotSel.value || (!list.length && !allSymbols.checked)) { status.textContent = "Escolha o robô e os ativos (ou Todos da base)."; return; }
    if (!start.value || !end.value || start.value > end.value) { status.textContent = "Confira o período e a cobertura das fontes."; return; }
    status.textContent = "Preparando revisões e elegibilidade (congela um snapshot por ativo × TF)…";
    lock(true);
    try {
      const d = await api("/api/campaigns/preview", { method: "POST", body: { robot: robotSel.value, symbols: allSymbols.checked ? null : list,
        all_symbols: allSymbols.checked, scope: scope.value, start: start.value, end: end.value + "T23:59:59" } });
      if (!alive) return;
      showPlan(d.backtest_plan);
      status.textContent = d.backtest_plan.eligible ? "Plano pronto. Revise as exclusões e a assinatura antes de executar." : "Nenhuma combinação elegível; confira os motivos.";
      loadSaved();
    } catch (error) { status.textContent = `Plano recusado: ${error.message}`; }
    finally { lock(false); }
  }

  async function execute() {
    if (!plan || busy) return;
    const current = plan;
    lock(true);
    const ok = await confirmDialog(`Executar o plano ${plan.batch_id.slice(0, 12)} (${plan.eligible} combinação(ões) de ${plan.robot_name}, ${plan.start} a ${plan.end})? Assinatura ${plan.signature.slice(0, 16)}…`);
    if (!ok || !alive || plan !== current) { lock(false); return; }
    clear(compareBox);
    comparing++;
    try {
      job = await api("/api/campaigns/runs", { method: "POST", body: { batch_id: current.batch_id, confirm_plan: current.signature } });
      runButton.hidden = true; stopButton.hidden = false; progress.hidden = false; prepareButton.disabled = true;
      poll();
    } catch (error) { lock(false); status.textContent = `Execução recusada: ${error.message}`; }
  }

  async function poll() {
    if (!alive || !job) return;
    try { job = await api(`/api/campaigns/runs/${job.job_id}`); } catch (error) { status.textContent = `Campanha: ${error.message}`; finish(); return; }
    if (!alive) return;
    progress.max = String(Math.max(job.total, 1)); progress.value = String(job.completed);
    if (job.state === "na_fila" || job.state === "executando") {
      status.textContent = `${job.completed} de ${job.total} processado(s)…`;
      showPlan(plan, job.cells);
      timer = setTimeout(poll, 700);
      return;
    }
    finish();
    if (job.result) {
      showPlan(job.result.backtest_plan, job.cells);
      const ok = job.result.results.filter((r) => r.run_id).length;
      status.textContent = `${ok}/${job.result.backtest_plan.eligible} concluído(s) em ${num(job.elapsed_s, 1)} s${job.state === "cancelado" ? " · parado; retome quando quiser" : ""}${job.result.error ? ` · ${job.result.error}` : ""}.`;
    } else status.textContent = (job.error && job.error.message) || `Campanha ${job.state}.`;
    loadSaved();
  }

  function finish() { stopButton.hidden = true; progress.hidden = true; lock(false); clearTimeout(timer); }
  async function stop() {
    if (!job) return;
    status.textContent = "Parando: nenhum teste novo começa; os em curso terminam.";
    try { await api(`/api/campaigns/runs/${job.job_id}`, { method: "DELETE" }); } catch (_) { /* o próximo poll mostra o estado */ }
  }

  async function compare() {
    if (!plan || busy) return;
    const current = plan;
    const revision = ++comparing;
    const active = () => alive && current === plan && revision === comparing;
    try {
      const c = (await api(`/api/campaigns/${encodeURIComponent(current.batch_id)}/comparison`)).comparison;
      if (!active()) return;
      const cell = (symbol, tf) => c.cells.find((x) => x.symbol === symbol && x.timeframe === tf);
      clear(compareBox, h("h3", { class: "section" }, `Comparação do lote · ${Object.entries(c.counts).map(([k, v]) => `${STATE[k] || k} ${v}`).join(" · ")}`),
        h("p", { class: c.compatible ? "hint muted" : "notice" }, c.compatible ? "Resultados comparáveis no mesmo escopo." : `Não comparável como conjunto: ${c.reasons.join("; ")}`),
        table([{ label: "Ativo", value: (s) => s }, ...c.timeframes.map((tf) => ({ label: tf, value: (s) => {
          const x = cell(s, tf); if (!x) return "—";
          const sm = x.result && x.result.summary;
          return h("span", { title: x.reason || "" }, sm ? `${STATE[x.state] || x.state} · ${pct(sm.return_pct)} · n=${sm.trades ?? "—"}` : STATE[x.state] || x.state);
        } }))], c.symbols),
        c.coverage ? h("p", { class: "hint muted" }, `Interseção da cobertura: ${c.coverage.start} a ${c.coverage.end}. ${c.coverage.basis}`) : null,
        h("ul", { class: "hint" }, c.limitations.map((l) => h("li", {}, l))),
        h("a", { class: "btn", download: "", href: `/api/campaigns/${encodeURIComponent(current.batch_id)}/comparison.html` }, "Baixar comparação HTML"));
    } catch (error) { if (active()) clear(compareBox, h("p", { class: "muted" }, `Comparação indisponível: ${error.message}`)); }
  }

  async function open(batchId) {
    if (busy) return;
    resetPlan();
    const mine = selection;
    lock(true);
    status.textContent = "Lendo plano salvo…";
    try {
      const d = await api(`/api/campaigns/${encodeURIComponent(batchId)}`);
      if (!alive || mine !== selection) return;
      const p = d.backtest_plan;
      if (p.batch_id !== batchId) throw new Error("A identificação do plano diverge da seleção.");
      robotSel.value = p.robot;
      symbols.value = p.symbols.join(", ");
      allSymbols.checked = false;
      dates.select.value = "custom";
      start.value = p.start.slice(0, 10);
      end.value = p.end.slice(0, 10);
      dates.hint.textContent = "Plano reaberto · horários exatos no resumo. Um novo preparo usará dias inteiros.";
      const tf = p.scope === "all" ? "Todos" : p.rows[0].timeframe;
      if (![...scope.options].some(option => option.value === tf)) {
        scope.append(h("option", { value: tf }, tf));
      }
      scope.value = tf;
      showPlan(p);
      status.textContent = `Plano ${batchId.slice(0, 12)} reaberto.` +
        (!start.value || !end.value ? " Confira a janela com horário no resumo. Para um novo plano, informe ambas as datas." : "");
    } catch (error) { status.textContent = `Plano indisponível: ${error.message}`; }
    finally { lock(false); }
  }

  async function loadSaved() {
    const mine = ++savedRevision;
    try {
      const d = await api("/api/campaigns");
      if (!alive || mine !== savedRevision) return;
      clear(savedBox, table([
        { label: "Plano", value: (p) => h("button", { class: "link", disabled: busy, onclick: () => open(p.batch_id) }, p.batch_id.slice(0, 12)) },
        { label: "Robô", value: (p) => p.robot_name }, { label: "Ativos", value: (p) => (p.symbols || []).join(", ") },
        { label: "Janela", value: (p) => `${p.start} a ${p.end}` }, { label: "Estado", value: (p) => STATE[p.status] || p.status },
        { label: "Elegíveis", num: true, value: (p) => p.eligible }, { label: "Atualizado", value: (p) => p.updated_at },
      ], d.items, { empty: "Nenhum plano preparado nesta base." }));
    } catch (error) { if (alive && mine === savedRevision) clear(savedBox, h("p", { class: "muted" }, `Planos indisponíveis: ${error.message}`)); }
  }

  Promise.all([api("/api/campaigns/robots"), inventoryRequest, api("/api/validation/options")]).then(([r, inv, o]) => {
    if (!alive) return;
    robots = r.items;
    inventory = inv.items || [];
    clear(robotSel, robots.map((x) => h("option", { value: x.key }, `${x.name} (${x.key})${x.executable ? "" : " · só prévia"}`)));
    clear(symbolList, [...new Set((inv.items || []).map((x) => x.symbol))].sort().map((s) => h("option", { value: s })));
    o.timeframes.forEach((tf) => scope.append(h("option", { value: tf }, tf)));
    sync();
    loadSaved();
  }).catch((error) => { status.textContent = `Campanhas indisponíveis: ${error.message}`; });
  return () => { alive = false; clearTimeout(timer); };
}
