// Laboratório › Validar e comparar · Triagem A/B/C, pelos serviços de strategies.research (mt5x screen/validate/report
// e o diálogo "Triagem de ativos" do Tk). Triagem e relatório só leem; a validação grava o veredito do Filtro C na base,
// como a CLI. Nada aqui executa o MT5, aplica preset ou envia ordem.
import { api, clear, h, table } from "../core.js";

// Mesma escrita da CLI (_fmt_num/_fmt_pct): vírgula decimal; ausência fica "—", nunca zero.
const fmtNum = (v, digits = 2) => (v === null || v === undefined || Number.isNaN(Number(v)) ? "—" : Number(v).toFixed(digits).replace(".", ","));
const fmtPct = (v) => (v === null || v === undefined ? "—" : `${(Number(v) * 100).toFixed(1).replace(".", ",")}%`);

export function renderValidate(container) {
  const tfSel = h("select", { "aria-label": "Timeframe da triagem" });
  const symbolsInput = h("input", { type: "text", list: "validar-simbolos", placeholder: "vazio = todos com dados", "aria-label": "Símbolos (separados por vírgula)", style: "max-width:100%;min-width:0" });
  const symbolList = h("datalist", { id: "validar-simbolos" });
  let context=null;
  const transfer=h("p",{class:"hint",role:"status"});
  const useContext=h("button",{disabled:true,onclick:()=>{
    if(!context||!Array.from(tfSel.options).some(o=>o.value===context.timeframe))return;
    if(job&&["na_fila","executando"].includes(job.state))return;
    tfSel.value=context.timeframe;symbolsInput.value=context.symbol;loadTimeframe();renderContext();
  }},"Usar contexto do estudo");
  const strategyBox = h("div", { class: "toolbar", role: "group", "aria-label": "Estratégias a validar" });
  const screenButton = h("button", { class: "primary", onclick: () => runScreen() }, "Triagem (Filtros A e B)");
  const validateButton = h("button", { onclick: () => runValidation() }, "Validar (Filtro C)");
  const stopButton = h("button", { hidden: true, onclick: () => stopValidation() }, "Parar validação");
  const reportLink = h("a", { class: "btn", download: "" }, "Baixar relatório HTML");
  const progress = h("progress", { hidden: true, max: "1", value: "0", "aria-label": "Andamento da validação", style: "width:220px" });
  const status = h("p", { class: "hint muted", role: "status" });
  const screenBox = h("div");
  const screenDetail = h("div");
  const matrixBox = h("div");
  const verdictBox = h("div");
  clear(container, h("section", { class: "card", "aria-label": "Validar e comparar" },
    h("h2", {}, "Validar e comparar · Triagem A/B/C", h("span", { class: "right" }, "strategies.research · mesmos serviços de mt5x screen/validate/report")),
    h("p", { class: "hint muted" }, "A triagem examina qualidade, custo, contexto e janelas cronológicas. O Filtro C recalibra parâmetros no histórico. O Super ATR usa barras M1 e mantém o lote fixo para comparar confirmações. A triagem não aprova um backtest individual. Para conferir uma execução, abra seu livro em Backtests."),
    h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Timeframe", tfSel), h("label", { class: "chip" }, "Símbolos", symbolsInput), symbolList,
      screenButton, validateButton, stopButton, progress, reportLink),
    h("div",{class:"toolbar"},transfer,useContext),
    h("details", {}, h("summary", {}, "Estratégias do Filtro C"), strategyBox),
    status, screenBox, screenDetail,
    h("h3", { class: "section" }, "Vereditos do Filtro C gravados"), matrixBox, verdictBox));

  let strategies = [], symbolsWithData = [], job = null, alive = true, timer = null, timeframeRequest=0, verdictRequest=0;

  const symbolsParam = () => symbolsInput.value.split(",").map((s) => s.trim()).filter(Boolean).join(",");
  const params = () => { const p = { timeframe: tfSel.value }; const s = symbolsParam(); if (s) p.symbols = s; return new URLSearchParams(p); };
  const chosenStrategies = () => [...strategyBox.querySelectorAll("input:checked")].map((el) => el.value);
  const nameOf = (key) => (strategies.find((s) => s.key === key) || { name: key }).name;

  function renderContext(){
    const possible=context&&Array.from(tfSel.options).some(o=>o.value===context.timeframe);
    const matching=possible&&tfSel.value===context.timeframe&&symbolsParam()===context.symbol;
    clear(transfer,context?`Estudo: ${context.symbol} ${context.timeframe} · ${context.state}. Triagem: ${symbolsParam()||"todos os ativos"} ${tfSel.value||"—"}. `+
      (!possible?"A triagem não oferece esse TF; escolha um dos intervalos disponíveis, sem alterar o estudo.":matching?"Símbolo e TF correspondem.":"Seleções diferentes: use o contexto se quiser igualar.")+
      " A triagem lê o histórico próprio do serviço; não reutiliza automaticamente a janela congelada nem inicia validação.":
      "Selecione uma série em Analisar para comparar contextos.");
    useContext.disabled=!possible||matching||Boolean(job&&["na_fila","executando"].includes(job.state));
  }

  function updateReportLink() { reportLink.href = `/api/validation/report.html?${params()}`; }

  async function loadTimeframe() {
    updateReportLink();
    const mine=++timeframeRequest, timeframe=tfSel.value;
    ++verdictRequest;
    try {
      const o=await api(`/api/validation/options?${new URLSearchParams({timeframe})}`);
      if(!alive||mine!==timeframeRequest||tfSel.value!==timeframe)return;
      symbolsWithData = o.symbols;
      clear(symbolList, o.symbols.map((s) => h("option", { value: s })));
      symbolsInput.placeholder = o.symbols.length ? `vazio = todos com dados (${o.symbols.length})` : `nenhum símbolo com dados em ${tfSel.value}`;
      status.textContent = o.symbols.length ? `${o.symbols.length} símbolo(s) com dados em ${tfSel.value}.` : `Nenhum símbolo com dados em ${tfSel.value}. Extraia dados primeiro.`;
      clear(screenBox); clear(screenDetail); clear(verdictBox);
      loadVerdicts();
    } catch (error) { if(alive&&mine===timeframeRequest)status.textContent = `Triagem indisponível: ${error.message}`; }
  }

  async function runScreen() {
    status.textContent = `Triagem ${tfSel.value} em andamento…`;
    screenButton.disabled = true;
    try {
      const data = await api(`/api/validation/screen?${params()}`);
      if (!alive) return;
      showRows(data.rows);
      const valid = data.rows.filter((r) => r.valid).length;
      status.textContent = `${valid} de ${data.rows.length} ativo(s) aptos (Filtro A). Score = oportunidade agora (Filtro B).`
        + (data.missing.length ? ` Sem dados: ${data.missing.join(", ")}.` : "");
    } catch (error) { status.textContent = `Triagem recusada: ${error.message}`; }
    finally { screenButton.disabled = false; }
  }

  function showRows(rows) {
    clear(screenDetail);
    clear(screenBox, table([
      { label: "Ativo", value: (r) => h("button", { class: "link", onclick: () => showScreenDetail(r) }, r.symbol) },
      { label: "Válido", value: (r) => (r.valid ? (r.warnings.length ? "⚠" : "✅") : "❌"), cls: (r) => (r.valid ? "" : "bad") },
      { label: "Regime", value: (r) => r.regime },
      { label: "Estratégia", value: (r) => (r.valid ? r.strategy_name : "—") },
      { label: "Score", num: true, value: (r) => fmtNum(r.score, 0) },
      { label: "Observação", wrap: true, value: (r) => (r.valid ? [...r.notes, ...r.warnings, ...(r.validated ? [r.validated] : [])] : r.reasons).join("; ") },
    ], rows, { empty: "Nenhum ativo na triagem.", maxHeight: "420px" }));
  }

  function showScreenDetail(r) {
    const checks = (r.filter_a && r.filter_a.checks) || [];
    clear(screenDetail, h("h3", { class: "section" }, `${r.symbol} · Filtro A${r.filter_b ? " e B" : ""}`),
      table([
        { label: "Critério", value: (c) => c.name }, { label: "", value: (c) => (c.passed ? "✅" : "❌"), cls: (c) => (c.passed ? "" : "bad") },
        { label: "Leitura", wrap: true, value: (c) => c.text },
      ], checks),
      r.filter_b ? h("p", { class: "hint muted" }, `Regime ${r.filter_b.regime} · score ${fmtNum(r.filter_b.score, 0)}${r.filter_b.notes.length ? " · " + r.filter_b.notes.join("; ") : ""}`)
        : h("p", { class: "hint muted" }, "Filtro B exige ao menos 120 barras."));
  }

  async function runValidation() {
    const keys = chosenStrategies();
    if (!keys.length) { status.textContent = "Marque ao menos uma estratégia do Filtro C."; return; }
    const symbols = symbolsParam() ? symbolsParam().split(",") : [];
    try {
      job = await api("/api/validation/jobs", { method: "POST", body: { timeframe: tfSel.value, symbols, strategies: keys } });
      validateButton.disabled = true; stopButton.hidden = false; progress.hidden = false; renderContext();
      status.textContent = `Filtro C: ${job.request.symbols.length} ativo(s) × ${keys.length} estratégia(s) = ${job.total} combinação(ões). Pode levar minutos.`;
      poll();
    } catch (error) { status.textContent = `Validação recusada: ${error.message}`; }
  }

  async function poll() {
    if (!alive || !job) return;
    try { job = await api(`/api/validation/jobs/${job.job_id}`); } catch (error) { status.textContent = `Validação: ${error.message}`; finish(); return; }
    progress.max = String(Math.max(job.total, 1)); progress.value = String(job.current);
    if (job.state === "na_fila" || job.state === "executando") {
      status.textContent = `${job.current} de ${job.total} · ${job.stage}`;
      timer = setTimeout(poll, 700);
      return;
    }
    if (job.state === "concluido") {
      const r = job.result;
      status.textContent = `${r.approved} de ${r.verdicts.length} combinação(ões) aprovada(s) no Filtro C em ${fmtNum(job.elapsed_s, 1)} s. Vereditos gravados.`
        + (r.missing.length ? ` Sem dados: ${r.missing.join(", ")}.` : "");
    } else status.textContent = (job.error && job.error.message) || `Validação ${job.state}.`;
    finish();
    loadVerdicts();
  }

  function finish() { validateButton.disabled = false; stopButton.hidden = true; progress.hidden = true; clearTimeout(timer); renderContext(); }
  async function stopValidation() { if (job) { try { await api(`/api/validation/jobs/${job.job_id}`, { method: "DELETE" }); } catch (_) { /* o próximo poll mostra o estado */ } } }

  async function loadVerdicts() {
    const mine=++verdictRequest, query=String(params());
    try {
      const data=await api(`/api/validation/verdicts?${query}`);
      if(!alive||mine!==verdictRequest||query!==String(params()))return;
      const symbols = [...new Set(data.items.map((v) => v.symbol))].sort();
      const keys = [...new Set(data.items.map((v) => v.strategy))];
      const cell = (symbol, key) => data.items.find((v) => v.symbol === symbol && v.strategy === key);
      clear(matrixBox, table([
        { label: "Ativo", value: (s) => s },
        ...keys.map((key) => ({ label: nameOf(key), value: (s) => {
          const v = cell(s, key);
          return v ? h("button", { class: "link", title: v.status, onclick: () => showVerdict(v) }, `${v.approved ? "✅" : "❌"} PF ${fmtNum(v.profit_factor_oos)}`) : "—";
        } })),
      ], symbols, { empty: `Nenhum veredito gravado em ${tfSel.value}. Rode Validar (Filtro C).` }));
    } catch (error) { if(alive&&mine===verdictRequest)clear(matrixBox,h("p",{class:"muted"},`Vereditos indisponíveis: ${error.message}`)); }
  }

  async function showVerdict(v) {
    try {
      const d = await api(`/api/validation/verdicts/${encodeURIComponent(v.symbol)}/${encodeURIComponent(v.strategy)}?${new URLSearchParams({ timeframe: tfSel.value })}`);
      const r = d.result || {};
      const oos = r.oos_metrics || {};
      const mc = r.monte_carlo || {};
      clear(verdictBox, h("h3", { class: "section" }, `${d.symbol} · ${nameOf(d.strategy)} · ${d.timeframe}`),
        h("p", { class: d.approved ? "hint muted" : "notice" }, d.status),
        h("p", { class: "hint" }, r.evidence ? "Triagem histórica · fonte " + r.evidence.source +
          " · manifesto " + r.evidence.manifest.slice(0, 12) + " · código " +
          (r.evidence.defaults.code_sha256?.slice(0, 12) || "sem assinatura") : "Parecer histórico sem vínculo de execução."),
        (r.evidence?.limitations || []).map(t => h("p", { class: "warn" }, t)),
        table([
          { label: "Critério", value: (c) => c.name }, { label: "", value: (c) => (c.passed ? "✅" : "❌"), cls: (c) => (c.passed ? "" : "bad") },
          { label: "Leitura", wrap: true, value: (c) => c.text },
        ], r.checks || []),
        h("dl", { class: "kv" },
          h("dt", {}, "Fora da amostra"), h("dd", {}, `${oos.trades ?? "—"} operações · acerto ${fmtPct(oos.win_rate)} · PF ${fmtNum(d.profit_factor_oos)} · retorno ${fmtPct(oos.return_pct)} · DD ${fmtPct(oos.max_drawdown_pct)}`),
          h("dt", {}, "Monte Carlo"), h("dd", {}, `${mc.runs ?? "—"} reamostragens · DD p${(r.criteria || {}).mc_percentile ?? 95} ${fmtPct(mc.dd_percentile)}`),
          h("dt", {}, "Janelas walk-forward"), h("dd", {}, `${(r.windows || []).length} · positivas ${fmtPct(d.positive_windows)}`),
          h("dt", {}, "Parâmetros"), h("dd", { class: "mono" }, JSON.stringify(r.params || {})),
          h("dt", {}, "Dados"), h("dd", {}, `${d.data_start} a ${d.data_end} · ${r.bars ?? "—"} barras · gravado em ${d.created_at}`)));
    } catch (error) { clear(verdictBox, h("p", { class: "muted" }, `Veredito indisponível: ${error.message}`)); }
  }

  tfSel.addEventListener("change",()=>{loadTimeframe();renderContext();});
  symbolsInput.addEventListener("change", () => { updateReportLink(); loadVerdicts(); renderContext(); });
  api("/api/validation/options").then((o) => {
    if (!alive) return;
    strategies = o.strategies;
    clear(tfSel, o.timeframes.map((t) => h("option", { value: t, selected: t === "D1" }, t)));
    clear(strategyBox, strategies.map((s) => h("label", { class: "chip", title: `${s.regime} · ${s.summary}` },
      h("input", { type: "checkbox", value: s.key, checked: true }), ` ${s.name}`)));
    loadTimeframe();renderContext();
  }).catch((error) => { status.textContent = `Triagem indisponível: ${error.message}`; });
  const cleanup=()=>{alive=false;clearTimeout(timer);};
  cleanup.context=value=>{context=value;renderContext();};
  return cleanup;
}
