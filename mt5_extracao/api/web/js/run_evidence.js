import { api, clear, h, fmt, table, errorBox } from "./core.js";

// Mesmo executor de validação, um pedido de cada vez. Fechar a vista interrompe somente a leitura.
export function assessmentButton(label, request, success, endpoint = "/api/validation/jobs") {
  const status = h("span", { class: "hint", role: "status" });
  const control = h("button", { onclick: start }, label);
  const stop = h("button", { hidden: true, onclick: cancel }, "Interromper");
  const box = h("div", { class: "toolbar" }, control, stop, status);
  let job = null;
  async function start() {
    if (control.disabled) return;
    control.disabled = true;
    clear(status, "Aguarde…");
    try {
      const body = typeof request === "function" ? await request() : request;
      if (!body) { clear(status); return; }
      job = await api(endpoint, { method: "POST", body });
      while (job.state === "na_fila" || job.state === "executando") {
        stop.hidden = false;
        clear(status, job.stage);
        await new Promise(done => setTimeout(done, 450));
        if (!box.isConnected) return;
        job = await api("/api/validation/jobs/" + job.job_id);
      }
      if (job.state !== "concluido") throw new Error(job.error?.message || job.state);
      clear(status);
      if (box.isConnected) await success(job.result);
    } catch (e) { clear(status, errorBox(e)); }
    finally { control.disabled = false; stop.hidden = true; job = null; }
  }
  async function cancel() {
    if (!job) return;
    try { await api("/api/validation/jobs/" + job.job_id, { method: "DELETE" }); }
    catch (e) { clear(status, errorBox(e)); }
  }
  return box;
}

const criteriaNames = {
  positive_equity: "patrimônio positivo", minimum_trades: "operações", minimum_long: "compras", minimum_short: "vendas",
  active_sessions: "dias ativos", observed_sessions: "dias observados", profit_factor: "fator de lucro",
  positive_net: "líquido positivo", drawdown: "queda flutuante", block_drawdown: "queda em blocos",
  confidence: "intervalo da média", family_error: "significância corrigida", daily_exit: "saída diária"
};

export function displayStatistics(result) {
  const { baseline, adverse } = result;
  const criteria = baseline.criteria;
  const failures = item => Object.keys(item.checks).filter(k => !item.checks[k]).map(k => criteriaNames[k] || k);
  const rows = [{ ...baseline, name: "Original" }, { ...adverse, name: "Adverso" }];
  const interval = r => r.block.ci ? r.block.ci.map(v => fmt.pct(v, 3)).join(" a ") : "Indisponível";
  return h("div", {}, table([
    { label: "Cenário", value: r => r.name },
    { label: "Compras / vendas", value: r => r.by_side.long + " / " + r.by_side.short },
    { label: "Dias ativos / total", value: r => r.active_sessions + " / " + r.sessions },
    { label: "Líquido", num: true, value: r => fmt.signed(r.metrics.net_profit) },
    { label: "PF", num: true, value: r => fmt.num(r.metrics.profit_factor) },
    { label: "Queda flutuante", num: true, value: r => fmt.pct(r.metrics.max_floating_drawdown_pct) },
    { label: "Queda p95", num: true, value: r => fmt.pct(r.block.dd_p95) },
    { label: "IC " + fmt.pct(1 - criteria.alpha, 0) + " da média diária", value: interval },
    { label: "p ajustado", num: true, value: r => fmt.num(r.block.p_adjusted, 5) },
  ], rows),
  h("p", { class: criteria.family > criteria.alpha * (criteria.draws + 1) ? "warn" : "hint" },
    "Menor p ajustado possível com esta família · " +
    fmt.num(Math.min(1,criteria.family / (criteria.draws + 1)), 6) +
    (criteria.family > criteria.alpha * (criteria.draws + 1) ?
      ". Mesmo sem excedências, a quantidade de sorteios não permite concluir significância." : ".")),
  rows.map(item => h("p", { class: item.passed ? "hint" : "warn" },
    item.name + " · " + (item.passed ? "critérios atendidos" : "critérios pendentes em " + failures(item).join(", ")))),
  h("p", { class: "hint" }, "Mínimo de " + criteria.min_trades + " operações e " + criteria.min_by_side +
    " por direção, " + criteria.min_sessions + " dias, " + criteria.min_active_sessions + " dias com entradas. PF acima de " +
    fmt.num(criteria.min_pf) + " e queda máxima de " + fmt.pct(criteria.max_drawdown) + "."),
  h("p", { class: "hint" }, "Blocos de " + criteria.block_length + " dias observados no servidor, incluindo dias sem operação. " +
    fmt.int(criteria.draws) + " sorteios quando houver amostra. Bonferroni para " + criteria.family + " hipóteses. " +
    "Comissão e deslizamento × " + fmt.num(criteria.adverse_cost_factor) + " e mais " + criteria.extra_slippage_ticks +
    " tick(s) de deslizamento. Mantido o spread de origem."));
}

export function evidencePanel(data) {
  const prior = data.evidence?.find(row => row.kind === "diagnostic");
  if (!data.subject) return h("p", { class: "warn" }, "Reprodução indisponível para este histórico sem recibo.");
  const details = h("div", { "aria-live": "polite" });
  function show(item) {
    clear(details, h("p", { class: "notice" }, item.payload.status),
      h("p", { class: "hint" }, "Veredito " + item.id.slice(0, 12) + " · " + fmt.dateTime(item.created_at) + " UTC"),
      (item.payload.limitations || []).map(v => h("p", { class: "warn" }, v)),
      displayStatistics(item.payload.statistics),
      h("p", { class: "hint" }, "A contagem do histórico local e do lote é um limite inferior das tentativas. " +
        "O intervalo de confiança é individual. A significância é ajustada pela família de hipóteses."));
  }
  if (prior) show(prior);
  return h("details", { open: Boolean(prior) }, h("summary", {}, "Reprodução e robustez por ensaio"),
    h("p", { class: "hint" }, "Compara dados, regras, operações e curvas. Dois cálculos. Uma janela já vista serve para diagnóstico."),
    assessmentButton("Verificar reprodução e robustez", { action: "diagnose", run_id: data.run_id }, show), details);
}
