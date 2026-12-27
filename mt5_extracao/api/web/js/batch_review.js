import { h, table, fmt, clear } from "./core.js";
import { coverageText, qualityText } from "./series.js";

function sourceAction(row) {
  if (!row.missing) return null;
  const query = new URLSearchParams({ symbol: row.symbol, tf: row.source, abrir: "coleta" });
  const fetch = h("a", { href: "#/dados?" + query }, "Preparar extração " + row.source);
  if (!row.derive_from) return fetch;
  query.set("abrir", "reamostrar");
  query.set("fonte", row.derive_from);
  return h("div", {}, fetch, " · ", h("a", { href: "#/dados?" + query }, "Derivar de " + row.derive_from));
}

export function statusDetail(r) {
  const state = r.eligible ? r.exploratory ? "Exploratório" : "Elegível" : "Fora da fila";
  const reasons = (r.reasons || []).map(v => v.message);
  return h("div", {}, h("strong", { class: !r.eligible ? "warn" : "" }, state),
    reasons.length ? h("div", {}, reasons[0]) : null,
    sourceAction(r),
    (reasons.length > 1 || r.limitations?.length) ? h("details", {},
      h("summary", {}, "Conferir restrições"), h("ul", {}, [...reasons.slice(1), ...(r.limitations || [])].map(t => h("li", {}, t)))) : null,
    r.tested_before && h("small", { class: "muted" }, "Há teste anterior. O reuso exige identidade idêntica."));
}

export function methodDetail(r) {
  const m = r.method;
  const costs = r.costs;
  return h("details", {}, h("summary", {}, r.variant || "Regras da estratégia"),
    m && Object.entries(m).map(([name, text]) => h("p", {}, h("strong", {}, name + " · "), text)),
    r.volume && h("p", {}, "Volume VWAP · " + r.volume + (r.first_real ? " · real desde " + r.first_real : "")),
    h("p", {}, "Parâmetros · " + Object.entries(r.params).map(([k, v]) => k + "=" + v).join(" · ")),
    h("p", {}, "Capital " + fmt.num(costs.initial_equity) + " · " + (r.financial?.currency || "moeda a confirmar") +
      " · comissão por lado " + fmt.num(costs.commission_per_lot) + " · slippage " + costs.slippage_points + " pts"),
    r.financial && h("p", {}, [r.financial.server || "Servidor não comprovado", r.financial.observed_at,
      r.financial.historical ? "Vigência histórica documentada" : "Vigência histórica desconhecida"].filter(Boolean).join(" · ")));
}

export function batchReview(data, confirm, back) {
  const { details, matrix, quality } = data;
  const body = h("div", { class: "batch-grid" }), note = h("span", { role: "status" });
  const filter = h("select", { "aria-label": "Filtrar revisão", onchange: () => { page = 0; draw(); } },
    h("option", { value: "all" }, "Todas as combinações"),
    h("option", { value: "run" }, "Entram na fila"),
    h("option", { value: "out" }, "Fora da fila"));
  const prev = h("button", { onclick: () => { --page; draw(); } }, "Anteriores");
  const next = h("button", { onclick: () => { ++page; draw(); } }, "Próximas");
  const size = 50;
  let page = 0;
  function draw() {
    const rows = details.filter(r => filter.value === "all" || r.eligible === (filter.value === "run"));
    const start = page * size;
    note.textContent = rows.length ? (start + 1) + " a " + Math.min(start + size, rows.length) + " de " + rows.length : "Sem combinações";
    prev.disabled = !page;
    next.disabled = start + size >= rows.length;
    clear(body, table([
      { label: "Robô", value: r => r.name },
      { label: "Série / fonte", value: r => r.symbol + " " + r.target + " · " + r.source },
      { label: "Método e risco", wrap: true, value: methodDetail },
      { label: "Barras e período no servidor", value: r => r.window.rows ?
        h("div", {}, fmt.int(r.window.rows) + " barras", h("div", {}, coverageText(r.window))) : "Sem barras" },
      { label: "Qualidade", value: r => r.window.rows ? qualityText({ quality: quality[matrix[r.index].coverage?.key] }) : "Indisponível" },
      { label: "Situação", wrap: true, value: statusDetail }
    ], rows.slice(start, start + size), { maxHeight: "26rem" }));
  }
  draw();
  const limit = data.cost_limits;
  return [h("h3", {}, "Revisão do lote · Backtests locais"),
    h("p", { role: "status" }, h("strong", {}, data.eligible + " de " + data.requested + " na fila"),
      " · " + data.excluded + " fora da fila · uso exploratório em " + data.exploratory + " · " +
      fmt.int(data.planned_bars) + " barras previstas · " + (data.request.resume ? "reuso se idêntico" : "recalcular")),
    data.trade_from && h("p", {}, "Período comum · aquecimento de " + data.begin + " até " + data.trade_from +
      " · fechamento limite " + data.finish + " no servidor."),
    h("p", { class: "hint" }, "Um teste por vez · reserva de disco " + limit.min_free_mb + " MB" +
      (limit.max_jobs ? " · até " + limit.max_jobs + " testes" : "") + (limit.max_seconds ? " · até " + limit.max_seconds + " s" : "") +
      " · ID " + data.review_id.slice(0, 12)),
    !data.eligible && h("p", { class: "warn" }, "Sem trabalho elegível. Corrija as restrições e revise novamente."),
    h("div", { class: "toolbar wrap" }, filter, prev, note, next), body,
    h("div", { class: "toolbar" }, confirm, back)];
}
