import { api, clear, errorBox, fmt, h, table } from "./core.js";

export const STATE = { outro_executor:"Em outro executor", na_fila: "Na fila", executando: "Executando", concluido: "Concluído", parcial: "Parcial com falhas", interrompido: "Interrompido", cancelado: "Cancelado", erro: "Erro" };

const phaseNames = {
  prepare: "Preparo", capture: "Captura de dados", reuse: "Retomada e busca", identity: "Conferência de identidade",
  open_data: "Leitura da revisão", calculate: "Cálculo", receipt: "Recibo e assinaturas", paths: "Curvas",
  encode: "Serialização", persist: "Persistência", ledger: "Livro e trajetória",
  notify: "Aviso de conclusão", coordination: "Demais etapas"
};

export function timingView(timing) {
  if (!timing?.phases) return null;
  const rows = Object.entries(timing.phases);
  return h("details", {}, h("summary", {}, "Desempenho da última tentativa · " +
    fmt.num(timing.seconds, 2) + " s · " + fmt.int(timing.calculated_bars) + " barras calculadas · " +
    fmt.num(timing.bars_per_second, 1) + " barras/s"),
    h("p", {class:"hint"}, "Tempo do executor, sem somar etapas internas duas vezes. O tempo da revisão e a resposta da tela ficam fora desta medida."),
    table([
      {label:"Etapa", value:([k]) => phaseNames[k] || k},
      {label:"Chamadas", num:true, value:([, m]) => fmt.int(m.calls)},
      {label:"Total (s)", num:true, value:([, m]) => fmt.num(m.seconds, 3)},
      {label:"Mediana (ms)", num:true, value:([, m]) => fmt.num(m.median_ms, 2)},
      {label:"p95 (ms)", num:true, value:([, m]) => fmt.num(m.p95_ms, 2)}
    ], rows));
}

export function batchPage(columns, job, options, current, base = "/api/backtests/batches") {
  const rows = job.result.batch;
  const size = job.result.limit || 50;
  const count = job.result.result_count ?? rows.length;
  if (count <= size) return table(columns, rows, options);
  const body = h("div");
  const note = h("span", {role:"status"});
  const warning = h("div", {"aria-live":"polite"});
  const prev = h("button", {onclick: () => move(start-size)}, "Anteriores");
  const next = h("button", {onclick: () => move(start+size)}, "Próximos");
  let start;
  const draw = data => {
    start = data.offset;
    note.textContent = (start+1) + " a " + Math.min(start+size, count) + " de " + count;
    clear(body, table(columns, data.batch, options));
    prev.disabled = !start;
    next.disabled = start+size >= count;
  };
  async function move(value) {
    if (!current()) return;
    const params = "?limit=" + size + "&offset=" + value;
    prev.disabled = next.disabled = true;
    clear(warning, "Conferindo a página…");
    try {
      const data = job.job_id ? await api(base+"/"+job.job_id+params) : (await api(base+params)).latest;
      if (!current()) return;
      if (!data || data.batch_id !== job.batch_id || data.state !== job.state ||
          data.result?.result_count !== count || data.result.offset !== value) {
        throw new Error("O lote mudou. Reabra a tela de origem para conferir o resultado atual.");
      }
      draw(data.result);
      clear(warning);
    } catch (error) {
      prev.disabled = !start;
      next.disabled = start+size >= count;
      clear(warning, errorBox(error));
    }
  }
  draw(job.result);
  return h("div", {}, h("div", {class:"toolbar"}, prev, note, next), warning, body);
}

export function excludedSummary(result) {
  const examples = Object.entries(result?.exclusion_counts || {});
  if (!examples.length) return null;
  return h("details", {}, h("summary", {}, "Exclusões por motivo principal"),
    h("p", {class:"hint"}, "O primeiro motivo conta uma vez por hipótese. Um exemplo de cada grupo aparece abaixo."),
    h("ul", {}, examples.map(([key,n]) => h("li",{}, fmt.int(n) + " · " + result.exclusion_examples[key]))));
}

export function retryJob(activeJob, resume) {
  const saved = activeJob.result?.retry;
  if (!saved) return null;
  const submit = h("button", { onclick: () => {
    resume({ revision: saved.revision, confirm: true }, submit);
  } }, "Confirmar retomada do lote");
  return h("details", { class: "retry-batch" },
    h("summary", {}, "Revisar retomada do lote"),
    h("p", {}, "Lote " + activeJob.batch_id.slice(0, 12) + " · revisão " + saved.review.slice(0, 12) +
      " · manter " + fmt.int(saved.preserve) + " de " + fmt.int(saved.total) +
      " · pendentes " + fmt.int(saved.pending) + " · falhas para repetir " + fmt.int(saved.failed)),
    h("p", {}, "Janela congelada · " + (saved.begin || "primeira barra") + " a " + (saved.finish || "última barra") +
      ". A retomada usa os dados, os métodos e os custos salvos. A seleção acima vale para um novo lote."),
    saved.forward && h("p", { class: "hint" }, "A procura continua no protocolo original, sem uma nova reserva."),
    h("p", { class: "hint" }, "Confira o motivo da interrupção e os limites de tempo, quantidade e disco. " +
      "Em caso de divergência na revisão ou no livro, recupere o original antes de continuar."), submit);
}

export function outcomeLabel(row) {
  if (row.financial_status?.limited) {
    return (row.skipped ? "Reutilizado · " : "") + row.financial_status.label;
  }
  const label = row.exploratory ? "Exploratório" : "Validar";
  if (row.skipped) return "Reutilizado · " + label;
  return row.exploratory ? label : "Calculado · validar";
}

export function totals(result) {
  if (!result) return null;
  const s = result.summary;
  return h("p", { class: "hint" }, `Calculados ${s.tested} · Exploratórios ${result.exploratory || 0} · Reutilizados ${s.skipped} · Falhas ${s.failed} · Pendentes ${result.remaining}. ` +
    (result.reason || (result.remaining ? "Confira se há um plano congelado compatível." : "Veja o conjunto em Laboratório › Matriz de resultados.")));
}
