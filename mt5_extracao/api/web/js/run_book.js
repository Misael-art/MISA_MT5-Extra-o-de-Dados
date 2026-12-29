import { h, api, clear, errorBox, fmt, table } from "./core.js";
import { entryModes } from "./entry_modes.js";
import { clockText } from "./periods.js";
import { methodDetail } from "./batch_review.js";
import { vetoReasons, sideLabel } from "./contracts.js";
import { portfolioPanel } from "./portfolio.js";
import { candidatePanel } from "./candidates.js";
import { forwardPanel } from "./forward.js";
import { evidencePanel, assessmentButton } from "./run_evidence.js";
import { equityChart } from "./result_charts.js";

export function bookButton(run) {
  if (!run?.run_id || run.source !== "backtest") return null;
  return h("button", { onclick: () => openBook(run.run_id) }, "Ver livro");
}

export function registerButton(view) {
  if (!view?.individual_id || !view.execution_identity?.cache_eligible) return null;
  return assessmentButton("Registrar no livro", { action: "register_strategy", individual_id: view.individual_id },
    result => openBook(result.run_id));
}

export function openBook(id) {
  const heading = h("h2", {}, "Livro do backtest");
  const focus = h("button", { onclick: () => dialog.close() }, "Fechar livro");
  const summary = h("div"), rows = h("div", { "aria-live": "polite" });
  const dialog = h("dialog", { class: "run-book", "aria-label": "Livro do backtest" },
    h("div", { class: "toolbar" }, heading, h("span", { class: "spacer" }), focus), summary, rows);
  document.body.append(dialog);
  dialog.showModal();
  window.addEventListener("hashchange", closeOnNavigation);
  let chart, revision = 0, readVersion;
  function reloadRequired(message) {
    chart?.dispose();
    chart = null;
    readVersion = null;
    clear(summary);
    clear(rows, message, h("button", { onclick: () => load(0) }, "Conferir livro novamente"));
  }
  function closeOnNavigation() { dialog.close(); }
  dialog.addEventListener("close", () => {
    ++revision;
    window.removeEventListener("hashchange", closeOnNavigation);
    chart?.dispose();
    dialog.remove();
  }, { once: true });
  const side = row => sideLabel(row.direction);
  async function load(offset) {
    const ticket = ++revision;
    clear(rows, "Conferindo o livro salvo…");
    try {
      const data = await api("/api/backtests/book/" + encodeURIComponent(id) + "?offset=" + offset);
      if (ticket !== revision || !dialog.open) return;
      if (!data.read_version || (summary.childElementCount && data.read_version !== readVersion)) {
        reloadRequired(h("p", { class: "warn" }, "O livro ou a origem mudou durante a leitura. Confira a primeira página novamente."));
        return;
      }
      const m = data.totals;
      if (!offset && !summary.childElementCount) {
        readVersion = data.read_version;
        heading.textContent = "Livro do backtest · " + data.symbol + " " + data.timeframe + " · " + data.robot;
        chart = data.equity?.length ? equityChart(data.equity) : null;
        clear(summary,
          h("p", { class: data.financial_status.limited ? "warn" : "hint" },
            "Execução " + id + " · " + data.financial_status.label),
          h("p", {}, (m.entry_signals ?? "—") + " sinais · " + (m.entry_attempts ?? "—") + " tentativas · " +
            (m.trades ?? "—") + " operações · " + (data.veto_count ?? "—") + " vetos" +
            (m.delayed_day_exits ? " · " + m.delayed_day_exits + " saídas diárias atrasadas por falta de cotação" : "")),
          data.gradient && h("p", {class:"notice"}, data.gradient.cycles + " ciclos · " +
            data.gradient.additions + " adições · " + data.gradient.partials + " parciais · pico de " +
            data.gradient.peak_positions + " posições · " + fmt.num(data.gradient.peak_lots, 4) + " lotes · " +
            data.gradient.capped + " níveis vetados · " + data.gradient.partial_vetoes + " etapas parciais inviáveis"),
          data.clock && h("p", {class:"hint"}, "Relógio do ensaio · " + clockText(data.clock)),
          data.offline_derivation && h("p", {class:"hint"}, "Montagem de " + data.offline_derivation.source +
            " · " + fmt.int(data.offline_derivation.source_rows) + " barras de origem conferidas · " +
            data.offline_derivation.source_sha256),
          data.issues.map(msg => h("p", { class: "warn" }, msg)),
          data.costs && Object.keys(data.method).length ? methodDetail(data) : null,
          entryModes(data),
          forwardPanel(data, () => { chart?.dispose(); clear(summary); return load(0); }),
          evidencePanel(data),
          candidatePanel(data),
          portfolioPanel(data),
          h("details", {}, h("summary", {}, "Identidade dos dados e do cálculo"),
            h("p", {}, "Série · " + (data.data_manifest_id || "sem referência")),
            h("p", {}, "Cálculo · " + (data.identity?.digest || "sem identidade")),
            Object.entries(data.receipt || {}).map(([key, value]) => h("p", {}, key + " · " + value))),
          chart?.element);
        chart?.draw();
      }
      const previous = h("button", { disabled: !offset, onclick: () => load(offset-data.page_size) }, "Anteriores");
      const next = h("button", { disabled: !data.more, onclick: () => load(offset+data.page_size) }, "Próximas");
      clear(rows, h("div", { class: "toolbar" }, previous,
        h("span", {}, "Página " + (1 + Math.floor(offset / data.page_size)) + " · até " + data.page_size + " por lista"), next),
        h("h3", {}, "Operações · " + data.total_trades),
        table([{ label: "Entrada", value: t => fmt.dateTime(t.entry_time) },
          { label: "Lado", value: side }, { label: "Regra de entrada", wrap: true, value: t => t.entry_reason || "—" },
          { label: data.gradient ? "Lotes iniciais" : "Lotes", num: true, value: t => t.gradient?.initial_lots ?? t.volume },
          ...(data.gradient ? [
            { label:"Adições", num:true, value:t=>fmt.int(t.gradient?.additions) },
            { label:"Parciais", num:true, value:t=>fmt.int(t.gradient?.partials) },
            { label:"Pico por ciclo", num:true, value:t=>fmt.int(t.gradient?.peak_positions) },
            { label:"Pico em lotes", num:true, value:t=>fmt.num(t.gradient?.peak_lots, 4) },
            { label:"Risco reservado", num:true, value:t=>fmt.num(t.gradient?.reserved_loss, 2) },
            { label:"Veto na grade", wrap:true, value:t=>vetoReasons[t.gradient?.veto] || t.gradient?.veto || "—" }
          ] : []),
          { label: "Preço", num: true, value: t => t.entry_price },
          { label: "Stop", num: true, value: t => t.stop_price ?? "—" },
          { label: "Alvo", num: true, value: t => t.target_price ?? "—" },
          { label: "Saída", value: t => fmt.dateTime(t.exit_time) },
          { label: "Preço", num: true, value: t => t.exit_price },
          { label: "Motivo da saída", wrap: true, value: t => t.exit_reason },
          { label: "Resultado", num: true, value: t => fmt.signed(t.pnl) }], data.trades,
          { empty: "Sem operações nesta página.", maxHeight: "24rem" }),
        h("h3", {}, "Vetos registrados · " + (data.total_vetoes ?? "—")),
        table([{ label: "Horário", value: t => fmt.dateTime(t.at) }, { label: "Lado", value: side },
          { label: "Motivo", value: t => vetoReasons[t.reason] || t.reason },
          { label: "Entrada", value: t => t.entry ?? "—" }, { label: "Lado de saída", value: t => t.close_side ?? "—" },
          { label: "Stop", value: t => t.stop ?? "—" }, { label: "Margem", value: t => t.margin ?? "—" },
          { label: "Disponível", value: t => t.available ?? "—" }], data.vetoes,
          { empty: data.veto_count == null ? "Lista de vetos indisponível." : "Sem vetos nesta página.", maxHeight: "18rem" }));
    } catch (e) {
      if (ticket === revision && dialog.open) reloadRequired(errorBox(e));
    }
  }
  load(0);
}

export function bookHistory(anchor = null) {
  const content = h("div");
  const section = h("details", { class: "card section" },
    h("summary", {}, anchor ? "Histórico desta combinação até o ensaio selecionado" : "Livros de backtests locais e validações"),
    anchor && h("p", { class:"hint" }, "Mesmo robô, ativo e tempo. Confira o período, a ficha e as premissas de cada ensaio."),
    content);
  let revision = 0;
  async function page(offset = 0) {
    const ticket = ++revision;
    clear(content, "Carregando os ensaios…");
    try {
      const query = new URLSearchParams({offset});
      if (anchor) query.set("series_of", anchor);
      const data = await api("/api/backtests/book?" + query);
      if (revision !== ticket || !section.open) return;
      clear(content, h("div", { class: "toolbar" },
        h("button", { disabled: !offset, onclick: () => page(offset - data.size) }, "Mais recentes"),
        h("button", { disabled: !data.more, onclick: () => page(offset + data.size) }, "Mais antigos"),
        h("button", { onclick: () => page(0) }, "Atualizar livros")),
        table([{ label: "Ensaio", value: r => r.run_id.slice(0,12) },
          { label: "Gravado em", value: r => fmt.dateTime(r.created_at) },
          { label: "Robô", value: r => r.robot_key }, { label: "Série", value: r => r.symbol + " " + r.timeframe },
          { label: "Método", value: r => r.variant || "Sem ficha" },
          { label: "Premissas", value: r => r.financial_status.label, wrap: true,
            cls: r => r.financial_status.limited ? "warn" : "" },
          { label: "Período", value: r => fmt.isoDate(r.data_start)+" a "+fmt.isoDate(r.data_end) },
          { label: "Protocolo", value: r => r.protocol?.slice(0, 12) || "—" },
          { label: "Detalhes", value: r => bookButton(r) }], data.items,
          { empty: "Sem execuções registradas no livro.", maxHeight: "25rem" }));
    } catch (e) { if (ticket === revision) clear(content, errorBox(e)); }
  }
  section.addEventListener("toggle", () => { if (section.open) page(); });
  return section;
}
