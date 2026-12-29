// Comparação condicional. A execução primária continua no backtester e no livro.
import { gradientInputs } from "./gradient_inputs.js";
import { h, api, clear, errorBox, fmt, table } from "./core.js";

// Apenas na memória desta aba. O endereço não recebe dados do livro.
let draft;
export function takeGradientDraft(key) {
  if (!draft || draft.key !== key) return null;
  const value = draft;
  draft = null;
  return value;
}

export function openGradientDraft(item) {
  const key = crypto.randomUUID();
  draft = {...item, key};
  location.hash = "#/backtests?destino=gradientes&rascunho=" + key;
}

function copyToBatch(data, values) {
  if (!data.batch_draft || !Object.keys(values).length) return null;
  return h("section", {}, h("p", {class:"hint"},
    "Para testar as regras desde o sinal e gerar presets, abra um novo lote. " +
    "A seleção atual do formulário será substituída. Confira período, custos, fuso e orçamento antes de executar."),
    h("button", {onclick:() => {
      openGradientDraft({...data.batch_draft, values, costs:data.costs, run:data.run_id});
    }}, "Levar os Gradientes comparados ao lote"));
}

function costs(data) {
  const bound = data.binding;
  if (!bound) return h("p", { class: "notice warn" }, "Sem prova de reprodução Python. Confira a origem e os custos.");
  const cfg = bound.settings;
  return h("p", { class: "hint" },
    "Referência reproduzida · " + bound.subject.slice(0, 12) + " · " + (bound.currency || "moeda sem prova") +
    " · comissão por lote e por lado " + fmt.num(cfg.commission_per_lot, 4) +
    " · deslizamento em pontos " + fmt.num(cfg.slippage_points, 4) +
    " · spread " + (cfg.real_spread ? "da barra e perfil quando disponível" : "da barra") +
    " · swap " + (cfg.swap ? "conforme contrato" : "desativado"));
}

export function comparisonNotice(data) {
  const partial = Object.values(data.modes).filter(m => m.coverage?.skipped || m.coverage?.approximate);
  return h("div", {}, h("p", { class: "notice warn" }, "Só estudo. " + data.scope), costs(data),
    partial.length ? h("ul", { class:"notice warn" }, partial.map(m => h("li", {},
      m.name + " · " + fmt.int(m.coverage.used) + " de " + fmt.int(m.coverage.total) +
      " operações usadas · " + fmt.int(m.coverage.skipped) + " excluídas" +
      (m.coverage.approximate ? " · " + fmt.int(m.coverage.approximate) + " com horário aproximado" : "")))) : null);
}

function summarize(result) {
  const side = (m, key) => m.sides?.[key] ? fmt.int(m.sides[key].n) + " · " + fmt.signed(m.sides[key].net) : "—";
  const pf = m => m.profit_factor_status === "no_losses" ? "Sem perdas" : fmt.num(m.profit_factor);
  const modes = Object.values(result.modes);
  return h("div", {}, comparisonNotice(result),
    h("p", { class: "hint" }, "Compra e venda mostram a quantidade de operações e o líquido. A queda considera o fechamento das operações."),
    table([
      { label: "Modo", wrap: true, value: m => m.name },
      { label: "Operações", num: true, value: m => fmt.int(m.metrics.n) },
      { label: "Compra", num: true, value: m => side(m, "buy") },
      { label: "Venda", num: true, value: m => side(m, "sell") },
      { label: "Líquido", num: true, value: m => fmt.signed(m.metrics.net), cls: m => fmt.signClass(m.metrics.net) },
      { label: "PF", num: true, value: m => pf(m.metrics) },
      { label: "Queda", num: true, value: m => fmt.pct(m.metrics.max_drawdown_pct, 2) },
      { label: "Pico por ciclo", num: true, value: m => fmt.int(m.metrics.gradient?.peak_positions) },
      { label: "Parciais", num: true, value: m => fmt.int(m.metrics.gradient?.partials) },
      { label: "Pico em lotes", num: true, value: m => fmt.num(m.max_volume, 3) },
      { label: "Adições", num: true, value: m => fmt.int(m.additions) },
      { label: "Níveis vetados", num: true, value: m => fmt.int(m.capped) }
    ], modes, { maxHeight: "26rem" }),
    modes.flatMap(m => (m.safety_notes || []).map(n => h("p", { class: "warn" }, m.name + " · " + n))));
}

export function entryModes(data) {
  if (!data.total_trades) return null;
  const run = data.run_id;
  const area = h("div");
  const details = h("details", {}, h("summary", {}, "Comparar modos nas mesmas entradas"), area);
  let loaded = false;
  details.addEventListener("toggle", async () => {
    if (!details.open || loaded) return;
    loaded = true;
    clear(area, "Conferindo o livro e os modos disponíveis…");
    try {
      const [catalog, q] = await Promise.all([
        api("/api/trades/modes"),
        api("/api/trades/qualification?" + new URLSearchParams({ run }))
      ]);
      if (!details.isConnected || q.run !== run) return;
      if (!q.allowed_modes.length || !data.subject) {
        clear(area, h("p", { class: "notice warn" }, q.allowed_modes.length ? "Refaça o backtest para obter um recibo." : q.reason));
        return;
      }
      const boxes = new Map(), output = h("div", { "aria-live": "polite" });
      const selected = () => [...boxes].filter(([, box]) => box.checked).map(([key]) => key);
      const compare = h("button", { class: "primary", onclick: calculate }, "Comparar selecionados");
      const all = h("button", { onclick: () => select(true) }, "Marcar todos os modos compatíveis");
      const reset = h("button", { onclick: () => select(false) }, "Limpar modos");
      const sync = () => { compare.disabled = !selected().length; clear(output); };
      function select(flag) { for (const box of boxes.values()) box.checked = flag; sync(); }
      const settings = gradientInputs(catalog.modes.filter(m => q.allowed_modes.includes(m.key)), sync);
      const controls = catalog.modes.map(mode => {
        const ok = q.allowed_modes.includes(mode.key);
        const box = h("input", { type: "checkbox", checked: ok && mode.exit, disabled: !ok, onchange: sync });
        if (ok) boxes.set(mode.key, box);
        const params = mode.key.startsWith("gradiente_") ? "" : Object.entries(mode.parameters).map(([k,v]) => k + " = " + v).join(" · ");
        return h("div", {}, h("label", { class: "check" }, box, mode.name),
          h("p", { class: "hint" }, ok ? [mode.help, params].filter(Boolean).join(" ") :
            (q.blocked?.[mode.key] || "Incompatível com esta execução.")));
      });
      async function calculate() {
        const modes = selected();
        if (compare.disabled || !modes.length) return;
        const buttons = [all, reset, compare, ...boxes.values()];
        settings.lock(true);
        buttons.forEach(b => b.disabled = true);
        clear(output, "Reproduzindo a referência e comparando " + modes.length + " modos…");
        try {
          const parameters = settings.read(modes);
          const result = await api("/api/trades/compare", { method: "POST", body: { run, modes, parameters } });
          if (result.run !== run || result.binding?.subject !== data.subject || result.binding?.manifest !== data.data_manifest_id)
            throw new Error("A referência mudou. Abra o livro novamente para comparar.");
          clear(output, summarize(result), copyToBatch(data, parameters));
        } catch (error) { clear(output, errorBox(error)); }
        finally { settings.lock(false); buttons.forEach(b => b.disabled = false); }
      }
      clear(area, h("p", { class: "notice" }, "Pesquisa nas entradas já realizadas. Cada modo é um cenário separado. " +
        "Gradientes podem aumentar o risco e criar sobreposições. Não há simulação de margem conjunta nem promoção a preset."),
        h("p", { class: "hint" }, q.reason), h("div", {class:"mode-choices"}, controls), settings.widget,
        h("div", { class: "toolbar" }, all, reset, compare), output);
      sync();
    } catch (error) { loaded = false; clear(area, errorBox(error)); }
  });
  return details;
}
