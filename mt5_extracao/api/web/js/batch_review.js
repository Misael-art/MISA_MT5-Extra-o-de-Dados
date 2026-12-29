import { gradientProfile } from "./gradient_profile.js";
import { gradientInputs } from "./gradient_inputs.js";
import { researchGrid } from "./research_grid.js";
import { windows } from "./forward.js";
import { h, table, fmt, clear } from "./core.js";
import { coverageText, qualityText } from "./series.js";

import { clockText, seriesQuery } from "./periods.js";

function studyClock(clock, changed) {
  if (clock?.offset_state !== "unknown" || clock.time_basis !== "broker")
    return {element:null, body:()=>({})};
  const hours = h("input",{type:"number",required:true,min:-14,max:14,step:.25,
    "aria-label":"Horas em relação a UTC para a pesquisa",oninput:changed});
  const source = h("input",{type:"text",required:true,maxlength:96,autocomplete:"off",
    "aria-label":"Fonte do fuso da pesquisa",placeholder:"Nome do boletim",oninput:changed});
  const fixed = h("input",{type:"checkbox",onchange:changed});
  const fields = h("div",{hidden:true},
    h("p",{class:"hint"},"Use o fuso comprovado para todos os dias e ativos selecionados. Se houver horário de verão com mudança de fuso, separe as janelas. Não inclua dados pessoais."),
    h("div",{class:"toolbar wrap"},
      h("label",{class:"method-field"},"Servidor menos UTC (horas)",hours),
      h("label",{class:"method-field"},"Documento de origem",source)),
    h("label",{class:"check"},fixed," Confirmei o mesmo fuso fixo no período inteiro, incluindo validação e reserva."));
  const enable = h("input",{type:"checkbox",onchange:()=>{
    fields.hidden = !enable.checked;
    fixed.checked = false;
    changed();
  }});
  function body() {
    if (!enable.checked) return {};
    if (!hours.validity.valid || !source.value.trim() || !fixed.checked)
      throw new Error("Declare o fuso fixo e a fonte e confirme o período inteiro.");
    return {study_clock:{hours:hours.valueAsNumber, source:source.value.trim(), fixed:true}};
  }
  return {body, element:h("div",{},
    h("label",{class:"chip"},enable," Declarar o fuso da pesquisa neste lote"),
    h("p",{class:"hint"},"Fuso da base não declarado. A declaração para SIM não se aplica à pesquisa. Este ajuste preserva os horários gravados e a configuração da conta."),
    fields)};
}

// O servidor resolve compatibilidade, composição, unidades e orçamento. O cliente só colhe a intenção.
export function operationalPicker(catalog, changed, clock) {
  if (!catalog) return { panel: null, body: () => ({}), select: () => {} };
  const declaredClock = studyClock(clock, changed);
  const grid = researchGrid(catalog,changed);
  const choices = catalog.methods.map(item => ({
    ...item, input: h("input", { type: "checkbox", onchange: refresh, "aria-label": item.name })
  }));
  const gradients = (catalog.gradients || []).map(item => ({
    ...item, input:h("input", {type:"checkbox", onchange:refresh, "aria-label":item.name})
  }));
  const tuning = gradientInputs(gradients, () => changed());
  const profile = gradientProfile(catalog.gradient_options, refresh);
  const combine = h("input", {type:"checkbox", onchange:refresh});
  const selectedGradients = () => gradients.filter(x=>x.input.checked).map(x=>x.key);
  function markGradients(flag) {
    gradients.forEach(x => { x.input.checked = flag; });
    refresh();
  }
  const gradientCount = h("span", {class:"hint", role:"status"});
  const planPanel = h("section", {class:"gradient-picker"},
    h("div", {class:"toolbar"}, h("strong", {}, "Gradientes por estratégia"),
      h("button", {onclick:()=>markGradients(true)}, "Marcar os seis Gradientes"),
      h("button", {onclick:()=>markGradients(false)}, "Limpar Gradientes"), gradientCount),
    h("div", {class:"methods-list"}, gradients.map(x => h("label", {class:"check", title:x.help}, x.input, x.name))),
    h("label", {class:"check"}, combine, "Combinar cada Gradiente com cada método marcado"),
    h("p", {class:"hint"}, "Cada grade reserva o risco de todo o ciclo. A combinação cria ensaios extras separados. O controle original continua na revisão."),
    tuning.widget, profile.panel);
  const fields = Object.entries(catalog.fields).map(([key, f]) => {
    const input = h("input", { type: "number", value: f.value, min: f.min, max: f.max, step: f.step,
      "aria-label": f.label, oninput: () => changed() });
    return { key, input, el: h("label", { class: "method-field" }, f.label, input) };
  });
  const count = h("span", { role: "status", class: "hint" });
  const settings = h("details", {}, h("summary", {}, "Parâmetros operacionais"),
    h("div", { class: "methods-list" }, fields.map(f => f.el)),
    h("p", { class: "hint" }, "Prazos corridos em múltiplos do período nominal. Para o ATR, a base é a metade do teto, respeitada a idade mínima. Dias úteis somam 31. A sessão das 9h às 17h usa 540 e 1020 minutos."));
  const options = h("details", {}, h("summary", {}, "Escolher métodos individualmente"),
    h("div", { class: "methods-list" }, choices.map(x => h("label", { class: "check" }, x.input, x.name))),
    h("p", { class: "hint" }, "A revisão indica em quais robôs cada escolha pode ser usada."));
  const ceiling = Math.min(.5, catalog.configured_risk_pct ?? .5);
  const risk = h("input", { type: "number", min: .000001, max: ceiling, step: "any", value: ceiling,
    "aria-label": "Risco por operação no ensaio em porcentagem", oninput: () => changed(), disabled: true });
  const limited = h("input", { type: "checkbox", "aria-label": "Reduzir o risco neste lote",
    onchange: () => { risk.disabled = !limited.checked; changed(); } });
  const costs = catalog.study_costs || {};
  const currency = h("input", { type:"text", maxlength:12, required:true, pattern:"[A-Za-z]{3,12}",
    "aria-label":"Moeda da simulação", value:costs.account_currency || "", oninput:() => changed() });
  const money = (label, value) => h("input", { type:"number", min:0, max:1000000, required:true,
    step:"any", value:value ?? "", "aria-label":label, oninput:() => changed() });
  const fee = money("Comissão por lote e por lado", costs.commission_per_lot);
  const slip = money("Slippage em pontos", costs.slippage_points);
  const costFields = h("div", { class:"toolbar wrap", hidden:true },
    h("label", {class:"method-field"}, "Moeda da simulação", currency),
    h("label", {class:"method-field"}, "Comissão por lote e por lado", fee),
    h("label", {class:"method-field"}, "Slippage em pontos", slip));
  const declare = h("input", { type:"checkbox", "aria-label":"Declarar moeda e custos neste lote",
    onchange:() => { costFields.hidden = !declare.checked; changed(); } });
  const panel = h("section", { class: "method-picker", "aria-label": "Métodos operacionais" },
    h("h3", {}, "Métodos operacionais"),
    h("p", { class: "hint" }, catalog.scope),
    h("details", { class: "method-routes" }, h("summary", {}, "Onde testar cada método de compra, venda e gestão"),
      table([
        { label:"Onde", wrap:true, value:r=>r.place },
        { label:"Componente", wrap:true, value:r=>r.component },
        { label:"Como testar", wrap:true, value:r=>r.action },
        { label:"Condições", wrap:true, value:r=>r.note }
      ], catalog.routes || [], { maxHeight:"26rem" })),
    h("p", { class: "hint" }, "A regra original é a referência. Cada alternativa muda um componente por vez nas mesmas barras. As compatibilidades e o total aparecem na revisão."),
    h("div", { class: "toolbar wrap" },
      h("button", { onclick: () => select(true) }, "Testar todos os métodos compatíveis"),
      h("button", { onclick: () => select(false) }, "Somente a referência"), count),
    options, settings, planPanel, grid.element, declaredClock.element,
    h("div", { class: "toolbar wrap" },
      h("label", { class: "chip" }, limited, " Reduzir o risco neste lote"),
      h("label", { class: "method-field" }, "Risco por operação (%)", risk)),
    h("p", { class: "hint" }, "Configuração atual " + fmt.num(catalog.configured_risk_pct, 4) +
      "%. Os perfis nativos de pesquisa aceitam até 0,5%. A redução vale para todas as referências e alternativas por risco. Robôs de lote fixo preservam a regra própria."),
    h("label", { class: "chip" }, declare, " Declarar moeda e custos neste lote"),
    costFields,
    h("p",{class:"hint"},"Use os valores do contrato. A declaração se aplica a todos os ativos deste lote e não verifica tarifas. Comissão ou deslizamento zero exigem extrato compatível no boletim histórico para sair do modo exploratório."));
  function refresh(notify = true) {
    const active = choices.filter(c => c.input.checked);
    const keys = new Set(active.flatMap(c => c.fields));
    for (const field of fields) field.el.hidden = !keys.has(field.key);
    settings.hidden = keys.size === 0;
    const n = selectedGradients().length;
    gradientCount.textContent = n + " de " + gradients.length + " selecionados";
    if (!active.length || !n) combine.checked = false;
    const editing = profile.refresh(n > 0, combine.checked);
    combine.disabled = editing || !active.length || !n;
    count.textContent = active.length ? "Referência + " + active.length + " métodos a verificar" : "Apenas a referência de cada robô";
    if (n) count.textContent = (active.length ? count.textContent : "Referência") + " + " + n +
      " Gradiente(s)" + (combine.checked ? " e " + n * active.length + " cruzamentos a verificar" : "");
    if (notify) changed();
  }
  function select(on) {
    [...choices, ...gradients].forEach(c => { c.input.checked = on; });
    options.open = on;
    refresh();
  }
  function body() {
    const used = fields.filter(f => !f.el.hidden);
    const invalid = used.find(f => !f.input.value || !f.input.validity.valid);
    if (invalid) {
      settings.open = true;
      invalid.input.focus();
      throw new Error("Confira o campo " + catalog.fields[invalid.key].label + ".");
    }
    if (limited.checked && (!risk.validity.valid || !(risk.valueAsNumber > 0))) {
      risk.focus();
      throw new Error("Escolha risco positivo de até " + fmt.num(ceiling, 4) + "%.");
    }
    if (declare.checked) {
      const wrong = [currency, fee, slip].find(input => !input.validity.valid);
      if (wrong) {
        wrong.focus();
        throw new Error("Confira o campo " + wrong.getAttribute("aria-label") + ".");
      }
    }
    const study_costs = declare.checked && {account_currency:currency.value.toUpperCase(),
      commission_per_lot:fee.valueAsNumber, slippage_points:slip.valueAsNumber};
    const selected = selectedGradients();
    const extra = selected.length ? {...profile.read(), gradients:selected, gradient_values:tuning.read(selected), combine_gradients:combine.checked} : {};
    return { ...extra, ...grid.body(), ...declaredClock.body(), ...(study_costs ? { study_costs } : {}), ...(limited.checked ? { study_risk_pct:risk.valueAsNumber } : {}), methods: choices.filter(c => c.input.checked).map(c => c.id),
      method_values: Object.fromEntries(used.map(f => [f.key, f.input.valueAsNumber])) };
  }
  function transfer({values, composition, costs, currency:code, origin}) {
    for (const item of gradients) item.input.checked = Object.hasOwn(values, item.key);
    refresh(false);
    tuning.fill(values);
    if (composition) profile.fill(composition);
    if (origin === "sim") {
      // A mesa tem unidades próprias, sem moeda, risco por ciclo ou comissão do Expert.
      refresh(false);
      body();
      return [];
    }
    const fraction = composition?.sizing.params.risk_fraction ?? costs.risk_per_trade;
    const pct = Number((fraction * 100).toPrecision(14));
    if (!(pct > 0)) throw new Error("Risco ausente no ensaio de origem.");
    limited.checked = true;
    risk.disabled = false;
    risk.value = Math.min(pct, ceiling);
    const notices = [];
    if (pct > ceiling) notices.push("Risco reduzido ao teto atual de " + fmt.num(ceiling, 4) + "%.");
    if (code && costs?.commission_per_lot != null && costs.slippage_points != null) {
      declare.checked = true;
      costFields.hidden = false;
      currency.value = code;
      fee.value = costs.commission_per_lot;
      slip.value = costs.slippage_points;
    } else {
      notices.push("Moeda ou custos ausentes na origem. Confira as condições deste novo lote.");
    }
    refresh(false);
    body();
    return notices;
  }
  refresh(false);
  return { panel, body, select, transfer };
}

function incompatibilities(data) {
  const grouped = new Map();
  for (const item of data.method_exclusions || []) {
    const name = data.matrix[item.index].name;
    const key = [name, item.label, item.reason].join(" · ");
    grouped.set(key, (grouped.get(key) || 0) + 1);
  }
  if (!grouped.size) return null;
  return h("details", { class: "method-skip" },
    h("summary", {}, "Ver " + data.method_exclusions.length + " alternativas incompatíveis ou repetidas"),
    h("ul", {}, [...grouped].map(([text, number]) => h("li", {}, text, number > 1 ? " (" + number + ")" : ""))));
}

function sourceAction(row, selection) {
  const prepare = (tf, action) => {
    const query = seriesQuery({ symbol: row.symbol, timeframe: tf }, selection);
    query.set("abrir", action);
    return query;
  };
  const proof = row.offline_derivation;
  if (proof && proof.state !== "verified") {
    const repair = prepare(row.source, "reamostrar");
    repair.set("fonte", proof.source);
    const inspect = prepare(proof.source, "coleta");
    return h("div", {}, h("a", { href:"#/dados?" + inspect }, "Conferir " + proof.source), " · ",
      h("a", { href:"#/dados?" + repair }, "Remontar de " + proof.source));
  }
  if (!row.missing) return null;
  const query = prepare(row.source, "coleta");
  const fetch = h("a", { href: "#/dados?" + query }, "Preparar extração " + row.source);
  if (!row.derive_from) return fetch;
  query.set("abrir", "reamostrar");
  query.set("fonte", row.derive_from);
  return h("div", {}, fetch, " · ", h("a", { href: "#/dados?" + query }, "Derivar de " + row.derive_from));
}

export function statusDetail(r, selection) {
  const state = r.eligible ? r.exploratory ? "Exploratório" : "Elegível" : "Fora da fila";
  const reasons = (r.reasons || []).map(v => v.message);
  return h("div", {}, h("strong", { class: !r.eligible ? "warn" : "" }, state),
    reasons.length ? h("div", {}, reasons[0]) : null,
    sourceAction(r, selection),
    (reasons.length > 1 || r.limitations?.length) ? h("details", {},
      h("summary", {}, "Conferir restrições"), h("ul", {}, [...reasons.slice(1), ...(r.limitations || [])].map(t => h("li", {}, t)))) : null,
    r.tested_before && h("small", { class: "muted" }, "Há teste anterior. O reuso exige identidade idêntica."));
}

export function methodDetail(r) {
  const m = r.method;
  const costs = r.costs;
  return h("details", { class: "method-description" }, h("summary", {}, r.variant || "Regras da estratégia"),
    m && Object.entries(m).map(([name, text]) => h("p", {}, h("strong", {}, name + " · "), text)),
    r.volume && h("p", {}, "Volume VWAP · " + r.volume + (r.first_real ? " · real desde " + r.first_real : "")),
    h("p", {}, "Parâmetros · " + Object.entries(r.params).map(([k, v]) => k + "=" + v).join(" · ")),
    h("p", {}, "Capital " + fmt.num(costs.initial_equity) + " · " + (r.financial?.currency || "moeda a confirmar") +
      " · comissão por lado " + fmt.num(costs.commission_per_lot) + " · slippage " + costs.slippage_points + " pts"),
    r.financial && h("p", {}, [r.financial.server || "Servidor não comprovado", r.financial.observed_at,
      r.financial.historical ? "Vigência histórica documentada" : "Vigência histórica desconhecida"].filter(Boolean).join(" · ")));
}

function methodButton(row) {
  const label = row.variant || "Regras da estratégia";
  function open() {
    const body = methodDetail(row);
    const close = h("button", { onclick: () => dialog.close() }, "Fechar ficha");
    const dialog = h("dialog", { class: "method-sheet", "aria-label": "Ficha operacional" },
      h("div", { class: "toolbar" }, h("h2", {}, row.name + " · " + row.symbol + " " + row.target),
        h("span", { class: "spacer" }), close),
      h("p", { class: "hint" }, label + " · fonte " + row.source + " · relógio da série"),
      h("div", { class: "sheet-fields" }, [...body.children].slice(1)));
    document.body.append(dialog);
    const onChange = () => dialog.close();
    window.addEventListener("hashchange", onChange);
    dialog.addEventListener("close", () => {
      window.removeEventListener("hashchange", onChange);
      dialog.remove();
    }, { once: true });
    dialog.showModal();
  }
  return h("button", { class: "method-open", onclick: open, title: "Ler regra de compra, venda, proteção e custo" }, label);
}

function missingSeries(data, submit) {
  if (!submit || data.forward || data.request.strict) return null;
  const targets = new Map();
  for (const row of data.details) {
    if (row.missing && row.derive_from && !row.incompatible)
      targets.set(JSON.stringify([row.symbol, row.source]),
        { symbol: row.symbol, base: row.derive_from, target: row.source });
  }
  if (!targets.size) return null;
  const items = [...targets.values()];
  const range = data.request.date_from || data.request.date_to;
  const full = h("input", { type:"checkbox", onchange: () => { approve.checked = false; sync(); } });
  const selected = () => items.filter(item => item.box.checked).map(({symbol, base, target}) =>
    ({ symbols:[symbol], base, targets:[target], complete_only:true, new_only:true,
      ...(range && !full.checked ? { start:data.request.date_from, end:data.request.date_to } : {}) }));
  const approve = h("input", { type:"checkbox", onchange:sync });
  const make = h("button", { disabled:true, onclick:()=>{ if (approve.checked) submit(selected()); } },
    "Montar selecionadas e revisar");
  function sync() {
    const n = selected().length;
    make.disabled = !approve.checked || !n;
    make.textContent = "Montar selecionadas e revisar (" + n + ")";
  }
  const boxes = items.map(item => {
    item.box = h("input", { type:"checkbox", checked:true, onchange:()=>{approve.checked=false; sync();} });
    return h("label", {class:"chip"},item.box, " " + item.symbol + " " + item.base + " → " + item.target);
  });
  sync();
  return h("details", {class:"derive-missing"},
    h("summary", {}, "Montar séries ausentes da base local · " + items.length),
    range && h("label", {class:"check"}, full, "Montar toda a origem, inclusive fora do período pedido"),
    h("p", {class:"hint"}, (range ? "Período do pedido de " + (data.request.date_from || "início da base") +
      " a " + (data.request.date_to || "fim da base") + ". Para ampliar a montagem, marque a opção acima." :
      "Toda a origem de cada ativo. A interseção, quando pedida, será revista após a montagem.") +
      " Um destino por vez. Só blocos completos. " +
      "A montagem grava séries novas para estudo. O spread é o menor do período. Sem coleta ou negociação. " +
      "A revisão será refeita antes de permitir o backtest."),
    h("div", {class:"toolbar wrap"}, boxes),
    h("div", {class:"toolbar wrap"}, h("label", {class:"check"}, approve, "Autorizo criar as séries selecionadas"), make));
}

function quoteQuality(proof, quality) {
  const status = proof?.state;
  let label = "Grade da janela não comprovada";
  if (status === "verified") label = "Grade conferida · " + fmt.int(proof.expected) + " aberturas";
  if (status === "continuous") label = "Intervalo contínuo na janela";
  if (status === "mismatch") label = fmt.int(proof.unaccounted) + " sem barra · " + fmt.int(proof.outside) + " fora da grade";
  if (status === "unresolved") label = fmt.int(proof.unaccounted) + " intervalos sem barra · " +
      fmt.int(proof.outside) + " fora do alinhamento";
  return h("div", {class:["continuous","verified"].includes(status) ? "" : "warn"}, label,
    h("details", {class:"hint"}, h("summary", {}, "Relatório da série"), qualityText({quality}),
      proof?.document_sha256 && h("div", {}, "Documento · " + proof.document_sha256.slice(0,12)),
      h("div", {}, status === "verified" ? "Conferência pelo boletim histórico. Aberturas verificadas no recorte." :
        "O relatório de blocos abrange a série. O intervalo da janela, sozinho, não certifica o calendário da fonte.")));
}

// A revisão separa o primeiro impedimento das restrições adicionais de cada linha.
const causeNames = {
  target: "tempo incompatível", unreadable: "erro de leitura", missing: "sem barras",
  sample: "amostra curta", session: "sem abertura na sessão", resolution: "resolução insuficiente",
  alignment: "blocos sem alinhamento", chronology: "ordem das barras", derivation: "montagem sem prova",
  volume: "volume insuficiente", quality: "qualidade da série", common: "sem janela comum",
  contract_required: "especificação ou lote incompatível", contract: "contrato ausente",
  invalid_contract: "contrato ou custo inválido", evidence: "evidência incompleta"
};

function exclusionGuide(data, filter, contracts) {
  if (!data.excluded) return null;
  const items = Object.entries(data.counts).filter(([key,n]) => key !== "eligible" && n > 0)
    .sort(([a,x],[b,y]) => y-x || a.localeCompare(b));
  const label = ([key, n]) => fmt.int(n) + " · " + (causeNames[key] || key);
  for (const item of items) filter.append(h("option", {value:"cause:" + item[0]}, label(item)));
  const hasContracts = contracts && items.some(([key]) => ["contract","contract_required","invalid_contract"].includes(key));
  return h("div", {class:"batch-exclusions"},
    h("p", {}, h("strong", {}, "Fora da fila por motivo principal"), " — ", items.map(label).join(" / ")),
    h("div", {class:"toolbar wrap"},
      h("span",{class:"hint"}, "Filtre por motivo para conferir as linhas. O filtro não altera a fila."),
      hasContracts && h("button", {type:"button", onclick:()=>{
        contracts.open = true;
        contracts.querySelector("summary").focus({preventScroll:true});
        contracts.scrollIntoView({block:"center"});
      }}, "Conferir contratos dos ativos")));
}

export function batchReview(data, confirm, back, prepare = null, contracts = null) {
  const { details, matrix, quality } = data;
  const body = h("div", { class: "batch-grid" }), note = h("span", { role: "status" });
  const filter = h("select", { "aria-label": "Filtrar revisão", onchange: () => { page = 0; draw(); } },
    h("option", { value: "all" }, "Todas as combinações"),
    h("option", { value: "run" }, "Entram na fila"),
    h("option", { value: "out" }, "Fora da fila"));
  const guide = exclusionGuide(data, filter, contracts);
  const prev = h("button", { onclick: () => { --page; draw(); } }, "Anteriores");
  const next = h("button", { onclick: () => { ++page; draw(); } }, "Próximas");
  const size = 50;
  let page = 0;
  function draw() {
    const choice = filter.value;
    const rows = details.filter(r => {
      if (choice === "all") return true;
      if (choice === "run") return r.eligible;
      if (choice === "out") return !r.eligible;
      return !r.eligible && choice === "cause:" + r.reason;
    });
    const start = page * size;
    note.textContent = rows.length ? (start + 1) + " a " + Math.min(start + size, rows.length) + " de " + rows.length : "Sem combinações";
    prev.disabled = !page;
    next.disabled = start + size >= rows.length;
    clear(body, table([
      { label: "Robô", value: r => r.name },
      { label: "Série / fonte", wrap: true, value: r => r.symbol + " " + r.target + " · " + r.source +
         (r.offline_derivation ? " montada de " + r.offline_derivation.source : "") },
      { label: "Método e risco", wrap: true, value: methodButton },
      { label: "Barras e período no servidor", value: r => r.window.rows ?
        h("div", {}, fmt.int(r.window.rows) + " barras", h("div", {}, coverageText(r.window))) : "Sem barras" },
      { label: "Qualidade", value: r => r.window.rows ? quoteQuality(r.quote_check,quality[matrix[r.index].coverage?.key]) : "Indisponível" },
      { label: "Situação", wrap: true, value: row => statusDetail(row, data.request) }
    ], rows.slice(start, start + size), { maxHeight: "26rem" }));
  }
  draw();
  const limit = data.cost_limits;
  return [h("h3", {}, "Revisão do lote · Backtests locais"), windows(data.forward),
    h("p", { role: "status" }, h("strong", {}, data.eligible + " de " + data.requested + " na fila"),
      " · " + data.excluded + " fora da fila · uso exploratório em " + data.exploratory + " · " +
      fmt.int(data.planned_bars) + " barras previstas · " + (data.request.resume ? "reuso se idêntico" : "recalcular")),
    guide,
    data.clock && h("p",{class:data.study_clock ? "notice" : "hint"}, clockText(data.clock) +
      (data.study_clock ? " · declarado só neste ensaio · " + data.study_clock.source : "")),
    data.study_costs && h("p", { class:"notice" }, "Premissas do lote · " + data.study_costs.account_currency +
      " · comissão por lote e por lado " + fmt.num(data.study_costs.commission_per_lot,8) +
      " · slippage " + fmt.num(data.study_costs.slippage_points,8) + " pontos."),
    data.study_risk_pct && h("p", { class:"notice" }, "Risco deste ensaio · " + fmt.num(data.study_risk_pct, 6) +
      "% por operação nas estratégias de risco proporcional."),
    (data.request.methods?.length > 0 || data.request.gradients?.length > 0 || data.request.parameter_grid) && h("p", { class: "hint" }, "Combinações de origem " + data.base_count +
      " · Referências e variações distintas " + data.requested + " · Fontes " + data.sources + " · Confira o orçamento abaixo."),
    incompatibilities(data), missingSeries(data, prepare),
    limit.max_jobs > 0 && data.eligible > limit.max_jobs && h("p", { class: "warn" },
      "O teto de " + limit.max_jobs + " trabalhos pode interromper a fila. Divida o lote ou retome o checkpoint."),
    data.trade_from && h("p", {}, "Período comum · aquecimento de " + data.begin + " até " + data.trade_from +
      " · fechamento limite " + data.finish + " no servidor."),
    h("p", { class: "hint" }, "Um teste por vez · reserva de disco " + limit.min_free_mb + " MB" +
      (limit.max_jobs ? " · até " + limit.max_jobs + " testes" : "") + (limit.max_seconds ? " · até " + limit.max_seconds + " s" : "") +
      " · ID " + data.review_id.slice(0, 12)),
    !data.eligible && h("p", { class: "warn" }, "Sem trabalho elegível. Corrija as restrições e revise novamente."),
    h("div", { class: "toolbar wrap" }, filter, prev, note, next), body,
    h("div", { class: "toolbar" }, confirm, back)];
}
