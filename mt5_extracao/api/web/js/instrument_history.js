import { api, clear, errorBox, fmt, h, table } from "./core.js";

const url = "/api/data/contracts/history";

function download(data) {
  const file = new Blob([JSON.stringify(data, null, 2)], { type: "application/json" });
  const href = URL.createObjectURL(file);
  h("a", { href, download: "vigencia-contrato.json" }).click();
  setTimeout(() => URL.revokeObjectURL(href), 1000);
}

function withCharges(template) {
  const deals = {};
  for (const leg of ["buy_entry", "buy_exit", "sell_entry", "sell_exit"])
    deals[leg] = { line:null, at:null, quote:null, price:null, volume:null, commission:null, fee:null };
  const charges = { report_sha256:null, commission_per_lot:null, slippage_points:null, deals };
  download({ ...template, execution_profile:{ ...template.execution_profile, charges } });
}

function withSchedule(template, charges) {
  const quote_schedule = {clock:"server", document_sha256:null,
    week:{mon:[],tue:[],wed:[],thu:[],fri:[],sat:[],sun:[]}, exceptions:{}};
  const note = {...template,execution_profile:{...template.execution_profile,quote_schedule}};
  if (charges) withCharges(note);
  else download(note);
}

function schedule(grid) {
  if (!grid) return null;
  const week = {mon:"Segunda",tue:"Terça",wed:"Quarta",thu:"Quinta",fri:"Sexta",sat:"Sábado",sun:"Domingo"};
  return h("details", {}, h("summary", {}, "Grade documentada de cotação · " +
      Object.keys(grid.exceptions).length + " exceções"),
    h("p", {class:"hint"}, "Relógio do servidor · fim exclusivo · documento " + grid.document_sha256.slice(0,16)),
    table([{label:"Dia", value:r=>week[r[0]]||r[0]},
           {label:"Cotação", value:r=>r[1].map(v=>v.join(" a ")).join(" · ") || "Fechado"}],
          [...Object.entries(grid.week), ...Object.entries(grid.exceptions).sort()], {maxHeight:"210px"}));
}

function reviewedTerms(data) {
  const spec = data.specification, terms = data.execution_profile, charges = terms.charges;
  const rows = ["buy", "sell"].map(key => ({ ...terms.reference[key], key }));
  const unit = value => String(value).replace(".", ",");
  return h("div", {},
    h("p", {}, "Ponto " + unit(spec.point) + " · tick " + unit(spec.tick_size) + " = " + data.currency +
      " " + unit(spec.tick_value) + " por lote · volume " + unit(spec.volume_min) + " a " +
      unit(spec.volume_max) + " em passos de " + unit(spec.volume_step) +
      " · distância mínima " + terms.stops_level + " pts · congelamento " + terms.freeze_level + " pts"),
    table([
      { label: "Referência", value: r => r.key === "buy" ? "Compra" : "Venda" },
      { label: "Lotes", num:true, value:r => unit(r.volume) },
      { label: "Cotação", num:true, value:r => fmt.num(r.price, spec.digits) },
      { label: "Variação", num:true, value:r => unit(r.distance) },
      { label: "Ganho", num:true, value:r => fmt.money(r.gain, data.currency) },
      { label: "Perda", num:true, value:r => fmt.money(-r.loss, data.currency) },
      { label: "Taxa", num:true, value:r => terms.margin_rates.fixed ? unit(terms.margin_rates[r.key]) + "×" : "Variável" },
      { label: "Margem", num:true, value:r => fmt.money(r.margin, data.currency) },
    ], rows),
    h("p", {class:"hint"}, "Conhecido em " + data.documented_at + " · alavancagem 1 para " + terms.leverage +
      " · spread de " + fmt.int(data.spread_profile.ticks) + " ticks em " + data.spread_profile.days + " dias."),
    schedule(terms.quote_schedule),
    !terms.margin_rates.fixed && h("p", {class:"warn"}, "Margem variável. As referências só permitem estimativa exploratória."),
    h("p", {class:"hint"}, charges ? "Extrato declarado · " + data.currency + " " + unit(charges.commission_per_lot) +
      " por lote por lado · deslizamento " + unit(charges.slippage_points) + " pts." :
      "Sem extrato. Comissão ou deslizamento zero mantém o estudo em modo exploratório."));
}

export function historicalTerms(selection, changed) {
  let token = 0;
  const view = h("div", { role: "status" });
  const section = h("details", { class: "section" },
    h("summary", {}, "Vigência documentada do contrato"),
    h("p", { class: "hint" }, "Use um boletim da época e uma calibração anterior ao estudo, com horários ISO e fuso. " +
      "Valores médios e de abertura usam 24 horas do servidor, em pontos. Em margin_rates, informe a moeda base e os multiplicadores dos dois lados. Se a margem for variável, marque fixed como falso e use null para buy e sell. Não inclua login, senhas ou dados pessoais."),
    h("button", { onclick: load }, "Consultar histórico da seleção"), view);
  section.ontoggle = () => { if (section.open) load(); else ++token; };

  async function load() {
    const id = ++token;
    const symbols = [...new Set(selection())];
    if (symbols.length !== 1) {
      clear(view, "Selecione um único ativo da base e consulte o histórico.");
      return;
    }
    const symbol = symbols[0];
    const valid = () => id === token && view.isConnected;
    function checkSelection() {
      const current = [...new Set(selection())];
      if (current.length !== 1 || current[0] !== symbol)
        throw new Error("A seleção mudou. Consulte o histórico novamente antes de registrar.");
    }
    clear(view, "Lendo o histórico de " + symbol + "…");
    try {
      const data = await api(url + "?" + new URLSearchParams({ symbol }));
      if (!valid()) return;
      checkSelection();
      let request = 0;
      const review = h("div", { role: "status" });
      const input = h("input", { type: "file", accept: ".json,application/json",
        "aria-label": "Boletim histórico em JSON" });
      input.onchange = async () => {
        const current = ++request;
        clear(review);
        try {
          checkSelection();
          const file = input.files[0];
          if (!file) return;
          if (file.size > 65536) throw new Error("O arquivo deve ter até 64 KiB.");
          const raw = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(await file.arrayBuffer());
          if (!valid() || current !== request) return;
          const body = { symbol, document: raw };
          const preview = await api(url, { method:"POST", body });
          if (!valid() || current !== request) return;
          checkSelection();
          const accept = h("input", { type:"checkbox", onchange: () => { save.disabled = !accept.checked; } });
          const save = h("button", { disabled:true, onclick: async () => {
            try {
              checkSelection();
              if (!accept.checked || !valid() || current !== request) return;
              save.disabled = accept.disabled = input.disabled = true;
              const result = await api(url, { method:"POST", body:{ ...body, review_id:preview.review_id, attested:true } });
              changed();
              if (valid()) {
                clear(review, "Vigência registrada para " + symbol + " · " + result.revision + ". Faça uma nova revisão do lote.");
                input.disabled = false;
              }
            } catch (error) {
              if (valid()) { clear(review, errorBox(error)); input.disabled = false; }
            }
          }}, "Registrar vigência local");
          clear(review,
            h("p", {}, symbol + " · " + preview.server + " · " + preview.currency + " · " + preview.bulletin),
            h("p", {class:"hint"}, "Aplicável a partir de " + preview.earliest + " até antes de " + preview.valid_to +
              ". Impressão SHA-256 do arquivo · " + preview.sha256),
            reviewedTerms(preview),
            h("details", {}, h("summary", {}, "Conferir todos os campos do arquivo"),
              h("pre", { class:"mono" }, JSON.stringify(preview,null,2))),
            preview.revision ? h("p", {}, "Boletim já registrado · " + preview.revision) :
              h("div", { class:"toolbar wrap" },
                h("label", { class:"check" }, accept, " Conferi a vigência, os custos e o documento de origem de " + symbol + "."), save));
        } catch (error) { if (valid() && current === request) clear(review, errorBox(error)); }
      };
      clear(view,
        h("p", {}, symbol + " · " + (data.server || "Sem servidor de origem") + " · " +
          data.items.length + " de " + data.count + " revisões"),
        table([{ label:"Conhecido em", value:r => r.known_at },
          { label:"Vigência em UTC", value:r => r.valid_from ? r.valid_from + " até " + (r.valid_to || "em aberto") : "Só observação" },
          { label:"Fonte", wrap:true, value:r => r.source }, { label:"Revisão", value:r => r.revision_id.slice(0,12) }],
          data.items, { maxHeight:"220px", empty:"Sem histórico de contrato." }),
        data.clock.offset_state === "unknown" && h("p", { class:"warn" }, "Deslocamento do relógio da base ainda desconhecido."),
        data.server ? h("div", {class:"toolbar wrap"},
          h("button", { onclick: () => download(data.template) }, "Baixar modelo em branco"),
          h("button", { onclick: () => withCharges(data.template) }, "Baixar modelo com extrato de custos"),
          h("button", { onclick: () => withSchedule(data.template, false) }, "Baixar modelo com grade de cotação"),
          h("button", { onclick: () => withSchedule(data.template, true) }, "Baixar modelo com grade e extrato"),
          h("label", {}, "Conferir boletim ", input)) :
          h("p", { class:"warn" }, "Confirme a origem da base antes de importar o boletim."),
        h("p", {class:"hint"}, "Para documentar comissão ou deslizamento zero, inclua no modelo com extrato o SHA-256 e as linhas das duas operações anteriores ao boletim. " +
          "Em cada negócio, indique a hora com fuso, volume, preço cotado do lado executável, preço realizado, comissão com sinal e taxa extra."),
        h("details", {class:"hint"}, h("summary", {}, "Como preencher a grade de cotação"),
          h("p", {}, 'Em quote_schedule, informe o SHA-256 do documento e a semana de cotação do servidor. Use ["09:00","12:00"] ' +
            'para cada intervalo. O fim é exclusivo. Divida à meia-noite e use 24:00 para o fim do dia. ' +
            'Em exceptions uma data AAAA-MM-DD substitui o dia inteiro. Use [] para um fechamento.'),
          h("p", {}, "A grade confere aberturas de barra. Não preenche falhas nem concede permissão de negociação.")),
        h("p", {class:"hint"}, "Uma declaração local não autentica a fonte nem altera a especificação atual. " +
          "A confirmação só acrescenta a revisão ao histórico. Preserve o documento original."),
        review);
    } catch (error) { if (valid()) clear(view, errorBox(error)); }
  }
  return section;
}
