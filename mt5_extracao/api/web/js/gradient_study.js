import { clear, h, fmt, table } from "./core.js";
import { gradientReport } from "./gradient_report.js";
import { assessmentButton } from "./run_evidence.js";
import { cyclePanel } from "./ultra_cycles.js";

const clip = s => s.slice(0, 12);

function download(file) {
  const blob = new Blob([JSON.stringify(file, null, 2)], {type:"application/json"});
  const href = URL.createObjectURL(blob);
  const link = h("a", {download:"ultrapreset-pesquisa-" + clip(file.signature) + ".json", href});
  link.click();
  setTimeout(() => URL.revokeObjectURL(href), 60000);
}

function method(row) {
  const rules = [row.orientation, row.entry, row.profit_exit, row.protection, row.partial_exit_plan];
  const config = row.composition?.bar_policy.gradient;
  const title = (row.name || row.strategy) + " · " + row.gradient;
  const summary = config ? config.levels + (config.levels === 1 ? " adição" : " adições") + " · " +
    (config.unit === "milli_atr" ? fmt.num(config.distance/1000,3) + " ATR" : config.distance + " pts") +
    " · " + fmt.num(row.risk_pct, 4) + "%" : "Regras · risco " + fmt.num(row.risk_pct,4) + "%";
  return h("div", {}, h("strong", {}, title),
    !config && h("div", {class:"hint"}, rules.join(" · ")),
    h("details", {class:"gradient-facts"}, h("summary", {title:"Mostrar regras da revisão"}, summary),
      h("p", {class:"hint"}, "Livro " + clip(row.run_id) + " · " + rules.join(" · ")),
      Object.entries(row.sheet || {}).map(([label,value]) =>
        h("p", {}, h("strong", {}, label + " · "), value))));
}

function tester({signature, demo, plan}) {
  if (!demo?.allowed) return h("details", {}, h("summary", {}, "Por que o Tester DEMO está indisponível"),
    h("ul", {}, (demo?.issues || []).map(issue => h("li", {}, issue))));
  const day = h("input", {type:"date", "aria-label":"Dia da fita para a carteira salva"});
  const evidence = h("div", {role:"status"});
  return h("section", {}, h("h4", {}, "Conferir a mesma seleção no Strategy Tester DEMO"),
    demo.operational_contract && h("p", {class:"notice"},
      "Métodos personalizados no Tester DEMO. Gatilhos de entrada virtuais, proteção e parciais conferidas pelo diagnóstico. " +
      "A ordem a mercado só pode ser simulada na cotação que satisfaz o gatilho. As fases de stop-limit exigem barras distintas."),
    h("p", {class:"hint"}, "Um dia de ticks local. O passe técnico usa os custos de diagnóstico e capital de 100.000. " +
      "A conferência de revisões e prioridade não comprova equivalência financeira entre ticks e barras."),
    h("div", {class:"toolbar wrap"}, h("label", {class:"method-field"}, "Dia da fita", day),
      assessmentButton("Testar a carteira salva em DEMO", () => {
        if (!day.value) throw new Error("Informe o dia da fita local.");
        if (!window.confirm("Iniciar passe isolado no Tester DEMO?\n" + plan.scope.symbol + " " + plan.scope.timeframe +
          " · " + day.value + " · " + plan.routes.length + " revisões · " + clip(signature) +
          "\nA seleção será reproduzida integralmente. Sem ativação de negociação.")) return null;
        return {action:"ultra_research_tester", signature, day:day.value, acknowledge:true,
          ...(demo.operational_contract ? {operational_contract:demo.operational_contract} : {})};
      }, result => {
        const report = result.result?.cycle_report;
        if (!result.research || result.research.signature!==signature) throw new Error("Vínculo com a pesquisa ausente.");
        clear(evidence, h("p", {class:"notice"}, "Seleção conferida · " + result.research.participants.length +
          " revisões · tentativa " + clip(result.attempt)),
          report ? cyclePanel([{...report, attempt:clip(result.attempt), issues:result.result.issues}]) :
            h("p", {class:"warn"}, result.result?.gradient_error || "Falta conciliar os ciclos do Tester."),
          h("button", {onclick:()=>download({receipt:result.research, signature:result.research.receipt})}, "Guardar vínculo do passe"));
      }, "/api/backtests/tester")), evidence);
}

export function gradientStudy({scope, rows, recent, truncated}) {
  const output = h("div", {class:"gradient-report", role:"status"});
  const cap = h("input", {type:"number", value:1, min:0.01, max:1, step:0.01, required:true,
    "aria-label":"Limite de risco da carteira de pesquisa (%)"});
  const count = h("span", {class:"hint", role:"status"});
  const rank = rows.map(() => h("span"));
  let order = [0];
  const checks = rows.map((row,i) => h("input", {type:"checkbox", checked:!i, disabled:!i,
    "aria-label":"Incluir " + row.strategy + " · " + row.gradient + " · " + clip(row.run_id), onchange:refresh}));
  function selected() {return order.map(i => rows[i]);}
  function refresh() {
    order = order.filter(i => checks[i].checked);
    checks.forEach((c, i) => {
      if (c.checked && !order.includes(i)) order.push(i);
    });
    checks.forEach((c, i) => {
      rank[i].textContent = c.checked ? String(1 + order.indexOf(i)) : "—";
      c.disabled = !i || (!c.checked && order.length >= 32);
    });
    count.textContent = order.length + " de " + rows.length + " selecionadas";
    clear(output);
  }
  function mark(all) {
    order = [0];
    checks.forEach((control, i) => { control.checked = !i || all; });
    refresh();
  }
  cap.addEventListener("input", refresh);
  refresh();
  function request() {
    const members = selected().map(({run_id, subject}) => ({run_id, subject}));
    if (members.length < 2 || members.length > 32) throw new Error("Selecione de duas a 32 revisões.");
    if (!cap.validity.valid) throw new Error("Confira o teto de 0,01% até 1%.");
    return {action:"ultra_research", members, cap_bp:Math.round(cap.valueAsNumber*100)};
  }
  const verify = signature => assessmentButton("Reproduzir " + clip(signature),
    {action:"ultra_research_verify", signature}, show);
  function show(file) {
    const {signature, plan, verified} = file, r = plan.report;
    const admitted = plan.routes.map((v,i) => ({...v, ...r.participants[i]}));
    const money = plan.scope.currency || "moeda não declarada";
    clear(output, h("h4", {}, (verified ? "Reprodução conferida · " : "UltraPreset de pesquisa salvo · ") + clip(signature)),
      h("p", {class:"notice"}, plan.scope.symbol + " · " + plan.scope.timeframe + " · " +
        fmt.isoDate(plan.scope.start) + " a " + fmt.isoDate(plan.scope.end) + " · " + money + " · pesquisa por barras"),
      h("div", {class:"gradient-totals"}, [
        ["Ciclos admitidos", r.cycles + " de " + r.source_cycles],
        ["Pico de ciclos reservados", r.peak_cycles],
        ["Líquido", fmt.signed(r.net), fmt.signClass(r.net)],
        ["DD máximo realizado", fmt.num(r.closed_drawdown_pct, 2) + "%", r.closed_drawdown_pct > 0 ? "bad" : ""]
      ].map(([label,value,sign])=>h("div", {}, h("span", {class:"hint"}, label), h("strong", {class:sign || ""}, value)))),
      h("p", {class:"hint"}, "Teto " + fmt.num(plan.request.cap_bp/100,2) + "% · reserva máxima " +
        fmt.num(r.reserved_peak,2) + " · lotes reservados até " + fmt.num(r.lots_reserved_peak,4) +
        " · vetos por risco " + (r.blocked.risk||0) + " · por margem " + (r.blocked.margin||0)),
      r.margin_known ? null : h("p", {class:"warn"}, "Margem sem referência completa. A projeção não comprova que a conta suportaria os lotes."),
      gradientReport(admitted, method),
      h("div", {class:"toolbar wrap"}, verify(signature),
        h("button", {onclick:()=>download(file)}, "Exportar UltraPreset de pesquisa")), tester(file));
  }
  const section = h("details", {class:"gradient-study"},
    h("summary", {}, "Reunir Gradientes no UltraPreset de pesquisa · " + scope.symbol + " " + scope.timeframe),
    h("p", {class:"hint"}, "A primeira prioridade é a revisão aberta. As demais seguem a ordem de seleção. " +
      "Para mudar uma prioridade, desmarque e marque de novo. " +
      "A carteira reproduz e grava cada revisão na mesma série e conserva os lotes originais. " +
      "Reserva o ciclo completo até confirmar a saída. Pesquisa por barras, sem autorização para operar ou aprovação econômica."),
    truncated ? h("p",{class:"warn"},"A lista considera até 192 execuções recentes da janela e a revisão aberta.") : null,
    h("div", {class:"toolbar wrap"},
      rows.length <= 32 ? h("button", {onclick:()=>mark(true)}, "Marcar todas as revisões") :
        h("span", {class:"hint"}, "Escolha até 32 revisões desta lista."),
      h("button", {onclick:()=>mark(false)}, "Limpar revisões adicionais")),
    table([
      {label:"Usar",value:v=>v.check}, {label:"Prioridade",num:true,value:v=>v.rank},
      {label:"Estratégia, Gradiente e regras",wrap:true,value:method}
    ], rows.map((r,i)=>({...r,check:checks[i],rank:rank[i]})), {maxHeight:"22rem"}),
    h("div", {class:"toolbar wrap"}, h("label", {class:"method-field"}, "Risco conjunto (%)", cap), count,
      assessmentButton("Reproduzir e montar carteira", request, show)),
    recent.length ? h("div",{class:"toolbar wrap"},"Carteiras salvas",recent.map(verify)) : null, output);
  return section;
}
