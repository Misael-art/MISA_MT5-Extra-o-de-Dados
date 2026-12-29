import { api, clear, errorBox, fmt, h, table } from "./core.js";
import { assessmentButton } from "./run_evidence.js";

const base = "/api/backtests/ultra/";
const names = {
  preparing: "Conferindo dados", ready: "Aguardando confirmação", reserved: "Perfil reservado",
  compiling: "Compilando", testing: "Em teste", collecting: "Conferindo o diário", interrupted: "Interrompido",
  verified: "Conferência técnica concluída", failed: "Falha de preparação", abandoned: "Preparação interrompida",
  diverged: "Divergências", insufficient: "Sem posições simultâneas suficientes",
};
const issues = {
  equity_schema: "Versão do patrimônio", equity_coverage: "Medição de patrimônio incompleta",
  latency_coverage: "Distribuição de latência incompleta", latency_schema: "Versão da medição",
  decision_coverage: "Sinais, barras ou ordem de prioridade", cycle_coverage: "Ciclos por tick",
  deadline: "Tempo de decisão", signal_reuse: "Cálculos compartilhados", margin: "Margem",
  complete_tape: "Fita de ticks", real_ticks_report: "Cobertura integral não comprovada no relatório",
  account_contract: "Conta ou unidades", portfolio_journal: "Diário de reservas", failed_entry: "Envio não confirmado",
  preset_file: "Arquivo do Ultra", preset_binding: "Fonte, binário ou revisão", module_inputs: "Parâmetros",
  failed_management: "Proteção ou saída não confirmada", risk_and_margin: "Reserva de risco e margem",
  condition_ticket: "Gatilho da posição diferente da projeção",
  projection_mismatch: "Operações diferentes da projeção",
  portfolio_attribution: "Conciliação por posição", tester_report: "Negócios no relatório",
  tester_report_orders: "Ordens no relatório", cash_and_equity: "Saldo e patrimônio",
  settled_portfolio: "Posições ou pedidos no fechamento",
};
function measurements(result) {
  const { performance: p, attribution: delta, margin, sync, native_ticks: ticks } = result;
  const money = n => fmt.num(n / 100) + " " + result.currency;
  return h("div", {},
    result.issues.length ? h("p", { class: "warn" },
      "Conferir · " + result.issues.map(item => issues[item] || item).join(" / ")) : null,
    h("p", {}, result.deals + " negócios · " + result.orders + " ordens · pico de " + result.peak +
      " posições · saldo final " + money(result.cash)),
    h("p", {}, "Pico de margem " + money(margin.peak_cents) + " · menor margem livre " +
      money(margin.lowest_free_cents) + " · pico do risco solicitado " + money(margin.maximum_planned_risk_cents)),
    h("p", {}, "Ticks observados " + ticks.observed_ticks + " de " + ticks.expected_ticks +
      " · cobertura declarada no relatório " + (result.real_pct == null ? "ausente" : fmt.num(100 * result.real_pct) + "%") +
      " · " + sync.bars + " decisões por participante somadas · " + sync.proposals + " propostas"),
    h("p", {}, "Maior duração por tick comum " + fmt.num(p.tick_max_us / 1000) + " ms · na virada de barra " +
      fmt.num(p.bar_max_us / 1000) + " ms · " + (p.late_bars + p.late_ticks) + " atrasos · " +
      p.reads + " leituras de série · " + p.cached + " cálculos de sinal reaproveitados"),
    p.equity && h("p", {}, "Maior queda do patrimônio " + fmt.num(100*p.equity.drawdown) + "% · de " +
      money(p.equity.from_cents) + " para " + money(p.equity.trough_cents) + " · " + p.equity.samples + " observações"),
    p.latency && table([{label:"Ciclo",value:r=>r[0]}, {label:"Amostras",value:r=>r[1].samples},
      ...[50,95,99].map(q=>({label:"p"+q+" até (µs)", value:r=>r[1]["p"+q+"_upper_us"]??"—"}))],
      [["Tick",p.latency.tick],["Virada de barra",p.latency.bar]]),
    sync.pool_bars ? h("p", {}, "Grupos · " + Object.values(sync.pool_bars).reduce((a,b)=>a+b,0) +
        " decisões conferidas · " + Object.values(sync.lower_priority).reduce((a,b)=>a+b,0) +
        " ocorrências simultâneas de menor prioridade · " + Object.keys(sync.selected).length +
        " condições distintas com precedência. Consulte as origens e as decisões de entrada no recibo.") : null,
    ticks.first_divergence || sync.first ? h("details", {}, h("summary", {}, "Primeiras divergências"),
      h("pre", {}, JSON.stringify({ ticks: ticks.first_divergence, sinais: sync.first }, null, 2))) : null,
    delta && h("div", {}, h("h5", {}, "Projeção e carteira no Tester"),
      h("p", {}, "Diferença " + money(delta.delta) + " · " + delta.matched + " pares · " +
        delta.study_only + " só na projeção · " + delta.native_only + " só no Tester"),
      delta.differences && Object.entries(delta.differences).map(([field, n]) =>
        h("p", { class:"warn" }, ({entry_msc:"Hora de entrada", exit_msc:"Hora de saída", steps:"Volume",
          fills:"Sequência de preenchimentos", costs:"Custos", net:"Líquido", peak:"Pico de posições", overlap:"Sobreposição",
          study_only:"Só na projeção", native_only:"Só no Tester"}[field] || field) + " · " + n)),
      table([{ label: "Participante", value: r => r.key },
        { label: "Projeção", value: r => money(r.study || 0) }, { label: "Tester", value: r => money(r.native || 0) },
        { label: "Diferença", value: r => money(r.delta || 0) }], delta.by_owner)));
}

function monitoring(data, day) {
  const states = Object.entries(data.conditions);
  const body = h("div");
  function render(start) {
    clear(body, table([{label:"Responsável.condição",value:r=>r[0]}, {label:"Estado",value:r=>r[1].state},
      {label:"Janelas favoráveis seguidas",value:r=>r[1].consecutive}],states.slice(start,start+50)),
      h("div",{class:"toolbar"},h("button",{disabled:start===0,onclick:()=>render(start-50)},"Anteriores"),
        h("button",{disabled:start+50>=states.length,onclick:()=>render(start+50)},"Próximas")));
  }
  render(0);
  return h("details",{},h("summary",{},"Monitoramento de pesquisa · "+data.state+" · "+data.windows+" janelas encerradas"),
    data.technical && h("p",{class:"warn"},"Última tentativa · "+(names[data.technical]||data.technical)),
    h("p",{},"Requalificação exige duas janelas favoráveis consecutivas. Suspensão se aplica à pesquisa. Nenhuma ordem é alterada."),
    ...data.reservations.map(r=>h("p",{},day(r.start)+" até "+day(r.end)+" (exclusivo) · "+(r.phase || (r.evaluated?"avaliada":"pendente"))+
      (r.review_after && !r.evaluated?" · avaliar a partir de "+day(r.review_after):""))),
    body);
}

function reserve(view, suggestion = {}) {
  const start = h("input",{type:"date",value:suggestion.start||""});
  const end = h("input",{type:"date",value:suggestion.end||""});
  const next = h("input",{type:"date",value:suggestion.next_end||""});
  const message = h("p");
  const request = () => ({action:"ultra_reserve",plan:view.id,start:start.value,end:end.value});
  return h("details",{},h("summary",{},"Registrar validação futura"),
    h("p",{},"Reserve antes da coleta. Uma única carteira por ativo, tempo e janela na base. Use 30 a 730 dias no relógio da série. A reserva fica registrada."),
    h("label",{},"Início ",start),h("label",{},"Fim exclusivo ",end),
    assessmentButton("Reservar janela futura",request,r=>clear(message,"Reserva registrada · "+r.design.slice(0,12))),
    h("details",{},h("summary",{},"Reservar duas janelas consecutivas"),
      h("p",{},"A segunda janela começa no fim exclusivo da primeira. O sistema só grava o par se ambas forem válidas."),
      h("label",{},"Fim exclusivo da segunda ",next),
      assessmentButton("Confirmar as duas janelas",()=>({...request(),next_end:next.value}),
        r=>clear(message,"Duas reservas registradas · "+r.design.slice(0,12)))),message);
}

function assessment(row) {
  const message = h("p");
  return h("div",{},assessmentButton("Avaliar reserva futura",{action:"ultra_assess",attempt:row.attempt},
    r=>clear(message,(r.passed?"Critérios de pesquisa atendidos":"Critérios de pesquisa insuficientes")+
      " · "+r.positions+" posições · "+r.block.sessions+" dias · p ajustado "+(r.block.p_adjusted??"indisponível")+
      " · queda do patrimônio " + fmt.num(100*r.equity.drawdown) + "% · cenário de custos adversos " +
      (r.adverse.passed ? "atendido" : "insuficiente") + " · sem autorização de negociação.")),message);
}

export function trialPanel(view) {
  const content = h("div");
  const section = h("details", {}, h("summary", {}, "Teste conjunto do Ultra em DEMO"), content);
  let ticket = 0;
  const screening = h("p",{class:"hint",role:"status"});
  section.append(screening);
  async function finished(result) {
    const s = result.screening;
    if (s) screening.textContent = "Validação futura · " + (s.state==="avaliada" ?
      (s.passed && s.adverse ? "critérios atendidos nesta janela" : "critérios insuficientes") :
      (s.reason || "pendente")) + " · sem autorização para operar.";
    await refresh();
  }
  async function refresh() {
    const id = ++ticket;
    clear(content, "Conferindo origem dos ticks e tentativas anteriores…");
    try {
      const status = await api(base + "attempts/" + view.id);
      if (id !== ticket || !section.isConnected) return;
      const items = status.attempts.map(row => {
        const save = (label, kind) => h("a", { class: "btn", href: base + "files/" + row.attempt + "/" + kind,
          download: "" }, label);
        const payload = { attempt: row.attempt, signature: row.signature };
        const confirm = h("input", { type: "checkbox" });
        const start = () => {
          if (!confirm.checked) throw new Error("Confirme este passe exclusivo no Tester DEMO.");
          confirm.checked = false;
          return { ...payload, action: "ultra_tester", acknowledge: true };
        };
        return h("section", { class: "section" },
          h("h4", {}, names[row.state] + " · " + fmt.dateTime(row.created) + " · " + row.attempt.slice(0, 12)),
          row.package && h("p", { class: "hint" }, "SHA-256 do arquivo destinado ao Expert · " + row.package),
          row.result && measurements(row.result),
          row.state === "verified" && row === status.attempts[0] && assessment(row),
          h("div", { class: "toolbar wrap" },
            row.package && save("Baixar Ultra para o Expert", "package"), row.result && save("Baixar recibo", "receipt"),
            row.can_recover && assessmentButton("Conferir arquivos sem repetir passe", {
              ...payload, action: "ultra_recover" }, finished)),
          row.state === "ready" && h("div", {},
            h("label", { class: "chip" }, confirm, "Confirmo um passe exclusivo em perfil privado do Tester DEMO. " +
              "O terminal pode sincronizar o histórico. Nenhuma ordem será enviada para a conta."),
            assessmentButton("Executar carteira no Tester", start, finished, "/api/backtests/tester")));
      });
      const estimate = status.estimate;
      const replay = h("p");
      const day = ms => new Date(ms).toISOString().slice(0,10);
      const ticksLink = Number.isFinite(view.start_msc) && Number.isFinite(view.end_msc) &&
        h("a", { class:"btn", href:"#/dados?"+new URLSearchParams({ abrir:"ticks", symbol:view.symbol,
          tf:view.timeframe, date_from:day(view.start_msc), date_to:day(view.end_msc-1) }) },
          "Preparar coleta dos ticks deste teste");
      clear(content,
        h("p", { class: "hint" }, "A preparação congela os ticks locais e o código. Cada confirmação abre uma sessão única. " +
          "O passe volta à janela de procura para conferir a execução conjunta. Sem aprovação econômica ou negociação."),
        h("button", { onclick: () => refresh() }, "Atualizar tentativas"),
        ticksLink, reserve(view,status.monitoring?.suggested), status.monitoring && monitoring(status.monitoring,day),
        status.warning ? h("p", { class: "warn" }, status.warning) : null,
        estimate && h("div", {},
          h("p", {}, estimate.rows + " ticks · aproximadamente " + fmt.num(estimate.per_tape * 2 / 1048576) +
            " MiB para as duas fitas, além do terminal, do histórico e dos diários."),
          assessmentButton("Preparar arquivo e fita de mercado", { action: "ultra_prepare", plan: view.id }, refresh)),
        h("p",{class:"hint"},"Para validar a repetição prepare uma nova fita e confirme o segundo passe. Uma tentativa interrompida admite apenas leitura dos arquivos."),
        assessmentButton("Comparar os dois últimos passes DEMO",{action:"ultra_replay",plan:view.id},
          r=>clear(replay,"Reprodução técnica conferida · "+r.signature.slice(0,12)+" · sem aceite econômico.")),replay,
        items);
    } catch (error) { if (id === ticket) clear(content, errorBox(error)); }
  }
  section.ontoggle = () => { if (section.open) refresh(); };
  return section;
}
