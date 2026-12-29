// Estudo e replay da carteira usam somente as evidências imutáveis da base da sessão.
import { api, clear, errorBox, fmt, h, table } from "./core.js";
import { assessmentButton } from "./run_evidence.js";
import { trialPanel } from "./ultra_tester.js";

const BASE = "/api/backtests/ultra/";
const refusal = {
  cap: "Teto da carteira", owner: "Posição já aberta", volume: "Lote acima do risco", margin: "Margem insuficiente",
  week_left: "Saldo da semana", peak_left: "Limite até o drawdown", daily: "Perda diária", weekly: "Perda semanal", drawdown: "Queda máxima", day_left: "Orçamento restante do dia",
};

function grouped(view, show) {
  const cap = h("input", { type:"number", min:"0.01", max:"1", step:"0.01", value:"1",
    "aria-label":"Teto da carteira de condições agrupadas em porcentagem" });
  return h("details", {class:"section"},
    h("summary", {}, "Projetar o catálogo com risco compartilhado"),
    h("p", {}, "BB/RSI e Squeeze podem reunir várias entradas quando o motor, a saída, o risco e os demais parâmetros coincidem. " +
      "Os outros participantes mantêm orçamentos próprios. São necessários de 2 a "+view.max_owners+" responsáveis ao todo."),
    h("p", {class:"hint"}, "O primeiro de cada grupo na grade define a prioridade do grupo. A primeira condição ativa tem precedência. " +
      "Uma proposta por grupo e barra, sem trocar de método depois de uma recusa. A composição usa todas as condições deste catálogo."),
    h("div", {class:"toolbar"},
      h("label", {class:"chip"}, "Teto da carteira agrupada (%)",cap),
      assessmentButton("Agrupar e medir a carteira", () => {
        if (!cap.checkValidity() || !Number.isFinite(cap.valueAsNumber)) throw new Error("Revise o teto de risco.");
        return {action:"ultra_grouped",catalogue:view.id,cap_pct:cap.valueAsNumber};
      }, show)));
}

function contributions(view, money, show) {
  const output = h("div", {"aria-live":"polite"});
  function report(data, start=0) {
    const rows = data.conditions;
    const alloc = data.allocation;
    clear(output, h("details",{}, h("summary",{},"Risco e correlação por responsável"),
      h("p",{},"Risco acumulado das entradas por prioridade · "+alloc.risk_cents.map(money).join(" / ")),
      h("p",{},"Correlação do líquido em "+alloc.days+" dias com encerramento na carteira. Sem saída do grupo, o valor do dia é zero."),
      table([{label:"Prioridades",value:r=>(r.left+1)+" e "+(r.right+1)},
        {label:"Mesma entrada e lado",value:r=>r.same_entries},
        {label:"Correlação diária",value:r=>r.correlation==null?"Sem amostra":fmt.num(r.correlation,3)}],alloc.pairs)),
      h("p",{class:"hint"}, "Retirada de uma condição por vez, com nova disputa pela margem. " +
      "A próxima condição só recebe prioridade se a anterior for removida antes do estudo. Valores a lotes fixos."),
      table([{label:"Nº",value:r=>r.index+1},{label:"Estratégia",value:r=>r.strategy},
        {label:"Origem",value:r=>r.run.slice(0,12)}, {label:"Prioridades",value:r=>r.precedences},
        {label:"Admitidas",value:r=>r.accepted}, {label:"Substituições",value:r=>r.substitutions},
        {label:"Sem a condição",value:r=>money(r.without.net_cents)},
        {label:"Contribuição",value:r=>money(r.contribution_cents), cls:r=>fmt.signClass(r.contribution_cents)}
      ],rows.slice(start,start+50)),
      h("div",{class:"toolbar"},
        h("button",{disabled:start===0,onclick:()=>report(data,start-50)},"Anteriores"),
        h("span",{},(start+1)+" a "+Math.min(start+50,rows.length)+" de "+rows.length),
        h("button",{disabled:start+50>=rows.length,onclick:()=>report(data,start+50)},"Próximas")));
  }
  return h("section",{},assessmentButton("Medir cada condição", {action:"ultra_analysis",plan:view.id},report),
    h("p",{class:"hint"},"Gerar alternativas remove uma condição por vez se melhorar o líquido sem elevar a perda desde o pico nem a margem máxima projetada. O original é preservado."),
    assessmentButton("Gerar carteiras reduzidas",{action:"ultra_optimize",plan:view.id},data=>{
      clear(output,h("p",{},data.reason),
        ...data.steps.map(step=>h("button",{onclick:async()=> {
          try { show(await api(BASE+"plans/"+step.plan)); } catch(e) { clear(output,errorBox(e)); }
        }},"Abrir sem "+step.run.slice(0,12)+" · "+money(step.after.net_cents))));
    }),output);
}

function projection(view, show) {
  if (view.variant === "catalogue") return h("section", { class:"section" },
    h("h4", {}, "Catálogo Ultra · "+view.symbol+" "+view.timeframe+" · "+view.id.slice(0,12)),
    h("p", {}, fmt.int(view.conditions)+" condições em "+fmt.int(view.groups)+" definições de sinal · "+
      view.events+" eventos conferidos em ordem de prioridade"),
    table([{label:"Estratégia",value:r=>r[0]}, {label:"Condições",num:true,value:r=>fmt.int(r[1])}],
      Object.entries(view.counts)),
    h("p", {class:"hint"}, "A conferência acionou todas as condições ao mesmo tempo no índice de pesquisa. " +
      "O catálogo não envia ordens nem simula o resultado conjunto. Escolha até "+view.max_owners+
      " participantes para criar uma carteira e medir o Expert no Tester."),
    h("div",{class:"toolbar"},
      h("a",{class:"btn",href:BASE+"plans/"+view.id+"?download=true",download:""},"Baixar catálogo de condições"),
      assessmentButton("Reconferir catálogo",{action:"ultra_verify",plan:view.id},show)),
    view.verified && h("p",{class:"notice"},"Origens, revisões e índice do catálogo reconferidos."),
    (view.counts.bb_rsi > 1 || view.counts.squeeze > 1) ? grouped(view, show) : null);
  const { full, marginal } = view.study;
  const money = n => fmt.num(n / 100) + " " + view.currency;
  const decline = Object.entries(full.blocked).map(([name, n]) => (refusal[name] || name) + " · " + n).join(" / ");
  return h("div", { class: "section" },
    h("h4", {}, "Ultra de pesquisa · " + view.id.slice(0, 14) + " · " + view.symbol + " " + view.timeframe),
    h("p", { class: "hint" }, view.conditions + " condições · " + view.groups + " cálculos de sinal · teto " +
      fmt.num(+view.cap_pct) + "% · " + full.n + " entradas admitidas de " + view.study.source_trades +
      " · " + full.overlap + " durante outra posição · pico de " + full.peak + " posições"),
    view.shared ? h("p", {class:"notice"}, view.shared.owners+" responsáveis pelo risco · "+
      (view.shared.all_entries-view.shared.unique)+" entradas individuais sobrepostas na mesma barra e grupo. " +
      "A contribuição é medida por responsável. Só o Tester conjunto observa a sequência efetiva. ",
      h("a",{href:BASE+"plans/"+view.shared.catalogue+"?download=true",download:""},"Baixar catálogo original")) : null,
    h("p", {}, "Líquido projetado " + money(full.net_cents) + " · Margem bruta estimada no pico " +
      money(full.peak_margin_cents)),
    h("p", { class: "hint" }, "Recusas · " + (decline || "Nenhuma")),
    table([
      { label: "Prioridade", value: r => r.priority + 1 },
      { label: "Estratégia", value: r => r.strategy },
      { label: "Método operacional", value: r => r.method ? h("details", {},
        h("summary", {}, r.members ? "Regras da primeira condição" : "Compra, venda e gestão"),
        ...Object.entries(r.method).map(([key, value]) => h("p", {}, h("strong", {}, key+" · "),value))) :
        "Ficha indisponível" },
      { label: "Identificador MT5", value: r => r.magic },
      { label: "Pacote", value: r => r.members ? r.members+" condições · "+r.set_hash.slice(0,12) :
          r.package.slice(0, 12) + " · v" + r.revision },
      { label: "Risco", value: r => fmt.num(+r.risk_pct) + "%" },
      { label: "Admitidas", value: r => full.accepted_by_owner[r.priority] || 0 },
      { label: "Sem a rota", value: r => money(marginal[r.priority].without.net_cents) },
      { label: "Contribuição", value: r => money(marginal[r.priority].contribution_cents),
        cls: r => fmt.signClass(marginal[r.priority].contribution_cents) },
    ], view.routes),
    h("p", { class: "hint" }, "Cada contribuição compara a carteira inteira com a mesma ordem de prioridade sem aquela rota. " +
      "Os efeitos podem se sobrepor. Mantemos os volumes observados, sem desconto de hedge, e reservamos 20% do saldo para folga de margem. " +
      "O ensaio do Expert mede limites iniciais de 10 ms por tick e 100 ms por virada de barra. " +
      "O estudo usa a janela de procura. A reserva individual já foi aberta. Resultado conjunto e validação inédita continuam separados."),
    h("div", { class: "toolbar" },
      h("a", { class: "btn", href: BASE + "plans/" + view.id + "?download=true", download: "" }, "Baixar composição Ultra"),
      assessmentButton("Reproduzir composição", { action: "ultra_verify", plan: view.id }, show),
      view.verified && h("strong", {}, "Todas as origens e contribuições foram reproduzidas.")),
    contributions(view, money, show),
    trialPanel(view));
}

export function portfolioPanel(book) {
  if (!book.subject) return null;
  const content = h("div");
  const section = h("details", {}, h("summary", {}, "Compor Ultra · carteira por ativo e tempo"), content);
  let revision = 0;
  async function refresh(opened) {
    const mine = ++revision;
    clear(content, "Conferindo hipóteses e revisões Manual…");
    try {
      const data = await api(BASE + "groups/" + encodeURIComponent(book.run_id));
      if (mine !== revision || !section.isConnected) return;
      const result = h("section", { "aria-live": "polite" });
      const ready = data.items.filter(row => row.ready);
      const selected = new Set(ready.length <= data.max_owners ? ready.map(row=>row.run) : []);
      const cap = h("input", { type: "number", min: "0.01", max: "1", step: "0.01", value: "1",
        "aria-label": "Teto de risco da carteira em porcentagem" });
      const show = row => clear(result, projection(row, show));
      let read = 0;
      async function load(ident) {
        const token = ++read;
        clear(result, "Lendo carteira…");
        try {
          const doc = await api(BASE + "plans/" + ident);
          if (token === read) show(doc);
        } catch (error) { if (token === read) clear(result, errorBox(error)); }
      }
      const list = h("div");
      function renderPage(start) {
        const total = data.items.length;
        if (!total) return;
        const amount=h("span",{class:"hint"});
        const count = () => { amount.textContent = selected.size+" de "+data.max_owners+" participantes da carteira"; };
        count();
        const rows = table([
          { label:"Incluir", value:r=>{
            if (!r.ready) return "—";
            const box = h("input", { type:"checkbox", checked:selected.has(r.run),
              "aria-label":"Incluir "+r.robot+" "+r.label,
              onchange:()=>{ if(box.checked) selected.add(r.run); else selected.delete(r.run); count(); } });
            return box;
          }},
          { label:"Estratégia", value:r=>r.robot.replace("python:","") },
          { label:"Método", value:r=>r.label },
          { label:"Origem", value:r=>r.run.slice(0,12) },
          { label:"Revisão Manual", value:r=>r.ready?r.manual+" · v"+r.revision:r.reason }
        ],data.items.slice(start,start+50));
        clear(list,
          h("div",{class:"toolbar"},amount,total>50 ? [
            h("button",{disabled:start===0,onclick:()=>renderPage(start-50)},"Anteriores da carteira"),
            h("span",{},(start+1)+" a "+Math.min(total,start+50)+" de "+total),
            h("button",{disabled:start+50>=total,onclick:()=>renderPage(start+50)},"Próximas da carteira")
          ] : null),rows);
      }
      renderPage(0);
      const request = () => {
        const participants = ready.filter(r => selected.has(r.run)).map(({ run, candidate, comparison, package: hash }) =>
          ({ run, candidate, comparison, package: hash }));
        if (participants.length < 2 || participants.length > data.max_owners) {
          throw new Error("Escolha entre 2 e " + data.max_owners + " participantes.");
        }
        return { action: "ultra_compose", run_id: book.run_id, participants, cap_pct: cap.valueAsNumber,
          signature: data.signature };
      };
      clear(content,
        h("p", { class: "hint" }, "Uma grade congelada, um ativo e um tempo. A prioridade segue a ordem registrada na grade. " +
          "Gere e reimporte cada revisão, confirme teste e replay no Tester e salve o Manual verificado. Sem ativação de conta."),
        data.financial && h("p", {class:data.financial.code === "documented" ? "hint" : "warn"},
          "Origem do livro · " + data.financial.label + " · " + data.available +
          " revisões prontas de " + data.items.length + " aprovadas na grade. Mínimo para compor · 2."),
        data.message ? h("p", { class: "notice" }, data.message) : null,
        ready.length >= 2 ? h("div", {class:"section"},
          h("p", {}, "Catálogo completo · "+ready.length+" revisões verificáveis de "+data.items.length+
            " hipóteses que passaram a reserva. O catálogo inclui todas as revisões prontas, independentemente da marcação da carteira."),
          assessmentButton("Reunir todas as condições prontas",
            { action:"ultra_catalogue", run_id:book.run_id, signature:data.signature, roster:data.roster }, refresh),
          h("p",{class:"hint"},"Carteira para o Tester · marque de 2 a "+data.max_owners+
            " participantes na mesma disputa por margem. O limite é do controle de risco nativo.")) : null,
        list,
        data.items.length && ready.length < 2 ? h("p", { class:"warn" }, "Faltam ao menos duas revisões compatíveis.") : null,
        data.items.length >= 2 ? h("div", { class: "toolbar" },
          h("label", { class: "chip" }, "Teto de risco da carteira (%)", cap),
          ready.length >= 2 && assessmentButton("Congelar e medir contribuições", request, refresh),
          assessmentButton("Preparar presets e compor toda a grade aprovada", () => ({
            action:"ultra_auto", run_id:book.run_id, signature:data.signature, roster:data.roster, cap_pct:cap.valueAsNumber
          }), refresh),
          h("p",{class:"hint"},"Gera e reimporta os presets da reserva, salva os qualificados no Manual e mede a carteira. " +
            "Requer os dois passes DEMO de cada participante. As marcações individuais não limitam esta ação.")) : null,
        h("div", { class: "toolbar wrap" }, h("button", { onclick: () => refresh() }, "Atualizar revisões"),
          data.saved.map(item => h("button", { onclick: () => load(item.plan_sha256) },
            "Abrir " + item.plan_sha256.slice(0, 12) + " · " + fmt.dateTime(item.created_at)))), result);
      if (opened?.incomplete) clear(result, h("p",{class:"warn"},"Carteira pendente. Confira os testes individuais e repita a preparação."),
        ...opened.pending.map(r => h("p",{},r.run.slice(0,12)+" · "+r.reason)));
      else if (opened) show(opened);
    } catch (error) { if (mine === revision) clear(content, errorBox(error)); }
  }
  section.ontoggle = () => { if (section.open) refresh(); };
  return section;
}
