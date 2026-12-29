import { api, h, fmt, table, clear, errorBox } from "./core.js";
import { assessmentButton } from "./run_evidence.js";
import { gradientStudy } from "./gradient_study.js";

const clip = v => v?.slice(0, 12) || "—";
const modeName = k => k === "backtest" ? "Teste" : "Replay";
const state = { reconciled_backtest: "Conciliado", reconciled_replay: "Conciliado",
  native_divergence: "Divergência", contract_only: "Só contrato" };

export function candidatePanel(book) {
  if (!book.subject) return null;
  const root = "/api/backtests/candidates/" + encodeURIComponent(book.run_id);
  const section = h("details", {}, h("summary", {}, "Preset de pesquisa e paridade no Tester"));
  const body = h("div", { class: "research-candidate" });
  section.append(body);
  let revision = 0;
  section.addEventListener("toggle", () => {
    if (section.open && !body.childElementCount) refresh();
  });
  const download = (name, path="") => h("a", { class: "btn", href: root + "/file" + path, download: "" }, name);
  function comparison(report, stamp) {
    const rows = report.passes;
    const diff = rows.find(r => !r.passed && r.first);
    return h("div", {}, h("h4", {}, "Comparação registrada · " + clip(report.id)),
      table([{label:"Passe",value:r=>modeName(r.mode)},
        {label:"Idênticas / pares",value:r=>r.summary.identical+" / "+r.summary.paired},
        {label:"Só Python",num:true,value:r=>r.summary.only_python},
        {label:"Só Tester",num:true,value:r=>r.summary.only_native},
        {label:"Dados ou sinais diferentes",num:true,value:r=>r.intents},
        {label:"Preenchimentos diferentes",num:true,value:r=>r.fills},
        {label:"Líquido Python − Tester",num:true,value:r=>r.difference==null?"incomparável":fmt.signed(r.difference)}],rows),
      diff ? h("details", {}, h("summary", {}, "Primeira diferença encontrada"),
        h("pre", {}, JSON.stringify(diff.first,null,2))) : null,
      report.issues.map(issue => h("p", { class:"warn" }, issue)),
      download("Baixar comparação completa", "?comparison="+report.id),
      report.eligible ? h("div", {}, h("p", { class:"notice" },
        "Requisitos de pesquisa atendidos na data do parecer. A inclusão no catálogo exige nova conferência."),
        assessmentButton("Salvar Manual verificado", { ...stamp, action:"save_qualified" },
          result => body.prepend(h("p", { class:"notice" }, "Manual salvo · "+result.label+
            " · versão "+result.revision+". A seleção ativa foi preservada.")))) : null);
  }

  function native(data) {
    const match = h("select", {"aria-label":"Expert compatível para a revisão"},
      data.matches.map(it=>h("option",{value:it.key},it.name)));
    const panel = h("div");
    function draw() {
      const chosen = data.matches.find(r=>r.key===match.value);
      const stamp = { run_id:book.run_id, robot:chosen.key, fingerprint:data.fingerprint, package:chosen.package };
      const recent = data.comparisons.find(row=>row.package===stamp.package);
      const proof = book.financial;
      const contract = proof?.currency && proof.currency === proof.reference_currency &&
        proof.margin_model === "native_reference" && !proof.blockers?.length;
      const ready = data.reimport && contract;
      const canReplay = chosen.sessions[0]?.status === "reconciled_backtest";
      const agreed = h("input",{type:"checkbox"});
      function opening(mode) {
        return () => {
          if (!agreed.checked) throw new Error("Confirme a sessão no Tester DEMO.");
          agreed.checked = false;
          return { ...stamp, action:"tester_demo", mode, acknowledge:true };
        };
      }
      clear(panel,
        h("p", {class:"hint"}, "Pacote "+clip(stamp.package)+" · modelo de ticks reais solicitado · "+
          chosen.tests.start+" até "+chosen.tests.end+" (fim exclusivo no MT5) · capital "+fmt.num(chosen.tests.deposit)),
        chosen.sessions.length ? table([
          {label:"Passe",value:r=>modeName(r.mode)},
          {label:"Execução",value:r=>clip(r.id)},
          {label:"Estado",value:r=>state[r.status] || r.status},
          {label:"Operações",num:true,value:r=>fmt.int(r.trades)},
          {label:"Barras",value:r=>r.history ? "Conferidas" : "Sem coincidência comprovada"}],chosen.sessions) : null,
        book.totals.exploratory ? h("p",{class:"warn"},
          "Ensaio exploratório. A comparação serve para diagnóstico e não habilita o preset para carteira.") : null,
        ready ? h("div", {},
          h("p", {class:"hint"}, "Somente Tester privado. O servidor, a moeda e a alavancagem da instância DEMO devem coincidir com o contrato. Pode levar vários minutos."),
          h("label", {class:"chip"}, agreed," Autorizo este passe isolado de pesquisa no Tester DEMO."),
          h("div",{class:"toolbar wrap"},
            assessmentButton("Executar teste no Tester", opening("backtest"), refresh, "/api/backtests/tester"),
            canReplay ? assessmentButton("Executar replay visual", opening("replay"), refresh, "/api/backtests/tester") : null,
            chosen.sessions[0]?.status==="reconciled_replay" ?
              assessmentButton("Comparar por negócio", { ...stamp, action:"parity" }, refresh) : null)) :
          h("p",{class:"warn"},!contract ?
            "Confira o contrato nas duas direções em Dados e refaça o ensaio com a moeda da simulação declarada." :
            "Reimporte o JSON antes de executar o Tester."),
        recent ? comparison(recent,stamp) : null);
    }
    draw();
    match.addEventListener("change",draw);
    return h("div", {}, h("h4", {}, "Correspondência com o Expert"), match, panel);
  }

  async function refresh() {
    const ticket=++revision;
    clear(body,"Conferindo revisões…");
    try {
      const data=await api(root);
      if (!section.isConnected || ticket!==revision) return;
      const c=data.candidate;
      if (!c) {
        clear(body, h("p", {class:"hint"},
          "Uma reprodução confere o ensaio antes de registrar a revisão. Este passo preserva o preset ativo."),
          assessmentButton("Gerar revisão candidata", { action:"candidate", run_id:book.run_id }, refresh));
        return;
      }
      const file=h("input",{type:"file",accept:".json,application/json","aria-label":"Arquivo de pesquisa para reimportar"});
      const policy=c.parity_policy;
      clear(body,
        h("p", {}, "Revisão "+c.revision+" · "+clip(data.fingerprint)+(c.parent?" · anterior "+clip(c.parent):"")),
        h("p",{class:"hint"},"Um arquivo por ensaio. Reimporte o JSON exportado para comparar a reprodução exata dos sinais, do livro e das curvas."),
        h("div",{class:"toolbar wrap"}, download("Exportar revisão JSON"), file,
          assessmentButton("Reimportar e reproduzir", async () => {
            const doc=file.files[0];
            if (!doc || doc.size>512*1024) throw new Error("Selecione o JSON da revisão com até 512 KiB.");
            return {action:"reimport",run_id:book.run_id,document:await doc.text()};
          },refresh)),
        data.reimport ? h("p",{class:"notice"},"Reprodução conferida após reimportar · "+clip(data.reimport)) : null,
        h("p",{class:"hint"},"Tolerâncias fixadas · preço "+fmt.num(policy.price,9)+" · lote "+fmt.num(policy.volume,9)+
          " · moeda "+fmt.num(policy.money,3)+". Abertura exata. Dentro da barra, intervalo entre abertura e fechamento, sem incluir a borda final."),
        data.gradient_cohort ? gradientStudy(data.gradient_cohort) : null,
        data.matches.length ? native(data) : h("p",{class:"warn"},c.mapping_error ||
          "Não há Expert homologado para estes parâmetros e esta fonte no catálogo local. A revisão continua disponível para pesquisa."));
    } catch (error) { if(ticket===revision) clear(body,errorBox(error)); }
  }
  return section;
}
