// Usa a revisão original, com ativo, período e parâmetros congelados no livro.
import {api, clear, errorBox, fmt, h} from "./core.js";
import {action, field} from "./comparison_picker.js";
import {assessmentButton} from "./run_evidence.js";
import {gradientForm} from "./ultra_grid.js";

const labels={saved:"Já testado",pending:"Pendente",blocked:"Indisponível",prepare:"Preparar"};
const hint=text=>h("p",{class:"hint"},text);
function selection(items,start,refresh){
  const list=h("div",{class:"cmp-native-list"});
  const summary=h("span",{role:"status"});
  const consent=h("input",{type:"checkbox",onchange:update});
  const approval=h("label",{class:"check"},consent," Confirmo as sessões exclusivas no Tester DEMO, uma por vez.");
  const submit=action("Executar selecionados",()=>{
    const rows=chosen();
    if(rows.length && (consent.checked || !rows.some(r=>r.target)))start(rows);
  },{class:"cmp-start"});
  const boxes=[];
  const chosen=()=>boxes.filter(b=>b.box.checked).map(b=>b.row);
  function update(){
    const rows=chosen(), n=rows.filter(r=>r.target).length;
    approval.hidden=!n;
    submit.disabled=!rows.length || Boolean(n && !consent.checked);
    submit.textContent=n?"Executar "+n+(n===1?" pendente":" pendentes"):"Mostrar no gráfico";
    const done=rows.length-n;
    clear(summary,n+" a executar · "+done+(done===1?" já realizado":" já realizados"));
  }
  function check(all){
    for(const {box} of boxes)box.checked=all;
    consent.checked=false;
    update();
  }
  for(const row of items){
    const box=h("input",{type:"checkbox",disabled:!row.ids.length && !row.target,
      onchange:()=>{consent.checked=false;update();}});
    if(!box.disabled)boxes.push({box,row});
    const prep=row.prepare;
    const prepare=prep && assessmentButton(prep.action==="reimport"?"Conferir e reimportar":"Preparar carteira",async()=>{
      if(prep.action!=="reimport")return prep;
      const doc=await api("/api/backtests/candidates/"+encodeURIComponent(prep.run_id)+"/file");
      if(doc.fingerprint!==prep.fingerprint)throw new Error("A revisão mudou. Atualize a seleção.");
      return {action:"reimport",run_id:prep.run_id,document:JSON.stringify(doc)};
    },refresh);
    list.append(h("div",{class:"cmp-native-row"},
      h("label",{},box,h("span",{},h("strong",{},row.symbol+" · "+row.timeframe),"  ·  "+row.label,
        row.reason && h("small",{},row.reason))),
      h("span",{class:"cmp-state","data-state":row.status},labels[row.status]),prepare));
  }
  update();
  return h("div",{},list,boxes.length?h("div",{class:"cmp-native-confirm"},
    h("div",{class:"toolbar wrap"},action("Marcar disponíveis",()=>check(true)),action("Limpar",()=>check(false)),summary),
    approval,submit):null);
}

function prepareExpert(books,items,tester,refresh){
  const keys=new Set(tester.map(t=>"python:"+t.strategy));
  const eligible=books.filter(r=>r.source==="Python" && r.id.startsWith("book:") && keys.has(r.robot));
  if(!eligible.length)return hint("Gere um livro no Lote Python com uma estratégia compatível e o contrato da série.");
  const pick=h("select",{"aria-label":"Livro de origem"},
    h("option",{value:""},"Escolha uma execução Python"),
    eligible.map(r=>h("option",{value:r.id.slice(5)},r.robot+" · "+r.symbol+" "+r.timeframe+" · "+
      fmt.isoDate(r.start)+" – "+fmt.isoDate(r.end)+" · "+r.id.slice(-8))));
  const current=items.find(r=>eligible.includes(r));
  if(current)pick.value=current.id.slice(5);
  return h("div",{class:"toolbar wrap"},pick,assessmentButton("Gerar revisão",()=>{
    if(!pick.value)throw new Error("Selecione um livro compatível.");
    return {action:"candidate",run_id:pick.value};
  },refresh));
}

export function nativePicker({tester,robotBoxes,symbolBoxes,tfBoxes},start){
  const root=h("section",{class:"cmp-native",hidden:true});
  let request;
  function dispose(){request?.abort();clear(root);}
  function show(kind,context){
    dispose();
    root.hidden=kind==="python";
    if(root.hidden)return;
    const isTester=kind==="tester";
    const list=h("div"), extra=h("div");
    const day=h("input",{type:"date","aria-label":"Dia do Ultra Preset",onchange:refresh,
      value:context.range?.date_from||""});
    async function refresh(){
      if(!root.contains(list))return;
      request?.abort();
      request=new AbortController();
      const {signal}=request;
      clear(list,"Conferindo recibos…");
      try{
        const query=new URLSearchParams({kind,day:isTester?"":day.value});
        const {items}=await api("/api/backtests/comparison/native?"+query,{signal});
        if(signal.aborted)return;
        const recorded=new Set(items.flatMap(row=>row.ids));
        for(const book of context.items){
          if(book.source!==(isTester?"Tester MT5":"Ultra Preset") || recorded.has(book.id))continue;
          recorded.add(book.id);
          items.unshift({symbol:book.symbol,timeframe:book.timeframe,ids:[book.id],status:"saved",
            label:book.name+" · "+fmt.isoDate(book.start)+" – "+fmt.isoDate(book.end)+" · "+book.id.slice(-8),
            reason:"Série selecionada no histórico"});
        }
        clear(list,items.length?selection(items,start,refresh):hint(isTester?
          "Ainda não há revisões de Expert. Escolha um livro de origem para começar.":
          "Nenhuma carteira salva. Monte um diagnóstico abaixo ou salve uma carteira no livro."));
      }catch(e){if(!signal.aborted)clear(list,errorBox(e));}
    }
    root.append(h("div",{class:"cmp-plan-controls"},h("h3",{},isTester?"Experts · Strategy Tester":"Carteiras · Ultra Preset"),
      !isTester && field("Dia da pesquisa",day),action("Atualizar lista",refresh)),
      hint(isTester?"Cada revisão mantém o período e os custos do livro de origem. Replays ficam fora da seleção.":
        "A carteira mantém seu período original. O dia escolhido vale para os Ultra Presets de pesquisa. Os diagnósticos usam custos estimados."),
      list,extra);
    if(isTester){
      extra.append(h("h3",{},"Preparar Expert"),
        prepareExpert(context.books,context.items,tester,refresh),
        h("details",{},h("summary",{},tester.length+" perfis compatíveis"),
          tester.map(t=>hint(t.name+" · "+t.reason))),
        hint("A preparação confere os dados de origem. O Tester exige uma conta DEMO com contrato compatível."));
    }else{
      const gradient=gradientForm((_,review)=>{
        const problem=h("div",{role:"alert"});
        return h("div",{},action("Revisar diagnóstico e executar se pendente",()=>{
          try{
            const target=review();
            if(target)start([{target}]);
          }catch(e){clear(problem,errorBox(e));}
        }),problem);
      });
      gradient.update(robotBoxes.map(b=>b.robot),symbolBoxes.map(b=>b.value),tfBoxes.map(b=>b.value),day.value);
      day.addEventListener("change",()=>{
        gradient.root.querySelector('input[type="date"]').value=day.value;
      });
      extra.append(gradient.root, hint("Cada diagnóstico compara o conjunto inteiro. O Plus confere a fita, os parâmetros e o contrato antes de iniciar um novo passe."));
    }
    refresh();
  }
  return {root,show,dispose};
}
