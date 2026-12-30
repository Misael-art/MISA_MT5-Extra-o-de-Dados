import {api, clear, errorBox, fmt, h} from "./core.js";
import {comparisonBatch} from "./comparison_batch.js";
import {drawComparison, metrics, mark} from "./comparison_chart.js";
import {action, field, picker, select, sideNames} from "./comparison_picker.js";

const url="/api/backtests/comparison";
export function comparisonPanel(open=false) {
  const body=h("div",{class:"cmp-body"});
  const root=h("details",{class:"card cmp",id:"comparar-resultados",open},
    h("summary",{},h("span",{class:"cmp-symbol","aria-hidden":"true"},h("i"),h("i"),h("i")),
      h("span",{},h("strong",{},"Comparar resultados"),h("small",{},"Entradas, saídas, filtros, Experts e presets por período"))),body);
  let rangeEdited=false, selectionEdited=false;
  function changeRange(){rangeEdited=true;load();}
  let catalog, lookup, runs=[], data, interval="week", disposed=false, request, revision=0;
  const editor=h("div"), summary=h("div",{class:"cmp-series"}), panel=h("div");
  const message=h("div",{role:"status"}), chart=h("div");
  const start=h("input",{type:"date","aria-label":"Início da comparação",onchange:changeRange});
  const end=h("input",{type:"date","aria-label":"Fim da comparação",onchange:changeRange});
  const metric=select("Métrica do gráfico",metrics,plot);
  const period=h("div",{class:"cmp-segment",role:"group","aria-label":"Agrupamento"});
  const toolbar=h("div",{class:"cmp-head"},
    h("div",{class:"cmp-actions"},field("De",start),field("Até",end),action("Período comum",()=>{dates();load();})),
    h("div",{class:"cmp-actions"},field("Métrica",metric),period));
  const edit=action("Escolher séries",()=>editRuns());
  const refresh=action("Atualizar",()=>init());
  const sideBySide=action("Compras × vendas",()=>{
    if(!runs.length)return;
    runs=[{id:runs[0].id,side:1},{id:runs[0].id,side:-1}];
    load();
  },{title:"Separar a primeira execução em compras e vendas"});
  const wide=h("dialog",{class:"cmp cmp-wide","aria-label":"Gráfico ampliado"});
  root.append(wide);
  const full=action("Ampliar gráfico",()=>{
    if(wide.open){wide.close();return;}
    wide.append(body);
    full.textContent="Sair da tela cheia";
    wide.showModal();
    full.focus({preventScroll:true});
  },{"aria-haspopup":"dialog"});
  wide.addEventListener("close",()=>{
    root.insertBefore(body,wide);
    full.textContent="Ampliar gráfico";
    if(!disposed)full.focus({preventScroll:true});
  });
  function showPanel(){clear(editor);panel.hidden=false;}
  const batch=comparisonBatch((filters,picks,side)=>{
    const chosen=picks??runs;
    const items=chosen.map(r=>lookup.get(r.id)).filter(Boolean);
    const range=runs.length && start.value && end.value && start.value<=end.value?
      {date_from:start.value,date_to:end.value}:null;
    return {books:catalog.items,items,filters,range,rangeEdited,picks:chosen.slice(),fromPicker:!!picks || selectionEdited,side:side??runs[0]?.side??0};
  },display,showPanel);
  const head=h("div",{class:"cmp-head"},h("div",{class:"cmp-actions"},edit,batch.open,sideBySide,refresh,full),
    h("span",{class:"hint"}));
  const details=h("details",{class:"cmp-facts"});
  panel.append(head,batch.warning,batch.status,summary,toolbar,message,chart,details);
  function toggle(value){
    interval=value;
    for(const b of period.children)b.setAttribute("aria-pressed",String(b.value===value));
  }
  for(const [value,label] of Object.entries({day:"Dia",week:"Semana",month:"Mês"}))
    period.append(action(label,()=>{toggle(value);load();},{value}));
  toggle(interval);
  function dates(){
    rangeEdited=false;
    const all=runs.map(p=>lookup.get(p.id));
    if(!all.length)return;
    const from=all.map(r=>r.start).sort(), to=all.map(r=>r.end).sort();
    start.min=end.min=from[0];
    start.max=end.max=to.at(-1);
    const common=from.at(-1)<=to[0];
    start.value=common?from.at(-1):from[0];
    end.value=common?to[0]:to.at(-1);
  }
  function editRuns(){
    panel.hidden=true;
    const close=()=>{showPanel();edit.focus();};
    clear(editor,picker(catalog,runs,selection=>{selectionEdited=true;runs=selection;dates();close();load();},close,batch.prepare));
    editor.querySelector("input").focus({preventScroll:true});
  }
  function names(){
    const labels=runs.map(p=>lookup.get(p.id).name+(p.side?" · "+sideNames[p.side]:""));
    return labels.map((label,i)=>{
      if(labels.indexOf(label)===labels.lastIndexOf(label))return label;
      const item=lookup.get(runs[i].id);
      return label+" · "+item.symbol+" "+item.timeframe+" · "+item.id.slice(-8);
    });
  }
  function describe(){
    const titles=names();
    clear(summary,runs.map((p,i)=>{
      const r=lookup.get(p.id);
      return h("div",{},mark(i),h("div",{},h("strong",{},titles[i]),h("small",{},r.symbol+" · "+r.timeframe+" · "+r.robot+" · "+r.source)),
        action("×",()=>{runs.splice(i,1);selectionEdited=true;load();},{"aria-label":"Retirar "+titles[i]}));
    }));
    clear(details,h("summary",{},"Origem e regras de cada série"),
      runs.map((p,i)=>{
        const r=lookup.get(p.id);
        return h("section",{},h("strong",{},mark(i),titles[i]),
          h("p",{},r.robot+" · "+r.preset+" · "+r.symbol+" "+r.timeframe+" · "+r.source+" · "+r.currency+
            " · "+fmt.isoDate(r.start)+" a "+fmt.isoDate(r.end)+" · "+r.id.slice(-8)),
          h("p",{},[...r.entry,...r.exit,...r.filters,catalog.moments[r.moment],sideNames[p.side]].join(" / ")),
          h("p",{class:"hint"},r.note, data?.series[i]?" · Drawdown por "+data.series[i].basis:""));
      }));
  }
  function plot(){
    if(!data)return;
    const items=runs.map(p=>lookup.get(p.id));
    const context=items.map(r=>[r.filters[0],r.exit[0],catalog.moments[r.moment],r.note]);
    const common=context[0].filter((v,j)=>v&&v!=="Sem registro"&&context.every(x=>v===x[j]));
    drawComparison(chart,data,names(),metric.value,interval,common.join(" · "),
      key=>{metric.value=key;plot();chart.querySelector('[aria-pressed="true"]').focus({preventScroll:true});},
      p=>{start.value=p.start;end.value=p.end;toggle("day");changeRange();});
  }
  function next(){
    request?.abort();
    request=new AbortController();
    return ++revision;
  }
  async function load(){
    const current=next();
    data=null;
    clear(chart);
    describe();
    const ok=runs.length>0;
    details.hidden=toolbar.hidden=!ok;sideBySide.disabled=!ok;
    if(!ok){clear(message,"Escolha séries para começar.");return;}
    if(!start.value||!end.value||start.value>end.value){clear(message,"Confira o início e o fim do período.");return;}
    clear(message,"Lendo as operações…");
    try{
      const query=new URLSearchParams({interval,start:start.value,end:end.value});
      for(const p of runs){query.append("run",p.id);query.append("side",p.side);}
      const response=await api(url+"/series?"+query,{signal:request.signal});
      if(disposed||current!==revision)return;
      data=response;
      clear(message);
      describe();
      plot();
    }catch(e){if(!disposed&&current===revision)clear(message,errorBox(e));}
  }
  function install(fetched){
    catalog=fetched;
    lookup=new Map(catalog.items.map(r=>[r.id,r]));
    head.lastChild.textContent=(catalog.items.length===1?"1 execução disponível":fmt.int(catalog.items.length)+" execuções disponíveis")+
      (catalog.skipped?" · "+catalog.skipped+" registros inválidos":"");
    panel.hidden=false;
    edit.disabled=!lookup.size;
    clear(editor);
    clear(body,editor,panel);
  }
  async function display(ids,choices,note,signal){
    const fresh=await api(url,{signal});
    if(disposed||signal.aborted)return;
    const index=new Map(fresh.items.map(r=>[r.id,r]));
    const books=ids.map(id=>index.get(id)).filter(Boolean);
    if(!books.length)throw new Error("Os livros do lote ainda não estão disponíveis. Confira o histórico.");
    const groups=new Map();
    for(const book of books){
      if(!groups.has(book.currency))groups.set(book.currency,[]);
      groups.get(book.currency).push({id:book.id,side:choices.side});
    }
    const pages=[];
    for(const [currency,list] of groups){
      const kept=choices.keep.filter(p=>index.get(p.id)?.currency===currency &&
        !list.some(b=>b.id===p.id&&b.side===p.side));
      for(let i=0;i<list.length;i+=fresh.limit){
        const chunk=list.slice(i,i+fresh.limit);
        const refs=kept.slice(0,fresh.limit-chunk.length);
        pages.push({currency,chunk,refs});
      }
    }
    function show(i){
      if(disposed||signal.aborted)return;
      const page=pages[i];
      install(fresh);
      selectionEdited=false;
      runs=[...page.refs,...page.chunk];
      dates();
      if(!root.open)root.open=true;
      const buttons=pages.length>1?h("div",{class:"cmp-actions"},
        action("Anteriores",()=>show(i-1),{disabled:!i}),"Grupo "+(i+1)+" de "+pages.length,
        action("Próximas",()=>show(i+1),{disabled:i===pages.length-1})):null;
      clear(note,h("small",{},(page.chunk.length===1?"1 série":fmt.int(page.chunk.length)+" séries")+" do lote · "+page.currency+
        (page.refs.length?" · "+page.refs.length+(page.refs.length===1?" mantida":" mantidas"):"")+
        (ids.length!==books.length?" · "+(ids.length-books.length)+" livros indisponíveis":"")+
        (choices.keep.some(p=>!runs.some(r=>r.id===p.id&&r.side===p.side))?
          " · Algumas séries anteriores ficaram fora por moeda, disponibilidade ou limite da tela.":"")),
        buttons);
      load();
    }
    show(0);
  }
  async function init(){
    const current=next();
    panel.hidden=false;
    clear(body,"Carregando resultados…");
    try{
      const fetched=await api(url,{signal:request.signal});
      if(disposed||current!==revision)return;
      install(fetched);
      runs=runs.filter(p=>lookup.has(p.id));
      if(!runs.length){
        selectionEdited=false;
        const first=catalog.items.find(r=>r.count);
        if(first)runs=catalog.items.filter(r=>r.count&&r.symbol===first.symbol&&r.currency===first.currency&&
          r.timeframe===first.timeframe&&r.start===first.start&&r.end===first.end&&r.source===first.source)
          .slice(0,2).map(r=>({id:r.id,side:0}));
        dates();
      }
      load();
      if(!lookup.size)clear(message,"Ainda não há execuções. Use Executar pendentes para preparar a primeira comparação.");
    }catch(e){if(!disposed&&current===revision)clear(body,errorBox(e),action("Tentar novamente",init));}
  }
  root.addEventListener("toggle",()=>{
    if(disposed)return;
    if(root.open){init();if(open){root.scrollIntoView({block:"start"});open=false;}}
    else {revision++; request?.abort(); if(wide.open)wide.close();}
  });
  return {root,attach:batch.attach,observe:batch.observe,dispose(){disposed=true;batch.dispose();revision++;request?.abort();if(wide.open)wide.close();}};
}
