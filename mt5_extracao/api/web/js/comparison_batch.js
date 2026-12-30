// Os IDs são os do recibo do lote, inclusive os de resultados reutilizados.
// O histórico por nome ou um teste recente de outro painel não identifica a combinação.
import {api, clear, errorBox, fmt, h} from "./core.js";
import {STATE} from "./batch_results.js";
import {action} from "./comparison_picker.js";
import {nativeQueue} from "./comparison_queue.js";
import {comparisonPlan} from "./comparison_plan.js";

const storage="mt5p.comparison.batch";
const count=(n,word)=>fmt.int(n)+" "+word+(n===1?"":"s");
const running=job=>["na_fila","executando"].includes(job.state);
const jobs="/api/backtests/batches";
function saved(){
  try{
    const link=JSON.parse(sessionStorage.getItem(storage));
    return link && Array.isArray(link.keep) && [0,1,-1].includes(link.side)?link:null;
  }catch{return null;}
}
function save(value){
  try{
    if(value)sessionStorage.setItem(storage,JSON.stringify(value));
    else sessionStorage.removeItem(storage);
  }catch{ /* O acompanhamento permanece na aba. */ }
}

export function comparisonBatch(selection, display, onAccepted) {
  const status=h("div",{class:"cmp-batch",role:"status"});
  const warning=h("div",{role:"alert"});
  const open=action("Executar pendentes",()=>prepare(),{disabled:true,class:"cmp-start"});
  let plan, cancel, link=saved(), disposed=false, request;
  let pythonActive=false;
  const native=nativeQueue(status,warning,display,busy=>{open.disabled=!plan || pythonActive || busy;});
  function prepare(filters={},picks,side,where=warning){
    try{
      if(plan && open.disabled)throw new Error("O lote em andamento precisa terminar antes de iniciar outro.");
      if(!plan)throw new Error("Aguarde o catálogo de robôs locais.");
      clear(where);
      plan.open(selection(filters,picks,side));
    }catch(e){clear(where,errorBox(e));}
  }
  function attach(config){
    cancel=config.cancel;
    plan=comparisonPlan(config,(job,choices)=>{
      request?.abort();
      onAccepted();
      link={...choices,job:job.job_id,batch:job.batch_id};
      save(link);
      observe(job);
    },(rows,choices)=>{
      request?.abort();
      onAccepted();
      native.run(rows,choices);
    });
    open.disabled=pythonActive || native.busy();
    native.resume();
    return plan;
  }
  function observe(job){
    if(disposed || !job)return;
    pythonActive=running(job);
    open.disabled=pythonActive || native.busy();
    if(!link || !(job.job_id && job.job_id===link.job || job.batch_id && job.batch_id===link.batch))return;
    if(link.batch!==job.batch_id){
      link.batch=job.batch_id;
      save(link);
    }
    clear(warning);
    if(running(job)){
      const stop=action("Cancelar lote",async()=>{
        stop.disabled=true;
        try {await cancel();}catch(e){if(!disposed)clear(warning,errorBox(e));}
      });
      clear(status,h("div",{class:"cmp-progress"},
        h("strong",{},STATE[job.state]+" · "+fmt.int(job.current)+" de "+fmt.int(job.total)),
        h("progress",{value:job.current,max:job.total,"aria-label":"Progresso dos backtests"}),stop),
        h("small",{},job.stage," · O gráfico será atualizado ao terminar o lote."));
      return;
    }
    finish(job);
  }
  async function finish(job){
    request?.abort();
    request=new AbortController();
    const {signal}=request;
    const choices=link;
    const result=job.result;
    const summary=result?.summary;
    const total=result?.result_count??result?.batch?.length??0;
    const note=h("div");
    const title=summary?[
      count(summary.tested,"novo"),count(summary.skipped,"reutilizado"),
      count(summary.failed,"falha"),count(result.remaining||0,"pendente")
    ].join(" · "):"Sem recibo de resultados";
    const message=job.error?.message||result?.reason;
    clear(status,h("strong",{},(STATE[job.state]||job.state)+" · "+title),
      message?h("p",{class:"warn"},message):null,
      job.excluded?h("small",{},fmt.int(job.excluded)+" fora da fila. Confira os motivos na seção do lote."):null,note);
    try{
      const rows=[...(result?.batch||[])];
      while(rows.length<total){
        const url=(job.job_id?jobs+"/"+job.job_id:jobs)+"?offset="+rows.length+"&limit=50";
        const reply=await api(url,{signal});
        const page=job.job_id?reply:reply.latest;
        if(!page || page.batch_id!==job.batch_id || page.result?.offset!==rows.length || !page.result.batch?.length)
          throw new Error("A página do lote mudou. Confira o histórico.");
        rows.push(...page.result.batch);
      }
      const ids=[...new Set(rows.filter(r=>r.run?.run_id && !r.interrupted).map(r=>"book:"+r.run.run_id))];
      if(signal.aborted || disposed)return;
      if(ids.length){
        clear(note,"Atualizando o gráfico…");
        await display(ids,choices,note,signal);
      }else clear(note,"Nenhum resultado disponível neste lote. A seleção anterior foi mantida.");
      if(signal.aborted||disposed)return;
      if(choices===link){link=null;save(null);}
    }catch(e){
      if(!signal.aborted && !disposed)clear(note,errorBox(e),action("Reler resultados",()=>finish(job)));
    }
  }
  return {status,warning,open,attach,prepare,observe,
    dispose(){disposed=true;native.dispose();request?.abort();plan?.dispose();}};
}
