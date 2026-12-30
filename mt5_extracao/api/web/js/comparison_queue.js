// Uma autorização explícita por seleção. Após recarregar, só acompanhar o passe já aceito.
import {api, clear, errorBox, h} from "./core.js";
import {action} from "./comparison_picker.js";

const key="mt5p.comparison.native";
const jobs="/api/validation/jobs/";
function remember(state){
  try{
    if(state) sessionStorage.setItem(key,JSON.stringify(state));
    else sessionStorage.removeItem(key);
  }catch{ /* Armazenamento opcional. */ }
}

export function nativeQueue(status, warning, display, busy){
  let active=false, disposed=false, request;
  async function run(rows, choices, saved=null){
    if(active || disposed)return;
    request?.abort();
    request=new AbortController();
    const {signal}=request;
    active=true;
    busy(true);
    const state=saved || {choices,ids:rows.flatMap(r=>r.ids||[]),job:null,
      reused:rows.filter(r=>r.ids?.length).length,created:0,total:rows.length};
    const pending=rows.filter(r=>r.target);
    const stage=h("small"), counts=h("strong"), note=h("div");
    const progress=h("progress",{max:state.total,"aria-label":"Progresso no Tester"});
    let stopped=false;
    const cancel=async()=>{
      if(state.job)await api(jobs+state.job,{method:"DELETE"});
    };
    const stop=action("Cancelar pendências",async()=>{
      stopped=true;
      stop.disabled=true;
      try{await cancel();}catch(e){if(!disposed)clear(warning,errorBox(e));}
    });
    clear(warning);
    clear(status,h("div",{class:"cmp-progress"},counts,progress,stop),stage,note);
    const update=()=>{
      progress.value=state.created+state.reused;
      const left=Math.max(0,state.total-progress.value);
      clear(counts,"Tester DEMO · "+state.created+(state.created===1?" novo":" novos")+" · "+
        state.reused+(state.reused===1?" reutilizado":" reutilizados")+" · "+left+(left===1?" pendente":" pendentes"));
    };
    async function draw(){
      if(disposed || signal.aborted || !state.ids.length)return;
      try{
        await display([...new Set(state.ids)],choices,note,signal);
      }catch(e){
        if(!signal.aborted)clear(note,errorBox(e),action("Reler resultados",draw));
      }
    }
    try{
      update();
      if(state.ids.length)await draw();
      while(!disposed && !stopped && (state.job || pending.length)){
        clear(stage,"Conferindo os registros da seleção…");
        let job;
        if(state.job)job=await api(jobs+state.job,{signal});
        else {
          const target=pending.shift().target;
          job=await api("/api/backtests/tester",{method:"POST",body:{action:"comparison_pending",target}});
          state.job=job.job_id;
          remember(state);
          if(stopped)await cancel();
        }
        while(!disposed && ["na_fila","executando"].includes(job.state)){
          clear(stage,job.stage);
          await new Promise(done=>setTimeout(done,500));
          if(disposed)return;
          job=await api(jobs+state.job,{signal});
        }
        if(disposed)return;
        if(job.job_id!==state.job || job.request?.action!=="comparison_pending")
          throw new Error("O recibo não pertence ao passe solicitado.");
        remember(null);
        if(job.state!=="concluido")throw new Error(job.error?.message || "Passe interrompido.");
        state.job=null;
        if(!job.result?.ids?.length)throw new Error("A conferência terminou sem séries disponíveis.");
        state.ids.push(...job.result.ids);
        if(job.result.reused)state.reused++;else state.created++;
        update();
        await draw();
      }
      if(!disposed)clear(stage,progress.value===state.total?"Seleção conferida.":
        "Envio interrompido. Revise os itens restantes para continuar.");
    }catch(e){
      if(!disposed){
        clear(stage,"Envio interrompido. Os resultados já concluídos foram preservados.");
        clear(warning,errorBox(e));
        if(e.status===404)remember(null);
        else if(state.job)warning.append(action("Consultar andamento",()=>run([],choices,state)));
      }
    }finally{
      active=false;
      if(!disposed){stop.remove();busy(false);}
    }
  }
  return {run,busy:()=>active,
    resume(){
      try{
        const s=JSON.parse(sessionStorage.getItem(key));
        if(s && /^[a-f0-9]{16}$/.test(s.job) && Array.isArray(s.ids) && Array.isArray(s.choices?.keep))
          run([],s.choices,s);
      }catch{ /* Apenas acompanhamento. */ }
    },
    dispose(){disposed=true;request?.abort();}
  };
}
