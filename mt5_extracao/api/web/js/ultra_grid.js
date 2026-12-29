import { h, clear } from "./core.js";
import { cyclePanel } from "./ultra_cycles.js";
import { assessmentButton } from "./run_evidence.js";

const options = {fixo:"Fixo", dinamico:"Dinâmico ATR", direcional:"Direcional", vetor:"Vetor",
  reancorado:"Reancorado", reposicao:"Reposição"};
const names = {donchian:1, ema_atr:1, bb_rsi:1, orb:1, squeeze:1, stoch_ema9:1, vwap_bands:1, madrid:1, ha_hilo:1};
const number = (value,min,max) => h("input",{value,type:"number",min,max,step:1,size:6});
function configuration(strategy,mode) {
  const atr=mode==="dinamico" || mode==="reancorado";
  const active=h("input",{type:"checkbox",checked:mode==="fixo"});
  const levels=number(2,1,4), distance=number(atr?250:6,1,100000), target=number(1500,0,10000);
  const weights=h("input",{value:mode==="vetor"?"1,2,3":"1,1,1",size:11});
  const risk=number(5,1,50), cut=h("input",{type:"checkbox"});
  const trigger=number(500,1,9999), fraction=number(5000,1,9999);
  const label=(text,field)=>h("label",{},text," ",field);
  const params=h("div",{class:"toolbar wrap"},
    label("Níveis",levels),label(atr?"Passo (milésimos de ATR)":"Passo (pontos)",distance),
    label("Pesos, incluindo inicial",weights),label("Alvo (milésimos de R)",target),
    label("Risco (0,01%)",risk),h("label",{},cut," Parcial"),
    label("Gatilho (milésimos de R)",trigger),label("Redução (0,01%)",fraction));
  function update(){
    params.hidden=!active.checked;
    trigger.disabled=fraction.disabled=!cut.checked;
  }
  active.addEventListener("change",update);
  cut.addEventListener("change",update);
  levels.addEventListener("change",()=>{
    const parts=weights.value.split(",");
    if(levels.valueAsNumber>=1 && levels.valueAsNumber<=4)
      weights.value=Array.from({length:levels.valueAsNumber+1},(_,i)=>parts[i]||"1").join(",");
  });
  update();
  return {node:h("div",{},h("label",{class:"chip"},active," ",options[mode]),params),
    select(on){active.checked=on;update();},
    value:()=>active.checked ? [{strategy,mode:"gradiente_"+mode,levels:levels.valueAsNumber,
      distance:distance.valueAsNumber,weights:weights.value.split(",").map(Number),
      target_milli_r:target.valueAsNumber,risk_bp:risk.valueAsNumber,partial:cut.checked ?
        {trigger_milli_r:trigger.valueAsNumber,fraction_bp:fraction.valueAsNumber} : null}] : []};
}

function aoCandidate(){
  const single=h("input",{type:"checkbox",checked:true}), ladder=h("input",{type:"checkbox",checked:true});
  const base={strategy:"ao_ac_slope",target_milli_r:0,risk_bp:5,partial:null};
  return {node:h("div",{},
    h("p",{},"AC confirma em até 5 velas · stop 2 ATR · 15 min desde o primeiro negócio, sem inversão ou alvo · risco de 0,05% por variante."),
    h("label",{class:"chip"},single," Entrada única"),
    h("label",{class:"chip"},ladder," Dinâmico ATR · 2 níveis de 0,25 ATR · pesos iguais")),
    value:()=>[
      ...(single.checked?[{...base,mode:"entrada_unica",levels:0,distance:0,weights:[1]}]:[]),
      ...(ladder.checked?[{...base,mode:"gradiente_dinamico",levels:2,distance:250,weights:[1,1,1]}]:[])]};
}

export function gradientForm() {
  const form=h("div"), results=h("div"), reports=[], saved=new Map();
  const day=h("input",{type:"date","aria-label":"Dia do diagnóstico DEMO"});
  const cells=h("select",{"aria-label":"Série do diagnóstico DEMO"});
  const hours=h("select",{"aria-label":"Horário das entradas no Ultra"},
    h("option",{value:"weekdays_09_17"},"Seg a sex · 09h às 17h do servidor"),
    h("option",{value:"all"},"Sem filtro de horário"));
  const tariff=h("select",{"aria-label":"Comissão estimada no Ultra"},
    h("option",{value:"average"},"Média · US$ 3,25 por lote por lado"),
    h("option",{value:"raw_3"},"Raw · US$ 3 por lote por lado"));
  const notice=h("p",{class:"hint"});
  let variants=[], previous=null;
  const root=h("details",{hidden:true,class:"ultra-setup"},h("summary",{},"Comparar Experts por timeframe · Gradientes"),
    h("p",{},"Passe separado no Strategy Tester DEMO com os parâmetros nativos padrão e os Gradientes abaixo. A seleção do lote Python não é alterada. Cada passe usa um dia de ticks do servidor."),
    h("div",{class:"toolbar wrap"},cells,day,h("label",{},"Entradas ",hours),
      h("label",{},"Comissão se ausente ",tariff)),notice,
    h("p",{class:"hint"},"Com o filtro, às 17h cessam novas entradas. Reforços e saídas de ciclos abertos continuam. Todas as variantes compartilham o limite de risco da carteira."),
    h("p",{class:"hint"},"1.000 milésimos de R equivalem ao risco inicial. Uma redução de 5.000 equivale a 50% de cada posição. Após a parcial a grade deixa de adicionar posições."),
    form,assessmentButton("Revisar e testar em DEMO",()=>{
      const [symbol,timeframe]=(cells.value||"").split(" ");
      const selected=variants.flatMap(v=>v.value());
      if(!day.value || !timeframe || new Set(selected.map(r=>r.strategy)).size<2 || selected.length>32)
        throw new Error("Confira o dia, a série e os Gradientes de dois ou mais Experts. Limite de 32 variantes.");
      const summary=selected.map(v=>(v.strategy==="ao_ac_slope"?"AO/AC · 15 min sem inversão ou alvo":v.strategy)+" · "+(v.mode==="entrada_unica"?"Entrada única":options[v.mode.replace("gradiente_","")]+
        " · "+v.levels+" níveis"+(v.partial?" · parcial":""))).join("\n");
      if(!window.confirm("Iniciar um passe isolado no Strategy Tester DEMO?\n"+cells.value+" · "+day.value+"\n"+hours.selectedOptions[0].textContent+"\n"+tariff.selectedOptions[0].textContent+
        "\n"+summary+"\nComissão simulada se ausente. Sem autorização para operar."))return null;
      return {action:"ultra_gradient",acknowledge:true,symbol,timeframe,day:day.value,tariff:tariff.value,entry_window:hours.value,variants:selected};
    },job=>{
      const m=job.result;
      if(!m?.cycle_report)throw new Error(m?.gradient_error||"O passe não trouxe ciclos conciliados.");
      const r=m.cycle_report;
      r.attempt=job.attempt.slice(0,8);
      r.issues=m.issues;
      reports.unshift(r);
      if(reports.length>64)reports.pop();
      clear(results,cyclePanel(reports));
    },"/api/backtests/tester"));
  function update(robots,symbols,tfs,start) {
    root.hidden=robots.length<2;
    if(root.hidden)return;
    const key=JSON.stringify([robots.map(r=>r.key),symbols,tfs]);
    if(!day.value && start)day.value=start;
    if(key===previous)return;
    previous=key;
    const choices=symbols.filter(s=>["EURUSD","GBPUSD"].includes(s))
      .flatMap(s=>tfs.filter(t=>["M1","M5","M15","H1"].includes(t)).map(t=>s+" "+t));
    const prev=cells.value;
    clear(cells,...choices.map(s=>h("option",{value:s,selected:s===prev},s)));
    tariff.disabled=!cells.value.startsWith("EURUSD ");
    if(tariff.disabled)tariff.value="average";
    cells.onchange=()=>{previous=null;update(robots,symbols,tfs,start);};
    const omitted=[];
    variants=[];
    clear(form);
    for(const robot of robots) {
      const strategy=robot.key.replace(/^python:/,"");
      if(strategy==="ao_ac_slope"){
        if(cells.value!=="EURUSD M1"){omitted.push(robot.name+" (selecione EURUSD M1)");continue;}
        if(!saved.has(strategy))saved.set(strategy,aoCandidate());
        const item=saved.get(strategy);
        variants.push(item);
        form.append(h("details",{},h("summary",{},robot.name+" · candidato"),item.node));
        continue;
      }
      if(!Object.hasOwn(names,strategy)){omitted.push(robot.name);continue;}
      if(!saved.has(strategy))saved.set(strategy,Object.keys(options).map(k=>configuration(strategy,k)));
      const list=saved.get(strategy);
      variants.push(...list);
      form.append(h("details",{},h("summary",{},robot.name),
        h("button",{type:"button",onclick:()=>list.forEach(v=>v.select(true))},"Marcar seis Gradientes"),
        h("button",{type:"button",onclick:()=>list.forEach(v=>v.select(false))},"Limpar Gradientes"),list.map(v=>v.node)));
    }
    notice.textContent=(choices.length?"Confira a série e o dia antes de testar. ":"Marque EURUSD ou GBPUSD e M1, M5, M15 ou H1 no lote. ")+
      (omitted.length?"Sem perfil de Gradiente neste ensaio · "+omitted.join(", "):"");
  }
  return {root,results,update};
}
