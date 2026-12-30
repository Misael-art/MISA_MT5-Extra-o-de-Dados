// Um único formulário e uma única revisão para o lote comum e o comparador.
import {nativePicker} from "./comparison_native.js";
import {clear, h} from "./core.js";
import {action, field, select, sideNames} from "./comparison_picker.js";

export function comparisonPlan({form, resume, forward, go, update, invalidate, busy,
                                robotBoxes, symbolBoxes, tfBoxes, dates, tester}, started, runNative) {
  const home=form.parentNode;
  const holder=h("div");
  const note=h("div",{class:"hint",role:"status"});
  const error=h("div",{role:"alert"});
  const keep=h("input",{type:"checkbox"});
  const side=select("Lado no gráfico",sideNames);
  const back=action("Voltar ao gráfico",close);
  const modes=h("div",{class:"cmp-engines",role:"group","aria-label":"Motor do backtest"});
  const local=h("div",{},note,holder,error);
  const choices=()=>({keep:keep.checked?context.picks:[],side:Number(side.value)});
  const native=nativePicker({tester,robotBoxes,symbolBoxes,tfBoxes},rows=>{
    if(busy() || !context)return;
    const graph=choices();
    close();
    runNative(rows,graph);
  });
  function switchMode(name){
    if(busy())return;
    for(const button of modes.children)button.setAttribute("aria-pressed",String(button.value===name));
    local.hidden=name!=="python";
    native.show(name,context);
  }
  for(const [value,title] of Object.entries({python:"Lote Python",tester:"Strategy Tester",ultra:"Ultra Presets"}))
    modes.append(action(title,()=>switchMode(value),{value}));
  const dialog=h("dialog",{class:"cmp-plan","aria-label":"Backtests do comparador"},
    h("div",{class:"cmp-plan-title"},h("h2",{},"Backtests do comparador"),back),
    h("p",{class:"hint"},"Marque as combinações e revise o lote. O Plus confere cada uma antes do cálculo e reaproveita os testes idênticos, inclusive os que tiveram zero operações."),
    modes, h("div",{class:"cmp-plan-controls"},field("Lado no gráfico",side),
      h("label",{class:"check"},keep," Manter séries atuais compatíveis")),
    local,native.root);
  const axes=[[robotBoxes,"robot",b=>b.robot.key],[symbolBoxes,"symbol",b=>b.value],[tfBoxes,"timeframe",b=>b.value]];
  let previous, context;
  function sync(rows, filters) {
    const missing=[];
    for(const [boxes,key,value] of axes){
      const keys=new Set(filters[key]?[filters[key]]:rows.map(r=>r[key]));
      for(const b of boxes) {
        b.el.checked=!b.el.disabled && keys.has(value(b));
        if(b.el.checked) keys.delete(value(b));
      }
      missing.push(...keys);
    }
    update();
    return missing;
  }
  function open(selection) {
    if(dialog.open) return;
    if(busy())throw new Error("Há uma tarefa em andamento. Aguarde o término do lote.");
    if(forward.body().forward)throw new Error("Há um protocolo de confirmação e reserva em preparo. Conclua ou desmarque esse protocolo no lote antes de comparar.");
    context=selection;
    const {items,filters,range}=selection;
    const checked=axes.some(([boxes])=>boxes.some(b=>b.el.checked));
    previous=resume.checked;
    invalidate();
    resume.checked=resume.disabled=true;
    forward.element.hidden=true;
    go.textContent="Revisar combinações";
    keep.disabled=!items.length;
    keep.checked=Boolean(selection.fromPicker && items.length);
    side.value=String(selection.side);
    const warning=h("span");
    const apply=()=>{
      const missing=sync(items,filters);
      warning.textContent=missing.length?"Sem correspondência local para "+missing.join(", ")+". Confira as opções disponíveis. ":"";
    };
    const hasAxes=items.length||filters.robot||filters.symbol||filters.timeframe;
    if(hasAxes && (!checked || selection.fromPicker))apply();
    const edited=range && selection.rangeEdited;
    if(edited)dates.restore(range);
    const rules=[filters.source,filters.entry,filters.exit,filters.filters,filters.preset,filters.moment,filters.currency].filter(Boolean);
    clear(error);
    clear(note,warning,
      rules.length?h("p",{class:"warn"},"Critérios do histórico para conferir manualmente no lote · "+rules.join(" · ")):null,
      edited?"Período editado no gráfico aplicado ao lote. ":"",
      "O lote combina cada robô Python com todos os ativos e tempos marcados. Confira os métodos, parâmetros, datas e custos. Rótulos de estudos, presets e Tester servem apenas como referência.",
      h("div",{class:"toolbar wrap"},
        hasAxes?action("Usar seleção do comparador",apply):null,
        range?action("Usar período do gráfico",()=>{dates.restore(range);update();}):null));
    update();
    document.body.append(dialog);
    holder.append(form);
    switchMode("python");
    dialog.showModal();
    dialog.scrollTop=0;
  }
  function restore(){
    if(!context)return;
    native.dispose();
    context=null;
    home.prepend(form);
    forward.element.hidden=false;
    resume.checked=previous;
    resume.disabled=false;
    go.textContent="Revisar lote";
    dialog.remove();
    invalidate();
    update(false);
  }
  function close(){
    if(busy())return;
    if(dialog.open)dialog.close();
    restore();
  }
  dialog.addEventListener("cancel",event=>{event.preventDefault();close();});
  return {
    open,
    active:()=>dialog.open,
    accepted(job){
      const graph=choices();
      dialog.close();
      restore();
      started(job,graph);
    },
    failed(element){clear(error,element);error.scrollIntoView({block:"nearest"});},
    dispose(){native.dispose();if(dialog.open)dialog.close();dialog.remove();}
  };
}
