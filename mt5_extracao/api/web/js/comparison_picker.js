import {clear, fmt, h} from "./core.js";

export const action = (name, fn, attrs={}) => h("button",{type:"button",onclick:fn,...attrs},name);
export const select = (name, choices, change) => h("select",{"aria-label":name,onchange:change},
  Object.entries(choices).map(([key,text])=>h("option",{value:key},text)));
export const field = (text, input) => h("label",{class:"cmp-field"},h("span",{},text),input);
export const sideNames = {"0":"Compras e vendas","1":"Compras","-1":"Vendas"};
const axes = {source:"Origem",symbol:"Ativo",robot:"Expert / robô",timeframe:"Timeframe",preset:"Preset / Ultra Preset",
  entry:"Tipo de entrada",exit:"Tipo de saída",filters:"Filtro de entrada",moment:"Momento da ação",currency:"Moeda"};
const tags=(r,k)=>Array.isArray(r[k])?r[k]:[r[k]];
const desc = r => [r.robot,r.symbol,r.timeframe,r.preset,r.name,r.source,r.id.slice(-8)].join("  ·  ");
const range = r => fmt.isoDate(r.start)+" – "+fmt.isoDate(r.end);
const tf = value => {
  const match = /^([MHDW]|MN)(\d+)$/.exec(value);
  return match ? ({M:1,H:60,D:1440,W:10080,MN:43200})[match[1]]*Number(match[2]) : Infinity;
};
function optionValues(items,key,moments) {
  const choices=[...new Set(items.flatMap(item=>tags(item,key)))];
  choices.sort((a,b)=>key==="timeframe"?tf(a)-tf(b):a.localeCompare(b,"pt-BR",{numeric:true}));
  const available = Object.fromEntries(choices.map(v=>[v,key==="moment"?moments[v]:v]));
  return {"":"Todos",...(key==="moment"?moments:available)};
}

export function picker(catalog, existing, apply, cancel, prepare) {
  const picks=existing.map(r=>({...r})), {items, moments, limit}=catalog;
  const lookup=new Map(items.map(i=>[i.id,i]));
  const list=h("div",{class:"cmp-list"}), chosen=h("div",{class:"cmp-picks"});
  const status=h("span",{role:"status"}), alert=h("p",{role:"alert",class:"warn"});
  const search=h("input",{type:"search","aria-label":"Buscar execução",placeholder:"Nome ou referência",oninput:render});
  const inputs=Object.fromEntries(Object.entries(axes).map(([key,title])=>[key,select(title,optionValues(items,key,moments),render)]));
  const side=select("Lado da nova série",sideNames,render);
  const compareBy=select("Comparar por",{entry:"Entradas",exit:"Saídas",filters:"Filtros",moment:"Momentos",robot:"Experts",
    timeframe:"Timeframes",preset:"Presets e Ultra Presets"},render);
  const count=h("strong");
  const confirm=action("Aplicar séries",()=>{
    if (picks.length) apply(picks);
  },{class:"primary"});
  function selected() {
    alert.textContent="";
    count.textContent=picks.length+" de "+limit+" séries";
    confirm.disabled=!picks.length;
    clear(chosen,picks.map((p,index)=>{
      const r=lookup.get(p.id);
      return h("div",{},h("span",{},r.name+" · "+r.symbol+" "+r.timeframe+" · "+sideNames[p.side]),
        action("×",()=>{picks.splice(index,1);render();},{"aria-label":"Remover "+r.name}));
    }));
  }
  function matching() {
    const query=search.value.trim().toLocaleLowerCase("pt-BR");
    return items.filter(r=>(!query||desc(r).toLocaleLowerCase("pt-BR").includes(query)) &&
      Object.entries(inputs).every(([k,input])=>!input.value||tags(r,k).includes(input.value)));
  }
  function contains(r) {return picks.some(p=>p.id===r.id&&p.side===Number(side.value));}
  function add(r) {
    if (picks.length>=limit || contains(r)) return;
    picks.push({id:r.id,side:Number(side.value)});
  }
  const group=action("Escolher uma por tipo",()=>{
    const pool=matching(), axis=compareBy.value, first=pool[0];
    if(!first)return;
    const seen=new Set();
    let start=first.start, end=first.end;
    picks.splice(0);
    for(const r of pool){
      const identity=JSON.stringify(r[axis]);
      if(seen.has(identity)||r.currency!==first.currency||r.symbol!==first.symbol||
        r.end<start||r.start>end)continue;
      if(r.start>start) start=r.start;
      if(r.end<end) end=r.end;
      seen.add(identity);
      add(r);
    }
    render();
    alert.textContent="Primeiro resultado de cada tipo para "+first.symbol+" com a mesma moeda e datas em comum. "+
      (seen.size>limit?"Mostrando os "+limit+" primeiros de "+seen.size+". ":"")+"Revise a seleção antes de aplicar.";
  });
  function render(keep=40){
    selected();
    const found=matching();
    status.textContent=fmt.int(found.length)+" execuções";
    group.disabled=!found.length;
    clear(list);
    let offset=0;
    function page(until=offset+40){
      for(const r of found.slice(offset,until)){
        const on=contains(r);
        const toggle=action(on?"Retirar":"Adicionar",()=>{
          if(on) picks.splice(picks.findIndex(p=>p.id===r.id&&p.side===Number(side.value)),1);
          else add(r);
          const scroll=list.scrollTop;
          render(offset);
          list.scrollTop=scroll;
          list.querySelectorAll(".cmp-option button")[found.indexOf(r)]?.focus({preventScroll:true});
        },{"aria-label":(on?"Retirar ":"Adicionar ")+desc(r),"aria-pressed":String(on),disabled:!on&&picks.length>=limit});
        list.append(h("div",{class:"cmp-option"},h("div",{},h("strong",{},r.name+" · "+r.symbol+" "+r.timeframe),
          h("div",{},r.robot+" · "+r.preset+" · "+r.source+" · "+r.currency+" · "+range(r)+" · "+fmt.int(r.count)+" op."),
          h("small",{},[...r.entry,...r.exit,...r.filters,moments[r.moment]].join(" / ")+" · "+r.id.slice(-8))),toggle));
      }
      offset=until;
      if(offset<found.length){
        const more=action("Mostrar mais",()=>{more.remove(); page();});
        list.append(more);
      }
    }
    page(Number.isInteger(keep)?keep:40);
    if(!found.length)list.append(h("p",{class:"hint"},"Nenhuma execução gravada com esses critérios. Ajuste os filtros ou prepare um novo backtest."));
  }
  const reset=action("Limpar filtros",()=>{search.value=""; for(const input of Object.values(inputs))input.value="";render();});
  render();
  return h("section",{class:"cmp-picker","aria-label":"Seleção das séries"},
    h("div",{class:"cmp-head"},h("h3",{},"Selecionar execuções"),reset),
    h("div",{class:"cmp-fields"},field("Buscar execução",search),
      Object.entries(axes).map(([k,title])=>field(title,inputs[k])),field("Lado da nova série",side)),
    h("div",{class:"cmp-actions"},field("Comparar por",compareBy),group,
      action("Executar pendentes",()=>prepare(Object.fromEntries(Object.entries(inputs).map(([k,v])=>[k,k==="moment"?moments[v.value]:v.value])),
        picks,Number(side.value),alert)),status),
    h("p",{class:"hint"},"Os filtros localizam testes salvos. Escolha o momento e o lado antes de adicionar cada série. Sem registro indica que a ficha original não informa a regra."),
    list,h("div",{class:"cmp-head"},count,action("Retirar todas",()=>{picks.splice(0);render();})),chosen,alert,
    h("div",{class:"cmp-actions"},confirm,action("Cancelar",cancel)));
}
