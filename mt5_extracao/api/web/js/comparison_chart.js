// Valores e recortes vêm da API. A escala controla apenas a geometria.
import { h, fmt, clear } from "./core.js";

export const metrics = {net:"Resultado líquido", count:"Operações", rate:"Acerto", pf:"Fator de lucro", dd:"Drawdown máximo"};
const rows = ["count", "rate", "pf", "net", "dd"];
export const mark = i => h("i", {class:"cmp-dot cmp-c"+i,"aria-hidden":"true"});
const money = (unit, n) => unit === "Sem registro" ? fmt.num(n,2) : fmt.money(n,unit);
const value = (m,key,unit) => {
  if (!m) return "—";
  if (key === "pf" && m.no_loss) return "∞";
  if (m[key] == null) return "—";
  if (key === "count") return fmt.int(m.count);
  if (key === "rate") return fmt.num(m.rate,2)+"%";
  return key === "pf" ? fmt.num(m.pf,2) : money(unit,m[key]);
};

function matrix(data, names, metric, select) {
  return h("div",{class:"cmp-matrix"+(names.length<=2?" cmp-pair":""),tabindex:0,role:"region","aria-label":"Resumo da comparação"},
    h("table",{},h("thead",{},h("tr",{},h("th",{scope:"col"},"Período selecionado"),
      names.map((n,i)=>h("th",{scope:"col"},mark(i),n)))),
      h("tbody",{},rows.map(key=>h("tr",{class:key===metric?"cmp-active":""},
        h("th",{scope:"row"},h("button",{type:"button",onclick:()=>select(key),
          "aria-pressed":String(key===metric),title:"Ver no gráfico"},metrics[key])),
        data.series.map(s=>h("td",{class:key==="net"?fmt.signClass(s.totals.net):""},
          value(s.totals,key,data.currency))))))));
}

const short = iso => fmt.isoDate(iso).slice(0,5);
function period(p,interval) {
  if (p.start===p.end) return fmt.isoDate(p.start);
  if (interval==="month" && p.start.endsWith("-01") &&
      new Date(p.end+"T00:00:00Z").getUTCDate()===new Date(Date.UTC(+p.end.slice(0,4),+p.end.slice(5,7),0)).getUTCDate())
    return p.start.slice(5,7)+"/"+p.start.slice(0,4);
  return short(p.start)+" – "+short(p.end);
}

function scale(numbers,key) {
  const low=Math.min(0,...numbers), high=Math.max(0,...numbers);
  if (low===high) return {min:0,max:1,step:1,empty:true};
  const raw=(high-low)/7, unit=10**Math.floor(Math.log10(raw));
  const step=Math.max(key==="count"?1:0,unit*([1,2,2.5,5,10].find(v=>v*unit>=raw)??10));
  return {min:Math.floor(low/step)*step,max:Math.ceil(high/step)*step,step};
}

export function drawComparison(container, data, names, key, interval, context, select, drill) {
  const axisName = key==="net" || key==="dd" ? (data.currency==="Sem registro"?"Moeda sem registro":data.currency)
    : key==="rate"?"%":metrics[key];
  const numbers = data.series.flatMap(s=>s.points.map(b=>b?.[key])).filter(Number.isFinite);
  const {min,max,step,empty}=scale(numbers,key);
  const size=max-min, divisions=Math.round(size/step);
  const x = n => (n-min)*100/size;
  const zero = x(0);
  const axis = h("div",{class:"cmp-track cmp-ticks"});
  const compact = new Intl.NumberFormat("pt-BR",{notation:"compact",maximumSignificantDigits:3});
  for (let i=0;i<=(empty?0:divisions);i++) {
    const n = (Math.round(min/step)+i)*step;
    axis.append(h("span",{style:"left:"+100*i/divisions+"%"},compact.format(n)));
  }
  const plot = h("div",{class:"cmp-plot",style:"--cmp-step:"+100/divisions+"%",role:"region",tabindex:0,"aria-label":"Gráfico por período"},
    h("div",{class:"cmp-line cmp-axis"},h("span",{},"Período"),axis,h("span",{},axisName)));
  const readout = h("div",{class:"cmp-readout",role:"status"});
  const reset = () => clear(readout,"Selecione um intervalo para detalhar. Passe sobre uma barra ou use Tab para ler os valores.");
  plot.addEventListener("mouseleave",()=>{if(!plot.contains(document.activeElement))reset();});
  reset();
  data.periods.forEach((p,j)=>{
    const label = period(p,interval);
    const bars=h("div",{class:"cmp-bars"});
    const group=h("div",{class:"cmp-group"},h("button",{class:"cmp-range",type:"button",
      title:"Detalhar "+label,onclick:()=>drill(p)},label),bars);
    data.series.forEach((s,i)=>{
      const b=s.points[j], number=b?.[key], valid=Number.isFinite(number);
      const details = names[i]+" · "+fmt.isoDate(p.start)+" a "+fmt.isoDate(p.end)+" · "+
        (!b?"Fora da cobertura":!b.count?"Sem operações":rows.map(k=>metrics[k]+" "+value(b,k,data.currency)).join("  /  "))+
        (b?.partial?" · Cobertura parcial":"");
      const peek=()=>{readout.textContent=details;};
      const bar = valid ? h("span",{class:"cmp-fill cmp-c"+i,
        style:"left:"+Math.min(zero,x(number))+"%;width:"+Math.abs(x(number)-zero)+"%"}) : null;
      bars.append(h("div",{class:"cmp-line cmp-bar",tabindex:0,role:"img","aria-label":details,
          onmouseenter:peek,onfocus:peek,onclick:peek},
        h("div",{class:"cmp-track"},h("i",{class:"cmp-zero",style:"left:"+zero+"%"}),bar),
        h("span",{class:"cmp-value cmp-c"+i},mark(i),value(b,key,"Sem registro"),b?.partial?"*":"")));
    });
    plot.append(group);
  });
  const notes = [];
  if (data.series.some(s=>s.points.some(p=>p?.partial))) notes.push("* Cobertura parcial do intervalo.");
  if (data.series.some(s=>s.points.some(p=>!p))) notes.push("Há intervalos fora da cobertura de uma série.");
  if (data.currency==="Sem registro") notes.push("Moeda sem registro. Confira a unidade antes de comparar.");
  if (data.series.some(s=>s.totals.no_loss)) notes.push("∞ indica ganhos sem perdas na amostra.");
  if (data.series.some(s=>!s.totals.count)) notes.push("Sem operações em pelo menos uma série. O traço indica valor indisponível.");
  const bases=new Set(data.series.filter(s=>s.totals.count).map(s=>s.basis));
  if (bases.size>1) notes.push("As bases de drawdown diferem. Confira cada série antes de comparar as quedas.");
  else if (bases.size) notes.push(bases.has("intraciclo")?"Drawdown inclui a variação durante os ciclos.":"Drawdown calculado pelos saldos de fechamento.");
  clear(container, matrix(data,names,key,select),
    h("div",{class:"cmp-chart"},
      h("div",{class:"cmp-head"},h("h3",{},metrics[key]+" por "+({day:"dia",week:"semana",month:"mês"})[interval]),
        h("div",{class:"cmp-legend"},names.map((n,i)=>h("span",{},mark(i),n)))),
      context?h("div",{class:"hint cmp-context"},context):null,plot,readout),
    h("p",{class:"hint cmp-notes"},notes.join(" ")," Períodos pelo encerramento no relógio da origem. Cada intervalo começa com o saldo zerado para medir a queda."));
}
