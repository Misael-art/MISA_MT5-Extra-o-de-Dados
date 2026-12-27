import { h, clear } from "./core.js";

export function researchGrid(catalog,changed) {
  const axes = catalog.axes || {};
  const registered = h("input",{type:"checkbox",onchange:changed});
  const menu = h("select",{"aria-label":"Robô e parâmetro da grade"});
  const fields = [];
  const rows = [];
  const items = h("div",{class:"methods-list"});
  const file = h("div",{class:"toolbar wrap"});
  for (const [robot,group] of Object.entries(axes)) {
    for (const [field, spec] of Object.entries(group.fields)) {
      const label = group.name + " · " + field;
      menu.append(h("option",{value:fields.length},label));
      fields.push({robot,field,label,spec});
      items.append(h("p",{class:"hint"}, label + " · " + spec.values.join(" / ")));
    }
  }
  const typed = h("input",{type:"text",autocomplete:"off",maxlength:65536,
    placeholder:"Valores separados por espaço", "aria-label":"Valores adicionais para comparar"});
  const hint = h("span",{class:"hint"});
  function show() {
    const {spec}=fields[Number(menu.value)];
    hint.textContent = "Padrão do catálogo " + spec.current + (spec.kind==="int" ? " · números inteiros" : "") +
      " · uma comparação por valor, com as mesmas regras da referência.";
  }
  const entries = h("div",{role:"status"}), warning=h("p",{class:"warn",role:"alert"});
  function draw() {
    clear(entries,rows.map((row,i) => h("div",{class:"toolbar wrap"},
      h("span",{},row.label+" · "+row.values.length + " valores · " +row.values.slice(0,10).join(" / ") +
        (row.values.length>10 ? " …" : "")),
      h("button",{onclick:()=>{rows.splice(i,1); draw();changed();}},"Remover "+row.label))));
  }
  function add() {
    clear(warning);
    const entry = fields[Number(menu.value)];
    const parts = typed.value.trim().split(/[\s;]+/);
    const values = parts.map(t => Number(t.replace(",",".")));
    if (parts.some(t=>!/^\d+(?:[.,]\d+)?$/.test(t)) || values.some(v=>!Number.isFinite(v) ||
        (entry.spec.kind==="int" && !Number.isSafeInteger(v))) || new Set(values).size!==values.length ||
        rows.reduce((n,r)=>n+r.values.length,values.length)>=catalog.cap) {
      clear(warning,"Confira tipos, repetições e o limite da grade. Use espaço entre valores e vírgula ou ponto como separador decimal.");
      return;
    }
    rows.push({...entry,values});
    typed.value="";
    draw();changed();
  }
  menu.onchange=show;
  typed.oninput=()=>{clear(warning);changed();};
  if (fields.length) show();
  file.append(menu,typed,h("button",{onclick:add},"Adicionar valores"),hint);
  const element = h("details",{},h("summary",{},"Comparar parâmetros de entrada e saída das estratégias"),
    h("p",{class:"hint"},"A grade usa os eixos declarados pelos próprios robôs selecionados. " +
      "Muda um valor por vez. Não combina parâmetros entre si ou com as alternativas de gestão. " +
      "As hipóteses entram na correção estatística quando há reserva."),
    h("label",{class:"check"},registered," Incluir a grade dos robôs marcados"),
    h("details",{},h("summary",{},"Conferir eixos e valores cadastrados"),items),
    h("p",{class:"hint"},"Valores adicionais precisam pertencer a um robô marcado e ser diferentes dos valores já selecionados e da referência."),
    file,warning,entries);
  function body() {
    if (typed.value.trim()) {
      element.open=true;
      typed.focus();
      throw new Error("Adicione ou limpe os valores pendentes antes de revisar.");
    }
    if (!rows.length && !registered.checked) return {};
    return {parameter_grid:{registered:registered.checked,extra:rows.map(({robot,field,values})=>({robot,field,values}))}};
  }
  return {element:fields.length ? element : null, body};
}
