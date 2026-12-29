// Apresenta apenas as medidas da revisão retornadas pelo servidor.
import { h, clear, fmt, table } from "./core.js";

const amount = value => value == null ? "—" : h("span", {class:fmt.signClass(value)}, fmt.signed(value));
const numeric = (label, value) => ({label, num:true, value});
const period = ms => fmt.num(ms / 60000, 2);
const duration = range => range == null ? "—" : range[0] === range[1] ?
  period(range[0]) : period(range[0]) + " a " + period(range[1]);

export function gradientReport(rows, method) {
  const area = h("div"), note = h("p", {class:"hint"});
  const select = h("select", {"aria-label":"Medidas da carteira por estratégia", onchange:render},
    ["Resumo", "Resultado", "Duração em minutos", "Exposição e risco", "Entradas", "Saídas"]
      .map((label,index)=>h("option", {value:index}, label)));
  const rankings = [
    ["Prioridade da carteira", r=>r.priority],
    ["Maior líquido", r=>-r.net], ["Menor líquido", r=>r.net],
    ["Mais ciclos", r=>-r.cycles], ["Mais adições", r=>-r.additions],
    ["Maior pico por ciclo", r=>-r.peak], ["Maior queda realizada", r=>-r.statistics.closed_drawdown_pct],
    ["Maior fator de lucro", r=>r.statistics.profit_factor == null ? Infinity : -r.statistics.profit_factor],
  ];
  const order = h("select", {"aria-label":"Ordenar as estratégias por", onchange:render},
    rankings.map(([title], i)=>h("option", {value:i}, title)));
  const identities = [{label:"Estratégia e Gradiente", wrap:true, sticky:"gradient-identity",
    value:row=>h("div", {class:"gradient-label"}, h("span", {class:"gradient-rank",
      title:"Prioridade da carteira"}, row.priority+1), method(row))}];
  const cycles = numeric("Ciclos", row=>row.cycles);
  const results = [numeric("Ganhos", row=>h("span", {class:"good"}, row.wins)),
    numeric("Perdas", row=>h("span", {class:"bad"}, row.losses))];
  const net = numeric("Líquido", row=>amount(row.net));
  function render() {
    const view = Number(select.value);
    const columns = [...identities];
    let data = rows, hint = "";
    if (view === 0) {
      columns.push(cycles, numeric("Vetados", r=>r.blocked), numeric("Adições", r=>r.additions),
        numeric("Parciais", r=>r.partials), numeric("Pico por ciclo", r=>r.peak ?
          h("strong", {class:"gradient-peak"}, r.peak) : "—"), ...results, net);
      hint = "Um ciclo inclui a entrada e suas adições até a última saída. O pico por ciclo conta posições.";
    } else if (view === 1) {
      columns.push(cycles, ...results, numeric("Neutros", r=>r.statistics.flat),
        numeric("Acerto", r=>r.cycles ? fmt.num(100*r.wins/r.cycles, 1) + "%" : "—"),
        numeric("Ganho médio", r=>amount(r.statistics.gain)), numeric("Perda média", r=>amount(r.statistics.loss)),
        numeric("Fator de lucro", r=>r.statistics.profit_factor == null ?
          (r.wins ? "Sem perdas" : "—") : fmt.num(r.statistics.profit_factor, 2)), net);
      hint = "Fator de lucro calculado sobre os resultados líquidos dos ciclos admitidos.";
    } else if (view === 2) {
      columns.push(cycles, numeric("Tempo médio", r=>duration(r.statistics.duration_ms.all)),
        numeric("Com ganho", r=>duration(r.statistics.duration_ms.win)),
        numeric("Com perda", r=>duration(r.statistics.duration_ms.loss)));
      hint = "Execuções dentro de uma barra geram limites inferior e superior para a duração média.";
    } else if (view === 3) {
      const measure = (label, key, digits=2) => numeric(label, r=>r.cycles ? fmt.num(r.statistics[key], digits) : "—");
      columns.push(measure("Pico comprado (lotes)", "buy_lots", 4), measure("Pico vendido (lotes)", "sell_lots", 4),
        measure("Máx. favorável", "favorable"), measure("Máx. adverso", "adverse"),
        measure("DD máx.", "closed_drawdown"), measure("DD máx. (%)", "closed_drawdown_pct"));
      hint = "Lotes vendidos têm sinal negativo. Extremos líquidos observados nos fechamentos e na liquidação. " +
        "O drawdown de cada linha usa o saldo realizado desde o capital inicial e não inclui a flutuação entre barras.";
    } else {
      const field = view === 4 ? "entries" : "exits";
      data = rows.flatMap(row => Object.entries(row.statistics[field]).map(([name,item]) => ({...row, ...item, name})));
      columns.push({label:view === 4 ? "Entrada inicial" : "Motivo do encerramento", wrap:true, value:r=>r.name},
        cycles, ...results, net);
      hint = "Cada ciclo conta uma vez pelo método da raiz ou pela saída final. O líquido inclui adições e parciais.";
    }
    const metric = rankings[Number(order.value)][1];
    const sorted = [...data].sort((a,b) => metric(a)-metric(b) || a.priority-b.priority);
    clear(note, hint + (order.value === "0" ? "" : " A ordem visual preserva a prioridade numerada da carteira."));
    clear(area, table(columns, sorted, {maxHeight:"25rem", empty:"Não houve ciclos admitidos."}));
  }
  render();
  return h("section", {class:"gradient-breakdown"}, h("div", {class:"toolbar wrap"},
    h("label", {class:"method-field"}, "Visão por estratégia", select),
    h("label", {class:"method-field"}, "Ordenar por", order)), note, area);
}
