import { h, clear } from "./core.js";

const modes = { fixo: "Fixo", dinamico: "Dinâmico ATR", direcional: "Direcional",
  vetor: "Vetor", reancorado: "Reancorado", reposicao: "Reposição" };
const strategy = key => ({ ha_hilo:"HA HiLo", donchian:"Donchian", ema_atr:"EMA + ATR", bb_rsi:"BB + RSI",
  stoch_ema9:"Estocástico + EMA 9", vwap_bands:"Bandas VWAP", madrid:"Madrid", squeeze:"Squeeze"
}[key] || key.replaceAll("_", " ").toUpperCase());
const warning = key => ({deadline:"prazo de execução excedido",tick_stream:"divergência nos ticks entregues",
  history_stream:"divergência no histórico de ticks",grid_peak:"pico divergente",grid_coverage:"grade sem adições",
  cycle_costs:"custos não conciliados",simultaneous_positions:"sem posições simultâneas",
  real_ticks_report:"cobertura de ticks reais incompleta",failed_entry:"entrada não confirmada",
  tester_report:"divergência no relatório",portfolio_journal:"reservas não conciliadas"}[key] || key);
const label = key => modes[key.replace("gradiente_", "")] || key;
const numeric = (x, n = 2, signed = false) => x == null ? "—" : x.toLocaleString("pt-BR",
  { minimumFractionDigits:n, maximumFractionDigits:n, signDisplay:signed ? "exceptZero" : "auto" });
const amount = x => x == null ? "—" : numeric(x / 100, 2, true);
function time(x) {
  if (x==null) return "—";
  const seconds=Math.round(x/1000);
  return [Math.floor(seconds/3600), Math.floor(seconds/60)%60, seconds%60].map(n=>String(n).padStart(2,"0")).join(":");
}
const tone = x => x > 0 ? "up" : x < 0 ? "down" : "";
const execution = ["armed", "touched", "cycles", "expired", "pending", "refused", "reductions", "protection_changes"];
const titles = { armed:"Intenções", touched:"Toques", expired:"Expiradas", pending:"Sem desfecho",
  refused:"Recusas", reductions:"Parciais", protection_changes:"Ajustes de stop", screen:"Triagem", cycles:"Ciclos", adds:"Adições", peak:"Pico / ciclo", wins:"Vitórias", losses:"Perdas",
  flat:"Neutras", pf:"Fator de lucro", win_rate:"Acerto", dd:"DD máx.", net:"Líquido", native:"Tester",
  stressed:"Estresse", mfe:"Máx. flutuante", mae:"Mín. flutuante", max_buy:"Compra (lotes)", max_sell:"Venda (lotes)",
  avg_ms:"Tempo médio", win_ms:"Tempo em ganho", loss_ms:"Tempo em perda", gain:"Ganho médio", loss:"Perda média" };
const groups = {
  "Visão geral":["cycles","adds","peak","wins","losses","flat","net","pf","dd"],
  "Resultado":["cycles","win_rate","gain","loss","pf","native","net","stressed","screen"],
  "Duração":["cycles","wins","losses","avg_ms","win_ms","loss_ms"],
  "Exposição e risco":["peak","max_buy","max_sell","mfe","mae","dd"],
};
function value(r,k) {
  if (execution.includes(k)) return r[k] ?? "—";
  if (k==="screen") return r.screen || "—";
  if (!r.cycles && !["cycles","adds","peak","wins","losses","flat"].includes(k)) return "—";
  if (k.endsWith("_ms")) return time(r[k]);
  if (k==="pf") return r.pf==null && r.gross_win>0 ? "∞" : numeric(r.pf);
  if (k==="win_rate") return numeric(r[k],1)+"%";
  if (k.startsWith("max_")) return numeric(r[k]);
  if (k==="dd") return numeric(r.dd/100);
  if (["gain","loss","native","net","stressed","mfe","mae"].includes(k)) return amount(r[k]);
  return r[k];
}
function methods(title, items) {
  return h("div", {}, h("h4",{},title),h("table",{},
    h("thead",{},h("tr",{},["Método","Qtd.","V","P","Líquido"].map(k=>h("th",{scope:"col"},k)))),
    h("tbody",{},Object.entries(items).map(([name,r])=>h("tr",{},h("th",{scope:"row"},name),
      h("td",{},r.count),h("td",{class:"up"},r.wins),h("td",{class:"down"},r.losses),
      h("td",{class:tone(r.net)},amount(r.net)))))));
}

export function cyclePanel(reports) {
  const root = h("section",{class:"uc", "aria-label":"Comparação de Experts por timeframe"});
  let group = "Visão geral", sort = "", sign = -1, expanded = null, selected = 0;
  const bar = h("div",{class:"uc-bar"}), body = h("div"), tabs = h("div",{class:"uc-bar"});
  const selection = h("select",{"aria-label":"Ativo, timeframe e dia",onchange:()=>{
    selected=Number(selection.value); expanded=null; render();
  }},reports.map((r,i)=>h("option",{value:i},r.symbol+"  ·  "+r.timeframe+"  ·  "+
    new Date(r.start).toLocaleDateString("pt-BR",{timeZone:"UTC"})+(r.attempt?" · "+r.attempt:""))));
  root.append(h("div",{class:"uc-head"},h("div",{},h("small",{},"STRATEGY TESTER   /   DEMO"),
    h("h2",{},"Comparativo de Experts")),selection),bar,tabs,body,
    h("details",{},h("summary",{},"Como ler os resultados"),
      h("p",{},"Uma operação reúne a entrada inicial, as adições e todas as saídas até zerar o ciclo. V e P nas tabelas de métodos contam eventos. Cada tabela explica o mesmo líquido. Somá-las duplicaria o resultado."),
      h("p",{},"O fator de lucro divide ganhos por perdas absolutas dos ciclos líquidos. ∞ indica ganhos sem perdas. O traço indica falta de amostra. Tempos em hh:mm:ss."),
      h("p",{},"DD máx. mede a queda do topo ao fundo na curva da variante, incluindo posições abertas. Os extremos flutuantes usam o preço de liquidação. Exposição em lotes usa sinal positivo para compra e negativo para venda."),
      h("p",{},"Tester mostra o resultado observado. Líquido desconta a comissão estimada quando ausente. Estresse soma o custo de um ponto por lado. Custos aproximados e divergências de ticks impedem qualificação econômica.")));
  function render() {
    const old=body.querySelector(".uc-scroll");
    const scroll=[old?.scrollLeft||0,old?.scrollTop||0];
    const report = reports[selected], t=report.totals;
    clear(bar,...[["Ciclos",t.cycles],["Vitórias",t.wins,"up"],["Perdas",t.losses,"down"],
      ["Adições",t.adds],["Pico por ciclo",t.peak],
      ...(report.portfolio_peak!=null ? [["Pico simultâneo da carteira",report.portfolio_peak]] : []),
      ["Líquido · "+report.currency,amount(t.net),tone(t.net)]]
      .map(([name,v,cls])=>h("div",{class:"uc-stat"},name,h("strong",{class:cls},v))));
    const views=report.rows.some(r=>r.methods) ? {...groups, "Execução":execution} : groups;
    if (!(group in views)) { group="Visão geral"; sort=""; }
    clear(tabs,...Object.keys(views).map(name=>h("button",{type:"button","aria-pressed":String(name===group),
      onclick:()=>{group=name; sort=""; render(); tabs.querySelector('[aria-pressed="true"]').focus();}},name)));
    const cols=views[group], rows=[...report.rows];
    if (sort==="screen") rows.sort((a,b)=>sign*String(a.screen).localeCompare(String(b.screen),"pt-BR"));
    else if (sort) {
      const score=r=>sort==="pf" && r.pf==null && r.gross_win>0 ? Infinity : r[sort];
      rows.sort((a,b)=>score(a)==null ? (score(b)==null ? 0 : 1) : score(b)==null ? -1 : sign*(score(a)-score(b)));
    }
    const head=h("tr",{},h("th",{scope:"col"},"Estratégia"),h("th",{scope:"col"},"Gradiente"),
      cols.map(k=>h("th",{scope:"col","aria-sort":sort!==k?"none":sign>0?"ascending":"descending"},
        h("button",{type:"button",onclick:()=>{sign=sort===k?-sign:-1; sort=k; render();
          body.querySelector('th[aria-sort]:not([aria-sort="none"]) button').focus();}},
        titles[k]+(sort!==k?"":sign<0?" ↓":" ↑")))));
    const grid=h("tbody");
    for (const r of rows) {
      const opened=r.owner===expanded, key="uc-"+r.owner, name=strategy(r.strategy);
      const code=r.methods?"#"+(r.priority+1)+" · ":"";
      const toggle=h("button",{type:"button",class:"uc-open","aria-expanded":String(opened),
        "aria-label":code+name+" · "+label(r.mode)+" · Entradas e saídas",dataset:{owner:key},
        onclick:()=>{expanded=opened?null:r.owner; render(); body.querySelector('[data-owner="'+key+'"]').focus({preventScroll:true});}},
        opened?"▾  ":"▸  ",code+name);
      grid.append(h("tr",{class:opened?"uc-active":""},h("th",{scope:"row"},toggle),
        h("td",{class:"uc-mode"},label(r.mode)),cols.map(k=>{
          const cls = ["losses","dd","refused"].includes(k) ? (r[k]?"down":"") : k==="wins" ? (r.wins?"up":"") :
            k==="peak" && r.peak && r.peak===t.peak ? "top" :
            ["gain","loss","net","native","stressed","mae","mfe"].includes(k) ? tone(r[k]) : "";
          return h("td",{class:cls},value(r,k));
        })));
      if (opened) grid.append(h("tr",{},h("td",{colspan:cols.length+2,class:"uc-detail"},
        report.strategy_peaks?.[r.strategy]!=null && h("p",{},
          "Pico simultâneo de " + strategy(r.strategy) + " em todas as variantes · " + report.strategy_peaks[r.strategy] +
          " posições. Pico desta variante por ciclo · " + r.peak + "."),
        r.methods && h("p",{},h("strong",{},"Regras da revisão ",code, " "),
          "Entrada · ",r.methods.entry," | Saída · ",r.methods.profit_exit,
          " | Proteção · ",r.methods.protection," | Parcial · ",r.methods.partial_exit_plan),
        r.protection_by_reason && h("p",{},
          "Etapas parciais confirmadas · ",r.reductions,". Negócios de redução · ",r.reduced_tickets,". ",
          r.protection_changes ? "Ajustes de stop · "+Object.entries(r.protection_by_reason)
            .map(([key,n])=>key+" ("+n+")").join(" · ") : "Nenhum ajuste do stop inicial."),
        h("div",{class:"uc-pair"},methods("Entradas",r.entries),methods("Saídas",r.exits)),
        h("p",{},"V e P por evento · Ambos os grupos totalizam ",amount(r.net)," ",report.currency," cada. Preset ",r.preset.slice(0,10)))));
    }
    clear(body,group==="Resultado" && report.screening ? h("p",{},"Triagem de um dia · Mínimo de ",
      report.screening.min_cycles," ciclos e ",report.screening.min_sessions," sessões. Nenhuma variante está qualificada.") : null,
      report.issues?.length ? h("p",{class:"top uc-warning"},"Pendências do ensaio · "+report.issues.map(warning).join(" · ")) : null,
      group==="Execução" && h("p",{class:"uc-hint"},
        "Uma intenção vira toque, expira ou chega ao fim da fita sem desfecho. Cada toque inicia um ciclo ou gera uma recusa. " +
        "Parciais contam etapas confirmadas e ajustes de stop contam mudanças da cesta. Abra a linha para conferir as regras."),
      h("p",{class:"uc-hint"},"Abra uma estratégia para ver entradas e saídas. Valores em ",report.currency," · Apenas Gradientes · Custos estimados"),
      h("div",{class:"uc-scroll",tabindex:0},h("table",{},h("thead",{},head),grid)));
    const scroller=body.querySelector(".uc-scroll");
    scroller.scrollLeft=scroll[0];
    scroller.scrollTop=scroll[1];
  }
  render();
  return root;
}
