import { params, reveal } from "../destination.js";
import { coverageText, qualityText, revealReview } from "../series.js";
import { runIndividual } from "../individual.js";
// Backtests (§11.7, MP-PAR-04): backtest de estratégia (mt5x backtest), lote robôs × ativos × TFs (diálogo "Iniciar
// backtest" do Tk, ação Backtest do painel e mt5x robots backtest em lote) e as estratégias (mt5x strategies).
// Robôs MQL5 rodam no Strategy Tester, que segue no MT5 Extração. Nada aqui envia ordem.
import { equityChart } from "../result_charts.js";
import { api, card, clear, errorBox, fmt, h, soonCard, table, viewHeader } from "../core.js";

const num = (v, d = 2) => (v === null || v === undefined || Number.isNaN(Number(v)) ? "—" : Number(v).toFixed(d).replace(".", ","));
const pct = (v) => (v === null || v === undefined ? "—" : `${num(Number(v) * 100, 1)}%`);
const STATE = { na_fila: "Na fila", executando: "Executando", concluido: "Concluído", cancelado: "Cancelado", erro: "Erro" };



function saveText(filename, text) {
  const link = h("a", { href: URL.createObjectURL(new Blob([text], { type: "text/csv;charset=utf-8" })), download: filename });
  document.body.append(link); link.click(); link.remove();
}

const chips = (m) => h("div", { class: "toolbar" },
  [["Operações", fmt.int(m.trades)], ["Acerto", pct(m.win_rate)], ["Profit factor", num(m.profit_factor)], ["Payoff", num(m.payoff)],
    ["Expectativa (R)", num(m.expectancy_r)], ["Resultado", `${num(m.net_profit)} (${pct(m.return_pct)})`], ["Queda máxima", pct(m.max_drawdown_pct)]]
    .map(([k, v]) => h("span", { class: "chip" }, `${k} ${v}`)));

export function render(main) {
  let alive = true;
  let timer = null;
  const strategyBox = h("div");
  const archive = h("div");
  const opened = h("div");
  let chart, refresh = 0, selection = 0, offset = 0;
  const batchBox = h("div");
  const infoBox = h("div");
  clear(main, viewHeader("Backtests", "Backtest de uma estratégia num ativo, lote de robôs Python em várias séries e o guia das estratégias, pelos mesmos serviços da CLI. Robôs MQL5 rodam no Strategy Tester do MT5 Extração."),
    h("section", { class: "card", id:"individual-prepare" }, h("h2", {}, "Backtest de estratégia"), h("p", { class: "hint" }, "O mesmo de mt5x backtest: uma estratégia num ativo e TF, com parâmetros e período opcionais."), strategyBox),
    h("section", { class: "card section", id: "individual-history" }, h("h2", {}, "Resultados individuais"),
      h("p", { class: "hint" }, "Estratégias e robôs Python. Ao reabrir o Plus, o teste interrompido recomeça com a série salva. Uma pausa manual aguarda Retomar."), archive, opened),
    h("section", { class: "card section" }, h("h2", {}, "Lote de backtests (robôs × ativos × TFs)"),
      h("p", { class: "hint" }, "O mesmo de mt5x robots backtest em lote e da ação Backtest do painel: cada robô em cada série, um teste por vez, com checkpoint. Os resultados ficam gravados e aparecem em Robôs, na matriz de resultados e no Dossiê."), batchBox),
    h("section", { class: "card section" }, h("h2", {}, "Estratégias"), h("p", { class: "hint" }, "O mesmo de mt5x strategies (no Tk, Ajuda › Sobre as estratégias)."), infoBox),
    h("div", { class: "grid two section" },
      soonCard("Strategy Tester (MQL5)", "Backtest e replay nativos no MT5 com perfil privado e retomada por checkpoint.", "F9"),
      soonCard("Paridade Python × MT5", "Diferenças explicadas por causa medida (INV-4).", "F9")));

  Promise.all([api("/api/backtests/strategies"), api("/api/backtests/options")]).then(([info, options]) => {
    if (!alive) return;
    drawInfo(info);
    drawStrategyForm(info, options);
    drawBatchForm(options);
  }).catch((e) => { clear(strategyBox, errorBox(e)); clear(batchBox); });

  // --- estratégias (mt5x strategies) ---------------------------------------------------------------------------
  function drawInfo(info) {
    clear(infoBox,
      table([
        { label: "Estratégia", value: (s) => h("div", {}, h("strong", {}, s.name), h("div", { class: "hint" }, s.key)) },
        { label: "Regime", value: (s) => s.regime },
        { label: "Complexidade", value: (s) => s.complexity }, { label: "Timeframes", value: (s) => s.timeframes.join(", ") },
        { label: "Método e mercados (referência editorial)", wrap: true, value: (s) => h("div", {}, s.summary,
          h("div", { class: "hint" }, s.markets)) }], info.items, { maxHeight: "520px" }),
      h("h3", {}, "Evite no início"),
      h("ul", {}, info.avoid.map((a) => h("li", {}, h("strong", {}, a.name), `: ${a.why}`))),
      h("p", { class: "notice" }, "Referências editoriais de método, não estatísticas observadas. Taxas típicas sem população, janela e método demonstrados foram omitidas. Confira o acerto do resultado executado. " + info.warning));
  }

  // --- backtest de estratégia (mt5x backtest) ------------------------------------------------------------------
  let equityView = null;
  function drawStrategyForm(info, options) {
    const bySymbol = {};
    for (const s of options.series) (bySymbol[s.symbol] = bySymbol[s.symbol] || []).push(s.timeframe);
    const strategy = h("select", { "aria-label": "Estratégia" }, info.items.map((s) => h("option", { value: s.key }, `${s.name} (${s.key})`)));
    const symbol = h("select", { "aria-label": "Ativo" }, Object.keys(bySymbol).sort().map((s) => h("option", { value: s }, s)));
    const tf = h("select", { "aria-label": "Timeframe" });
    const from = h("input", { type: "date", "aria-label": "Data inicial" });
    const to = h("input", { type: "date", "aria-label": "Data final" });
    const paramsBox = h("div", { class: "toolbar" });
    const go = h("button", { class: "primary", onclick: () => run() }, "Rodar backtest");
    const status = h("p", { class: "hint muted", role: "status" });
    const result = h("div");
    const premises=h("section",{class:"strategy-premises","aria-label":"Premissas do backtest"});
    let reviewGeneration=0,timerReview=null,verified=null,running=false,explicitChoice=true;
    const currentStrategy = () => info.items.find((x) => x.key === strategy.value);
    const fillTf = () => {
      const selected = currentStrategy(), before = tf.value;
      const available = bySymbol[symbol.value] || [];
      const choices = selected.source_timeframe
        ? available.includes(selected.source_timeframe) ? selected.timeframes : []
        : available;
      clear(tf, choices.map((t) => h("option", { value: t }, t)));
      if (choices.includes(before)) tf.value = before;
      else if (selected.source_timeframe && choices.includes("M15")) tf.value = "M15";
      go.disabled = !choices.length;
      status.textContent = choices.length || !selected.source_timeframe ? ""
        : `Extraia ${selected.source_timeframe} de ${symbol.value} para habilitar os pares.`;
    };
    let inputs = {};
    const fillParams = () => {
      const s = currentStrategy();
      inputs = {};
      clear(paramsBox, Object.entries(s.params).map(([k, v]) => {
        inputs[k] = h("input", { type: "text", inputmode: "decimal", value: String(v), size: 6, "aria-label": `Parâmetro ${k}` });
        inputs[k].addEventListener("input",queueReview);
        return h("label", { class: "chip" }, k, inputs[k]);
      }), h("button", { onclick: () => {fillParams();queueReview();} }, "Valores padrão"));
    };
    symbol.addEventListener("change",()=>{explicitChoice=true;fillTf();queueReview();});
    strategy.addEventListener("change",()=>{explicitChoice=true;fillParams();fillTf();queueReview();});
    tf.addEventListener("change",()=>{explicitChoice=true;queueReview();});
    for(const field of [from,to])field.addEventListener("change",queueReview);
    const query=new URLSearchParams(location.hash.split("?")[1]||"");
    if(info.items.some(x=>x.key===query.get("strategy")))strategy.value=query.get("strategy");
    if(Object.hasOwn(bySymbol,query.get("symbol")))symbol.value=query.get("symbol");
    fillTf();fillParams();
    if(query.has("symbol")&&query.has("tf")){
      const requested=query.get("symbol")+" "+query.get("tf");
      if(symbol.value===query.get("symbol")&&[...tf.options].some(o=>o.value===query.get("tf"))){
        tf.value=query.get("tf");status.textContent="Preparação de "+requested+" · nenhum teste foi iniciado.";
      }else{explicitChoice=false;go.disabled=true;status.textContent="A série ou o intervalo "+requested+" não atende à estratégia. Confira os requisitos e escolha explicitamente um contexto disponível.";}
    }
    if (!options.series.length) { clear(strategyBox, h("p", { class: "notice" }, "A base não tem séries; extraia ou importe dados em Dados.")); return; }
    clear(strategyBox,
      h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Estratégia", strategy), h("label", { class: "chip" }, "Ativo", symbol),
        h("label", { class: "chip" }, "TF", tf), h("label", { class: "chip" }, "De", from), h("label", { class: "chip" }, "Até", to)),
      h("p", { class: "hint" }, "Parâmetros (os valores padrão da estratégia; mude só o que quiser testar):"), paramsBox,
      premises,h("div",{class:"toolbar"},go),status,result);
    queueReview();
    function requestBody(){
      return {strategy:strategy.value,symbol:symbol.value,timeframe:tf.value,params:Object.fromEntries(Object.entries(inputs).map(([k,el])=>[k,el.value.trim().replace(",",".")])),date_from:from.value||null,date_to:to.value||null};
    }
    function queueReview(){
      const mine=++reviewGeneration;clearTimeout(timerReview);verified=null;go.disabled=true;
      const body=requestBody();
      if(!explicitChoice){clear(premises,"A série solicitada não pode ser usada. Escolha o contexto explicitamente antes de revisar.");return;}
      if(!body.symbol||!body.timeframe||!body.strategy){clear(premises,"Escolha uma combinação com fonte disponível.");return;}
      clear(premises,h("p",{role:"status"},"Conferindo premissas na base local, sem iniciar um teste…"));
      timerReview=setTimeout(async()=>{
        if(!alive||mine!==reviewGeneration)return;
        try{
          const q=await api("/api/backtests/strategy-review?"+new URLSearchParams({symbol:body.symbol,timeframe:body.timeframe,strategy:body.strategy,
            params_json:JSON.stringify(body.params),date_from:body.date_from||"",date_to:body.date_to||""}));
          if(!alive||mine!==reviewGeneration)return;
          const c=q.coverage,m=q.costs,w=q.warmup,qual=q.quality;
          const modified=Object.entries(q.modified).map(([k,v])=>`${k}=${v}`).join(" · ")||"nenhuma alteração";
          clear(premises,h("h3",{},"Revisão antes de executar"),
            h("dl",{class:"kv"},
              h("dt",{},"Objeto e fonte"),h("dd",{},`${q.symbol} ${q.timeframe} · fonte ${q.source} · base local`),
              h("dt",{},"Período pedido"),h("dd",{},`${q.requested.start||"Início da base"} → ${q.requested.end||"Fim da base"}`),
              h("dt",{},"Janela observada"),h("dd",{},`${fmt.dateTime(c.start)} → ${fmt.dateTime(c.end)} · relógio da corretora · ${fmt.int(c.rows)} barras`),
              h("dt",{},"Elegibilidade OHLC"),h("dd",{},`${qual.eligible_rows==null?"Não demonstrada":fmt.int(qual.eligible_rows)} de ${fmt.int(qual.checked)} verificadas · ${qual.complete?"janela inteira":"amostra"} · sessão não verificada`),
              h("dt",{},"Aquecimento"),h("dd",{},`${w.method_reference} barras de referência do método`+(w.indicator_minimum!=null?` · indicadores exigem até ${w.indicator_minimum}`:"")),
              h("dt",{},"Método e motor"),h("dd",{},`${q.strategy} · ${q.motor} · referência ${q.reference_timeframes.join(", ")}`),
              h("dt",{},"Parâmetros alterados"),h("dd",{},modified),
              h("dt",{},"Capital e risco"),h("dd",{},`${fmt.num(m.initial_equity)} · ${fmt.num(m.risk_per_trade*100)}% por operação · ${m.compound?"composto":"fixo"}`),
              h("dt",{},"Custos"),h("dd",{},`Spread ${q.spread_profile_present?"perfil atual disponível (vigência a conferir)":"perfil real não demonstrado; spread de barras/estimativa"} · comissão ${fmt.num(m.commission_per_lot)} por lote/lado · slippage ${fmt.num(m.slippage_points)} pontos · swap ${m.swap?"habilitado conforme contrato":"desativado"}`)),
            h("ul",{class:"hint"},q.limitations.map(t=>h("li",{},t))));
          verified={key:JSON.stringify(body),coverage:{rows:c.rows,start:c.start,end:c.end}};
          go.disabled=running||!c.rows||!qual.structural_ok;
        }catch(e){if(alive&&mine===reviewGeneration)clear(premises,errorBox(e));}
      },220);
    }

    async function run() {
      const body=requestBody();
      if(!verified||verified.key!==JSON.stringify(body)||go.disabled)return;
      const reviewed=verified.coverage;
      running=true;go.disabled=true;
      status.textContent = "Rodando o backtest…";
      equityView?.dispose(); equityView = null;
      clear(result);
      try {
        const r=await runIndividual("/api/backtests/strategy",{...body,coverage_review:reviewed});
        if (!alive) return;
        status.textContent = `${r.view.description} em ${r.symbol} ${r.timeframe}: ${fmt.int(r.bars)} barras (${r.data_start.slice(0, 10)} a ${r.data_end.slice(0, 10)}).`;
        equityView = showStrategy(result, r);
      } catch (e) { status.textContent = ""; clear(result, errorBox(e)); }
      finally { running=false;if(alive)queueReview(); }
    }
  }

  function showStrategy(result, r) {
    const exits = Object.entries(r.metrics.exit_reasons || {}).map(([k, n]) => `${k} ${n}`).join(", ");
    const equityView = equityChart(r.view.equity);
    clear(result, chips(r.metrics), equityView?.element,
      exits ? h("p", { class: "hint" }, `Saídas: ${exits}`) : null,
      h("ul", { class: "hint muted" }, r.view.notes.map((n) => h("li", {}, n))),
      h("div", { class: "toolbar" }, h("button", { onclick: () => saveText(`operacoes_${r.strategy}_${r.symbol}_${r.timeframe}.csv`, r.view.trades_csv) }, "Baixar operações (CSV)"),
        h("span", { class: "hint" }, r.view.trades_total > r.view.trades.length ? `Últimas ${r.view.trades.length} de ${fmt.int(r.view.trades_total)} operações abaixo; o CSV tem todas.` : `${fmt.int(r.view.trades_total)} operação(ões).`)),
      table([
        { label: "Entrada", value: (t) => fmt.dateTime(t.entry_time) }, { label: "Saída", value: (t) => fmt.dateTime(t.exit_time) },
        { label: "Lado", value: (t) => (t.direction > 0 ? "compra" : "venda") }, { label: "Volume", num: true, value: (t) => num(t.volume) },
        { label: "Entrada (preço)", num: true, value: (t) => num(t.entry_price) }, { label: "Saída (preço)", num: true, value: (t) => num(t.exit_price) },
        { label: "Resultado", num: true, value: (t) => num(t.pnl), cls: (t) => fmt.signClass(t.pnl) }, { label: "R", num: true, value: (t) => num(t.r_multiple) },
        { label: "Barras", num: true, value: (t) => fmt.int(t.bars) }, { label: "Motivo", value: (t) => t.exit_reason }],
        r.view.trades.slice().reverse(), { empty: "Nenhuma operação no período.", maxHeight: "420px" }));
    equityView?.draw();
    return equityView;
  }

  async function showSaved(item) {
    const ticket = ++selection;
    try {
      const response = await api("/api/backtests/individuals/" + encodeURIComponent(item.id));
      if (!alive || ticket !== selection) return;
      chart?.dispose();
      const data = response.run || response;
      const result = h("div");
      if (!data.metrics) throw new Error(response.error || "Resultado ainda indisponível. Confira o monitor e tente novamente.");
      clear(opened, h("h3", { tabindex: -1 }, (item.name || data.strategy || data.robot_key || "Resultado salvo") + " · " + (item.symbol || data.symbol) + " " + (item.timeframe || data.timeframe)),
        h("p", { class: "hint" }, (item.created ? fmt.dateTime(item.created) + " UTC · " : "") + "ID " + item.id + (data.run_id ? " · run " + data.run_id : "")),
        h("details", {}, h("summary", {}, "Parâmetros e referência da série"),
          h("p", { class: "hint" }, item.manifest || data.data_manifest_id || "Referência da série no resultado salvo."),
          h("p", { class: "hint" }, JSON.stringify(data.params || {}))), result);
      if (response.run) {
        chart = equityChart(data.equity);
        clear(result, chips(data.metrics), chart?.element, (data.notes || []).map(note => h("p", { class: "hint" }, note)));
        chart?.draw();
      } else chart = showStrategy(result, data);
      reveal(opened.firstChild, "start");
    } catch (error) {
      if (alive && ticket === selection) { chart?.dispose(); clear(opened, errorBox(error)); }
    }
  }

  async function loadHistory(next = offset) {
    const ticket = ++refresh;
    try {
      const data = await api("/api/backtests/individuals?offset=" + next);
      if (!alive || ticket !== refresh) return;
      offset = next;
      clear(archive, table([
        { label: "Conclusão (UTC)", value: r => fmt.dateTime(r.created) },
        { label: "Teste", value: r => (r.kind === "robot" ? "Robô · " : "Estratégia · ") + r.name.replace(/^python:/, "") },
        { label: "Série", value: r => r.symbol + " " + r.timeframe },
        { label: "Operações", num: true, value: r => fmt.int(r.metrics.trades) },
        { label: "Acerto", num: true, value: r => fmt.pct(r.metrics.win_rate) },
        { label: "PF", num: true, value: r => r.metrics.profit_factor_status === "no_losses" ? "Sem perdas" : fmt.num(r.metrics.profit_factor) },
        { label: "DD máx.", num: true, value: r => fmt.pct(r.metrics.max_drawdown_pct, 2) },
        { label: "Líquido", num: true, value: r => fmt.money(r.metrics.net_profit, r.metrics.currency), cls: r => fmt.signClass(r.metrics.net_profit) },
        { label: "Detalhes", value: r => h("button", { onclick: () => showSaved(r) }, "Abrir resultado") }
      ], data.items, { empty: "Ainda não há resultados individuais salvos.", maxHeight: "300px" }),
      (offset > 0 || data.more) && h("div", { class: "toolbar" },
        h("button", { disabled: !offset, onclick: () => loadHistory(offset - 20) }, "Anterior"),
        h("button", { disabled: !data.more, onclick: () => loadHistory(offset + 20) }, "Próxima")));
    } catch (error) {
      if (alive && ticket === refresh && !archive.firstChild) clear(archive, errorBox(error));
    }
  }
  const reload = () => loadHistory();
  window.addEventListener("individual-update", reload);
  reload();
  const directId = params().get("individual");
  if (directId) showSaved({id: directId});
  else if (params().get("destino") === "historico-testes") reveal(main.querySelector("#individual-history h2"), "start");

  // --- lote robôs × ativos × TFs -------------------------------------------------------------------------------
  function drawBatchForm(options) {
    const robotBoxes = options.robots.map((r) => ({ robot: r, el: h("input", { type: "checkbox", disabled: !r.python, "aria-label": r.name }) }));
    const symbols = [...new Set(options.series.map((s) => s.symbol))].sort();
    const nativeTfs = new Set(options.series.map((s) => s.timeframe));
    const pairs = options.robots.filter((r) => r.source_timeframe);
    const tfs = [...new Set([
      ...options.timeframes.filter((t) => nativeTfs.has(t)),
      ...pairs.flatMap((r) => nativeTfs.has(r.source_timeframe) ? r.timeframes : []),
    ])];
    const symbolBoxes = symbols.map((s) => ({ value: s, el: h("input", { type: "checkbox", "aria-label": s }) }));
    const tfBoxes = tfs.map((t) => ({ value: t, el: h("input", { type: "checkbox", "aria-label": `TF ${t}` }) }));
    const from = h("input", { type: "date", "aria-label": "Data inicial do lote" });
    const to = h("input", { type: "date", "aria-label": "Data final do lote" });
    const resume = h("input", { type: "checkbox", "aria-label": "Pular combinações já testadas" });
    const go = h("button", { class: "primary", onclick: review }, "Revisar lote");
    const reviewed = h("section", { class: "batch-review", "aria-label": "Revisão do lote", tabindex: "-1" });
    let receipt = 0, sending = false;
    const stop = h("button", { disabled: true, onclick: () => cancel() }, "Cancelar lote");
    const note = h("p", { class: "hint", role: "status" });
    const progress = h("div");
    const chosen = (boxes) => boxes.filter((b) => b.el.checked && !b.el.disabled);
    const update = () => {
      const n = chosen(robotBoxes).length * chosen(symbolBoxes).length * chosen(tfBoxes).length;
      const invalidate = !sending && reviewed.childElementCount > 0;
      if (invalidate) { ++receipt; clear(reviewed); }
      go.disabled = sending || !n || Boolean(job && ["na_fila", "executando"].includes(job.state));
      note.textContent = `${chosen(symbolBoxes).length} ativo(s) × ${chosen(tfBoxes).length} tempo(s) × ${chosen(robotBoxes).length} robô(s) · ${n} combinações.`
        + (invalidate ? " Seleção alterada. Revise o lote novamente." : " A revisão mostra fontes e séries ausentes.");
    };
    for (const field of [from, to, resume]) field.addEventListener("input", update);
    const setAll = (value) => { for (const b of robotBoxes) if (!b.el.disabled) b.el.checked = value; update(); };
    for (const b of [...robotBoxes, ...symbolBoxes, ...tfBoxes]) b.el.addEventListener("change", update);
    const checks = (boxes, label) => h("div", { class: "toolbar" }, boxes.map((b) => h("label", { class: "chip" }, b.el, " ", label(b))));
    clear(batchBox,
      h("h3", {}, "Robôs"),
      h("div", { class: "toolbar" }, h("button", { onclick: () => setAll(true) }, "Selecionar todos os robôs"), h("button", { onclick: () => setAll(false) }, "Limpar seleção")),
      robotBoxes.length ? checks(robotBoxes, (b) => (b.robot.python ? b.robot.name : `${b.robot.name} (MQL5: Strategy Tester no MT5 Extração)`)) : h("p", { class: "notice" }, "Nenhum robô no catálogo. Importe um em Robôs."),
      h("h3", {}, "Ativos"), checks(symbolBoxes, (b) => b.value),
      h("h3", {}, "Timeframes"), checks(tfBoxes, (b) => b.value),
      h("div", { class: "toolbar" }, h("label", { class: "chip" }, "De", from), h("label", { class: "chip" }, "Até", to),
        h("label", { class: "chip" }, resume, " Pular o que já foi testado (--resume)"), go, stop),
      note, reviewed, progress);
    let job = null;
    update();

    async function review() {
      const ticket = ++receipt;
      go.disabled = true;
      clear(reviewed, h("p", { role: "status" }, "Verificando a cobertura na base local…"));
      try {
        const data = await api("/api/backtests/review", { method: "POST", body: {
          robots: chosen(robotBoxes).map(b => b.robot.key), symbols: chosen(symbolBoxes).map(b => b.value),
          timeframes: chosen(tfBoxes).map(b => b.value), date_from: from.value || null, date_to: to.value || null,
          resume: resume.checked } });
        if (!alive || ticket !== receipt) return;
        const { request, matrix, quality, time_basis, details=[] } = data;
        const missing = matrix.filter(r => !r.coverage?.rows).length;
        const detailOf=r=>details.find(d=>d.robot===r.robot&&d.symbol===r.symbol&&d.target===r.target);
        const absent=details.filter(d=>d.missing).length, incompatible=details.filter(d=>d.incompatible).length, previously=details.filter(d=>d.tested_before).length;
        const confirm = h("button", { class: "primary", onclick: () => start(ticket, { ...request, matrix }, confirm) }, "Confirmar execução");
        clear(reviewed, h("h3", {}, "Revisão do lote · Backtests locais"),
          h("p", {}, `${request.date_from ? fmt.isoDate(request.date_from) : "Início da base"} a ${request.date_to ? fmt.isoDate(request.date_to) : "fim da base"} · ${request.resume ? "Pular já testadas" : "Testar todas"}`),
          table([
            { label: "Robô", value: r => r.name },
            { label: "Série solicitada", value: r => `${r.symbol} ${r.target}` },
            { label: "Fonte", value: r => r.source },
            { label: time_basis === "utc" ? "Cobertura UTC" : "Cobertura no servidor",
              value: r => r.coverage?.rows ? h("div", {}, `${fmt.int(r.coverage.rows)} barras`, h("div", {}, coverageText(r.coverage))) : "Série ausente",
              cls: r => r.coverage?.rows ? "" : "warn" },
            { label: "Qualidade", value: r => r.coverage?.rows ? qualityText({ quality: quality[r.coverage.key] }) : "Não testável" },
            { label: "Janela pedida", value: r => {const d=detailOf(r);return d?.window.rows?`${fmt.int(d.window.rows)} barras · ${coverageText(d.window,true)}`:"Sem barras no recorte";} },
            { label: "Situação",value:r=>{const d=detailOf(r);return d?.incompatible?`Incompatível: ${d.incompatible}`:d?.missing?"Ausente no recorte":d?.tested_before?"Já testado em algum recorte":"Disponível, sem teste anterior";} },
          ], matrix, { maxHeight: matrix.length<=6?"none":"24rem" }),
          h("p", { class: missing ? "warn" : "" }, `${matrix.length} combinações · ${missing} sem série de origem. As ausentes serão registradas como não testadas.`),
          h("p",{class:"hint"},`${matrix.length-absent} com barras na janela · ${absent} ausente(s) · ${incompatible} incompatível(is) · ${previously} com teste histórico (não comprova mesmo recorte). Até ${matrix.length} combinações; exclusões conforme serviço e checkpoint.`),
          h("div", { class: "toolbar" }, confirm, h("button", { onclick: () => { ++receipt; clear(reviewed); go.focus(); } }, "Voltar à seleção")));
        revealReview(reviewed);
      } catch (e) {
        if (alive && ticket === receipt) clear(reviewed, errorBox(e));
      } finally {
        if (ticket === receipt) go.disabled = false;
      }
    }
    async function start(ticket, body, confirm) {
      if (sending || ticket !== receipt || !alive) return;
      sending = confirm.disabled = go.disabled = true;
      clear(reviewed, h("p", { role: "status" }, "Enviando o lote confirmado…"));
      try {
        job = await api("/api/backtests/batches", { method: "POST", body });
        if (alive) poll();
      } catch (e) {
        clear(progress, errorBox(e));
      } finally {
        ++receipt;
        sending = false;
        clear(reviewed);
        update();
      }
    }
    async function cancel() {
      if (!job) return;
      stop.disabled = true;
      try { await api(`/api/backtests/batches/${job.job_id}`, { method: "DELETE" }); } catch (_) { /* o próximo poll mostra o estado */ }
    }
    async function poll() {
      try { job = await api(`/api/backtests/batches/${job.job_id}`); } catch (e) { clear(progress, errorBox(e)); return; }
      const active = ["na_fila", "executando"].includes(job.state);
      stop.disabled = !active;
      drawJob();
      update();
      if (active && alive) timer = setTimeout(poll, 700);
    }
    function drawJob() {
      const r = job.result;
      clear(progress,
        h("p", { class: job.state === "erro" ? "notice bad" : "hint" },
          `${STATE[job.state] || job.state} · ${fmt.int(job.current)}/${fmt.int(job.total)} · lote ${job.batch_id.slice(0, 12)}` +
          (job.elapsed_s !== null && job.elapsed_s !== undefined ? ` · ${num(job.elapsed_s, 1)} s` : "") + (job.error ? ` · ${job.error.message}` : "")),
        r ? h("p", { class: "hint" }, `${r.summary.tested} testado(s), ${r.summary.skipped} pulado(s), ${r.summary.failed} sem teste; ${r.remaining} restante(s). ` +
          (r.batch_status === "interrupted" ? `Retome pela CLI: mt5x robots backtest … --batch-id ${r.batch_id}` : "Veja o conjunto em Laboratório › Matriz de resultados.")) : null,
        r ? table([
          { label: "Robô", value: (b) => names[b.robot] || b.robot }, { label: "Ativo", value: (b) => b.symbol }, { label: "TF", value: (b) => b.timeframe },
          { label: "Operações", num: true, value: (b) => (b.run ? fmt.int(b.run.metrics.trades) : "—") },
          { label: "Acerto", num: true, value: (b) => (b.run ? pct(b.run.metrics.win_rate) : "—") },
          { label: "PF", num: true, value: (b) => (b.run ? num(b.run.metrics.profit_factor) : "—") },
          { label: "Resultado", num: true, value: (b) => (b.run ? pct(b.run.metrics.return_pct) : "—"), cls: (b) => (b.run ? fmt.signClass(b.run.metrics.return_pct) : "") },
          { label: "Queda máx.", num: true, value: (b) => (b.run ? pct(b.run.metrics.max_drawdown_pct) : "—") },
          { label: "Situação", wrap: true, value: (b) => (b.run ? (b.skipped ? "pulado: já testado" : "testado") : `não testado: ${b.error}`), cls: (b) => (b.run ? "" : "warn") }],
          r.batch, { maxHeight: "420px" })
          : h("ul", { class: "hint muted" }, job.lines.slice(-8).map((l) => h("li", {}, l))));
    }
  }

  return () => { alive = false; window.removeEventListener("individual-update", reload); chart?.dispose(); clearTimeout(timer); equityView?.dispose(); };
}
