import { params, reveal } from "../destination.js";
import { coverageText, qualityText, revealReview } from "../series.js";
import { contractControls, entryAudit } from "../contracts.js";
import { periods, sourceLinks } from "../periods.js";
import { batchReview, methodDetail, operationalPicker, statusDetail } from "../batch_review.js";
import { runIndividual } from "../individual.js";
// Backtests (§11.7, MP-PAR-04): backtest de estratégia (mt5x backtest), lote robôs × ativos × TFs (diálogo "Iniciar
// backtest" do Tk, ação Backtest do painel e mt5x robots backtest em lote) e as estratégias (mt5x strategies).
// O Tester nativo só é iniciado por confirmação no livro e usa sessão isolada de pesquisa.
import { equityChart } from "../result_charts.js";
import { api, card, clear, errorBox, fmt, h, table, toast, viewHeader } from "../core.js";

const num = (v, d = 2) => (v === null || v === undefined || Number.isNaN(Number(v)) ? "—" : Number(v).toFixed(d).replace(".", ","));
const pct = (v) => (v === null || v === undefined ? "—" : `${num(Number(v) * 100, 1)}%`);
const STATE = { na_fila: "Na fila", executando: "Executando", concluido: "Concluído", parcial: "Parcial com falhas", interrompido: "Interrompido", cancelado: "Cancelado", erro: "Erro" };



const phaseNames = {
  prepare: "Preparo", capture: "Captura de dados", reuse: "Retomada e busca", identity: "Conferência de identidade",
  open_data: "Leitura da revisão", calculate: "Cálculo", receipt: "Recibo e assinaturas", paths: "Curvas",
  encode: "Serialização", persist: "Persistência", ledger: "Livro e trajetória",
  notify: "Aviso de conclusão", coordination: "Demais etapas"
};

function timingView(timing) {
  if (!timing?.phases) return null;
  const rows = Object.entries(timing.phases);
  return h("details", {}, h("summary", {}, "Desempenho da última tentativa · " +
    fmt.num(timing.seconds, 2) + " s · " + fmt.int(timing.calculated_bars) + " barras calculadas · " +
    fmt.num(timing.bars_per_second, 1) + " barras/s"),
    h("p", {class:"hint"}, "Tempo do executor, sem somar etapas internas duas vezes. O tempo da revisão e a resposta da tela ficam fora desta medida."),
    table([
      {label:"Etapa", value:([k]) => phaseNames[k] || k},
      {label:"Chamadas", num:true, value:([, m]) => fmt.int(m.calls)},
      {label:"Total (s)", num:true, value:([, m]) => fmt.num(m.seconds, 3)},
      {label:"Mediana (ms)", num:true, value:([, m]) => fmt.num(m.median_ms, 2)},
      {label:"p95 (ms)", num:true, value:([, m]) => fmt.num(m.p95_ms, 2)}
    ], rows));
}

function batchPage(columns, job, options, current) {
  const base = "/api/backtests/batches";
  const rows = job.result.batch;
  const size = job.result.limit || 50;
  const count = job.result.result_count ?? rows.length;
  if (count <= size) return table(columns, rows, options);
  const body = h("div");
  const note = h("span", {role:"status"});
  const warning = h("div", {"aria-live":"polite"});
  const prev = h("button", {onclick: () => move(start-size)}, "Anteriores");
  const next = h("button", {onclick: () => move(start+size)}, "Próximos");
  let start;
  const draw = data => {
    start = data.offset;
    note.textContent = (start+1) + " a " + Math.min(start+size, count) + " de " + count;
    clear(body, table(columns, data.batch, options));
    prev.disabled = !start;
    next.disabled = start+size >= count;
  };
  async function move(value) {
    if (!current()) return;
    const params = "?limit=" + size + "&offset=" + value;
    prev.disabled = next.disabled = true;
    clear(warning, "Conferindo a página…");
    try {
      const data = job.job_id ? await api(base+"/"+job.job_id+params) : (await api(base+params)).latest;
      if (!current()) return;
      if (!data || data.batch_id !== job.batch_id || data.state !== job.state ||
          data.result?.result_count !== count || data.result.offset !== value) {
        throw new Error("O lote mudou. Reabra Backtests para conferir o resultado atual.");
      }
      draw(data.result);
      clear(warning);
    } catch (error) {
      prev.disabled = !start;
      next.disabled = start+size >= count;
      clear(warning, errorBox(error));
    }
  }
  draw(job.result);
  return h("div", {}, h("div", {class:"toolbar"}, prev, note, next), warning, body);
}

function excludedSummary(result) {
  const examples = Object.entries(result?.exclusion_counts || {});
  if (!examples.length) return null;
  return h("details", {}, h("summary", {}, "Exclusões por motivo principal"),
    h("p", {class:"hint"}, "O primeiro motivo conta uma vez por hipótese. Um exemplo de cada grupo aparece abaixo."),
    h("ul", {}, examples.map(([key,n]) => h("li",{}, fmt.int(n) + " · " + result.exclusion_examples[key]))));
}

function saveText(filename, text) {
  const link = h("a", { href: URL.createObjectURL(new Blob([text], { type: "text/csv;charset=utf-8" })), download: filename });
  document.body.append(link); link.click(); link.remove();
}

const chips = (m) => h("div", { class: "toolbar" },
  [["Operações", fmt.int(m.trades)], ["Acerto", pct(m.win_rate)], ["Profit factor", num(m.profit_factor)], ["Payoff", num(m.payoff)],
    ["Expectativa (R)", num(m.expectancy_r)], ["Resultado", `${num(m.net_profit)} (${pct(m.return_pct)})`], ["Queda máxima", pct(m.max_drawdown_pct)]]
    .map(([k, v]) => h("span", { class: "chip" }, `${k} ${v}`)));

import { forwardInputs } from "../forward.js";
import { bookButton, registerButton, bookHistory } from "../run_book.js";

export function render(main) {
  let alive = true, compare = null;
  let timer = null;
  const strategyBox = h("div");
  const archive = h("div");
  const opened = h("div");
  let chart, refresh = 0, selection = 0, offset = 0;
  const batchBox = h("div");
  const infoBox = h("div");
  clear(main, viewHeader("Backtests", "Backtest de uma estratégia num ativo, lote de robôs Python em várias séries e o guia das estratégias, pelos mesmos serviços da CLI. O livro compara revisões compatíveis no Tester DEMO."),
    h("section", { class: "card", id:"individual-prepare" }, h("h2", {}, "Backtest de estratégia"), h("p", { class: "hint" }, "O mesmo de mt5x backtest: uma estratégia num ativo e TF, com parâmetros e período opcionais."), strategyBox),
    h("section", { class: "card section", id: "individual-history" }, h("h2", {}, "Resultados individuais"),
      h("p", { class: "hint" }, "Estratégias e robôs Python. Ao reabrir o Plus, o teste interrompido recomeça com a série salva. Uma pausa manual aguarda Retomar."), archive, opened),
    h("section", { class: "card section" }, h("h2", {}, "Lote de backtests (robôs × ativos × TFs)"),
      h("p", { class: "hint" }, "O mesmo de mt5x robots backtest em lote e da ação Backtest do painel: cada robô em cada série, um teste por vez, com checkpoint. Os resultados ficam gravados e aparecem em Robôs, na matriz de resultados e no Dossiê."), batchBox),
    bookHistory(),
    h("section", { class: "card section" }, h("h2", {}, "Estratégias"), h("p", { class: "hint" }, "O mesmo de mt5x strategies (no Tk, Ajuda › Sobre as estratégias)."), infoBox),
    card("Paridade Python × MT5",
      h("p", { class: "hint" }, "No livro da execução local, abra Preset de pesquisa e paridade no Tester. Gere a revisão e confira o Expert compatível. Compare o teste e o replay DEMO para localizar a primeira divergência de histórico, sinal ou execução.")));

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
        inputs[k] = k === "volume_source" && s.key === "vwap_bands"
          ? h("select", { "aria-label": "Volume do VWAP" }, ["Automático · comprovar ambos", "Ticks", "Real"].map((name, i) =>
            h("option", { value: i, selected: i === v }, name)))
          : h("input", { type: "text", inputmode: "decimal", value: String(v), size: 6, "aria-label": `Parâmetro ${k}` });
        inputs[k].addEventListener("input",queueReview);
        return h("label", { class: "chip" }, k, inputs[k]);
      }), h("button", { onclick: () => {fillParams();queueReview();} }, "Valores padrão"));
    };
    symbol.addEventListener("change",()=>{explicitChoice=true;fillTf();queueReview();});
    strategy.addEventListener("change",()=>{explicitChoice=true;fillParams();fillTf();queueReview();});
    tf.addEventListener("change",()=>{explicitChoice=true;queueReview();});
    const query=new URLSearchParams(location.hash.split("?")[1]||"");
    const dates = periods(from, to, "Período da estratégia", queueReview, { query, clock:options.clock });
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
        h("label", { class: "chip" }, "TF", tf), dates.controls, h("label", { class: "chip" }, "De", from), h("label", { class: "chip" }, "Até", to)),
      dates.hint, sourceLinks(() => explicitChoice && tf.value && ({
        symbol: symbol.value, timeframe: currentStrategy().source_timeframe || tf.value, period: dates.body()
      })), contractControls(() => [symbol.value], queueReview),
      h("p", { class: "hint" }, "Parâmetros (os valores padrão da estratégia; mude só o que quiser testar):"), paramsBox,
      premises, h("div", { class: "toolbar wrap" }, go,
        h("button", { onclick: () => {
          if (!verified || verified.key !== JSON.stringify(requestBody())) {
            toast("Aguarde uma revisão válida dos parâmetros.", "warn");
            return;
          }
          compare(requestBody(), verified.values);
        } }, "Comparar métodos no lote")), status, result);
    queueReview();
    function requestBody(){
      return {strategy:strategy.value,symbol:symbol.value,timeframe:tf.value,params:Object.fromEntries(Object.entries(inputs).map(([k,el])=>[k,el.value.trim().replace(",",".")])),...dates.body()};
    }
    function queueReview(){
      const origin = currentStrategy().source_timeframe || tf.value;
      dates.useSource(options.coverage.filter(r => r.symbol === symbol.value && r.timeframe === origin),
        symbol.value, origin, explicitChoice ? undefined : null);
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
              h("dt",{},"Capital e risco"),h("dd",{},q.decision?.rules?.signal_only_lots ? fmt.num(m.initial_equity) + " · " + q.decision.method.Lote : `${fmt.num(m.initial_equity)} · ${fmt.num(m.risk_per_trade*100)}% por operação · ${m.compound?"composto":"fixo"}`),
              h("dt",{},"Custos"),h("dd",{},`Spread ${q.spread_profile_present?"perfil atual disponível (vigência a conferir)":"perfil real não demonstrado; spread de barras/estimativa"} · comissão ${fmt.num(m.commission_per_lot)} por lote/lado · slippage ${fmt.num(m.slippage_points)} pontos · swap ${m.swap?"habilitado conforme contrato":"desativado"}`)),
            q.decision && methodDetail(q.decision), q.decision && statusDetail(q.decision, body),
            h("ul",{class:"hint"},q.limitations.map(t=>h("li",{},t))));
          verified={key:JSON.stringify(body),values:q.params,coverage:{rows:c.rows,start:c.start,end:c.end,review_id:q.review_id}};
          go.disabled=running||!c.rows||!qual.structural_ok||!q.decision?.eligible;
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
    clear(result, h("p", { class: "notice" }, r.view.evidence?.state === "documented" && !r.view.exploratory ? "Contrato documentado · validação pendente" :
      "Exploratório · sem aprovação financeira"), chips(r.metrics), entryAudit(r.metrics), equityView?.element,
      exits ? h("p", { class: "hint" }, `Saídas: ${exits}`) : null,
      registerButton(r.view),
      h("ul", { class: "hint muted" }, r.view.notes.map((n) => h("li", {}, n))),
      h("div", { class: "toolbar" }, h("button", { onclick: () => saveText(`operacoes_${r.strategy}_${r.symbol}_${r.timeframe}.csv`, r.view.trades_csv) }, "Baixar operações (CSV)"),
        h("span", { class: "hint" }, r.view.trades_total > r.view.trades.length ? `Últimas ${r.view.trades.length} de ${fmt.int(r.view.trades_total)} operações abaixo; o CSV tem todas.` : `${fmt.int(r.view.trades_total)} operação(ões).`)),
      table([
        { label: "Entrada", value: (t) => fmt.dateTime(t.entry_time) }, { label: "Saída", value: (t) => fmt.dateTime(t.exit_time) },
        { label: "Lado", value: (t) => (t.direction > 0 ? "compra" : "venda") }, { label: "Volume", num: true, value: (t) => num(t.volume) },
        { label: "Regra de entrada", wrap: true, value: t => r.view.method?.[t.direction > 0 ? "Compra" : "Venda"] || "—" },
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
        clear(result, chips(data.metrics), bookButton(data), chart?.element, (data.notes || []).map(note => h("p", { class: "hint" }, note)));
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
    const names = Object.fromEntries(options.robots.map(r => [r.key, r.name]));
    const robotBoxes = options.robots.filter(r => r.python).map((r) => ({ robot: r, el: h("input", { type: "checkbox", "aria-label": r.name }) }));
    const symbols = [...new Set(options.series.map((s) => s.symbol))].sort();
    const nativeTfs = new Set(options.series.map((s) => s.timeframe));
    const pairs = options.robots.filter((r) => r.python && r.source_timeframe);
    const tfs = [...new Set([
      ...options.timeframes.filter((t) => nativeTfs.has(t)), ...nativeTfs,
      ...pairs.flatMap((r) => nativeTfs.has(r.source_timeframe) ? r.timeframes : []),
    ])];
    const symbolBoxes = symbols.map((s) => ({ value: s, el: h("input", { type: "checkbox", "aria-label": s }) }));
    const extraTfs = [...new Set((options.mountable || []).map(item=>item.target))].filter(t=>!tfs.includes(t));
    const sourceDates = h("p", {class:"hint"});
    const tfBoxes = [...tfs, ...extraTfs].map((t) => ({ value: t, el: h("input", { type: "checkbox", "aria-label": `TF ${t}` }) }));
    const from = h("input", { type: "date", "aria-label": "Data inicial do lote" });
    const to = h("input", { type: "date", "aria-label": "Data final do lote" });
    const resume = h("input", { type: "checkbox", "aria-label": "Pular combinações já testadas" });
    const strict = h("input", { type: "checkbox", "aria-label": "Exigir evidência financeira completa" });
    const vwap = h("select", { "aria-label": "Volume do VWAP no lote" },
      [["auto","Automático · comprovar ambos"],["real","Real"],["ticks","Ticks"],["both","Testar real e ticks separadamente"]]
        .map(([value, name]) => h("option", { value }, name)));
    const dates = periods(from, to, "Período do lote", () => update(), { multiple: true, clock:options.clock });
    const picker = operationalPicker(options.operational, () => update(), options.clock);
    const forward = forwardInputs(dates, from, to, resume, strict, () => update());
    const custom = h("div", { class: "hint" });
    let customParams = {};
    function resetCustom() {
      customParams = {};
      clear(custom);
    }
    const go = h("button", { class: "primary", onclick: review }, "Revisar lote");
    const reviewed = h("section", { class: "batch-review", "aria-label": "Revisão do lote", tabindex: "-1" });
    let receipt = 0, sending = false;
    const stop = h("button", { disabled: true, onclick: () => cancel() }, "Cancelar lote");
    const note = h("p", { class: "hint", role: "status" });
    const progress = h("div");
    const chosen = (boxes) => boxes.filter((b) => b.el.checked && !b.el.disabled);
    const update = (changed = true) => {
      if (changed?.target) forward.invalidate();
      const selected = chosen(robotBoxes).map(b => b.robot);
      if (Object.keys(customParams).some(key => !selected.some(r => r.key === key))) resetCustom();
      const sources = new Set(selected.flatMap(r => chosen(tfBoxes).map(b => r.source_timeframe || b.value)));
      if (!selected.length) chosen(tfBoxes).forEach(b => sources.add(b.value));
      const symbols = new Set(chosen(symbolBoxes).map(b=>b.value));
      // Enquanto a seleção está incompleta, os extremos mostram as fontes ainda disponíveis.
      // Depois de escolher ativo e tempo, uma fonte ausente nunca herda datas de outra série.
      const available = options.coverage.filter(r => (!symbols.size || symbols.has(r.symbol)) && r.rows);
      const used = new Map();
      const missing = new Set();
      for (const row of options.mountable || []) {
        if (!symbols.has(row.symbol) || !sources.has(row.target)) continue;
        if (!used.has(row.symbol)) used.set(row.symbol,new Set());
        used.get(row.symbol).add(row.source);
        missing.add(row.symbol+" "+row.source+" → "+row.target);
      }
      dates.sync(available.filter(r=>!sources.size || sources.has(r.timeframe) || used.get(r.symbol)?.has(r.timeframe)));
      if (available.length && (!symbols.size || !sources.size) && dates.select.value !== "custom" && from.value)
        dates.hint.textContent += " · cobertura provisória até escolher ativo e tempo";
      sourceDates.hidden=!missing.size;
      sourceDates.textContent=missing.size ? "Séries a montar · "+[...missing].slice(0,6).join(" · ")+
        (missing.size > 6 ? " e mais "+(missing.size-6) : "")+
        (dates.select.value==="full" ? ". As datas incluem as origens. Confira os blocos completos após a montagem." :
          ". O período do teste não cria séries automaticamente.") : "";
      const n = chosen(robotBoxes).length * chosen(symbolBoxes).length * chosen(tfBoxes).length;
      const invalidate = changed && !sending && reviewed.childElementCount > 0;
      if (invalidate) { ++receipt; clear(reviewed); }
      go.disabled = sending || !n || Boolean(job && ["na_fila", "executando"].includes(job.state));
      note.textContent = `${chosen(symbolBoxes).length} ativo(s) × ${chosen(tfBoxes).length} tempo(s) × ${chosen(robotBoxes).length} robô(s) · ${n} ${n === 1 ? "combinação" : "combinações"}.`
        + (invalidate ? " Seleção alterada. Revise o lote novamente." : " A revisão mostra fontes e séries ausentes.");
    };
    for (const field of [resume, strict, vwap]) field.addEventListener("change", update);
    const setAll = (value) => { for (const b of robotBoxes) if (!b.el.disabled) b.el.checked = value; update(); };
    for (const b of [...robotBoxes, ...symbolBoxes, ...tfBoxes]) b.el.addEventListener("change", update);
    compare = (request, params) => {
      forward.reset();
      const key = "python:" + request.strategy;
      robotBoxes.forEach(b => { b.el.checked = b.robot.key === key; });
      symbolBoxes.forEach(b => { b.el.checked = b.value === request.symbol; });
      tfBoxes.forEach(b => { b.el.checked = b.value === request.timeframe; });
      dates.select.value = request.period_mode;
      from.value = request.date_from || "";
      to.value = request.date_to || "";
      const { timeframe_maior, volume_source, ...values } = params;
      vwap.value = ["auto", "ticks", "real"][volume_source] || "auto";
      customParams = { [key]: values };
      clear(custom, h("p", {}, "Parâmetros individuais de " + names[key] + " · " +
        Object.entries(values).map(([k,v]) => k + "=" + v).join(" · ")),
        h("button", { onclick: () => { resetCustom(); update(); } }, "Restaurar parâmetros padrão do lote"));
      picker.select(true);
      update();
      reveal(batchBox, "start");
    };
    const checks = (boxes, label) => h("div", { class: "toolbar" }, boxes.map((b) => h("label", { class: "chip" }, b.el, " ", label(b))));
    clear(batchBox,
      h("h3", {}, "Robôs locais · " + robotBoxes.length + " disponíveis em Python"),
      h("div", { class: "toolbar" }, h("button", { onclick: () => setAll(true) }, "Selecionar todos os robôs"), h("button", { onclick: () => setAll(false) }, "Limpar seleção")),
      robotBoxes.length ? checks(robotBoxes, (b) => b.robot.name) : h("p", { class: "notice" }, "Nenhum robô no catálogo. Importe um em Robôs."),
      h("details", {}, h("summary", {}, "Strategy Tester · MQL5 · " + (options.tester || []).length + " perfis compatíveis"),
        h("p", { class: "hint" }, "Somente estratégias com perfil nativo compatível podem rodar no Tester. Painéis e guardiões não entram no lote Python."),
        h("p", { class: "hint" }, "Para testar em DEMO, abra o livro de uma execução e gere a revisão candidata. O pacote ainda precisa representar o método e os custos usados."),
        (options.tester || []).map(r => h("p", {}, (names["python:"+r.strategy] || r.strategy) + " → " + r.name + " · " + r.reason)),
        options.tester_excluded > 0 && h("p", { class: "hint" }, options.tester_excluded + " arquivo(s) sem perfil testável nesta biblioteca. ",
          h("a", { href: "#/laboratorio?destino=compor" }, "Conferir os motivos em Compor")),
        h("a", { href: "#/robos" }, "Conferir catálogo de robôs")),
      h("h3", {}, "Ativos"), checks(symbolBoxes, (b) => b.value),
      contractControls(() => chosen(symbolBoxes).map(b => b.value), () => update()),
      h("h3", {}, "Timeframes"), checks(tfBoxes.slice(0,tfs.length), (b) => b.value),
      extraTfs.length > 0 && h("details", {}, h("summary", {}, "Outros períodos por montagem local"),
        checks(tfBoxes.slice(tfs.length), b=>b.value)),
      sourceDates,
      h("div", { class: "toolbar wrap" }, dates.controls, h("label", { class: "chip" }, "De", from), h("label", { class: "chip" }, "Até", to), dates.hint),
      forward.element, custom, picker.panel,
      h("div", { class: "toolbar wrap" }, h("label", { class: "chip" }, "VWAP", vwap),
        h("label", { class: "chip" }, strict, " Exigir evidência financeira completa"),
        h("label", { class: "chip" }, resume, " Reusar execuções idênticas"), go, stop),
      note, reviewed, progress);
    let job = null;
    const jump = params();
    if (jump.get("destino") === "metodos") {
      const picked = jump.getAll("asset");
      const selected = options.robots.find(r => r.key === jump.get("robot"));
      robotBoxes.forEach(b => { b.el.checked = b.robot.key === selected?.key; });
      symbolBoxes.forEach(b => { b.el.checked = jump.get("all") === "1" || picked.includes(b.value); });
      tfBoxes.forEach(b => { b.el.checked = jump.get("scope") === "Todos" ?
        (selected?.timeframes || [...nativeTfs]).includes(b.value) : jump.get("scope") === b.value; });
      if (jump.get("date_from") || jump.get("date_to")) {
        dates.select.value = "custom";
        from.value = jump.get("date_from") || "";
        to.value = jump.get("date_to") || "";
      }
      picker.select(true);
      const absent = picked.filter(symbol => !symbols.includes(symbol));
      clear(custom, "Seleção de Campanhas. Confira o escopo deste novo lote. Nenhum plano salvo foi modificado.",
        absent.length ? h("p", { class: "warn" }, "Ativos sem base disponíveis para extração em Dados · " + absent.join(", ")) : null);
      reveal(batchBox, "start");
    }
    update();
    api("/api/backtests/batches?limit=50").then(({ latest }) => {
      if (!alive || job || sending || !latest) return;
      job = latest;
      drawJob();
      update(false);
      if (["na_fila", "executando"].includes(job.state)) poll();
    }).catch(e => { if (alive && !job) clear(progress, errorBox(e)); });

    async function review() {
      update(false);
      const ticket = ++receipt;
      go.disabled = true;
      clear(reviewed, h("p", { role: "status" }, "Verificando a cobertura na base local…"));
      try {
        const data = await api("/api/backtests/review", { method: "POST", body: {
          robots: chosen(robotBoxes).map(b => b.robot.key), symbols: chosen(symbolBoxes).map(b => b.value),
          timeframes: chosen(tfBoxes).map(b => b.value), ...dates.body(),
          vwap: vwap.value, strict: strict.checked, resume: resume.checked,
          strategy_params: customParams, ...picker.body(), ...forward.body() } });
        if (!alive || ticket !== receipt) return;
        const { request, matrix, review_id } = data;
        const confirm = h("button", { class: "primary", disabled: !data.eligible,
          onclick: () => start(ticket, { ...request, matrix, review_id }, confirm) }, "Confirmar execução");
        const back = h("button", { onclick: () => { ++receipt; clear(reviewed); go.focus(); } }, "Voltar à seleção");
        clear(reviewed, ...batchReview(data, confirm, back, requests => derive(ticket, requests)));
        revealReview(reviewed);
      } catch (e) {
        if (alive && ticket === receipt) clear(reviewed, errorBox(e));
      } finally {
        if (ticket === receipt) go.disabled = false;
      }
    }
    async function derive(ticket, requests) {
      if (sending || ticket !== receipt || !alive || !requests.length) return;
      sending = go.disabled = true;
      ++receipt;
      const summary = h("div", {role:"status"});
      const results = h("ul");
      const record = h("div", {class:"derive-results"}, summary, results);
      let count = 0, stopSoon = false;
      const pause = h("button", {onclick:()=>{stopSoon=true;pause.disabled=true;}}, "Parar após esta série");
      clear(reviewed, record, pause);
      revealReview(reviewed);
      try {
        for (const body of requests) {
          if (!alive || stopSoon) break;
          const name = body.symbols[0]+" "+body.base+" → "+body.targets[0];
          summary.textContent = "Montando " + name + " · " + count + " de " + requests.length + " concluídas";
          const response = await api("/api/data/resample", {method:"POST", body});
          if (!response.resampled?.length) {
            results.append(h("li", {class:"warn"}, name+" · "+(response.failed?.[0]?.error || "Não foi montada.")));
            continue;
          }
          count++;
          results.append(h("li", {}, name+" · "+fmt.int(response.resampled[0].bars)+" barras"));
        }
      } catch (error) {
        results.append(h("li", {}, errorBox(error)));
      } finally {
        if (alive) {
          summary.textContent = count + " de " + requests.length + " séries criadas. " +
            (stopSoon ? "Montagem interrompida a pedido." : "Confira a nova revisão.");
          try {
            const fresh = await api("/api/backtests/options");
            options.coverage = fresh.coverage;
            options.mountable = fresh.mountable;
            options.series = fresh.series;
          } catch (error) {
            results.append(h("li", {}, "Atualize a página para reler as datas. ", errorBox(error)));
          }
          sending = false;
          update(false);
          if (alive && !go.disabled) {
            await review();
            if (alive && reviewed.childElementCount) reviewed.prepend(record);
          } else if (alive) {
            pause.remove();
          }
        }
      }
    }
    async function start(ticket, body, confirm, path = "/api/backtests/batches") {
      if (sending || ticket !== receipt || !alive) return;
      sending = confirm.disabled = go.disabled = true;
      clear(reviewed, h("p", { role: "status" }, "Enviando o lote confirmado…"));
      try {
        job = await api(path, { method: "POST", body });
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
      const id = job.job_id;
      try {
        const fresh = await api(`/api/backtests/batches/${id}?limit=50`);
        if (!alive || job.job_id !== id) return;
        job = fresh;
      } catch (e) {
        if (alive && id === job.job_id) {
          clear(progress, errorBox(e), "Reconectando ao lote…");
          timer = setTimeout(poll, 1800);
        }
        return;
      }
      const active = ["na_fila", "executando"].includes(job.state);
      stop.disabled = !active;
      drawJob();
      update(false);
      if (active && alive) timer = setTimeout(poll, 700);
    }
    function retryJob(activeJob) {
      const saved = activeJob.result?.retry;
      if (!saved) return null;
      const submit = h("button", { onclick: () => {
        if (job !== activeJob || sending) return;
        start(receipt, { revision: saved.revision, confirm: true }, submit,
          "/api/backtests/batches/" + activeJob.batch_id + "/resume");
      } }, "Confirmar retomada do lote");
      return h("details", { class: "retry-batch" },
        h("summary", {}, "Revisar retomada do lote"),
        h("p", {}, "Lote " + activeJob.batch_id.slice(0, 12) + " · revisão " + saved.review.slice(0, 12) +
          " · manter " + fmt.int(saved.preserve) + " de " + fmt.int(saved.total) +
          " · pendentes " + fmt.int(saved.pending) + " · falhas para repetir " + fmt.int(saved.failed)),
        h("p", {}, "Janela congelada · " + (saved.begin || "primeira barra") + " a " + (saved.finish || "última barra") +
          ". A retomada usa os dados, os métodos e os custos salvos. A seleção acima vale para um novo lote."),
        saved.forward && h("p", { class: "hint" }, "A procura continua no protocolo original, sem uma nova reserva."),
        h("p", { class: "hint" }, "Confira o motivo da interrupção e os limites de tempo, quantidade e disco. " +
          "Em caso de divergência na revisão ou no livro, recupere o original antes de continuar."), submit);
    }

    function drawJob() {
      const activeJob = job;
      const r = job.result;
      clear(progress,
        h("p", { class: job.state === "erro" ? "notice bad" : "hint" },
          `${STATE[job.state] || job.state} · ${fmt.int(job.current)}/${fmt.int(job.total)} · lote ${job.batch_id.slice(0, 12)}` +
          (job.elapsed_s !== null && job.elapsed_s !== undefined ? ` · ${num(job.elapsed_s, 1)} s` : "") + (job.error && job.error.message !== r?.reason ? ` · ${job.error.message}` : "")),
        job.excluded ? h("p", { class: "hint" }, job.excluded + " fora da fila de " + job.requested + " pedidos.") : null,
        r ? h("p", { class: "hint" }, `Calculados ${r.summary.tested} · Exploratórios ${r.exploratory || 0} · Reutilizados ${r.summary.skipped} · Falhas ${r.summary.failed} · Pendentes ${r.remaining}. ` +
          (r.reason || (r.remaining ? "Confira se há um plano congelado compatível." : "Veja o conjunto em Laboratório › Matriz de resultados."))) : null,
        retryJob(activeJob),
        excludedSummary(r),
        timingView(r?.resources?.timing),
        r ? batchPage([
          { label: "Robô", value: (b) => [names[b.robot] || b.robot, b.variant].filter(Boolean).join(" · ") }, { label: "Ativo", value: (b) => b.symbol }, { label: "TF", value: (b) => b.timeframe },
          { label: "Operações", num: true, value: (b) => (b.run ? fmt.int(b.run.metrics.trades) : "—") },
          { label: "Acerto", num: true, value: (b) => (b.run ? pct(b.run.metrics.win_rate) : "—") },
          { label: "PF", num: true, value: (b) => (b.run ? num(b.run.metrics.profit_factor) : "—") },
          { label: "Resultado", num: true, value: (b) => (b.run ? pct(b.run.metrics.return_pct) : "—"), cls: (b) => (b.run ? fmt.signClass(b.run.metrics.return_pct) : "") },
          { label: "Queda máx.", num: true, value: (b) => (b.run ? pct(b.run.metrics.max_drawdown_pct) : "—") },
          { label: "Livro", value: b => bookButton(b.run) },
          { label: "Situação", wrap: true, value: (b) => (b.run ? (b.skipped ? "Reutilizado" : b.exploratory ? "Exploratório" : "Calculado · validar") : b.interrupted ? `Interrompido · ${b.error}` : `não testado: ${b.error}`), cls: (b) => (b.run ? "" : "warn") }],
          job, { maxHeight: "420px" }, () => alive && job === activeJob)
          : h("ul", { class: "hint muted" }, job.lines.slice(-8).map((l) => h("li", {}, l))));
    }
  }

  return () => { alive = false; window.removeEventListener("individual-update", reload); chart?.dispose(); clearTimeout(timer); equityView?.dispose(); };
}
