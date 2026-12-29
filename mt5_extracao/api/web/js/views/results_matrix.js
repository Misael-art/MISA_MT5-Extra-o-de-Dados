// Laboratório › Validar e comparar › Matriz de resultados: ativo × TF × robô (robots.matrix), a mesma de mt5x panel e
// do "Painel de resultados" do Tk. Cada célula é a execução MAIS RECENTE da combinação, não a melhor. Só leitura:
// nada aqui roda teste ou envia ordem; as ações do painel vivo seguem no MT5 Extração.
import { api, clear, h, table } from "../core.js";
import { bookButton, bookHistory } from "../run_book.js";

const num = (v, d = 2) => (v === null || v === undefined || Number.isNaN(Number(v)) ? "—" : Number(v).toFixed(d).replace(".", ","));
const pct = (v) => (v === null || v === undefined ? "—" : `${num(Number(v) * 100, 1)}%`);
// Mesma regra de robots.matrix.cell_status: sem execução, "sem teste" se há barras; senão "sem base".
const UNTESTED = "sem teste", NO_DATA = "sem base", INCOMPATIBLE = "incompatível";
const TONE = { aprovado: "", reprovado: "bad", promissor: "", "poucas operações": "muted", negativo: "bad", "não confiável": "bad", [UNTESTED]: "muted", [NO_DATA]: "muted", [INCOMPATIBLE]: "muted" };

export function renderResultsMatrix(container) {
  const robotSel = h("select", { "aria-label": "Robô da matriz", style: "max-width:100%;min-width:0" }, h("option", { value: "" }, "Carregando…"));
  const refresh = h("button", { onclick: () => load() }, "Atualizar");
  const panelLink = h("a", { class: "btn", download: "", href: "/api/results-matrix/panel.html" }, "Baixar painel HTML");
  const status = h("p", { class: "hint muted", role: "status" });
  const gridBox = h("div");
  const detailBox = h("div", {class:"matrix-detail", tabindex:"-1"});
  const positivesBox = h("div");
  const legendBox = h("div");
  clear(container, h("section", { class: "card", "aria-label": "Matriz de resultados" },
    h("h2", {}, "Validar e comparar · Matriz de resultados", h("span", { class: "right" }, "robots.matrix · a mesma de mt5x panel")),
    h("a", {class:"btn", href:"#/backtests?destino=comparar"}, "Comparar resultados por período"),
    h("p", { class: "hint muted" }, "Cada célula mostra o último ensaio gravado do robô, ativo e tempo. Veja o método, o período e o histórico na célula. Um resultado positivo por si só não aprova um robô. A disponibilidade da fonte ainda exige revisão antes de testar."),
    h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Robô", robotSel), refresh, panelLink), status,
    gridBox, detailBox, h("h3", { class: "section" }, "Onde este robô deu positivo"), positivesBox,
    h("details", {}, h("summary", {}, "Situações"), legendBox)));

  let alive = true, data = null, generation = 0;
  const keyOf = (robot, symbol, tf) => JSON.stringify([robot, symbol, tf]);
  const cells = new Map(), byId = new Map(), roster = new Map();
  const cellOf = (robot, symbol, tf) => cells.get(keyOf(robot, symbol, tf));
  function stateOf(robot, symbol, tf) {
    const cell = cellOf(robot, symbol, tf);
    if (cell) return cell.status;
    const meta = roster.get(robot);
    if (meta.source_timeframe && !meta.targets.includes(tf)) return INCOMPATIBLE;
    return data.inventory[symbol]?.[meta.source_timeframe || tf] ? UNTESTED : NO_DATA;
  }

  function showCell(c) {
    clear(detailBox, h("h3", { class: "section" }, `${c.symbol} · ${c.timeframe} · ${c.status}`),
      h("p", { class: "hint muted" }, data.statuses[c.status] || ""),
      c.financial_status && h("p", {class:c.financial_status.limited ? "warn" : "hint"}, c.financial_status.label),
      h("dl", { class: "kv" },
        h("dt", {}, "Operações"), h("dd", {}, `${c.trades} · acerto ${pct(c.win_rate)}`),
        h("dt", {}, "Profit factor"), h("dd", {}, c.profit_factor === null ? `— (${c.profit_factor_note || c.profit_factor_status})` : num(c.profit_factor)),
        h("dt", {}, "Resultado"), h("dd", {}, `${num(c.net_profit)} · ${pct(c.return_pct)} · DD ${pct(c.max_drawdown_pct)}`),
        h("dt", {}, "Período"), h("dd", {}, `${c.period} · testado em ${c.tested_at}`),
        h("dt", {}, "Origem"), h("dd", {}, c.origin + (c.preset ? ` · preset ${c.preset}` : "")),
        h("dt", {}, "Ensaio"), h("dd", {}, c.run_id),
        h("dt", {}, "Fonte das barras"), h("dd", {}, c.source_timeframe || "Não registrada"),
        h("dt", {}, "Veredito"), h("dd", {}, c.verdict || "sem bateria nem validação vinculada")),
      c.method && h("details", {class:"method-description"},
        h("summary", {}, c.variant || "Ficha do método gravado"),
        Object.entries(c.method).map(([name, value]) => h("p", {}, h("strong", {}, name + " · "), value))),
      c.source === "backtest" && c.robot.startsWith("python:") && h("div", {},
        bookButton(c), bookHistory(c.run_id)));
    detailBox.focus({preventScroll:true});
    detailBox.scrollIntoView({block:"nearest"});
  }

  function showPositives(robot) {
    // A ordem vem da mesma matriz. Uma segunda leitura poderia incluir um lote mais novo.
    const items = roster.get(robot).positive_run_ids.map(id => byId.get(id));
    clear(positivesBox, table([
      { label: "Ativo · TF", value: (c) => h("button", { class: "link", onclick: () => showCell(c) }, `${c.symbol} · ${c.timeframe}`) },
      { label: "Situação", value: (c) => c.status }, { label: "PF", num: true, value: (c) => num(c.profit_factor) },
      { label: "Retorno", num: true, value: (c) => pct(c.return_pct) }, { label: "Operações", num: true, value: (c) => c.trades },
      { label: "Origem", value: (c) => c.origin },
      { label: "Premissas", wrap:true, value:c => c.financial_status?.label || "—" },
    ], items, { empty: "Nenhuma combinação aprovada ou promissora (lucro com 30 ou mais operações) para este robô." }));
  }

  function draw() {
    const robot = robotSel.value;
    clear(detailBox);
    if (!robot) { clear(gridBox); clear(positivesBox); return; }
    const counts={};
    for(const symbol of data.symbols)for(const tf of data.timeframes){
      const state=stateOf(robot,symbol,tf);counts[state]=(counts[state]||0)+1;
    }
    const total=data.symbols.length*data.timeframes.length;
    const source = roster.get(robot).source_timeframe;
    clear(gridBox, h("p",{class:"hint"}, `Cobertura do robô · ${total} combinações · ` + Object.entries(counts).map(([k,n])=>`${n} ${k}`).join(" · ")),
      source && h("p",{class:"notice"}, "Fonte exigida para este robô · " + source + " · escolha o tempo de destino na matriz."), table([
      { label: "Ativo", value: (s) => s },
      ...data.timeframes.map((tf) => ({ label: tf, cls: (s) => TONE[stateOf(robot, s, tf)] || "", value: (s) => {
        const c = cellOf(robot, s, tf);
        if (!c) {
          const state=stateOf(robot,s,tf);
          if (state===INCOMPATIBLE) return h("span",{title:data.statuses[state]},state);
          const target=state===NO_DATA?"#/dados?"+new URLSearchParams({abrir:"coleta",symbol:s,tf:source || tf})
            : robot.startsWith("python:")?"#/backtests?"+new URLSearchParams({destino:"preparar-backtest",symbol:s,tf,strategy:robot.slice(7)})
            :"#/robos";
          const label=state===NO_DATA?"Preparar coleta de " + (source || tf):robot.startsWith("python:")?"Preparar teste sem executar":"Consultar robô (Strategy Tester nativo)";
          return h("a",{href:target,title:label,"aria-label":`${s} ${tf} · ${state} · ${label}`},state);
        }
        return h("button", { class: "link", title: data.statuses[c.status] || "",
          "aria-label": `${s} ${tf} · ${c.status} · Abrir ensaio e histórico`, onclick: () => showCell(c) },
          `${c.status} · PF ${num(c.profit_factor)} · n=${c.trades}`);
      } })),
    ], data.symbols, { empty: "Nenhum ativo com barras na base." }));
    showPositives(robot);
  }

  async function load() {
    const ticket = ++generation;
    status.textContent = "Montando a matriz (lê catálogo, execuções e vereditos)…";
    try {
      const fresh = await api("/api/results-matrix");
      if (!alive || generation !== ticket) return;
      data = fresh;
      roster.clear();
      byId.clear();
      cells.clear();
      data.robots.forEach(r => roster.set(r.key, r));
      for (const c of data.cells) {
        cells.set(keyOf(c.robot,c.symbol,c.timeframe), c);
        byId.set(c.run_id,c);
      }
      if (!alive) return;
      const keep = robotSel.value;
      clear(robotSel, data.robots.map((r) => h("option", { value: r.key, selected: r.key === keep }, `${r.name} · ${r.kind_label} · ${r.stage} · ${r.tested} testada(s)`)));
      if (!keep) { const first = data.robots.find((r) => r.tested); if (first) robotSel.value = first.key; }
      const counts = Object.entries(data.by_status).map(([k, v]) => `${v} ${k}`).join(" · ");
      status.textContent = `${data.symbols.length} ativo(s), ${data.timeframes.length} TF(s), ${data.robots.length} robô(s), ${data.cells.length} combinação(ões) testada(s)${counts ? ` · ${counts}` : ""} · gerado em ${data.generated_at}.`;
      clear(legendBox, h("dl", { class: "kv" }, Object.entries(data.statuses).flatMap(([k, v]) => [h("dt", {}, k), h("dd", {}, v)])));
      draw();
    } catch (error) { if (alive && generation === ticket) status.textContent = `Matriz indisponível: ${error.message}`; }
  }

  robotSel.addEventListener("change", draw);
  load();
  return () => { alive = false; };
}
