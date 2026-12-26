// Laboratório › Validar e comparar › Matriz de resultados: ativo × TF × robô (robots.matrix), a mesma de mt5x panel e
// do "Painel de resultados" do Tk. Cada célula é a execução MAIS RECENTE da combinação, não a melhor. Só leitura:
// nada aqui roda teste ou envia ordem; as ações do painel vivo seguem no MT5 Extração.
import { api, clear, h, table } from "../core.js";

const num = (v, d = 2) => (v === null || v === undefined || Number.isNaN(Number(v)) ? "—" : Number(v).toFixed(d).replace(".", ","));
const pct = (v) => (v === null || v === undefined ? "—" : `${num(Number(v) * 100, 1)}%`);
// Mesma regra de robots.matrix.cell_status: sem execução, "sem teste" se há barras; senão "sem base".
const UNTESTED = "sem teste", NO_DATA = "sem base";
const TONE = { aprovado: "", reprovado: "bad", promissor: "", "poucas operações": "muted", negativo: "bad", "não confiável": "bad", [UNTESTED]: "muted", [NO_DATA]: "muted" };

export function renderResultsMatrix(container) {
  const robotSel = h("select", { "aria-label": "Robô da matriz", style: "max-width:100%;min-width:0" }, h("option", { value: "" }, "Carregando…"));
  const refresh = h("button", { onclick: () => load() }, "Atualizar");
  const panelLink = h("a", { class: "btn", download: "", href: "/api/results-matrix/panel.html" }, "Baixar painel HTML");
  const status = h("p", { class: "hint muted", role: "status" });
  const gridBox = h("div");
  const detailBox = h("div");
  const positivesBox = h("div");
  const legendBox = h("div");
  clear(container, h("section", { class: "card", "aria-label": "Matriz de resultados" },
    h("h2", {}, "Validar e comparar · Matriz de resultados", h("span", { class: "right" }, "robots.matrix · a mesma de mt5x panel")),
    h("p", { class: "hint muted" }, "Ativo × timeframe para o robô escolhido. Cada célula mostra a execução mais recente da combinação (não a melhor) e de onde veio o número. Positivo não é aprovado: aprovado só com bateria (MQL5) ou validação fora da amostra (Python) naquele ativo e TF; com menos de 30 operações o resultado não prova nada."),
    h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Robô", robotSel), refresh, panelLink), status,
    gridBox, detailBox, h("h3", { class: "section" }, "Onde este robô deu positivo"), positivesBox,
    h("details", {}, h("summary", {}, "Situações"), legendBox)));

  let alive = true, data = null;
  const cellOf = (robot, symbol, tf) => data.cells.find((c) => c.robot === robot && c.symbol === symbol && c.timeframe === tf);
  const stateOf = (robot, symbol, tf) => { const c = cellOf(robot, symbol, tf); return c ? c.status : (data.inventory[symbol] || {})[tf] ? UNTESTED : NO_DATA; };

  function showCell(c) {
    clear(detailBox, h("h3", { class: "section" }, `${c.symbol} · ${c.timeframe} · ${c.status}`),
      h("p", { class: "hint muted" }, data.statuses[c.status] || ""),
      h("dl", { class: "kv" },
        h("dt", {}, "Operações"), h("dd", {}, `${c.trades} · acerto ${pct(c.win_rate)}`),
        h("dt", {}, "Profit factor"), h("dd", {}, c.profit_factor === null ? `— (${c.profit_factor_note || c.profit_factor_status})` : num(c.profit_factor)),
        h("dt", {}, "Resultado"), h("dd", {}, `${num(c.net_profit)} · ${pct(c.return_pct)} · DD ${pct(c.max_drawdown_pct)}`),
        h("dt", {}, "Período"), h("dd", {}, `${c.period} · testado em ${c.tested_at}`),
        h("dt", {}, "Origem"), h("dd", {}, c.origin + (c.preset ? ` · preset ${c.preset}` : "")),
        h("dt", {}, "Veredito"), h("dd", {}, c.verdict || "sem bateria nem validação nesta combinação")));
  }

  async function showPositives(robot) {
    try {
      const d = await api(`/api/results-matrix/positives?${new URLSearchParams({ robot })}`);
      if (!alive) return;
      clear(positivesBox, table([
        { label: "Ativo · TF", value: (c) => h("button", { class: "link", onclick: () => showCell(c) }, `${c.symbol} · ${c.timeframe}`) },
        { label: "Situação", value: (c) => c.status }, { label: "PF", num: true, value: (c) => num(c.profit_factor) },
        { label: "Retorno", num: true, value: (c) => pct(c.return_pct) }, { label: "Operações", num: true, value: (c) => c.trades },
        { label: "Origem", value: (c) => c.origin },
      ], d.items, { empty: "Nenhuma combinação aprovada ou promissora (lucro com 30 ou mais operações) para este robô." }));
    } catch (error) { clear(positivesBox, h("p", { class: "muted" }, `Visão por robô indisponível: ${error.message}`)); }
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
    clear(gridBox, h("p",{class:"hint"},`Cobertura do robô · ${total} combinações possíveis: `+Object.entries(counts).map(([k,n])=>`${n} ${k}`).join(" · ")),table([
      { label: "Ativo", value: (s) => s },
      ...data.timeframes.map((tf) => ({ label: tf, cls: (s) => TONE[stateOf(robot, s, tf)] || "", value: (s) => {
        const c = cellOf(robot, s, tf);
        if (!c) {
          const state=stateOf(robot,s,tf);
          const target=state===NO_DATA?"#/dados?"+new URLSearchParams({abrir:"qualidade",symbol:s,tf})
            : robot.startsWith("python:")?"#/backtests?"+new URLSearchParams({destino:"preparar-backtest",symbol:s,tf,strategy:robot.slice(7)})
            :"#/robos";
          const label=state===NO_DATA?"Verificar ou preparar a série":robot.startsWith("python:")?"Preparar teste sem executar":"Consultar robô (Strategy Tester nativo)";
          return h("a",{href:target,title:label,"aria-label":`${s} ${tf} · ${state} · ${label}`},state);
        }
        return h("button", { class: "link", title: data.statuses[c.status] || "", onclick: () => showCell(c) },
          `${c.status} · PF ${num(c.profit_factor)} · n=${c.trades}`);
      } })),
    ], data.symbols, { empty: "Nenhum ativo com barras na base." }));
    showPositives(robot);
  }

  async function load() {
    status.textContent = "Montando a matriz (lê catálogo, execuções e vereditos)…";
    try {
      data = await api("/api/results-matrix");
      if (!alive) return;
      const keep = robotSel.value;
      clear(robotSel, data.robots.map((r) => h("option", { value: r.key, selected: r.key === keep }, `${r.name} · ${r.kind_label} · ${r.stage} · ${r.tested} testada(s)`)));
      if (!keep) { const first = data.robots.find((r) => r.tested); if (first) robotSel.value = first.key; }
      const counts = Object.entries(data.by_status).map(([k, v]) => `${v} ${k}`).join(" · ");
      status.textContent = `${data.symbols.length} ativo(s), ${data.timeframes.length} TF(s), ${data.robots.length} robô(s), ${data.cells.length} combinação(ões) testada(s)${counts ? ` · ${counts}` : ""} · gerado em ${data.generated_at}.`;
      clear(legendBox, h("dl", { class: "kv" }, Object.entries(data.statuses).flatMap(([k, v]) => [h("dt", {}, k), h("dd", {}, v)])));
      draw();
    } catch (error) { status.textContent = `Matriz indisponível: ${error.message}`; }
  }

  robotSel.addEventListener("change", draw);
  load();
  return () => { alive = false; };
}
