import { connectionPath, params, reveal } from "../destination.js";
// Dados (§11.7, MP-PAR-01/03): a "Minha base" do MT5 Extração (volume, robô lucrativo, situação, benchmark, favoritos,
// ordenação e a bateria de backtests das séries marcadas), qualidade por bloco, resample offline e exportação, pelos
// serviços de asset_table, robots.runner e mt5x tables/quality/resample/export. A atualização usa
// o mesmo extrator do MT5 Extração.
import { api, clear, errorBox, fmt, h, soonCard, table, toast, viewHeader } from "../core.js";

import { store } from "../app.js";
import { contractControls } from "../contracts.js";
import { periods, queryPeriod, seriesQuery } from "../periods.js";
import { batchReview, operationalPicker } from "../batch_review.js";
import { STATE, batchPage, excludedSummary, outcomeLabel, retryJob, timingView, totals } from "../batch_results.js";
import { coverageText, qualityText, seriesName, seriesReview, revealReview } from "../series.js";

const FORMATS = [["csv", "CSV"], ["excel", "Excel (.xlsx)"], ["parquet", "Parquet"], ["duckdb", "DuckDB"]];
const MULTI = [["xlsx", "Excel (uma aba por tabela)"], ["csv", "CSV em .zip (com index.json)"], ["duckdb", "DuckDB"]];

import { bookButton } from "../run_book.js";

export function render(main) {
  const body = h("div");
  const filter = h("input", { type: "search", placeholder: "Filtrar ativo…", "aria-label": "Filtrar ativo" });
  const incoming = params();
  const requestedAction = incoming.get("abrir");
  let returning = incoming.get("retorno") === "grafico";
  let exportRequested = requestedAction === "exportar";
  let restoreList = history.state?.mt5pDataList ?? null;
  if (returning) {
    try { restoreList = JSON.parse(sessionStorage.getItem("mt5p.dataReturn") || "null"); } catch { restoreList = null; }
    history.replaceState(history.state, "", "#/dados");
  }
  if (restoreList) filter.value = restoreList.filter || "";
  let restoreOffset = restoreList?.offset;
  const chosenPeriods = new Map((Array.isArray(restoreList?.periods) ? restoreList.periods : [])
    .filter(pair => Array.isArray(pair) && typeof pair[0] === "string"));
  let exporting = null, exportingFormat = null;
  const resampleResult = h("div");
  let mounting = false;
  let resampleState, multiState, sendToResample, sendToMulti;
  const currentSeries = r => r.key ? r : items.find(i => i.symbol === r.symbol && i.timeframe_name === r.timeframe_name);
  function seriesPeriod(r) {
    if (!r.key && extractionMode.value !== "update") return datesForExtraction.body();
    return chosenPeriods.get(currentSeries(r)?.key);
  }
  const detail = h("div");
  let inspect = params().get("abrir") === "qualidade" ? params() : null;
  const requestedSeries=inspect?{symbol:inspect.get("symbol"),tf:inspect.get("tf")}:null;
  let qualityRequest = 0;
  const resampleBox = h("div");
  const multiBox = h("div");
  const batteryBox = h("div");
  const runningBox = h("div");
  const selection = h("div");
  const selectionNote = h("div", { role: "status", class: "selection-note" });
  const resetNote = h("div", { role: "status" });
  const connection = h("p", { id: "collection-requirements", class: "hint" });
  const extraColumns = h("input", { type: "checkbox", onchange: () => draw() });
  const seriesNames = h("datalist", { id: "mt5p-extraction-symbols" });
  const extractionSymbol = h("input", { type: "text", "aria-label": "Símbolo para extração", value: "EURUSD",
    maxlength: 64, list: seriesNames.id, required: true });
  const extraSymbols = h("div");
  const extractionTimeframe = h("select", { "aria-label": "Timeframe para extração", required: true });
  const rangeStart = h("input", { type: "date", "aria-label": "Data inicial no servidor" });
  const rangeEnd = h("input", { type: "date", "aria-label": "Data final no servidor" });
  const collectionTitle = h("h2", {}, "Histórico de barras do MT5");
  const forBars = "Use o símbolo exato do MT5. A primeira carga usa uma janela conforme o timeframe. Atualizações acrescentam barras fechadas e retomam blocos pendentes. ";
  const collectionHint = h("span", {}, forBars);
  const addSymbol = h("button", { type: "button", onclick: () => addExtractionSymbol().focus() }, "Adicionar ativo");
  const forTicks = requestedAction === "ticks";
  const agreeTicks = h("input", { type: "checkbox" });
  const resetTickApproval = () => { agreeTicks.checked = false; };
  const datesForExtraction = periods(rangeStart, rangeEnd, "Período da coleta", resetTickApproval,
    { query: forTicks ? incoming : null });
  const tickInstructions = h("div", { hidden: true },
    h("p", { class: "hint" }, "Um ativo por vez. O timeframe serve apenas como referência para as datas. " +
      "Os blocos são de uma hora e podem ocupar vários GB no total. Confira o espaço livre e teste um período curto primeiro."),
    h("label", { class:"check" }, agreeTicks, " Confirmo a coleta de ticks no banco local para este ativo e período"));
  const rangeControls = h("div", { class: "toolbar extraction-range", hidden: true }, datesForExtraction.controls,
    h("label", {}, "Início ", rangeStart), h("label", {}, "Fim ", rangeEnd), datesForExtraction.hint, tickInstructions);
  const extractionMode = h("select", { "aria-label": "Modo de extração", onchange: showRange },
    h("option", { value: "update" }, "Atualizar até agora"), h("option", { value: "history" }, "Período definido"),
    h("option", { value: "ticks" }, "Histórico de ticks do MT5"));
  const incrementalStatus = h("p", { class: "hint", role: "status" });
  const perSeriesResults = h("div");
  const incrementalButton = h("button", { type: "submit", disabled: true, "aria-describedby": connection.id }, "Atualizar série");
  const cancelExtractionButton = h("button", { type: "button", disabled: true, onclick: cancelExtraction }, "Cancelar extração");
  const seriesChart = h("button", { type: "button", disabled: true, onclick: () => openChart(extractionSeries()) }, "Abrir gráfico da série");
  const seriesStudy = h("button", { type: "button", disabled: true, onclick: () => openStudy(extractionSeries()) }, "Estudar série");
  const startButton = h("button", { class: "primary", onclick: openBattery }, "Revisar lote");
  const review = h("button", { "aria-expanded": "false", onclick: toggleSelection }, "Ver seleção");
  const mark = h("button", { onclick: () => markVisible(true) }, "Marcar visíveis");
  const unmark = h("button", { onclick: () => markVisible(false) }, "Desmarcar visíveis");
  const reset = h("button", { onclick: () => { checked.clear(); draw(); filter.focus(); } }, "Limpar tudo");
  const contracts = contractControls(() => selected().map(r => r.symbol), () => {
    if (reviewing) discardReview();
    resetNote.textContent = "Contrato atualizado. Revise o lote para aplicar os novos dados.";
  });
  clear(main, viewHeader("Dados", "Consulte a base local sem conectar o terminal. A coleta e os testes são ações separadas."),
    h("section", { class: "card inventory", "aria-label": "Minha base local" },
      h("div", { class: "toolbar" }, h("h2", {}, "Minha base local"), filter,
        h("button", { onclick: () => load(true) }, "Atualizar lista"), h("span", { class: "spacer" }),
        h("label", { class: "check" }, extraColumns, " Volume, robô e benchmark")),
      h("div", { class: "toolbar" }, mark, unmark, review, reset, h("span", { class: "spacer" }), startButton),
      selectionNote, resetNote, selection, body,
      contracts),
    batteryBox, runningBox, detail,
    h("section", { class: "card section", "aria-label": "Atualização incremental do MT5" },
      collectionTitle, connection,
      h("p", { class: "hint muted" }, collectionHint,
        h("a", { href: connectionPath }, "Configurações do terminal")),
      h("form", { class: "toolbar", onsubmit: startIncremental },
        h("label", {}, "Símbolo ", extractionSymbol), seriesNames, extraSymbols,
        addSymbol,
        h("label", {}, "Timeframe ", extractionTimeframe), h("label", {}, "Modo ", extractionMode), rangeControls,
        incrementalButton, cancelExtractionButton, seriesChart, seriesStudy),
      incrementalStatus, perSeriesResults),
    h("section", { class: "card section", "aria-label": "Resample" }, h("h2", {}, "Resample offline", h("span", { class: "right" }, "mesmo serviço de mt5x resample")),
      h("p", { class: "hint muted" }, "Monta timeframes maiores a partir do menor já extraído, com as regras do MT5 (spread = o menor do período). As séries montadas aparecem como montadas no inventário. O modo por sessão exige o terminal e segue no MT5 Extração."), resampleBox),
    h("section", { class: "card section", "aria-label": "Exportar múltiplas tabelas" }, h("h2", {}, "Exportar múltiplas tabelas", h("span", { class: "right" }, "mesmo exportador do MT5 Extração")), multiBox),
    h("div", { class: "grid two section" },
      soonCard("Outras extrações", "Book e fontes públicas (MP-DAT-02).", "F9"),
      soonCard("Backup e restauro", "Backup cifrado, restauro e mesclagem da base local (MP-DAT-03).", "F9")));
  let items = [];
  let base = null;
  let sort = restoreList?.sort || { column: null, reverse: false };
  const checked = new Set(Array.isArray(restoreList?.checked) ? restoreList.checked : []);
  extraColumns.checked = !!restoreList?.extra;
  let expanded = false, reviewing = false, reviewTicket = 0, submitting = false, running = false;
  const selected = () => items.filter(r => checked.has(r.key));
  function showConnection() {
    const connected = store.terminal?.state === "conectado";
    connection.classList.toggle("warn", !connected);
    incrementalButton.classList.toggle("primary", connected);
    incrementalButton.title = connected ? "Atualizar barras locais pelo terminal" : "Exige terminal conectado e leitura autorizada";
    if (connection.dataset.connected === String(connected)) return;
    connection.dataset.connected = String(connected);
    clear(connection, connected
      ? "Terminal conectado. Verifique o símbolo e o período antes de gravar na base local."
      : "A coleta exige terminal configurado, conectado e autorizado para leitura. A base local continua disponível.");
  }
  showConnection();
  const unsubscribe = store.on((_, keys) => { if (keys.includes("terminal")) showConnection(); });
  function prepareExtraction(r, period = null) {
    if (extractionJob?.state === "executando") { incrementalStatus.scrollIntoView({ block: "center" }); return; }
    if (![...extractionTimeframe.options].some(o => o.value === r.timeframe_name)) {
      toast("Intervalo indisponível para coleta. Confira a conexão e os tempos suportados.", "bad"); return;
    }
    extractionSymbol.value = r.symbol;
    clear(extraSymbols);
    extractionTimeframe.value = r.timeframe_name;
    extractionMode.value = period?.date_from || period?.date_to ? "history" : "update";
    if (period) datesForExtraction.restore(period);
    syncSeriesActions();
    revealReview(extractionSymbol);
  }
  const LEGEND = "O volume usa a média diária dos últimos 30 dias, real ou de ticks. O retorno considera o último teste de cada robô na série e mostra o maior retorno entre os que deram lucro. Em empate, o aviso indica a maior restrição. Esse valor não comprova aprovação. O status indica a data da última barra. Favoritos ficam no topo.";
  const SORTABLE = new Set(["★", "Ativo", "Volume", "Robô Lucrativo", "Status da Base", "Benchmark", "Detalhes na Base", "Seleção"]);
  const visible = () => {
    const q = filter.value.trim().toUpperCase();
    return q ? items.filter((r) => r.symbol.toUpperCase().includes(q)) : items;
  };
  function header(label, sortKey) {
    if (!sortKey) return h("th", { scope: "col" }, label);
    const on = sort.column === sortKey;
    return h("th", { scope: "col", "aria-sort": on ? (sort.reverse ? "descending" : "ascending") : "none" },
      h("button", { class: "link", title: "Ordenar (o segundo clique inverte; favoritos seguem no topo)", onclick: () => {
        sort = { column: sortKey, reverse: on ? !sort.reverse : false }; load(false, false); } }, label + (on ? (sort.reverse ? " ▴" : " ▾") : "")));
  }
  function actions(r) {
    return h("span", { class: "row-actions" },
      r.timeframe_name ? h("button", { class: "link", "aria-label": `Gráfico de ${seriesName(r)}`, onclick: () => openChart(r) }, "Gráfico") : null,
      r.timeframe_name ? h("button", { class: "link", "aria-label": `Estudar ${seriesName(r)} no Laboratório`, onclick: () => openStudy(r) }, "Estudar") : null,
      h("button", { class: "link", "aria-label": `Qualidade de ${r.table}`, onclick: () => showQuality(r) }, "Qualidade"),
      h("button", { class: "link", "aria-label": `Exportar ${r.table}`, onclick: () => showExport(r) }, "Exportar"),
      r.timeframe_name ? h("button", { class: "link", "aria-label": `Preparar coleta de ${seriesName(r)}`, onclick: () => prepareExtraction(r) }, "Preparar coleta") : null,
      r.timeframe_name ? h("button", { class: "link", "aria-label": `Dossiê de ${seriesName(r)}`, onclick: () => { location.hash = `#/dossie?${new URLSearchParams({ symbol: r.symbol, tf: r.timeframe_name })}`; } }, "Dossiê") : null);
  }
  function rowOf(r) {
    const [star, , volume, profit, status] = r.texts;
    const evidence = r.return_evidence;
    const sources = evidence?.runs.map(v => v.robot + " · " + v.run_id).join("\n");
    return h("tr", { class: checked.has(r.key) ? "marked" : "" },
      h("td", {}, h("input", { type: "checkbox", checked: checked.has(r.key), "aria-label": `Marcar ${seriesName(r)}`,
        onchange: (e) => {
          if (e.target.checked) checked.add(r.key); else checked.delete(r.key);
          e.target.closest("tr").classList.toggle("marked", e.target.checked);
          counts();
        } })),
      h("td", {}, h("button", { class: "star", "aria-pressed": r.favorite ? "true" : "false", "aria-label": `${r.favorite ? "Desfavoritar" : "Favoritar"} ${r.symbol}`, onclick: () => favorite(r) }, star)),
      h("td", {}, h("strong", {}, seriesName(r)), h("div", { class: "muted" }, r.built_from ? `Montada de ${r.built_from}` : "Base local")),
      h("td", {}, `${fmt.int(r.rows)} barras`, h("div", { class: "muted" }, coverageText(r, true))),
      h("td", {}, h("div", { class: r.fresh === false ? "warn" : "" }, status), qualityText(r)),
      h("td", {}, actions(r)),
      extraColumns.checked && [
        h("td", { class: "num" }, volume),
        h("td", { title: sources || "" }, evidence?.limited ? profit.replace(/^(🟢|🔴|⚪) /, "") : profit,
          evidence && h("div", { class: evidence.limited ? "warn" : "muted" }, evidence.label)),
        h("td", {}, r.benchmark || "—", " ", h("button", { class: "link", "aria-label": `Benchmark de ${r.symbol}`, onclick: () => editBenchmark(r) }, "editar"))]);
  }
  function markVisible(value) {
    for (const r of visible()) { if (value) checked.add(r.key); else checked.delete(r.key); }
    draw();
  }
  function toggleSelection() {
    expanded = !expanded;
    showSelection(selected());
  }
  function showSelection(series) {
    expanded = expanded && !!series.length;
    review.setAttribute("aria-expanded", String(expanded));
    clear(selection, expanded && seriesReview(series, base.time_basis));
  }
  function counts() {
    const series = selected(), showing = new Set(visible().map(r => r.key));
    const outside = series.filter(r => !showing.has(r.key));
    const symbols = new Set(series.map(r => r.symbol)).size;
    const n = series.length, hidden = outside.length;
    const plural = (value, word) => `${value} ${word}${value === 1 ? "" : "s"}`;
    const unknown = series.filter(r => !r.quality?.blocks).length;
    const stale = series.filter(r => r.fresh === false).length;
    const alerts = series.filter(r => r.quality?.problems || r.quality?.unreadable).length;
    const labels = outside.map(seriesName);
    clear(selectionNote,
      h("strong", {}, `${plural(symbols, "ativo")} · ${plural(n, "série")}`),
      h("span", {}, `${n - hidden} na tela · ${hidden} fora do filtro`),
      h("span", { class: stale || alerts ? "warn" : "" }, n ? `${fmt.int(series.reduce((s, r) => s + r.rows, 0))} barras · ${stale} desatualizada(s) · ${unknown} sem relatório` + (alerts ? ` · ${alerts} com alerta de qualidade` : "") : "Destino do lote · Backtests locais"),
      hidden > 0 && h("strong", { class: "warn outside" },
        `${plural(hidden, "série")} selecionada${hidden === 1 ? "" : "s"} fora do filtro — ${labels.length > 1 ? labels.slice(0, -1).join(", ") + " e " + labels.at(-1) : labels[0]}`));
    review.disabled = reset.disabled = !n;
    mark.disabled = showing.size === n - hidden;
    unmark.disabled = n === hidden;
    startButton.disabled = !n || running || submitting;
    showSelection(series);
    if (!n) clear(resetNote);
    if (reviewing && !submitting) {
      discardReview();
      resetNote.textContent = n ? "A seleção ou a lista mudou. Revise o lote novamente." : "Seleção vazia. Revisão encerrada.";
    }
  }
  function discardReview() {
    ++reviewTicket;
    reviewing = false;
    clear(batteryBox);
  }
  async function favorite(r) {
    try { await api("/api/data/favorites", { method: "POST", body: { symbol: r.symbol, favorite: !r.favorite } }); load(false, false); }
    catch (error) { toast(error.message, "bad"); }
  }
  function editBenchmark(r) {
    exporting = null;
    qualityRequest++;
    const input = h("input", { type: "text", value: r.benchmark || "", placeholder: "ex.: IBOV (em branco = nenhum)", "aria-label": `Benchmark de ${r.symbol}`, size: 24 });
    const save = async () => {
      try { await api("/api/data/benchmark", { method: "POST", body: { symbol: r.symbol, benchmark: input.value } }); clear(detail); load(false, false); }
      catch (error) { toast(error.message, "bad"); }
    };
    clear(detail, h("section", { class: "card section", "aria-label": "Benchmark" }, h("h2", {}, `Benchmark · ${r.symbol}`),
      h("p", { class: "hint muted" }, "Vincula ao ativo o índice de referência (ex.: IBOV para ações da B3). Em branco desvincula. Vale para todas as séries do ativo."),
      h("div", { class: "toolbar" }, input, h("button", { class: "primary", onclick: save }, "Salvar"), h("button", { onclick: () => clear(detail) }, "Cancelar"))));
    input.focus();
  }
  async function openBattery() {
    const series = selected();
    if (!series.length || submitting || running) return;
    const ticket = ++reviewTicket;
    const active = () => viewOpen && ticket === reviewTicket;
    reviewing = true;
    clear(resetNote);
    clear(batteryBox, h("p", { role: "status" }, "Carregando robôs para revisão…"));
    let options;
    try { options = await api("/api/backtests/options"); }
    catch (error) { if (active()) clear(batteryBox, errorBox(error)); return; }
    if (!active()) return;
    const boxes = options.robots.filter(r => r.python).map(r => ({ robot: r, el: h("input", { type: "checkbox", "aria-label": r.name }) }));
    let plan = null, generation = 0;
    const decisions = h("div");
    const go = h("button", { class: "primary", onclick: submit }, "Confirmar execução");
    const close = h("button", { onclick: () => { discardReview(); startButton.focus(); } }, "Fechar revisão");
    const status = h("p", { role: "status" });
    const picker = operationalPicker(options.operational, refresh, options.clock);
    const from = h("input", { type: "date", "aria-label": "Data inicial da bateria" });
    const to = h("input", { type: "date", "aria-label": "Data final da bateria" });
    const dates = periods(from, to, "Período da bateria", refresh, { multiple: true, clock:options.clock });
    const periodsBySeries = new Set(series.map(r => JSON.stringify(seriesPeriod(r) || null)));
    if (periodsBySeries.size === 1) dates.restore(seriesPeriod(series[0]));
    const strict = h("input", { type: "checkbox", onchange: refresh });
    const vwap = h("select", { "aria-label": "Volume do VWAP na bateria", onchange: refresh },
      [["auto", "Automático · comprovar ambos"], ["ticks", "Ticks"], ["real", "Real"], ["both", "Separar real e ticks"]]
        .map(([value, label]) => h("option", { value }, label)));
    const selectedRobots = () => boxes.filter(b => b.el.checked && b.robot.python).map(b => b.robot);
    function refresh() {
      ++generation;
      plan = null;
      clear(decisions);
      go.textContent = "Conferir elegibilidade";
      const robots = selectedRobots();
      dates.sync(options.coverage.filter(row => series.some(s => row.symbol === s.symbol &&
        (robots.length ? robots.some(r => (r.source_timeframe || s.timeframe_name) === row.timeframe) :
          s.timeframe_name === row.timeframe))));
      const n = robots.length * series.length;
      const sources = [...new Set(robots.map(r => r.source_timeframe).filter(Boolean))];
      status.textContent = n ? `${robots.map(r => r.name).join(", ")} · ${series.length} série(s) · ${n} teste(s) na base local.`
        + (sources.length ? ` Confira a disponibilidade da fonte ${sources.join(", ")} para os robôs de múltiplos tempos.` : "")
        : "Escolha ao menos um robô Python para continuar.";
      go.disabled = !n || submitting || series.some(r => !r.rows);
    }
    boxes.forEach(b => b.el.addEventListener("change", refresh));
    refresh();
    const panel = h("section", { class: "card section", tabindex: "-1", "aria-label": "Bateria de backtests" },
      h("h2", {}, "Revisão do lote · Backtests locais"),
      seriesReview(series, base.time_basis),
      periodsBySeries.size > 1 && h("p", { class: "hint warn" }, "As séries têm recortes diferentes. Escolha o período desta bateria antes de conferir a elegibilidade."),
      h("p", { class: "hint" }, "Escolha as datas e confira a série de origem de cada método. Os limites de CPU e memória vêm de ROBOTS. MQL5 exige o Strategy Tester. Um teste isolado não aprova a estratégia."),
      h("div", { class: "toolbar wrap" },
        h("button", { onclick: () => { if (!submitting) { boxes.forEach(b => { b.el.checked = true; }); refresh(); } } }, "Selecionar todos os robôs"),
        boxes.map(b => h("label", { class: "check" }, b.el, b.robot.name))),
      h("div", { class: "toolbar wrap" }, dates.controls, h("label", { class: "chip" }, "De", from),
        h("label", { class: "chip" }, "Até", to), dates.hint),
      picker.panel, h("div", { class: "toolbar wrap" }, h("label", { class: "chip" }, "VWAP", vwap),
        h("label", { class: "chip" }, strict, " Exigir evidência financeira completa")),
      status, decisions, h("div", { class: "toolbar" }, go, close));
    clear(batteryBox, panel);
    revealReview(panel);
    async function submit() {
      if (!active() || submitting || go.disabled) return;
      let methods;
      try { methods = picker.body(); } catch (e) { clear(decisions, errorBox(e)); return; }
      const body = { ...methods, ...dates.body(), strict: strict.checked, vwap: vwap.value, series: series.map(r => r.key), robots: selectedRobots().map(r => r.key),
        coverage: series.map(({ key, symbol, timeframe, rows, start, end }) => ({ key, symbol, timeframe, rows, start, end })) };
      if (!plan) {
        const revision = ++generation;
        go.disabled = true;
        clear(decisions, "Conferindo contratos e períodos…");
        try {
          const response = await api("/api/data/battery-review", { method: "POST", body });
          if (!active() || generation !== revision) return;
          plan = response;
          clear(decisions, ...batchReview(response, null, null, null, contracts));
          go.disabled = !plan.eligible;
          go.textContent = "Confirmar execução";
        } catch (e) {
          if (!active() || generation !== revision) return;
          clear(decisions, errorBox(e));
          go.disabled = false;
        }
        return;
      }
      body.review_id = plan.review_id;
      submitting = go.disabled = close.disabled = startButton.disabled = true;
      boxes.forEach(b => { b.el.disabled = true; });
      status.textContent = "Confirmando o lote revisado…";
      try {
        const job = await api("/api/data/battery", { method: "POST", body });
        if (!active()) return;
        running = true;
        discardReview();
        follow(job.job_id, series);
      } catch (error) {
        if (!active()) return;
        discardReview();
        clear(resetNote, errorBox(error));
        startButton.disabled = !selected().length;
        revealReview(startButton.disabled ? filter : startButton);
      } finally {
        submitting = false;
        if (viewOpen) counts();
      }
    }
  }
  let polling = null;
  let incrementalTimer;
  let extractionRead = 0;
  let extractionJob = null;
  let cancellationInFlight = false;
  let viewOpen = true;

  function extractionSeries() {
    return { symbol: extractionSymbol.value.trim(), timeframe_name: extractionTimeframe.value };
  }

  function addExtractionSymbol(value = "") {
    const input = h("input", { type: "text", "aria-label": "Símbolo adicional para extração", value, maxlength: 64,
      list: seriesNames.id, required: true });
    input.addEventListener("input", syncSeriesActions);
    const row = h("div", {}, h("label", {}, "Símbolo ", input),
      h("button", { type: "button", "aria-label": "Remover ativo adicional", onclick: () => {
        row.remove();
        syncSeriesActions();
        extractionSymbol.focus();
      } }, "Remover"));
    extraSymbols.append(row);
    syncSeriesActions();
    return input;
  }

  function syncSeriesActions() {
    const { symbol, timeframe_name } = extractionSeries();
    const saved = items.some((row) => row.symbol === symbol && row.timeframe_name === timeframe_name && row.rows > 0);
    seriesChart.disabled = seriesStudy.disabled = !saved || extraSymbols.childElementCount > 0;
    showRange();
  }
  extractionSymbol.addEventListener("input", syncSeriesActions);
  extractionTimeframe.addEventListener("change", syncSeriesActions);

  function showRange() {
    const ticks = extractionMode.value === "ticks";
    const custom = ticks || extractionMode.value === "history";
    const many = extraSymbols.childElementCount > 0;
    addSymbol.hidden = addSymbol.disabled = ticks;
    extractionMode.querySelector('option[value="ticks"]').disabled = many;
    collectionTitle.textContent = ticks ? "Histórico de ticks do MT5" : "Histórico de barras do MT5";
    collectionHint.textContent = ticks ?
      "Os horários ao lado das datas mostram a cobertura de barras usada como referência. O pedido de ticks abrange dias inteiros no relógio do servidor, até o último minuto fechado. " :
      forBars + (many ? "Para coletar ticks, mantenha só um ativo. " : "");
    const { symbol, timeframe_name } = extractionSeries();
    const selected = [symbol, ...[...extraSymbols.querySelectorAll("input")].map(v=>v.value.trim())];
    const sources = items.filter(r => selected.includes(r.symbol));
    const reference = sources.filter(r => r.timeframe_name === timeframe_name);
    datesForExtraction.sync(reference.length ? reference : sources);
    if (!reference.length && sources.length && datesForExtraction.select.value !== "custom")
      datesForExtraction.hint.textContent += " · referência em outros tempos do ativo";
    resetTickApproval();
    agreeTicks.required = ticks;
    tickInstructions.hidden = !ticks;
    rangeControls.hidden = !custom;
    rangeStart.required = rangeEnd.required = custom;
    const incrementalLabel = extraSymbols.childElementCount ? "Atualizar ativos" : "Atualizar série";
    incrementalButton.textContent = ticks ? "Coletar ticks" : custom ? "Extrair período" : incrementalLabel;
  }

  function showIncremental(job, refresh) {
    if (!viewOpen) return;
    clearTimeout(incrementalTimer);
    extractionJob = job;
    const running = job?.state === "executando";
    incrementalButton.disabled = running;
    cancelExtractionButton.disabled = !running || job.cancel_requested || cancellationInFlight;
    clear(perSeriesResults);
    if (!job) { incrementalStatus.textContent = ""; return; }
    const symbols = job.request.symbols;
    const period = job.request.period;
    const scope = period ? ` · ${fmt.isoDate(period.start)} a ${fmt.isoDate(period.end)}` : "";
    const selection = symbols ? `${symbols.length} ativos` : job.request.symbol;
    const series = `${selection} ${job.request.timeframe}${scope}`;
    if (running) {
      const progress = symbols ? ` · ${job.current} de ${job.total} processados` : "";
      incrementalStatus.textContent = `${job.stage} · ${series} · ${job.source.server}${progress}`;
      incrementalTimer = setTimeout(() => readIncremental(true), 650);
      return;
    }
    const label = job.mode === "history" ? "Extração" : job.mode === "initial" ? "Primeira carga" : "Atualização";
    const state = job.state === "concluido" ? "concluída" : job.state === "cancelado" ? "cancelada" : "com falha";
    const outcome = `${label} ${state}`;
    if (job.request.timeframe === "TICKS") {
      const r = job.result;
      const text = r ? " · "+fmt.int(r.rows_added)+" novos · "+fmt.int(r.verified)+" ticks conferidos · "+
        r.reused+" blocos reaproveitados · "+r.empty+" sem ticks · limite exclusivo "+fmt.dateTime(r.through_exclusive) : "";
      incrementalStatus.textContent = outcome+" · "+series+" · "+job.source.server+text+
        (job.error ? " · "+job.error.message : "")+" · Blocos salvos podem ser retomados. Confira a cobertura antes do Tester.";
      if (refresh) load(true, false);
      return;
    }
    if (symbols) {
      const outcomes = { concluido: "Concluída", erro: "Falhou", cancelado: "Cancelada", nao_iniciada: "Não iniciada" };
      incrementalStatus.textContent = `${outcome} · ${series} · ${job.source.server}${job.error ? ` · ${job.error.message}` : ""}`;
      clear(perSeriesResults, table([
        { label: "Ativo", value: (row) => row.symbol },
        { label: "Estado", value: (row) => outcomes[row.state] },
        { label: "Barras novas", value: (row) => fmt.int(row.result?.rows_added), num: true },
        { label: "Barras na base", value: (row) => fmt.int(row.result?.rows), num: true },
        { label: "Limite da leitura no servidor", value: (row) => fmt.dateTime(row.result?.period_through ?? row.result?.closed_through) },
        { label: "Detalhes", value: (row) => row.error?.message ?? (row.result?.period_has_bars === false ? "Período sem barras" : "") },
      ], job.result.series));
      if (refresh) load(true, false);
      return;
    }
    const result = job.result;
    const written = result ? ` · ${fmt.int(result.rows_added)} ${result.rows_added === 1 ? "nova" : "novas"} · ${fmt.int(result.rows)} na base` : "";
    const last = result?.last ? ` · última ${result.last.replace("T", " ")} (hora do servidor)` : "";
    const through = result?.period_through ? ` · intervalo até ${fmt.dateTime(result.period_through)}` : "";
    const emptyPeriod = job.state === "concluido" && result?.period_has_bars === false ? " · sem barras na base para o período" : "";
    incrementalStatus.textContent = `${outcome} · ${series} · ${job.source.server}${written}${last}${through}${emptyPeriod}${job.error ? ` · ${job.error.message}` : ""}`;
    if (refresh && result) load(true, false);
  }
  async function readIncremental(refresh) {
    const read = ++extractionRead;
    try {
      const { job, timeframes } = await api("/api/data/incremental");
      if (!viewOpen || read !== extractionRead) return;
      if (!extractionTimeframe.options.length) {
        clear(extractionTimeframe, timeframes.map((tf) => h("option", { value: tf.name }, `${tf.name} · ${tf.label}`)));
        if (requestedAction === "coleta" && job?.state !== "executando" && incoming.get("symbol") && incoming.get("tf")) {
          prepareExtraction({ symbol: incoming.get("symbol"), timeframe_name: incoming.get("tf") }, queryPeriod(incoming));
        } else if (forTicks && job?.state !== "executando") {
          extractionSymbol.value = params().get("symbol") || extractionSymbol.value;
          if (timeframes.some(t=>t.name === params().get("tf"))) extractionTimeframe.value = params().get("tf");
          extractionMode.value = "ticks";
          revealReview(extractionSymbol);
        } else if(requestedSeries?.symbol&&timeframes.some(t=>t.name===requestedSeries.tf)&&job?.state!=="executando"){
          extractionSymbol.value=requestedSeries.symbol;extractionTimeframe.value=requestedSeries.tf;
        } else if (job?.request) {
          const [first, ...rest] = job.request.symbols ?? [job.request.symbol];
          extractionSymbol.value = first;
          clear(extraSymbols);
          rest.forEach(addExtractionSymbol);
          const ticks = job.request.timeframe === "TICKS";
          if (!ticks) extractionTimeframe.value = job.request.timeframe;
          if (job.request.period) {
            extractionMode.value = ticks ? "ticks" : "history";
            datesForExtraction.select.value = "custom";
            rangeStart.value = job.request.period.start;
            rangeEnd.value = job.request.period.end;
            showRange();
          }
        }
        syncSeriesActions();
      }
      showIncremental(job, refresh);
    } catch (error) {
      if (!viewOpen || read !== extractionRead) return;
      incrementalStatus.textContent = error.message;
      const running = extractionJob?.state === "executando";
      incrementalButton.disabled = running || !extractionTimeframe.options.length;
      cancelExtractionButton.disabled = !running || extractionJob.cancel_requested || cancellationInFlight;
      if (running) incrementalTimer = setTimeout(() => readIncremental(refresh), 1500);
    }
  }
  async function cancelExtraction() {
    if (cancelExtractionButton.disabled || extractionJob?.state !== "executando") return;
    const id = extractionJob.job_id;
    ++extractionRead;
    clearTimeout(incrementalTimer);
    cancellationInFlight = true;
    cancelExtractionButton.disabled = true;
    incrementalStatus.textContent = "Solicitando cancelamento…";
    try {
      await api(`/api/activity/jobs/extracao/${encodeURIComponent(id)}`, { method: "DELETE" });
    } catch (error) {
      if (viewOpen) toast(error.message, "bad");
    } finally {
      cancellationInFlight = false;
      if (viewOpen) readIncremental(true);
    }
  }
  async function startIncremental(event) {
    event.preventDefault();
    const { symbol, timeframe_name } = extractionSeries();
    if (!symbol || !timeframe_name || incrementalButton.disabled) return;
    ++extractionRead;
    clearTimeout(incrementalTimer);
    incrementalButton.disabled = true;
    incrementalStatus.textContent = "Conferindo a conexão e a série gravada…";
    try {
      const additional = [...extraSymbols.querySelectorAll("input")].map((input) => input.value.trim());
      const payload = additional.length ? { symbols: [symbol, ...additional], timeframe: timeframe_name }
        : { symbol, timeframe: timeframe_name };
      if (extractionMode.value !== "update") payload.period = { start: rangeStart.value, end: rangeEnd.value };
      if (extractionMode.value === "ticks") {
        if (additional.length || !agreeTicks.checked) throw new Error("Escolha um único ativo e confirme a coleta de ticks.");
        payload.timeframe = "TICKS";
        payload.acknowledge = true;
        resetTickApproval();
      }
      showIncremental(await api("/api/data/incremental", { method: "POST", body: payload }), true);
    } catch (error) {
      if (!viewOpen) return;
      toast(error.message, "bad");
      await readIncremental(true);
      if (viewOpen && extractionJob?.state !== "executando") incrementalStatus.textContent = error.message;
    }
  }
  const batteryPath = "/api/data/battery";
  let batteryTicket = 0;
  async function restoreBattery() {
    const ticket = ++batteryTicket;
    try {
      const {latest} = await api(batteryPath+"?limit=50");
      if (viewOpen && ticket === batteryTicket && !submitting && latest) follow(latest.job_id, [], latest);
    } catch (error) {
      if (viewOpen && ticket === batteryTicket)
        clear(runningBox, errorBox(error), h("button", {onclick: restoreBattery}, "Consultar última bateria"));
    }
  }
  function follow(id, series, latest = null) {
    const ticket = ++batteryTicket;
    const current = () => viewOpen && ticket === batteryTicket;
    const bar = h("progress", { max: "1", value: "0", "aria-label": "Andamento da bateria" });
    const stage = h("p", { class: "hint", role: "status" });
    const lines = h("ul", { class: "log-lines" });
    const out = h("div");
    const warning = h("div", { role: "status" });
    const cancel = h("button", { onclick: async () => {
      cancel.disabled = true;
      stage.textContent = "Cancelando a bateria. Confira a gravação da linha atual.";
      try { await api(batteryPath+"/"+id, { method:"DELETE" }); }
      catch (error) { if (current()) { cancel.disabled = false; clear(warning, errorBox(error)); } }
    } }, "Cancelar bateria");
    clear(runningBox, h("section", { class: "card section", "aria-label": "Andamento do lote", tabindex: "-1" },
      h("h2", {}, "Bateria de backtests da Minha base", h("span", { class: "right" }, cancel)),
      series.length > 0 && h("p", {}, series.map(seriesName).join(" · ")), bar, stage, lines, out, warning));
    if (!latest) revealReview(runningBox.firstChild);
    async function tick(first = null) {
      let job;
      try { job = first || await api(batteryPath+"/"+id+"?limit=50"); }
      catch (error) {
        if (current()) clear(warning, errorBox(error), h("button", { onclick: () => tick() }, "Consultar bateria novamente"));
        return;
      }
      if (!current()) return;
      clear(warning);
      const active = job.state === "na_fila" || job.state === "executando";
      bar.max = String(job.total || 1);
      bar.value = String(job.current || 0);
      stage.classList.toggle("warn", ["erro", "parcial", "interrompido", "cancelado"].includes(job.state));
      stage.textContent = `${STATE[job.state] || job.state} · ${job.current}/${job.total} · lote ${job.batch_id.slice(0, 12)}` +
        (active ? " · " + job.stage : "") +
        (job.error?.message && job.error.message !== job.result?.reason ? " · " + job.error.message : "");
      if (job.excluded) stage.textContent += " · " + job.excluded + " fora da fila de " + job.requested + " pedidos.";
      if (active) {
        if (!running) { running = true; counts(); }
        clear(lines, job.lines.slice(-8).map(l => h("li", {}, l)));
        polling = setTimeout(() => tick(), 700);
        return;
      }
      polling = null;
      if (running) { running = false; counts(); }
      cancel.remove();
      const result = job.result;
      if (result) clear(out, totals(result), retryJob(job, async (payload, submit) => {
        if (!current() || submitting || running) return;
        submitting = submit.disabled = true;
        startButton.disabled = true;
        clear(warning);
        try {
          const resumed = await api(batteryPath+"/"+job.batch_id+"/resume", {method:"POST", body:payload});
          if (!current()) return;
          running = true;
          discardReview();
          follow(resumed.job_id, []);
        } catch (error) {
          if (current()) clear(warning, errorBox(error), h("button", {onclick:restoreBattery}, "Reler a bateria"));
        } finally {
          submitting = false;
          if (viewOpen) startButton.disabled = running || !selected().length;
        }
      }), excludedSummary(result), timingView(result.resources?.timing),
      batchPage([{ label: "Robô", value: x => [x.robot, x.variant].filter(Boolean).join(" · ") },
        { label:"Ativo", value:x=>x.symbol }, { label:"TF", value:x=>x.timeframe },
        { label:"Operações", num:true, value:x=>x.run ? fmt.int(x.run.metrics.trades) : "—" },
        { label:"Lucro líquido", num:true, value:x=>x.run ? fmt.signed(x.run.metrics.net_profit) : "—",
          cls:x=>x.run && !x.financial_status?.limited ? fmt.signClass(x.run.metrics.net_profit) : "" },
        { label:"Retorno", num:true, value:x=>x.run ? fmt.pct(x.run.metrics.return_pct) : "—",
          cls:x=>x.run && !x.financial_status?.limited ? fmt.signClass(x.run.metrics.return_pct) : "" },
        { label:"Fator de lucro", num:true, value:x=>x.run ? fmt.num(x.run.metrics.profit_factor) : "—" },
        { label:"Livro", value:x=>bookButton(x.run) },
        { label:"Situação", wrap:true, value:x=> x.run ?
          outcomeLabel(x) :
          (x.interrupted ? "Pendente · " : "Falha · ") + x.error, cls:x=>x.run ? "" : "warn" }
      ], job, {maxHeight:"320px"}, current, batteryPath),
      h("p", { class: "hint muted" }, "Resultado histórico de cada teste. Um resultado positivo não indica aprovação."));
      if (!first) load(true, false);
    }
    tick(latest);
  }
  // Conservar os recortes da lista somente ao seguir uma ação explícita desta tela.
  function saveList() {
    const state = { filter: filter.value, sort, checked: [...checked], extra: extraColumns.checked, offset: window.scrollY,
      periods: [...chosenPeriods] };
    sessionStorage.setItem("mt5p.dataReturn", JSON.stringify(state));
    history.replaceState({ ...history.state, mt5pDataList: state }, "", location.href);
  }
  function openStudy(r) {
    saveList();
    location.hash = "#/laboratorio?" + seriesQuery(r, seriesPeriod(r));
  }
  // Leva a série ao gráfico de Operar (barras da base), mantendo os estudos já escolhidos lá.
  function openChart(r) {
    saveList();
    const query = seriesQuery(r, seriesPeriod(r));
    query.set("source", "base");
    query.set("retorno", "dados");
    location.hash = "#/operar?" + query;
  }
  async function showQuality(r, linked = false) {
    exporting = null;
    const ticket = ++qualityRequest;
    clear(detail, h("p", { class: "muted" }, "Lendo relatórios de qualidade…"));
    try {
      const q = await api(`/api/data/quality?${new URLSearchParams({ table: r.table, all: "true", details: "true" })}`);
      if (ticket !== qualityRequest || !viewOpen) return;
      const verification=h("div",{role:"status"});
      const verify=h("button",{onclick:async()=>{
        verify.disabled=true;
        clear(verification,"Lendo até 2.000 barras locais, sem gravar…");
        try{
          const info=await api("/api/data/local-quality?"+new URLSearchParams({table:r.table}));
          if(ticket!==qualityRequest||!viewOpen)return;
          clear(verification,h("strong",{},info.structural_ok?"Estrutura OHLC e horários verificados na amostra":"Estrutura incompatível ou sem barras"),
            h("p",{},`${fmt.int(info.checked)} de ${fmt.int(info.rows)} barras · ${fmt.dateTime(info.start)} → ${fmt.dateTime(info.end)} · ${info.sample_complete?"toda a série atual":"amostra parcial das barras mais recentes"}`),
            h("p",{class:"hint"},"Leitura local sem gravação. Não verifica calendário de sessão, autenticidade da origem nem lacunas de pregão."),
            h("ul",{},Object.entries(info.report||{}).filter(([k,v])=>v?.count>0).map(([k,v])=>h("li",{},`${k}: ${v.count}`))));
        }catch(e){if(ticket===qualityRequest&&viewOpen)clear(verification,errorBox(e));}
        finally{verify.disabled=false;}
      }},"Verificar série local");
      const coverageStatus=!r.rows?"Série existente sem barras":!q.blocks.length?`${fmt.int(r.rows)} barras locais · Cobertura ainda não verificada`
        :`${fmt.int(r.rows)} barras locais · ${q.blocks.length} bloco(s) com relatório · ${q.problems} com alertas`;
      const incompatible=q.blocks.some(b=>["invalid_ohlc","nonfinite_ohlc","invalid_time","unordered_time","duplicate_time"].some(k=>b.report?.[k]?.count));
      const gapReports=q.blocks.filter(b=>Number.isInteger(b.report?.gaps?.count));
      const gaps=gapReports.reduce((n,b)=>n+b.report.gaps.count,0);
      const blockQuality=q.blocks.length?
        (incompatible?"Há bloco incompatível com análise de preços. ":"")+
        (gapReports.length?`${gaps} lacuna(s) registradas em ${gapReports.length} bloco(s). `:"Lacunas não verificadas nos laudos disponíveis. ")+
        "A cobertura total da série não está demonstrada apenas por esses blocos.":null;
      const times=[Date.parse(r.start),Date.parse(r.end)];
      const markers=q.blocks.slice(0,120).flatMap(b=>{
        const at=Date.parse(b.block_start);
        if(!Number.isFinite(at)||!times.every(Number.isFinite)||times[1]<=times[0])return [];
        const position=Math.min(100,Math.max(0,(at-times[0])/(times[1]-times[0])*100));
        return h("span",{class:"quality-mark "+(b.problems?"warn":""),style:`left:${position}%`,title:`${b.block_start.slice(0,10)} · ${b.problems?"alerta":"relatório sem alerta"}`});
      });
      clear(detail, h("section", { class: "card section", "aria-label": "Qualidade" }, h("h2", {}, `Qualidade · ${seriesName(r)}`, h("span", { class: "right" }, "mt5x quality")),
        h("div",{class:"notice"},h("strong",{},coverageStatus),h("p",{},coverageText(r)),
          h("p",{class:"hint"},r.fresh===false?"Série desatualizada segundo a referência de frequência; isso não prova ausência de dados.":"Atualidade e validade do laudo são avaliações distintas."),
          blockQuality&&h("p",{class:"hint"},blockQuality),
          h("div",{class:"quality-strip",role:"img","aria-label":"Intervalo da série local e início dos blocos com laudo"},markers),
          h("p",{class:"hint"},q.blocks.length?"Marcadores: início dos blocos com relatório. A faixa não certifica todos os intervalos entre eles.":"Nenhum bloco de aquisição atestado. A ausência de laudo não implica ausência de barras.")),
        h("div",{class:"toolbar"},verify,h("button",{onclick:()=>prepareExtraction(r)},"Preparar atualização se necessária")),verification,
        linked && h("p", { class: "hint" }, "Confira os preços na exportação e o passo informado pela fonte. O relatório de blocos não valida a precisão para SIM."),
        linked && h("div", { class: "toolbar" },
          h("button", { onclick: () => prepareExtraction(r) }, "Preparar atualização"),
          h("button", { onclick: () => showExport(r) }, "Examinar exportação"),
          h("button", { onclick: () => openChart(r) }, "Voltar ao gráfico")),
        q.blocks.length ? table([
          { label: "Bloco", value: (b) => b.block_start.slice(0, 10) }, { label: "", value: (b) => (b.problems ? "!" : "✅"), cls: (b) => (b.problems ? "bad" : "") },
          { label: "Resumo", wrap: true, value: (b) => b.summary },
          { label: "Exemplos", wrap: true, value: (b) => Object.entries(b.examples)
            .map(([k, v]) => `${({ duplicate_bar_times: "horários duplicados na origem", gaps: "lacunas" })[k] || k}: ${v.slice(0, 3).join(", ")}`).join(" · ") || "—" },
        ], q.blocks, { maxHeight: "360px" }) : null,
        q.blocks.length?h("p",{class:"hint muted"},q.lines[q.lines.length-1].trim()):h("p",{class:"hint"},"Use Verificar série local para inspecionar a estrutura sem coletar. Nova extração só é necessária se faltar período, atualização ou evidência de origem."),
        q.blocks.length ? h("p", { class: "hint muted" },
          "As lacunas são medidas dentro de cada bloco, na janela de sessão usada na coleta. A cobertura total depende do calendário e da origem.") : null));
    } catch (error) {
      if (ticket !== qualityRequest || !viewOpen) return;
      clear(detail, errorBox(error), h("button", { onclick: () => showQuality(r, true) }, "Reler qualidade"),
        h("button", { onclick: () => openChart(r) }, "Voltar ao gráfico"));
    }
    if (linked) reveal(detail.firstElementChild, "start");
  }
  function showExport(r) {
    qualityRequest++;
    const chosenFormat = exporting === r.key && exportingFormat?.value;
    exporting = r.key;
    const format = h("select", { "aria-label": "Formato" }, FORMATS.map(([v, l]) => h("option", { value: v }, l)));
    if (chosenFormat) format.value = chosenFormat;
    exportingFormat = format;
    const start = h("input", { type: "date", "aria-label": "De" }), end = h("input", { type: "date", "aria-label": "Até" });
    const link = h("a", { class: "btn primary", download: "" }, "Baixar");
    const dates = periods(start, end, "Período da exportação", () => update());
    dates.restore(seriesPeriod(r));
    dates.sync([r]);
    const update = () => {
      const p = { table: r.table, format: format.value };
      const period = dates.body();
      if (period.period_mode === "custom") chosenPeriods.set(r.key, period);
      else chosenPeriods.delete(r.key);
      if (period.date_from) p.start = period.date_from;
      if (period.date_to) p.end = period.date_to;
      link.href = "/api/data/export?" + new URLSearchParams(p);
    };
    [format, start, end].forEach((el) => el.addEventListener("change", update)); update();
    clear(detail, h("section", { class: "card section", "aria-label": "Exportar série" }, h("h2", {}, `Exportar · ${seriesName(r)}`, h("span", { class: "right" }, "mt5x export")),
      h("div", { class: "toolbar wrap" }, dates.controls, h("label", { class: "chip" }, "Formato", format), h("label", { class: "chip" }, "De", start), h("label", { class: "chip" }, "Até", end), link),
      dates.hint,
      h("div", { class: "toolbar wrap" }, h("button", { onclick: () => openChart(r) }, "Gráfico no período"),
        h("button", { onclick: () => openStudy(r) }, "Estudar no período"),
        h("button", { onclick: () => { saveList(); location.hash = "#/backtests?" + seriesQuery(r, dates.body()); } }, "Backtest no período"),
        r.timeframe_name && h("button", { onclick: () => sendToResample(r, dates.body()) }, "Usar como origem da montagem"),
        h("button", { onclick: () => sendToMulti(r, dates.body()) }, "Iniciar exportação múltipla com esta série")),
      h("p", { class: "hint muted" }, "Base completa inclui a primeira e a última barra. O período personalizado inclui o dia final no relógio da base. Parquet e DuckDB usam os pacotes opcionais já instalados.")));
  }
  function renderResample() {
    const symbols = [...new Set(items.map((r) => r.symbol))].sort();
    const chosen = h("select", { multiple: true, size: String(Math.min(6, Math.max(2, symbols.length))), "aria-label": "Ativos do resample", style: "min-width:160px" }, symbols.map((s) => h("option", { value: s }, s)));
    const tfs = [...new Set(items.filter((r) => r.timeframe_name).map((r) => r.timeframe_name))];
    const all = ["M1", "M2", "M3", "M4", "M5", "M6", "M10", "M12", "M15", "M20", "M30", "H1", "H2", "H3", "H4", "H6", "H8", "H12", "D1"];
    const base = h("select", { "aria-label": "Timeframe de origem" }, (tfs.length ? tfs : all).map((t) => h("option", { value: t }, t)));
    const targets = h("div", { class: "toolbar", role: "group", "aria-label": "Timeframes a montar" }, all.map((t) => h("label", { class: "chip" }, h("input", { type: "checkbox", value: t }), ` ${t}`)));
    const start = h("input", { type: "date", "aria-label": "Resample de" }), end = h("input", { type: "date", "aria-label": "Resample até" });
    const dates = periods(start, end, "Período para montar barras", () => {});
    const sync = () => {
      const selected = new Set([...chosen.selectedOptions].map(o => o.value));
      dates.sync(items.filter(r => r.timeframe_name === base.value && (!selected.size || selected.has(r.symbol))));
      if (!selected.size && dates.select.value !== "custom" && start.value)
        dates.hint.textContent += " · cobertura da origem até escolher os ativos";
    };
    chosen.addEventListener("change", sync);
    base.addEventListener("change", sync);
    const previous = resampleState?.();
    if (previous) {
      base.value = previous.source;
      for (const option of chosen.options) option.selected = previous.symbols.has(option.value);
      for (const input of targets.querySelectorAll("input")) input.checked = previous.targets.has(input.value);
      dates.restore(previous.period);
    } else if (requestedAction === "reamostrar") {
      chosen.value = incoming.get("symbol");
      base.value = incoming.get("fonte");
      for (const input of targets.querySelectorAll("input")) input.checked = input.value === incoming.get("tf");
      dates.restore(queryPeriod(incoming));
      requestAnimationFrame(() => reveal(chosen, "start"));
    }
    sync();
    resampleState = () => ({
      source: base.value, period: dates.body(), symbols: new Set([...chosen.selectedOptions].map(o => o.value)),
      targets: new Set([...targets.querySelectorAll("input:checked")].map(input => input.value))
    });
    sendToResample = (row, period) => {
      if (mounting) { revealReview(resampleResult); return; }
      base.value = row.timeframe_name;
      chosen.value = row.symbol;
      for (const input of targets.querySelectorAll("input")) input.checked = false;
      dates.restore(period);
      sync();
      revealReview(chosen);
    };
    const out = resampleResult;
    async function run(button) {
      const period = dates.body();
      const body = { symbols: [...chosen.selectedOptions].map((o) => o.value), base: base.value, complete_only: true, targets: [...targets.querySelectorAll("input:checked")].map((i) => i.value), start: period.date_from, end: period.date_to };
      mounting = button.disabled = true; clear(out, h("p", { class: "hint muted" }, "Montando…"));
      try {
        const r = await api("/api/data/resample", { method: "POST", body });
        clear(out, table([{ label: "Ativo", value: (x) => x.symbol }, { label: "TF", value: (x) => x.timeframe }, { label: "Barras", num: true, value: (x) => fmt.int(x.bars) },
          { label: "De", value: (x) => `${fmt.int(x.source_bars)} barras ${body.base}` }, { label: "Período", value: (x) => `${x.data_start.slice(0, 16)} a ${x.data_end.slice(0, 16)}` }], r.resampled, { empty: "Nada montado." }),
          r.failed.length ? h("ul", { class: "notice" }, r.failed.map((f) => h("li", {}, `${f.symbol}: ${f.error}`))) : null);
        load(true, false);          // relê o inventário sem apagar este resultado
      } catch (error) { clear(out, errorBox(error)); }
      finally { mounting = button.disabled = false; }
    }
    const go = h("button", { class: "primary", onclick: () => run(go) }, "Montar");
    clear(resampleBox, h("div", { class: "toolbar wrap" }, h("label", { class: "chip" }, "Ativos", chosen), h("label", { class: "chip" }, "Origem", base), dates.controls, h("label", { class: "chip" }, "De", start), h("label", { class: "chip" }, "Até", end), go), dates.hint, h("p", { class: "hint" }, "Somente blocos completos. Séries de outra origem são preservadas."), targets, out);
  }
  function renderMulti() {
    const tables = h("select", { multiple: true, size: String(Math.min(8, Math.max(3, items.length))), "aria-label": "Tabelas a exportar", style: "min-width:320px" },
      items.map((r) => h("option", { value: r.table }, `${r.symbol} · ${r.timeframe} (${r.table})`)));
    const format = h("select", { "aria-label": "Formato da exportação múltipla" }, MULTI.map(([v, l]) => h("option", { value: v }, l)));
    const start = h("input", { type: "date", "aria-label": "Exportação de" }), end = h("input", { type: "date", "aria-label": "Exportação até" });
    const link = h("a", { class: "btn primary", download: "", "aria-disabled": "true" }, "Baixar");
    const dates = periods(start, end, "Período da exportação múltipla", () => update());
    const update = () => {
      const marked = new Set([...tables.selectedOptions].map(o => o.value));
      dates.sync(marked.size ? items.filter(r => marked.has(r.table)) : items);
      if (!marked.size && dates.select.value !== "custom" && start.value)
        dates.hint.textContent += " · cobertura da base até escolher as tabelas";
      const q = new URLSearchParams(); [...tables.selectedOptions].forEach((o) => q.append("table", o.value)); q.set("format", format.value);
      const selected = dates.body();
      if (selected.date_from) q.set("start", selected.date_from); if (selected.date_to) q.set("end", selected.date_to);
      link.href = tables.selectedOptions.length ? `/api/data/export-many?${q}` : "#"; link.setAttribute("aria-disabled", String(!tables.selectedOptions.length));
    };
    const previous = multiState?.();
    if (previous) {
      for (const option of tables.options) option.selected = previous.tables.has(option.value);
      dates.restore(previous.period);
      format.value = previous.format;
    }
    multiState = () => ({ period: dates.body(), format: format.value,
      tables: new Set([...tables.selectedOptions].map(o => o.value)) });
    sendToMulti = (row, period) => {
      tables.value = row.table;
      dates.restore(period);
      update();
      revealReview(tables);
    };
    [tables, format, start, end].forEach((el) => el.addEventListener("change", update)); update();
    clear(multiBox, h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Tabelas", tables), h("label", { class: "chip" }, "Formato", format), h("label", { class: "chip" }, "De", start), h("label", { class: "chip" }, "Até", end), link),
      dates.controls, dates.hint, h("p", { class: "hint muted" }, "Ctrl/Shift para escolher várias. No modo personalizado as datas valem para todas."));
  }
  const draw = () => {
    if (!base) return;
    const rows = visible();
    const cols = [["Seleção", "Seleção"], ["★", "★"], ["Ativo / TF", "Ativo"], ["Cobertura", "Detalhes na Base"],
      ["Status da Base", "Status da Base"], ["Ações", null]];
    if (extraColumns.checked) cols.push(["Volume", "Volume"], ["Retorno observado", "Robô Lucrativo"], ["Benchmark", "Benchmark"]);
    const s = base.summary;
    clear(body, h("div", { class: "inventory-summary" },
      h("span", {}, `${s.symbols} ativo(s) · ${s.series} série(s) · ${fmt.int(s.bars)} barras${rows.length !== items.length ? ` · ${rows.length} visível(is) no filtro` : ""} · ${base.time_basis === "utc" ? "UTC" : "hora do servidor"}`),
      h("details", {}, h("summary", {}, "Como ler a cobertura"), h("p", { class: "hint" }, LEGEND,
        " Lacunas são as registradas por bloco. Sem relatório, a integridade é desconhecida."))),
      h("div", { class: "table-wrap", tabindex: "0", role: "region", "aria-label": "Séries gravadas" },
        h("table", {}, h("thead", {}, h("tr", {}, cols.map(([label, key]) => header(label, SORTABLE.has(key) ? key : null)))),
          h("tbody", {}, rows.length ? rows.map(rowOf) : h("tr", {}, h("td", { class: "empty", colspan: cols.length },
            items.length ? ["Sem correspondências. ", h("button", { onclick: () => { filter.value = ""; draw(); filter.focus(); } }, "Limpar filtro")]
              : "Nenhuma série na base. Configure o terminal para coletar o histórico abaixo."))))));
    counts();
  };
  filter.addEventListener("input", draw);
  let inventoryRevision = 0;
  function load(fresh, tools = true) {
    const mine = ++inventoryRevision;
    if (!base) clear(body, h("p", { class: "muted" }, "Carregando a base…"));
    const q = new URLSearchParams();
    if (fresh) q.set("fresh", "true");
    if (sort.column) { q.set("sort", sort.column); if (sort.reverse) q.set("reverse", "true"); }
    if (sort.column === "Seleção") q.set("selected", [...checked].join(","));
    api(`/api/data/base?${q}`).then((data) => {
      if (!viewOpen || mine !== inventoryRevision) return;
      base = data;
      items = data.rows.map((r) => ({ ...r, table: r.key }));
      if (returning || exportRequested) {
        const row = items.find(r => r.symbol === incoming.get("symbol") && r.timeframe_name === incoming.get("tf"));
        if (row) {
          const selection = queryPeriod(incoming);
          if (selection.date_from || selection.date_to) chosenPeriods.set(row.key, { period_mode: "custom", ...selection });
          else chosenPeriods.delete(row.key);
          if (exportRequested) exporting = row.key;
        } else if (incoming.has("symbol")) {
          clear(detail, h("p", { class:"notice" }, "A fonte solicitada não está disponível. Atualize o inventário antes de continuar."));
        }
        returning = false;
      }
      clear(seriesNames, [...new Set(items.map((r) => r.symbol))].map((name) => h("option", { value: name })));
      syncSeriesActions();
      for (const key of [...checked]) if (!items.some((r) => r.key === key)) checked.delete(key);
      if (inspect) {
        const row = items.find(r => r.symbol === inspect.get("symbol") && r.timeframe_name === inspect.get("tf"));
        if(!row&&requestedSeries?.symbol){
          filter.value=requestedSeries.symbol;
          clear(detail,h("section",{class:"notice"},`Série ${requestedSeries.symbol} ${requestedSeries.tf} não encontrada na base. Confira a preparação em Atualização incremental; nenhuma coleta foi iniciada.`));
        }
        inspect = null;
        if (row) { filter.value = row.symbol; showQuality(row, true); }
        else clear(resetNote, "Série ausente na base atual. Confira o símbolo e o período.");
      }
      draw();
      if (!mounting && (tools || fresh || !resampleState)) renderResample();
      renderMulti();
      if (exporting) {
        const row = items.find(r => r.key === exporting);
        if (row) showExport(row);
        else {
          exporting = null;
          clear(detail, h("p", { class:"notice" }, "A série saiu do inventário. Escolha uma fonte disponível."));
        }
      }
      if (exportRequested) {
        exportRequested = false;
        revealReview(detail);
      }
      if (Number.isFinite(restoreOffset)) {
        const offset = restoreOffset; restoreOffset = null;
        requestAnimationFrame(() => { if (viewOpen) window.scrollTo({ top: Math.max(0, offset), behavior: "instant" }); });
      }
    }).catch(e => {
      if (!viewOpen || mine !== inventoryRevision) return;
      base = null;
      items = [];
      syncSeriesActions();
      counts();
      clear(body, errorBox(e));
    });
  }
  counts();
  load(false);
  restoreBattery();
  readIncremental(false);
  return () => {
    viewOpen = false;
    unsubscribe();
    clearTimeout(polling);
    clearTimeout(incrementalTimer);
  };
}
