// Dados (§11.7, MP-PAR-01/03): a "Minha base" do MT5 Extração (volume, robô lucrativo, situação, benchmark, favoritos,
// ordenação e a bateria de backtests das séries marcadas), qualidade por bloco, resample offline e exportação, pelos
// serviços de asset_table, robots.runner e mt5x tables/quality/resample/export. A atualização usa
// o mesmo extrator do MT5 Extração.
import { api, clear, errorBox, fmt, h, soonCard, table, toast, viewHeader } from "../core.js";

const FORMATS = [["csv", "CSV"], ["excel", "Excel (.xlsx)"], ["parquet", "Parquet"], ["duckdb", "DuckDB"]];
const MULTI = [["xlsx", "Excel (uma aba por tabela)"], ["csv", "CSV em .zip (com index.json)"], ["duckdb", "DuckDB"]];

export function render(main) {
  const body = h("div");
  const filter = h("input", { type: "search", placeholder: "Filtrar ativo…", "aria-label": "Filtrar ativo" });
  const detail = h("div");
  const resampleBox = h("div");
  const multiBox = h("div");
  const batteryBox = h("div");
  const seriesNames = h("datalist", { id: "mt5p-extraction-symbols" });
  const extractionSymbol = h("input", { "aria-label": "Símbolo para extração", value: "EURUSD",
    maxlength: 64, list: seriesNames.id, required: true });
  const extraSymbols = h("div");
  const extractionTimeframe = h("select", { "aria-label": "Timeframe para extração", required: true });
  const rangeStart = h("input", { type: "date", "aria-label": "Data inicial no servidor" });
  const rangeEnd = h("input", { type: "date", "aria-label": "Data final no servidor" });
  const rangeControls = h("div", { class: "toolbar extraction-range", hidden: true }, h("label", {}, "Início ", rangeStart),
    h("label", {}, "Fim ", rangeEnd), h("span", { class: "muted" }, "Datas no relógio do servidor"));
  const extractionMode = h("select", { "aria-label": "Modo de extração", onchange: showRange },
    h("option", { value: "update" }, "Atualizar até agora"), h("option", { value: "history" }, "Período definido"));
  const incrementalStatus = h("p", { class: "hint", role: "status" });
  const perSeriesResults = h("div");
  const incrementalButton = h("button", { class: "primary", type: "submit", disabled: true }, "Atualizar série");
  const cancelExtractionButton = h("button", { type: "button", disabled: true, onclick: cancelExtraction }, "Cancelar extração");
  const seriesChart = h("button", { type: "button", disabled: true, onclick: () => openChart(extractionSeries()) }, "Abrir gráfico da série");
  const seriesStudy = h("button", { type: "button", disabled: true, onclick: () => openStudy(extractionSeries()) }, "Estudar série");
  const count = h("span", { class: "muted", role: "status" });
  const startButton = h("button", { class: "primary", onclick: () => openBattery() }, "Iniciar backtest");
  clear(main, viewHeader("Dados", "Séries gravadas, atualização pelo MT5, qualidade dos blocos, resample offline e exportação."),
    h("section", { class: "card section", "aria-label": "Atualização incremental do MT5" },
      h("h2", {}, "Histórico de barras do MT5"),
      h("p", { class: "hint muted" }, "Use o símbolo exato do MT5. A primeira carga usa uma janela conforme o timeframe. Atualizações acrescentam barras fechadas e retomam blocos pendentes. ",
        h("a", { href: "#/configuracoes" }, "Configurações do terminal")),
      h("form", { class: "toolbar", onsubmit: startIncremental },
        h("label", {}, "Símbolo ", extractionSymbol), seriesNames, extraSymbols,
        h("button", { type: "button", onclick: () => addExtractionSymbol().focus() }, "Adicionar ativo"),
        h("label", {}, "Timeframe ", extractionTimeframe), h("label", {}, "Modo ", extractionMode), rangeControls,
        incrementalButton, cancelExtractionButton, seriesChart, seriesStudy),
      incrementalStatus, perSeriesResults),
    h("div", { class: "toolbar" }, filter, h("button", { onclick: () => load(true) }, "Atualizar lista"),
      h("button", { onclick: () => { for (const r of visible()) checked.add(r.key); draw(); } }, "☑ Selecionar todos"),
      h("button", { onclick: () => { checked.clear(); draw(); } }, "☐ Desmarcar todos"), count, h("span", { class: "spacer" }), startButton),
    body, batteryBox, detail,
    h("section", { class: "card section", "aria-label": "Resample" }, h("h2", {}, "Resample offline", h("span", { class: "right" }, "mesmo serviço de mt5x resample")),
      h("p", { class: "hint muted" }, "Monta timeframes maiores a partir do menor já extraído, com as regras do MT5 (spread = o menor do período). As séries montadas aparecem como montadas no inventário. O modo por sessão exige o terminal e segue no MT5 Extração."), resampleBox),
    h("section", { class: "card section", "aria-label": "Exportar múltiplas tabelas" }, h("h2", {}, "Exportar múltiplas tabelas", h("span", { class: "right" }, "mesmo exportador do MT5 Extração")), multiBox),
    h("div", { class: "grid two section" },
      soonCard("Outras extrações", "Ticks, book e fontes públicas (MP-DAT-02).", "F9"),
      soonCard("Backup e restauro", "Backup cifrado, restauro e mesclagem da base local (MP-DAT-03).", "F9")));
  let items = [];
  let base = null;
  let sort = { column: null, reverse: false };
  const checked = new Set();
  const LEGEND = "Volume: média diária dos últimos 30 dias de dados da base (real quando a corretora informa, senão de ticks). Robô Lucrativo: maior retorno entre os robôs cujo backtest mais recente na série deu lucro; lucro em um teste não é aprovação. Status da Base: pela data da última barra gravada; não certifica integridade ou cobertura. Favoritos ficam sempre no topo.";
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
      r.timeframe_name ? h("button", { class: "link", "aria-label": `Abrir ${r.symbol} ${r.timeframe} no gráfico`, onclick: () => openChart(r) }, "Gráfico") : null,
      r.timeframe_name ? h("button", { class: "link", "aria-label": `Estudar ${r.symbol} ${r.timeframe} no Laboratório`, onclick: () => openStudy(r) }, "Estudar") : null,
      h("button", { class: "link", "aria-label": `Qualidade de ${r.table}`, onclick: () => showQuality(r) }, "Qualidade"),
      h("button", { class: "link", "aria-label": `Exportar ${r.table}`, onclick: () => showExport(r) }, "Exportar"),
      r.timeframe_name ? h("button", { class: "link", "aria-label": `Dossiê de ${r.symbol} ${r.timeframe}`, onclick: () => { location.hash = `#/dossie?${new URLSearchParams({ symbol: r.symbol, tf: r.timeframe_name })}`; } }, "Dossiê") : null);
  }
  function rowOf(r) {
    const [star, , volume, profit, status] = r.texts;
    return h("tr", {},
      h("td", {}, h("input", { type: "checkbox", checked: checked.has(r.key), "aria-label": `Marcar ${r.symbol} ${r.timeframe}`, onchange: (e) => { if (e.target.checked) checked.add(r.key); else checked.delete(r.key); counts(); } })),
      h("td", {}, h("button", { class: "star", "aria-pressed": r.favorite ? "true" : "false", "aria-label": `${r.favorite ? "Desfavoritar" : "Favoritar"} ${r.symbol}`, onclick: () => favorite(r) }, star)),
      h("td", {}, r.symbol), h("td", {}, r.timeframe_name || r.timeframe),
      h("td", { class: "num" }, volume), h("td", { class: r.profit > 0 ? "good" : r.profit !== null && r.profit !== undefined ? "muted" : "" }, profit),
      h("td", { class: r.fresh === false ? "warn" : "" }, status),
      h("td", {}, r.benchmark || "—", " ", h("button", { class: "link", "aria-label": `Benchmark de ${r.symbol}`, onclick: () => editBenchmark(r) }, "editar")),
      h("td", { class: "num" }, fmt.int(r.rows)), h("td", {}, r.start ? `${fmt.dateTime(r.start).slice(0, 10)} a ${fmt.dateTime(r.end).slice(0, 10)}` : "—"),
      h("td", {}, actions(r)));
  }
  function counts() {
    const keys = items.filter((r) => checked.has(r.key));
    const symbols = new Set(keys.map((r) => r.symbol)).size;
    count.textContent = `${symbols} ativo(s) selecionado(s)` + (keys.length !== symbols ? ` em ${keys.length} série(s)` : "");
    startButton.textContent = keys.length ? `Iniciar backtest (${keys.length} série${keys.length !== 1 ? "s" : ""})` : "Iniciar backtest";
    startButton.disabled = !keys.length;
  }
  async function favorite(r) {
    try { await api("/api/data/favorites", { method: "POST", body: { symbol: r.symbol, favorite: !r.favorite } }); load(false, false); }
    catch (error) { toast(error.message, "bad"); }
  }
  function editBenchmark(r) {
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
  // Bateria do "Iniciar Backtest" da Minha base: cada robô em cada série marcada, em segundo plano (robots.runner).
  async function openBattery() {
    const series = items.filter((r) => checked.has(r.key));
    if (!series.length) return;
    let options;
    try { options = await api("/api/backtests/options"); } catch (error) { toast(error.message, "bad"); return; }
    const boxes = options.robots.map((r) => ({ robot: r, el: h("input", { type: "checkbox", disabled: !r.python, "aria-label": r.name }) }));
    const go = h("button", { class: "primary", onclick: () => submit() }, "Rodar");
    const refresh = () => { const n = boxes.filter((b) => b.el.checked).length * series.length; go.textContent = n ? `Rodar ${n} teste(s)` : "Rodar"; go.disabled = !n; };
    boxes.forEach((b) => b.el.addEventListener("change", refresh)); refresh();
    clear(batteryBox, h("section", { class: "card section", "aria-label": "Bateria de backtests" }, h("h2", {}, "Bateria de backtests da Minha base"),
      h("p", { class: "hint muted" }, `Cada robô escolhido é testado em cada uma das ${series.length} série(s) marcada(s), em segundo plano, com os limites de CPU e memória de [ROBOTS]. Um backtest isolado não aprova a estratégia. Robôs MQL5 rodam no Strategy Tester do MT5 Extração.`),
      h("div", { class: "toolbar wrap" }, boxes.map((b) => h("label", { class: "check" }, b.el, b.robot.python ? b.robot.name : `${b.robot.name} (MQL5)`))),
      h("div", { class: "toolbar" }, go, h("button", { onclick: () => clear(batteryBox) }, "Fechar"))));
    async function submit() {
      go.disabled = true;
      try {
        const job = await api("/api/data/battery", { method: "POST", body: { series: series.map((r) => r.key), robots: boxes.filter((b) => b.el.checked).map((b) => b.robot.key) } });
        follow(job.job_id);
      } catch (error) { toast(error.message, "bad"); go.disabled = false; }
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
    const input = h("input", { "aria-label": "Símbolo adicional para extração", value, maxlength: 64,
      list: seriesNames.id, required: true });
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
    const custom = extractionMode.value === "history";
    rangeControls.hidden = !custom;
    rangeStart.required = rangeEnd.required = custom;
    const incrementalLabel = extraSymbols.childElementCount ? "Atualizar ativos" : "Atualizar série";
    incrementalButton.textContent = custom ? "Extrair período" : incrementalLabel;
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
        if (job?.request) {
          const [first, ...rest] = job.request.symbols ?? [job.request.symbol];
          extractionSymbol.value = first;
          clear(extraSymbols);
          rest.forEach(addExtractionSymbol);
          extractionTimeframe.value = job.request.timeframe;
          if (job.request.period) {
            extractionMode.value = "history";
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
      if (extractionMode.value === "history") payload.period = { start: rangeStart.value, end: rangeEnd.value };
      showIncremental(await api("/api/data/incremental", { method: "POST", body: payload }), true);
    } catch (error) {
      if (!viewOpen) return;
      toast(error.message, "bad");
      await readIncremental(true);
      if (viewOpen && extractionJob?.state !== "executando") incrementalStatus.textContent = error.message;
    }
  }
  function follow(id) {
    const bar = h("progress", { max: "1", value: "0", "aria-label": "Andamento da bateria" });
    const stage = h("p", { class: "hint", role: "status" });
    const lines = h("ul", { class: "log-lines" });
    const out = h("div");
    const cancel = h("button", { onclick: async () => { cancel.disabled = true; stage.textContent = "Cancelando: nenhum teste novo começa; os que estão rodando terminam…"; try { await api(`/api/data/battery/${id}`, { method: "DELETE" }); } catch (error) { toast(error.message, "bad"); } } }, "Cancelar");
    clear(batteryBox, h("section", { class: "card section", "aria-label": "Bateria de backtests" }, h("h2", {}, "Bateria de backtests da Minha base", h("span", { class: "right" }, cancel)), bar, stage, lines, out));
    const tick = async () => {
      let job;
      try { job = await api(`/api/data/battery/${id}`); } catch (error) { stage.textContent = error.message; return; }
      bar.max = String(job.total || 1); bar.value = String(job.current || 0);
      stage.textContent = `${job.current}/${job.total} · ${job.stage}`;
      clear(lines, job.lines.slice(-8).map((l) => h("li", {}, l)));
      if (["na_fila", "executando"].includes(job.state)) { polling = setTimeout(tick, 700); return; }
      polling = null;
      cancel.remove();
      const s = job.result ? job.result.summary : null;
      stage.textContent = `${job.state === "cancelado" ? "Bateria cancelada" : "Bateria concluída"}: ${s ? `${s.ok} testado(s), ${s.failed} com falha, ${s.canceled} cancelado(s)` : ""}. Lote ${job.batch_id.slice(0, 12)} (checkpoint para retomar pela CLI com --batch-id).`;
      if (job.result) clear(out, table([{ label: "Robô", value: (x) => x.robot }, { label: "Ativo", value: (x) => x.symbol }, { label: "TF", value: (x) => x.timeframe },
        { label: "Operações", num: true, value: (x) => (x.run ? fmt.int(x.run.metrics.trades) : "—") },
        { label: "Lucro líquido", num: true, value: (x) => (x.run ? fmt.signed(x.run.metrics.net_profit) : "—"), cls: (x) => (x.run ? fmt.signClass(x.run.metrics.net_profit) : "") },
        { label: "Retorno", num: true, value: (x) => (x.run ? fmt.pct(x.run.metrics.return_pct) : "—") },
        { label: "Fator de lucro", num: true, value: (x) => (x.run ? fmt.num(x.run.metrics.profit_factor) : "—") },
        { label: "Erro", wrap: true, value: (x) => x.error || "—", cls: (x) => (x.error ? "bad" : "") }], job.result.batch, { maxHeight: "320px" }),
        h("p", { class: "hint muted" }, "Resultado histórico de cada teste; não indica aprovação. A coluna Robô Lucrativo já foi relida."));
      load(true, false);
    };
    tick();
  }
  // Leva a série ao Analisar do Laboratório: o gráfico abre no mesmo contexto e o estudo usa a mesma série.
  function openStudy(r) {
    location.hash = `#/laboratorio?symbol=${encodeURIComponent(r.symbol)}&tf=${encodeURIComponent(r.timeframe_name)}`;
  }
  // Leva a série ao gráfico de Operar (barras da base), mantendo os estudos já escolhidos lá.
  function openChart(r) {
    localStorage.setItem("mt5p.symbol", r.symbol);
    localStorage.setItem("mt5p.tf", r.timeframe_name);
    localStorage.setItem("mt5p.source", "base");
    location.hash = "#/operar";
  }
  async function showQuality(r) {
    clear(detail, h("p", { class: "muted" }, "Lendo relatórios de qualidade…"));
    try {
      const q = await api(`/api/data/quality?${new URLSearchParams({ table: r.table, all: "true", details: "true" })}`);
      clear(detail, h("section", { class: "card section", "aria-label": "Qualidade" }, h("h2", {}, `Qualidade · ${r.symbol} ${r.timeframe}`, h("span", { class: "right" }, "mt5x quality")),
        q.blocks.length ? table([
          { label: "Bloco", value: (b) => b.block_start.slice(0, 10) }, { label: "", value: (b) => (b.problems ? "!" : "✅"), cls: (b) => (b.problems ? "bad" : "") },
          { label: "Resumo", wrap: true, value: (b) => b.summary },
          { label: "Exemplos", wrap: true, value: (b) => Object.entries(b.examples)
            .map(([k, v]) => `${({ duplicate_bar_times: "horários duplicados na origem", gaps: "lacunas" })[k] || k}: ${v.slice(0, 3).join(", ")}`).join(" · ") || "—" },
        ], q.blocks, { maxHeight: "360px" }) : null,
        h("p", { class: "hint muted" }, q.lines[q.lines.length - 1].trim()),
        q.blocks.length ? h("p", { class: "hint muted" },
          "As lacunas são medidas dentro de cada bloco, na janela de sessão usada na coleta. A cobertura total depende do calendário e da origem.") : null));
    } catch (error) { clear(detail, errorBox(error)); }
  }
  function showExport(r) {
    const format = h("select", { "aria-label": "Formato" }, FORMATS.map(([v, l]) => h("option", { value: v }, l)));
    const start = h("input", { type: "date", "aria-label": "De" }), end = h("input", { type: "date", "aria-label": "Até" });
    const link = h("a", { class: "btn primary", download: "" }, "Baixar");
    const update = () => { const p = { table: r.table, format: format.value }; if (start.value) p.start = start.value; if (end.value) p.end = end.value; link.href = `/api/data/export?${new URLSearchParams(p)}`; };
    [format, start, end].forEach((el) => el.addEventListener("change", update)); update();
    clear(detail, h("section", { class: "card section", "aria-label": "Exportar série" }, h("h2", {}, `Exportar · ${r.symbol} ${r.timeframe}`, h("span", { class: "right" }, "mt5x export")),
      h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Formato", format), h("label", { class: "chip" }, "De", start), h("label", { class: "chip" }, "Até", end), link),
      h("p", { class: "hint muted" }, "Sem datas, a tabela inteira. O intervalo vale no relógio da base, dias completos. Parquet e DuckDB usam os pacotes opcionais já instalados.")));
  }
  function renderResample() {
    const symbols = [...new Set(items.map((r) => r.symbol))].sort();
    const chosen = h("select", { multiple: true, size: String(Math.min(6, Math.max(2, symbols.length))), "aria-label": "Ativos do resample", style: "min-width:160px" }, symbols.map((s) => h("option", { value: s }, s)));
    const tfs = [...new Set(items.filter((r) => r.timeframe_name).map((r) => r.timeframe_name))];
    const all = ["M1", "M2", "M3", "M4", "M5", "M6", "M10", "M12", "M15", "M20", "M30", "H1", "H2", "H3", "H4", "H6", "H8", "H12", "D1"];
    const base = h("select", { "aria-label": "Timeframe de origem" }, (tfs.length ? tfs : all).map((t) => h("option", { value: t }, t)));
    const targets = h("div", { class: "toolbar", role: "group", "aria-label": "Timeframes a montar" }, all.map((t) => h("label", { class: "chip" }, h("input", { type: "checkbox", value: t }), ` ${t}`)));
    const start = h("input", { type: "date", "aria-label": "Resample de" }), end = h("input", { type: "date", "aria-label": "Resample até" });
    const out = h("div");
    async function run(button) {
      const body = { symbols: [...chosen.selectedOptions].map((o) => o.value), base: base.value, targets: [...targets.querySelectorAll("input:checked")].map((i) => i.value), start: start.value || null, end: end.value || null };
      button.disabled = true; clear(out, h("p", { class: "hint muted" }, "Montando…"));
      try {
        const r = await api("/api/data/resample", { method: "POST", body });
        clear(out, table([{ label: "Ativo", value: (x) => x.symbol }, { label: "TF", value: (x) => x.timeframe }, { label: "Barras", num: true, value: (x) => fmt.int(x.bars) },
          { label: "De", value: (x) => `${fmt.int(x.source_bars)} barras ${body.base}` }, { label: "Período", value: (x) => `${x.data_start.slice(0, 16)} a ${x.data_end.slice(0, 16)}` }], r.resampled, { empty: "Nada montado." }),
          r.failed.length ? h("ul", { class: "notice" }, r.failed.map((f) => h("li", {}, `${f.symbol}: ${f.error}`))) : null);
        load(true, false);          // relê o inventário sem apagar este resultado
      } catch (error) { clear(out, errorBox(error)); }
      finally { button.disabled = false; }
    }
    const go = h("button", { class: "primary", onclick: () => run(go) }, "Montar");
    clear(resampleBox, h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Ativos", chosen), h("label", { class: "chip" }, "Origem", base), h("label", { class: "chip" }, "De", start), h("label", { class: "chip" }, "Até", end), go), targets, out);
  }
  function renderMulti() {
    const tables = h("select", { multiple: true, size: String(Math.min(8, Math.max(3, items.length))), "aria-label": "Tabelas a exportar", style: "min-width:320px" },
      items.map((r) => h("option", { value: r.table }, `${r.symbol} · ${r.timeframe} (${r.table})`)));
    const format = h("select", { "aria-label": "Formato da exportação múltipla" }, MULTI.map(([v, l]) => h("option", { value: v }, l)));
    const start = h("input", { type: "date", "aria-label": "Exportação de" }), end = h("input", { type: "date", "aria-label": "Exportação até" });
    const link = h("a", { class: "btn primary", download: "", "aria-disabled": "true" }, "Baixar");
    const update = () => {
      const q = new URLSearchParams(); [...tables.selectedOptions].forEach((o) => q.append("table", o.value)); q.set("format", format.value);
      if (start.value) q.set("start", start.value); if (end.value) q.set("end", end.value);
      link.href = tables.selectedOptions.length ? `/api/data/export-many?${q}` : "#"; link.setAttribute("aria-disabled", String(!tables.selectedOptions.length));
    };
    [tables, format, start, end].forEach((el) => el.addEventListener("change", update)); update();
    clear(multiBox, h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Tabelas", tables), h("label", { class: "chip" }, "Formato", format), h("label", { class: "chip" }, "De", start), h("label", { class: "chip" }, "Até", end), link),
      h("p", { class: "hint muted" }, "Ctrl/Shift para escolher várias. O intervalo de datas vale para todas."));
  }
  const draw = () => {
    if (!base) return;
    const rows = visible();
    const cols = [["Seleção", "Seleção"], ["★", "★"], ["Ativo", "Ativo"], ["TF", null], ["Volume", "Volume"], ["Robô Lucrativo", "Robô Lucrativo"],
      ["Status da Base", "Status da Base"], ["Benchmark", "Benchmark"], ["Barras", "Detalhes na Base"], ["Período", null], ["Série", null]];
    const s = base.summary;
    clear(body, h("p", { class: "muted" }, `${s.symbols} ativo(s) · ${s.series} série(s) · ${fmt.int(s.bars)} barras${rows.length !== items.length ? ` · ${rows.length} visível(is) no filtro` : ""}. Relógio da base: ${base.time_basis === "utc" ? "UTC" : "servidor (broker)"}.`),
      h("p", { class: "hint muted" }, LEGEND),
      h("div", { class: "table-wrap", style: "max-height:640px" }, h("table", {}, h("thead", {}, h("tr", {}, cols.map(([label, key]) => header(label, SORTABLE.has(key) ? key : null)))),
        h("tbody", {}, rows.length ? rows.map(rowOf) : h("tr", {}, h("td", { class: "empty", colspan: cols.length }, "Nenhuma série na base."))))));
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
      clear(seriesNames, [...new Set(items.map((r) => r.symbol))].map((name) => h("option", { value: name })));
      syncSeriesActions();
      for (const key of [...checked]) if (!items.some((r) => r.key === key)) checked.delete(key);
      draw(); if (tools) renderResample(); renderMulti();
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
  readIncremental(false);
  return () => {
    viewOpen = false;
    clearTimeout(polling);
    clearTimeout(incrementalTimer);
  };
}
