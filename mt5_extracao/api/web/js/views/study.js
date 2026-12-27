// Laboratório · Analisar (§18.1.8): Dados → gráfico → estudo persistido → resultado verificável → reabertura.
// O cálculo é o do serviço canônico (laboratory.service.capture_selection + analyze), o mesmo do MT5 Extração,
// da CLI e do SDK. Esta tela só pede, acompanha, desenha e grava o que a API devolve (INV-9): nenhum indicador é
// calculado aqui. O estado de cada barra vem do relatório (contagem WARMUP do registro, valor nulo, corte).
// Preferências de tela (série, indicadores, último estudo aberto) ficam no navegador; o estudo fica na base.
import { api, card, clear, errorBox, fmt, h, table, toast } from "../core.js";
import { createNotes } from "./study_notes.js";
import { createIndicatorChart } from "./indicator_chart.js";
import { angularSources, createAngularView, directionBadge, tailLabel } from "./angular_view.js";
import { createIndicatorPicker } from "./indicator_picker.js";
import { realVolumeStatus } from "./operate_visual.js";
import { chartColors, chartOptions, chartPriceDecimals, fullscreenButton } from "../chart_frame.js";
import { studyChartChannels } from "./study_chart_channels.js";
import { periods, seriesQuery, sourceLinks } from "../periods.js";

const PREF = "mt5p.study.context";
const OPEN = "mt5p.study.open";
const STATUS = {
  integro: ["info", "Íntegro: relatório, snapshot e base conferem com o congelamento."],
  fonte_ampliada: ["info", "Fonte ampliada: a janela congelada está intacta e a base tem barras mais novas. O estudo continua o mesmo."],
  fonte_revisada: ["", "Fonte revisada: a base mudou dentro da janela congelada. Os valores abaixo são os congelados; calcule de novo para uma revisão nova."],
  fonte_removida: ["bad", "Fonte ausente: o snapshot ou a série não está (mais) nesta base — removida ou análise importada de outra base. Os valores abaixo são os congelados e não podem ser recalculados aqui."],
  formulas_alteradas: ["", "Fórmulas alteradas desde o congelamento: os valores exibidos são os congelados."],
  incompativel: ["bad", "Incompatível: o relatório gravado não confere com a própria identidade e não foi aberto."],
};
const JOB_STAGE = { na_fila: "na fila", planejando: "planejando a janela", congelando: "congelando a janela no store de snapshots", calculando: "calculando pelo Laboratório", executando: "executando" };

function readPref() { try { return JSON.parse(localStorage.getItem(PREF) || "{}") || {}; } catch { return {}; } }
function writePref(patch) { localStorage.setItem(PREF, JSON.stringify({ ...readPref(), ...patch })); }
function short(id) { return id ? id.slice(0, 12) : "—"; }
function hashContext() {
  const query = location.hash.split("?")[1];
  if (!query) return null;
  const params = new URLSearchParams(query);
  return params.get("symbol") && params.get("tf") ? { symbol: params.get("symbol"), timeframe: params.get("tf") } : null;
}
const epoch = (iso) => Math.floor(Date.parse(iso) / 1000);

export function renderStudy(container, inventoryRequest) {
  const pref = readPref();
  const query = new URLSearchParams(location.hash.split("?")[1] || "");
  const exact = query.get("study") && /^\d+$/.test(query.get("revision") || "") ?
    {study_id: query.get("study"), revision: Number(query.get("revision"))} : null;
  const fromData = hashContext();
  if (fromData) {
    writePref(fromData);
    localStorage.removeItem(OPEN);            // a série escolhida em Dados vale mais que o último estudo aberto
    history.replaceState(null, "", "#/laboratorio");   // recarregar depois reabre o estudo salvo, não a escolha
  }
  const context = { ...pref, ...(fromData || {}) };

  const dateFrom = h("input", { type: "date", "aria-label": "De no estudo" });
  const dateTo = h("input", { type: "date", "aria-label": "Até no estudo" });
  const dates = periods(dateFrom, dateTo, "Período do estudo", () => {
    if (current() && !job && !submitting) drawPreview(current(), previewAuto.checked ? selected : previewApplied);
  }, { query });
  const series = h("select", { "aria-label": "Série gravada", style: "max-width:100%;min-width:0" }, h("option", { value: "" }, "Carregando inventário…"));
  const bars = h("input", { type: "number", min: "50", max: "20000", step: "50", value: String(context.bars || 500), "aria-label": "Barras da janela", style: "width:90px" });
  const title = h("input", { type: "text", placeholder: "Título do estudo (opcional)", "aria-label": "Título do estudo", style: "min-width:240px" });
  const runButton = h("button", { class: "primary", onclick: () => compute() }, "Calcular estudo");
  const stopButton = h("button", { onclick: () => stop(), disabled: true }, "Interromper");
  const saveButton = h("button", { onclick: () => save(false), disabled: true }, "Salvar estudo");
  const reviseButton = h("button", { onclick: () => save(true), disabled: true, title: "Grava o resultado atual como nova revisão do estudo aberto" }, "Salvar como revisão");
  const verifyButton = h("button", { onclick: () => verify(), disabled: true, title: "Recalcula pelo serviço canônico com os mesmos snapshots, indicadores e corte e compara" }, "Conferir com o serviço canônico");
  const exportLink = h("a", { class: "btn", hidden: true, download: "" }, "Exportar JSON (analyze --out)");
  const progress = h("p", { class: "chart-meta", role: "status", "aria-live": "polite" });
  const seriesInfo = h("div", { class: "seal", "aria-label": "Série selecionada" });
  const pilot = h("button", { type: "button", hidden: true,
    title: "Seleciona os ângulos e desvios do RSI, histograma MACD e ATR/close para este estudo",
    onclick: () => {
      selected.clear();
      selectIndicators(catalog.indicators.filter((item) => plotCatalog.get(item.id)?.angular_output).map(({ id }) => id), true);
    } }, "Selecionar piloto de angulação");
  const featureList = h("div", { class: "ind-list operate-indicator-list", "aria-label": "Indicadores do Laboratório por escala" });
  const picker = createIndicatorPicker(featureList, { idPrefix: "study-indicators", selectIndicators });
  const loadPreview = h("button", { type: "button", class: "primary", onclick: () => showPreview() }, "Carregar");
  const previewMode = h("button", { type: "button", onclick: () => showPreview() }, "Prévia da base");
  const previewAuto = h("input", { type: "checkbox", checked: pref.autoIndicators !== false });
  const allPreview = h("input", { type: "checkbox" });
  const grouped = h("input", { type: "checkbox", checked: pref.groupIndicators !== false });
  const indicatorStatus = h("p", { class: "hint muted", role: "status" });
  const volumeStatus = h("p", { class: "hint muted", role: "status", hidden: true });
  const storedList = h("div", { class: "ind-list", "aria-label": "Fatos gravados na base" });
  const tfList = h("div", { class: "ind-list", "aria-label": "Timeframes adicionais" });
  const strategySel = h("select", { "aria-label": "Estratégia (intenções do gerador)" }, h("option", { value: "" }, "Sem estratégia"));
  const namedParams = h("div",{class:"lab-strategy-fields"});
  const paramsInput = h("input", { type: "text", value: "{}", "aria-label": "Parâmetros da estratégia (JSON)", title: "Objeto JSON; vazio = padrão do registro. O Laboratório valida pelo schema da estratégia.", style: "width:100%" });
  const compareList = h("div", { class: "ind-list", "aria-label": "Comparar outras estratégias" });
  const linkQuery = h("input", { type: "search", placeholder: "Buscar fonte armazenada (id, nome, objeto, TF)", "aria-label": "Buscar fonte armazenada", style: "width:100%" });
  const linkResults = h("div", { "aria-label": "Fontes armazenadas" });
  const linkRelation = h("input", { type: "text", value: "Associação explícita de pesquisa", maxlength: "300", "aria-label": "Descrição objeto → ativo", style: "width:100%" });
  const linkBasis = h("select", { "aria-label": "Perspectiva da análise" }, h("option", { value: "received" }, "Recebimento no candle"), h("option", { value: "publication" }, "Publicação retrospectiva"));
  const linkChosen = h("div", { "aria-label": "Fontes vinculadas ao ativo" });
  const linkStatus = h("p", { class: "hint muted", role: "status" });
  const comparisonBox = h("div");
  const pairsButton = h("button", { disabled: true, onclick: () => calculatePairs(), title: "Todos os pares da análise gravada, por defasagem, como laboratory crossings; sem ranking do melhor efeito" }, "Calcular todos os pares da análise");
  const pairsLag = h("select", { "aria-label": "Defasagem dos pares", disabled: true, onchange: () => { pairsPage = 0; showPairs(); } });
  const pairsHtml = h("a", { class: "btn", hidden: true, download: "", title: "Relatório portátil (laboratory report), sem rede" }, "Exportar relatório HTML");
  const pairsStatus = h("span", { class: "hint muted", role: "status" });
  const pairsTable = h("div");
  const pairsWindows = h("div");
  const pairsBox = h("section", { class: "section", "aria-label": "Pares da análise" }, h("h3", {}, "Pares da análise"),
    h("p", { class: "hint muted" }, "Correlação de Spearman entre todos os canais, na mesma defasagem; mesma observação não é independente e correlação não indica causa do preço. — não é zero: veja o motivo."),
    h("div", { class: "toolbar" }, pairsButton, h("label", { class: "chip" }, "Defasagem", pairsLag), pairsHtml, pairsStatus), pairsTable, pairsWindows);
  // Matriz de relação (laboratory matrix --lag) e matriz-alvo (laboratory target --horizon) do estudo aberto.
  const matrixLag = h("select", { "aria-label": "Defasagem da matriz" }, [0, 1, 3, 6].map((v) => h("option", { value: String(v) }, `${v} barra(s)`)));
  const targetHorizon = h("select", { "aria-label": "Horizonte do alvo" }, [1, 3, 6].map((v) => h("option", { value: String(v) }, `${v} barra(s)`)));
  const matricesOut = h("div");
  const matricesBox = h("section", { class: "section", "aria-label": "Matrizes do estudo" }, h("h3", {}, "Matriz de relação e matriz-alvo"),
    h("p", { class: "hint muted" }, "O mesmo de laboratory matrix e laboratory target sobre o relatório congelado do estudo salvo: indicador × indicador numa defasagem fixa, ou indicador × retorno bruto do preço no horizonte. Descritivo; não é previsão calibrada nem lucro."),
    h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Defasagem", matrixLag), h("button", { onclick: () => showMatrix("matrix") }, "Matriz de relação"),
      h("label", { class: "chip" }, "Horizonte", targetHorizon), h("button", { onclick: () => showMatrix("target") }, "Matriz-alvo")), matricesOut);
  async function showMatrix(kind) {
    if (!opened || !opened.report || !opened.study_id) { clear(matricesOut, h("p", { class: "notice" }, "Abra um estudo salvo para calcular as matrizes.")); return; }
    clear(matricesOut, h("p", { class: "hint muted" }, "Calculando…"));
    try {
      const m = await api(studyUrl(kind === "matrix" ? `/matrix?lag=${matrixLag.value}` : `/target?horizon=${targetHorizon.value}`));
      const names = new Map(m.channels.map((c) => [c.id, `${c.name} · ${c.timeframe}`]));
      clear(matricesOut, h("div", { class: "seal" }, h("span", {}, `${m.symbol} · grade ${m.grid_timeframe}`), h("span", {}, `corte ${fmt.dateTime(m.as_of)}`),
          h("span", {}, `${kind === "matrix" ? "defasagem" : "horizonte"} ${m.lag_bars} barra(s)`), h("span", {}, m.method), kind === "target" ? h("span", {}, `alvo ${m.target}`) : null),
        table([{ label: kind === "matrix" ? "Preditor" : "Indicador", value: (c) => names.get(c.left) || c.left }, { label: kind === "matrix" ? "Resposta" : "Alvo", value: (c) => names.get(c.right) || c.right },
          { label: "Spearman", num: true, value: (c) => fmt.num(c.effect, 3) }, { label: "Pares", num: true, value: (c) => fmt.int(c.n_pairs) },
          { label: "Relação", value: (c) => c.relation || "—" }, { label: "Motivo", wrap: true, value: (c) => c.reason_text || c.reason || "—" }], m.cells.flat(), { maxHeight: "360px" }),
        h("ul", { class: "hint muted" }, (m.limitations || []).map((x) => h("li", {}, x))));
    } catch (error) { clear(matricesOut, errorBox(error)); }
  }
  const protocolText = h("textarea", { rows: "10", spellcheck: "false", "aria-label": "Protocolo JSON", class: "mono", style: "width:100%" });
  const protocolFile = h("input", { type: "file", accept: ".json,application/json", hidden: true, "aria-label": "Arquivo de protocolo JSON", onchange: () => loadProtocolFile() });
  const protocolKey = h("input", { type: "text", maxlength: "64", placeholder: "chave-da-avaliacao", "aria-label": "Chave desta avaliação", style: "width:200px" });
  const protocolButtons = {
    template: h("button", { onclick: () => protocolTemplate() }, "Modelo para esta análise"),
    file: h("button", { onclick: () => protocolFile.click() }, "Carregar JSON…"),
    register: h("button", { onclick: () => protocolRegister() }, "Registrar protocolo"),
    evaluate: h("button", { class: "primary", onclick: () => protocolEvaluate() }, "Avaliar protocolo registrado"),
  };
  const protocolHtml = h("a", { class: "btn", hidden: true, download: "" }, "Exportar relatório HTML com a avaliação");
  const protocolStatus = h("p", { class: "hint muted", role: "status" });
  const protocolResult = h("div");
  const protocolBox = h("section", { class: "section", "aria-label": "Protocolo registrado" }, h("h3", {}, "Protocolo registrado"),
    h("p", { class: "hint muted" }, "Família de hipóteses (canais × horizontes) e janelas train/validation/holdout registradas no ledger antes de avaliar, como Registrar/Avaliar protocolo do MT5 Extração e laboratory protocol-register/-evaluate. Avaliar grava admissão e acesso às janelas mesmo se falhar; a mesma chave devolve o recibo gravado. O relatório de origem já foi visto: não há reserva intocada nem qualificação de previsão."),
    h("div", { class: "toolbar" }, protocolButtons.template, protocolButtons.file, protocolFile), protocolText,
    h("div", { class: "toolbar section" }, protocolButtons.register, h("label", { class: "chip" }, "Chave", protocolKey), protocolButtons.evaluate, protocolHtml),
    protocolStatus, protocolResult);
  const candleIndex = h("input", { type: "number", min: "0", step: "1", value: "0", "aria-label": "Índice do candle", style: "width:90px" });
  const candleResult = h("div");
  const runSelect = h("select", { "aria-label": "Execução gravada", style: "min-width:320px" }, h("option", { value: "" }, "Liste as execuções"));
  const runStatus = h("p", { class: "hint muted", role: "status" });
  const runReceipt = h("a", { class: "btn", hidden: true, download: "", title: "Recibo observacional completo (laboratory execution-link --out)" }, "Baixar recibo da execução");
  const receiptsBox = h("div");
  const candleBox = h("section", { class: "section", "aria-label": "Candle" }, h("h3", {}, "Candle"),
    h("p", { class: "hint muted" }, "Duplo clique no gráfico ou índice (desde 0) mostra preço, valores, recebimentos e publicação do candle, como laboratory candle. Valores e recebimentos são informações separadas; a causa do preço não é inferida."),
    h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Índice", candleIndex), h("button", { onclick: () => inspectCandle(Number(candleIndex.value)) }, "Inspecionar")),
    h("p", { class: "hint muted section" }, "Execução vinculada: observações do motor/ledger do run sobre o mesmo snapshot da análise (laboratory execution-link). Fills, SL e TP ausentes no recibo continuam ausentes; nada é inferido de intenções ou preços; não é aceite operacional."),
    h("div", { class: "toolbar" }, h("button", { onclick: () => listRuns() }, "Listar execuções"), runSelect,
      h("button", { onclick: () => analyzeRun(), title: "Analisa o snapshot congelado do backtest (laboratory analyze --manifest), com os indicadores e a estratégia escolhidos" }, "Analisar o snapshot desta execução"),
      h("button", { onclick: () => linkRun() }, "Vincular execução selecionada"), runReceipt),
    runStatus, candleResult, receiptsBox);
  const snapshotInput = h("input", { type: "file", accept: ".json,application/json", hidden: true, "aria-label": "Snapshot de fonte para vincular", onchange: () => importSnapshot() });
  const fileInput = h("input", { type: "file", accept: ".json,application/json", hidden: true, "aria-label": "Arquivo de análise do Laboratório" });
  const importButton = h("button", { onclick: () => fileInput.click(), title: "Reabre um JSON exportado pelo MT5 Extração, pela CLI (analyze --out) ou por esta tela; a identidade é conferida, nada é recalculado" }, "Abrir análise…");
  const chartBox = h("div", { class: "chart-box", role: "region", "aria-label": "Gráfico do estudo" });
  const paneJump = h("select");
  const jumpControl = h("label", { class: "operate-pane-jump", hidden: true }, "Ir para painel", paneJump);
  const fullscreen = fullscreenButton();
  const chartScroll = h("div", { class: "operate-chart-scroll", tabindex: 0, "aria-label": "Painéis do estudo" }, chartBox);
  const chartMsg = h("div", { class: "empty chart-msg", hidden: true });
  chartBox.append(chartMsg);
  const chartMeta = h("p", { class: "chart-meta" });
  const angularReadout = h("div", { class: "chart-meta angular-readout", hidden: true });
  const angularEvents = h("div", { hidden: true });
  const angularOutcomes = h("details", { class: "section", hidden: true });
  const angularView = createAngularView({ redraw: redrawCurrent,
    step: (direction) => indicatorChart?.stepEvent(direction), resetEvent: () => indicatorChart?.clearEvent(),
    updateMarkers: () => indicatorChart?.updateMarkers(), canInspect: () => Boolean(opened?.report && chartData?.kind === "report" && chartBox.dataset.loaded === `study|${opened.report.analysis_id}`),
    inspect: async (event) => {
      if (document.fullscreenElement === chartFrame) await document.exitFullscreen().catch(() => {});
      openAngularCandle(event.index ?? chartData?.bars.findIndex(({ time }) => time === event.time));
    },
  });
  const banner = h("div",{id:"lab-study-status"});
  const identity = h("div");
  const channelsBox = h("div");
  const savedBox = h("div");
  const revisionsBox = h("div");
  const verifyBox = h("div");
  const notes = createNotes({ chartBox, onSeriesVisibility: (ids) => indicatorChart?.setHidden(ids) });
  const chartFrame = h("section", { class: "operate-chart-frame study-chart-frame", "aria-label": "Visualização do estudo" },
    h("div", {}, h("div", { class: "toolbar operate-chart-header" }, previewMode, fullscreen.element, jumpControl), angularView.element), chartScroll, h("div", {}, chartMeta, angularReadout));
  fullscreen.attach(chartFrame);

  clear(container,
    h("section", { class: "card", "aria-label": "Analisar" },
      h("h2", {}, "Analisar · estudo persistido", h("span", { class: "right" }, "laboratory.service · mesmo cálculo do MT5 Extração, CLI e SDK")),
      h("div", { class: "toolbar" }, series, h("label", { class: "chip" }, "Limite de barras", bars), runButton, stopButton),
      h("div", { class: "toolbar wrap" }, dates.controls, dateFrom, dateTo,
        h("button", { onclick: () => { if (current()) location.hash = "#/backtests?" + seriesQuery(current(), dates.body()); } }, "Backtest no período")),
      dates.hint, sourceLinks(() => {
        const row = current();
        return row && { symbol: row.symbol, timeframe: row.timeframe_name, period: dates.body() };
      }, "laboratorio"),
      h("p", { class: "hint" }, "O estudo usa as últimas barras do período até o limite escolhido. A prévia mostra até 5.000."),
      seriesInfo, progress,
      h("div", { class: "chart-layout section" },
        chartFrame,
        h("div", { class: "grid" },
          card("Indicadores do Laboratório",
            h("div", { class: "toolbar operate-indicator-controls" }, loadPreview, h("label", {}, previewAuto, "Carregar automaticamente")),
            h("div", { class: "operate-indicator-controls" }, h("label", {}, allPreview, "Carregar todos na prévia"), h("label", {}, grouped, "Plotar agrupado")),
            pilot, indicatorStatus, volumeStatus, featureList,
            h("h3", { class: "section" }, "Fatos gravados na base"),
            h("p", { class: "hint muted" }, "Versões já materializadas (laboratory analyze --stored-feature): congeladas no snapshot com a disponibilidade declarada de cada decisão; nada é recalculado. Até 8."),
            storedList))),
      h("div",{class:"grid two section"},
          card("Timeframes e estratégia", h("p", { class: "hint muted" }, "Outros TFs gravados do mesmo ativo, na mesma janela; a grade é o menor TF. A estratégia gera intenções (compra/neutro/venda), não trades."), tfList,
            h("label", { class: "chip section" }, "Estratégia", strategySel), namedParams,
            h("details",{},h("summary",{},"Parâmetros avançados (JSON)"),paramsInput),
            h("p", { class: "hint muted section" }, "Comparar outras estratégias no mesmo ativo, janela e corte (laboratory analyze --compare). Cada marcada usa os parâmetros padrão; a de cima usa os editados."),
            compareList),
          card("Fontes vinculadas", h("p", { class: "hint muted" }, "Vínculo explícito de séries armazenadas (outro objeto, tema ou fonte) ao ativo, como em Fontes, candle e relatório… do MT5 Extração e laboratory analyze --links. Buscar não coleta nada; Calcular congela as fontes. Nenhuma relação econômica é inferida pelo nome."),
            linkQuery, linkResults,
            h("label", { class: "chip section" }, "Descrição", linkRelation), h("label", { class: "chip section" }, "Perspectiva", linkBasis),
            h("div", { class: "toolbar section" }, h("button", { onclick: () => addLinks() }, "Vincular selecionadas ao ativo"),
              h("button", { onclick: () => snapshotInput.click(), title: "Snapshot exportado (pacote íntegro) de outra base; entra no store e é vinculado congelado" }, "Importar e vincular snapshot…"), snapshotInput),
            linkStatus, linkChosen)),
      banner,
      h("div", { class: "toolbar section" }, title, saveButton, reviseButton, verifyButton, exportLink, importButton, fileInput),
      verifyBox, identity, angularEvents, angularOutcomes, comparisonBox, pairsBox, matricesBox, protocolBox, candleBox, channelsBox, notes.element, revisionsBox),
    h("section", { class: "card section", "aria-label": "Estudos salvos" }, h("h2", {}, "Estudos salvos nesta base"), savedBox));

  let inventory = [];
  let catalog = null;
  const plotCatalog = new Map();
  const styleOrder = new Map();
  let chartData = null;
  let candleRequest = 0;
  let angularRows = [], angularSelected = null, angularSaved = false;
  let previewTimer = 0;
  let previewApplied = new Set(context.previewFeatures || []);
  let submitting = false;
  let disposed = false;
  const selected = new Set(context.features || []);
  const extraTfs = new Set(context.extra_timeframes || []);
  const compareKeys = new Set(context.compare || []);
  const storedKeys = new Set((context.stored_features || []).map((pair) => JSON.stringify(pair)));
  let links = Array.isArray(context.links) ? context.links : [];        // vínculos escolhidos (forma de capture_linked_sources)
  let linkTarget = context.link_target || null;                         // ativo a que os vínculos pertencem
  let linkRows = [], linkPage = 0;
  linkBasis.value = context.timeline_basis === "publication" ? "publication" : "received";
  let storedCatalog = [];
  let strategyPref = context.strategy || null;
  let seq = 0;                 // toda ação assíncrona leva um número; respostas de ações antigas são descartadas
  let job = null;              // trabalho em execução {job_id}
  let lastJob = null;          // último trabalho concluído (o que "Salvar" grava)
  let opened = null;           // estudo aberto {study_id, revision, report}
  let openedTitle = "";        // título do estudo aberto, como veio da base
  let chart = null;
  let resizer = null;
  let size = { w: 0, h: 0 };
  let panelToken = 0;
  let indicatorChart = null;
  let candles = null;
  let preview = null;
  let timer = null;

  // --- seleção ---------------------------------------------------------------------------------------
  const current = () => {
    const [symbol, timeframe] = (series.value || "|").split("|");
    return inventory.find((r) => r.symbol === symbol && r.timeframe_name === timeframe) || null;
  };
  function describeSeries(row, basis, period) {
    dates.useSource(row ? [row] : [], row?.symbol, row?.timeframe_name, period);
    if (!row) { clear(seriesInfo); return; }
    clear(seriesInfo,
      h("span", {}, `${row.symbol} · ${row.timeframe_name} (${row.timeframe})`),
      h("span", {}, `${fmt.int(row.rows)} barras gravadas`),
      h("span", {}, `${fmt.dateTime(row.start)} → ${fmt.dateTime(row.end)}`),
      h("span", {}, `fonte: base local · tabela ${row.table}`),
      h("span", {}, `relógio: ${basis === "utc" ? "UTC" : "servidor (broker)"}`));
  }
  function renderTfs() {
    const row = current();
    const others = row ? inventory.filter((r) => r.symbol === row.symbol && r.timeframe_name !== row.timeframe_name) : [];
    for (const tf of [...extraTfs]) if (!others.find((r) => r.timeframe_name === tf)) extraTfs.delete(tf);
    clear(tfList, others.length ? others.map((r) => h("label", { title: `${fmt.int(r.rows)} barras · ${fmt.dateTime(r.start)} → ${fmt.dateTime(r.end)}` },
      h("input", { type: "checkbox", checked: extraTfs.has(r.timeframe_name), onchange: (e) => {
        if (e.target.checked) extraTfs.add(r.timeframe_name); else extraTfs.delete(r.timeframe_name);
        writePref({ extra_timeframes: [...extraTfs] });
      } }), `${r.timeframe_name} · ${fmt.int(r.rows)} barras`)) : h("p", { class: "hint muted" }, "Nenhum outro timeframe gravado para este ativo."));
  }
  function onSeriesChange() {
    const row = current();
    if (!row) return;
    renderTfs();
    writePref({ symbol: row.symbol, timeframe: row.timeframe_name });
    describeSeries(row, inventory.basis);
    for (const id of selected) if (!inStudyContext({ id })) selected.delete(id);
    writePref({ features: [...selected] });
    renderFeatures();
    angularEvents.hidden = angularOutcomes.hidden = true;
    abandon("Série trocada: o cálculo anterior foi interrompido e o resultado dele não será mostrado.");
    drawPreview(row, previewAuto.checked ? selected : previewApplied);
  }
  series.addEventListener("change", onSeriesChange);
  bars.addEventListener("change", () => {
    writePref({ bars: Number(bars.value) });
    if (chartData?.kind === "preview" && !job && !submitting) drawPreview(current(), previewAuto.checked ? selected : previewApplied);
  });
  const strategyChoice = () => {
    if (!strategySel.value) return null;
    if([...namedParams.querySelectorAll("input,select")].some(el=>!el.validity.valid||el.getAttribute("aria-invalid")==="true"))throw new Error("Confira os parâmetros da estratégia.");
    let params;
    try { params = JSON.parse(paramsInput.value.trim() || "{}"); } catch { throw new Error("Parâmetros da estratégia: JSON inválido."); }
    if (!params || typeof params !== "object" || Array.isArray(params)) throw new Error("Parâmetros da estratégia: use um objeto JSON.");
    return { key: strategySel.value, params };
  };
  function drawNamedParams(){
    const item=catalog?.strategies.find(x=>x.key===strategySel.value);
    if(!item){clear(namedParams);return;}
    let overrides;
    try {overrides=JSON.parse(paramsInput.value.trim()||"{}");if(!overrides||typeof overrides!=="object"||Array.isArray(overrides))throw new Error();}
    catch{clear(namedParams,h("p",{class:"warn"},"Confira o JSON avançado antes de editar os campos."));return;}
    const originals=item.params||{};
    clear(namedParams,Object.entries(originals).map(([name,initial])=>{
      if(!["number","boolean","string"].includes(typeof initial))return h("p",{class:"hint"},`${name}: editar no modo avançado.`);
      const val=Object.hasOwn(overrides,name)?overrides[name]:initial;
      let input;
      if(typeof initial==="boolean") input=h("select",{"aria-label":"Parâmetro da estratégia "+name},h("option",{value:"true"},"Sim"),h("option",{value:"false"},"Não"));
      else input=h("input",{type:typeof initial==="number"?"number":"text",step:"any",required:true,"aria-label":"Parâmetro da estratégia "+name});
      input.value=String(val);
      input.addEventListener("change",()=>{
        let draft;
        try{draft=JSON.parse(paramsInput.value.trim()||"{}");if(!draft||typeof draft!=="object"||Array.isArray(draft))throw new Error();}catch{return;}
        const next=typeof initial==="boolean"?input.value==="true":typeof initial==="number"?input.valueAsNumber:input.value;
        if(!input.validity.valid||typeof next==="number"&&!Number.isFinite(next)){input.setAttribute("aria-invalid","true");return;}
        input.removeAttribute("aria-invalid");
        if(next===initial)delete draft[name];else draft[name]=next;
        paramsInput.value=JSON.stringify(draft);
        writePref({strategy:{key:strategySel.value,params:draft}});
      });
      return h("label",{class:"block"},name,input,h("span",{class:"hint"},`Padrão: ${String(initial)}`));
    }),h("p",{class:"hint"},"Tipos conferidos nos campos. Limites específicos são validados pelo serviço ao calcular."));
  }
  strategySel.addEventListener("change", () => {
    const item = catalog && catalog.strategies.find((x) => x.key === strategySel.value);
    paramsInput.value = "{}";
    paramsInput.placeholder = item ? `padrão: ${JSON.stringify(item.params)}` : "";
    writePref({ strategy: strategySel.value ? { key: strategySel.value, params: {} } : null });
    drawNamedParams();
  });
  paramsInput.addEventListener("change", () => { try { writePref({ strategy: strategyChoice() }); } catch { /* mensagem ao calcular */ } drawNamedParams(); });

  // --- fontes vinculadas ---------------------------------------------------------------------------------
  function saveLinks() { writePref({ links, link_target: linkTarget, timeline_basis: linkBasis.value }); }
  function renderLinks() {
    if (!links.length) { clear(linkChosen, h("p", { class: "muted" }, "Nenhuma fonte vinculada.")); return; }
    clear(linkChosen, h("h3", { class: "section" }, `Vinculadas a ${linkTarget}`), table([
      { label: "Objeto / snapshot", value: (l) => l.symbol || `congelado ${String(l.manifest_id).slice(0, 12)}` },
      { label: "TF", value: (l) => l.timeframe || "congelado" },
      { label: "Versões", value: (l) => l.features.map(([id, v]) => `${id}@${v}`).join(", ") },
      { label: "Janela", value: (l) => (l.start ? `${l.start} → ${l.end}` : "a do snapshot") },
      { label: "Associação explícita", wrap: true, value: (l) => l.relationship },
      { label: "", value: (l) => h("button", { class: "link", onclick: () => { links = links.filter((x) => x !== l); if (!links.length) linkTarget = null; saveLinks(); renderLinks(); } }, "Retirar") },
    ], links));
  }
  async function searchLinks(page = 0) {
    try {
      const data = await api(`/api/studies/link-sources?${new URLSearchParams({ q: linkQuery.value.trim(), page: String(page) })}`);
      if (!data.available) { clear(linkResults, h("p", { class: "muted" }, data.message || "Inventário de fontes indisponível.")); return; }
      linkRows = data.items; linkPage = data.page;
      const pages = Math.max(1, Math.ceil(data.total / data.size));
      clear(linkResults, linkRows.length ? [h("div", { class: "toolbar" },
          h("button", { disabled: linkPage === 0, onclick: () => searchLinks(linkPage - 1) }, "← Página"),
          h("button", { disabled: linkPage + 1 >= pages, onclick: () => searchLinks(linkPage + 1) }, "Página →"),
          h("span", { class: "hint muted", role: "status" }, `${data.total} série(s) · página ${linkPage + 1} de ${pages}`)),
        table([
          { label: "", value: (r) => h("input", { type: "checkbox", "aria-label": `Escolher ${r.feature_id}@${r.algorithm_version} ${r.symbol} ${r.timeframe}`, dataset: { index: linkRows.indexOf(r) } }) },
          { label: "Série / versão", value: (r) => `${r.name} · ${r.algorithm_version}` }, { label: "Objeto", value: (r) => r.symbol },
          { label: "TF", value: (r) => r.timeframe }, { label: "Fatos", num: true, value: (r) => fmt.int(r.facts) },
          { label: "Período", value: (r) => `${r.first || "—"} → ${r.last || "—"}` },
        ], linkRows)] : h("p", { class: "muted" }, "Nenhuma série armazenada com esse termo."));
    } catch (error) { clear(linkResults, h("p", { class: "muted" }, `Inventário de fontes indisponível: ${error.message}`)); }
  }
  // Como o Tk: agrupa as escolhidas por objeto e TF, janela da primeira observação ao fim da última.
  function addLinks() {
    const row = current();
    if (!row) { linkStatus.textContent = "Escolha a série do ativo antes de vincular."; return; }
    if (links.length && linkTarget !== row.symbol) { linkStatus.textContent = `Os vínculos pertencem a ${linkTarget}; retire-os antes de mudar a associação.`; return; }
    const relationship = linkRelation.value.trim();
    if (!relationship) { linkStatus.textContent = "Descreva a associação escolhida."; return; }
    const chosen = [...linkResults.querySelectorAll("input[type=checkbox]:checked")].map((box) => linkRows[Number(box.dataset.index)]);
    if (!chosen.length) { linkStatus.textContent = "Marque uma ou mais versões no inventário."; return; }
    const groups = new Map();
    for (const r of chosen) {
      if (!r.window) { linkStatus.textContent = `${r.feature_id} ${r.symbol} ${r.timeframe}: sem janela fixa (TF sem minutos nominais).`; return; }
      const key = `${r.symbol}\u0000${r.timeframe}`;
      const g = groups.get(key) || { symbol: r.symbol, timeframe: r.timeframe, start: r.window.start, end: r.window.end, features: [], relationship };
      if (r.window.start < g.start) g.start = r.window.start;
      if (r.window.end > g.end) g.end = r.window.end;
      if (!g.features.find(([id, v]) => id === r.feature_id && v === r.algorithm_version)) g.features.push([r.feature_id, r.algorithm_version]);
      groups.set(key, g);
    }
    for (const g of groups.values()) if (!links.find((l) => JSON.stringify(l) === JSON.stringify(g))) links.push(g);
    linkTarget = row.symbol; saveLinks(); renderLinks();
    linkStatus.textContent = `Vínculo escolhido para ${row.symbol}. Use Calcular estudo para congelar as fontes; nada foi coletado.`;
  }
  linkQuery.addEventListener("change", () => searchLinks());
  linkBasis.addEventListener("change", () => { saveLinks(); linkStatus.textContent = "Perspectiva alterada para o próximo cálculo; o relatório aberto continua congelado."; });

  // --- pares da análise (laboratory crossings) e snapshot importado para vínculo ----------------------------
  let pairsResult = null, pairsFor = null, pairsPage = 0, pairsBusy = false, pairsRows = [];
  function resetPairs(note) {
    pairsResult = null; pairsFor = null; pairsPage = 0; clear(pairsLag); pairsLag.disabled = true; clear(pairsTable); clear(pairsWindows);
    pairsStatus.textContent = note || ""; clear(matricesOut);
    protocolId = null; protocolReceiptKey = null; clear(protocolResult); protocolStatus.textContent = ""; clear(candleResult);
    linkedRun = null; runStatus.textContent = ""; receiptsPage = 0; clear(receiptsBox);
    setButtons();
  }
  async function calculatePairs() {
    if (!opened || !opened.report) return;
    const target = `${opened.study_id}|${opened.revision}`;
    pairsBusy = true; setButtons(); pairsStatus.textContent = "Calculando os pares da seleção…";
    try {
      const result = await api(`/api/studies/${encodeURIComponent(opened.study_id)}/crossings?revision=${opened.revision}`);
      if (!opened || `${opened.study_id}|${opened.revision}` !== target) return;        // outro estudo aberto nesse meio-tempo
      pairsResult = result; pairsFor = target; pairsPage = 0;
      clear(pairsLag, result.matrices.map((m) => h("option", { value: String(m.lag_bars) }, `${m.lag_bars} barra(s)`)));
      pairsLag.disabled = false; showPairs();
    } catch (error) { pairsStatus.textContent = `Cruzamentos indisponíveis: ${error.message}`; }
    finally { pairsBusy = false; setButtons(); }
  }
  function showPairs() {
    if (!pairsResult) return;
    const lag = Number(pairsLag.value || 0);
    const matrix = pairsResult.matrices.find((m) => m.lag_bars === lag);
    const names = new Map(matrix.channels.map((c) => [c.id, c.name.includes(` ${c.timeframe} `) ? c.name : `${c.name} · ${c.timeframe}`]));
    const rows = matrix.cells.flat();
    pairsPage = Math.max(0, Math.min(pairsPage, Math.max(0, Math.ceil(rows.length / 100) - 1)));
    pairsRows = rows.slice(pairsPage * 100, (pairsPage + 1) * 100);
    const pages = Math.max(1, Math.ceil(rows.length / 100));
    clear(pairsTable, h("div", { class: "toolbar" },
        h("button", { disabled: pairsPage === 0, onclick: () => { pairsPage -= 1; showPairs(); } }, "← Pares"),
        h("button", { disabled: pairsPage + 1 >= pages, onclick: () => { pairsPage += 1; showPairs(); } }, "Pares →"),
        h("span", { class: "hint muted" }, `${rows.length} pares · página ${pairsPage + 1} de ${pages} · defasagem ${lag}`)),
      table([
        { label: "Preditor / TF", value: (r) => names.get(r.left) || r.left }, { label: "Resposta / TF", value: (r) => names.get(r.right) || r.right },
        { label: "Spearman", num: true, value: (r) => fmt.num(r.effect, 3) }, { label: "Pares", num: true, value: (r) => fmt.int(r.n_pairs) },
        { label: "Estado / motivo", wrap: true, value: (r) => r.reason_text || r.reason || "Exploratória" },
        { label: "", value: (r) => h("button", { class: "link", "aria-label": `Estabilidade de ${names.get(r.left)} × ${names.get(r.right)}`, onclick: () => showWindows(r, lag, names) }, "Estabilidade") },
      ], pairsRows));
    clear(pairsWindows);
    pairsStatus.textContent = `Pares de ${pairsResult.study_id} r${pairsResult.revision} · método ${pairsResult.method}.`;
  }
  function showWindows(row, lag, names) {
    const timeline = pairsResult.timelines.find((t) => t.left === row.left && t.right === row.right && t.lag_bars === lag);
    if (!timeline) { clear(pairsWindows, h("p", { class: "muted" }, row.reason_text || row.reason || "Sem estabilidade elegível neste par.")); return; }
    clear(pairsWindows, h("h3", { class: "section" }, `Estabilidade em blocos cronológicos · ${names.get(row.left)} × ${names.get(row.right)}`), table([
      { label: "Início UTC", value: (w) => w.start }, { label: "Fim UTC", value: (w) => w.end },
      { label: "Spearman", num: true, value: (w) => fmt.num(w.value, 3) }, { label: "Pares", num: true, value: (w) => fmt.int(w.n_pairs) },
      { label: "Motivo", value: (w) => w.reason || "Exploratória" },
    ], timeline.windows));
  }
  // --- protocolo registrado e candle ------------------------------------------------------------------------
  let protocolId = null, protocolReceiptKey = null, protocolBusy = false;
  const studyUrl = (path) => `/api/studies/${encodeURIComponent(opened.study_id)}${path}${path.includes("?") ? "&" : "?"}revision=${opened.revision}`;
  async function protocolTemplate() {
    try { protocolText.value = JSON.stringify(await api(studyUrl("/protocol-template")), null, 1); protocolStatus.textContent = "Modelo gerado: terços cronológicos, horizontes 1 e 6. Edite antes de registrar; registrar fixa a família."; }
    catch (error) { protocolStatus.textContent = `Modelo indisponível: ${error.message}`; }
  }
  async function loadProtocolFile() {
    const file = protocolFile.files && protocolFile.files[0];
    protocolFile.value = "";
    if (!file) return;
    if (file.size > 1024 * 1024) { protocolStatus.textContent = "Protocolo excede 1 MiB."; return; }
    protocolText.value = await file.text(); protocolStatus.textContent = `${file.name} carregado; confira e registre.`;
  }
  async function protocolRegister() {
    let definition;
    try { definition = JSON.parse(protocolText.value); } catch { protocolStatus.textContent = "Protocolo não é JSON válido."; return; }
    protocolBusy = true; setButtons(); protocolStatus.textContent = "Registrando família e janelas…";
    try {
      const result = await api(studyUrl("/protocols"), { method: "POST", body: { definition } });
      protocolId = result.protocol_id; protocolReceiptKey = null; clear(protocolResult);
      protocolStatus.textContent = `Protocolo ${protocolId.slice(0, 12)} registrado (${definition.name} r${definition.revision}). Avaliar é uma ação separada; o relatório de origem já foi exposto.`;
    } catch (error) { protocolStatus.textContent = `Protocolo não registrado: ${error.message}`; }
    finally { protocolBusy = false; setButtons(); }
  }
  async function protocolEvaluate() {
    const key = protocolKey.value.trim();
    if (!protocolId) { protocolStatus.textContent = "Registre o protocolo JSON para esta análise primeiro."; return; }
    if (!/^[A-Za-z0-9-]+$/.test(key)) { protocolStatus.textContent = "Chave: letras, números e hífen."; protocolKey.focus(); return; }
    protocolBusy = true; setButtons(); protocolStatus.textContent = "Avaliando família, cortes temporais e bootstrap; a admissão já fica no ledger…";
    try {
      const result = await api(studyUrl(`/protocols/${encodeURIComponent(protocolId)}/evaluate`), { method: "POST", body: { key } });
      protocolReceiptKey = key; renderEvaluation(result);
      protocolStatus.textContent = `Avaliação salva no ledger: ${result.tests_counted} testes com Bonferroni · recibo ${result.receipt_sha256.slice(0, 12)}. Sem qualificação de previsão nem reserva inédita.`;
    } catch (error) { protocolStatus.textContent = `Avaliação não concluída: ${error.message}. O acesso permanece no ledger.`; }
    finally { protocolBusy = false; setButtons(); }
  }
  function renderEvaluation(result) {
    const names = new Map(((opened && opened.report && opened.report.channels) || []).map((c) => [c.id, `${c.name} · ${c.timeframe}`]));
    clear(protocolResult, table([
      { label: "Canal", value: (r) => names.get(r.channel_id) || r.channel_id }, { label: "Horizonte", num: true, value: (r) => r.horizon },
      { label: "Janela", value: (r) => r.role }, { label: "Efeito", num: true, value: (r) => fmt.num(r.effect, 3) },
      { label: "IC", value: (r) => (r.ci_low === null || r.ci_low === undefined ? "—" : `${fmt.num(r.ci_low, 3)} a ${fmt.num(r.ci_high, 3)}`) },
      { label: "p ajustado", num: true, value: (r) => fmt.num(r.p_adjusted, 3) }, { label: "Pares", num: true, value: (r) => fmt.int(r.n_pairs) },
      { label: "Expurgados", num: true, value: (r) => fmt.int(r.purged_boundary) },
      { label: "Estado", wrap: true, value: (r) => [r.status, r.blocked_reason, ...(r.reason_codes || [])].filter(Boolean).join(" · ") },
    ], result.results),
    h("p", { class: "hint muted section" }, "Consistente nas três janelas registradas: " + (result.stability.filter((x) => x.consistent_across_registered_windows).map((x) => `${names.get(x.channel_id) || x.channel_id} h${x.horizon}`).join(", ") || "nenhum par canal × horizonte")),
    h("ul", { class: "hint muted" }, result.limitations.map((text) => h("li", {}, text))));
  }
  async function inspectCandle(index) {
    if (!opened || !opened.report) { clear(candleResult, h("p", { class: "muted" }, "Abra um estudo gravado para inspecionar candles.")); return; }
    if (!Number.isInteger(index) || index < 0) { clear(candleResult, h("p", { class: "muted" }, "Índice inteiro a partir de 0.")); return; }
    candleIndex.value = String(index);
    const reading = ++candleRequest;
    const study = opened;
    try {
      const c = await api(studyUrl(`/candle/${index}${linkedRun ? `?run=${encodeURIComponent(linkedRun)}` : ""}`));
      if (reading !== candleRequest || opened !== study || disposed) return;
      const precision = chartPriceDecimals(chartData?.bars || [c.price]);
      const price = [["open", "Abertura"], ["high", "Máxima"], ["low", "Mínima"], ["close", "Fechamento"]]
        .map(([key, label]) => `${label} ${fmt.num(c.price[key], precision)}`).join(" · ");
      const angular = new Map();
      const ordinary = c.channels.filter((channel) => {
        const name = angularChannelName(channel);
        if (name === null) return true;
        if (!angular.has(name) || channel.angular) angular.set(name, channel);
        return false;
      });
      clear(candleResult, h("dl", { class: "kv" },
          h("dt", {}, "Candle"), h("dd", {}, `#${c.index} · fechamento ${c.close_utc} (UTC) · ${c.symbol} ${c.timeframe}`),
          h("dt", {}, "Preço"), h("dd", {}, price),
          h("dt", {}, "Sessão"), h("dd", {}, `${c.market_session || "—"} · ${c.calendar_basis}`),
          h("dt", {}, "Perspectiva"), h("dd", {}, c.timeline_basis)),
        angular.size ? h("div", { class: "angular-candle-values", "aria-label": "Angulação no candle" },
          [...angular].map(([name, channel]) => h("dl", { class: "angular-candle-value" },
            h("dt", {}, name), h("dd", {}, channel.angular ? [directionBadge(channel.angular), " · ", channel.angular.event ? tailLabel(channel.angular.event) : "Sem entrada na cauda"] : channel.state),
            [["Ângulo", "angle"], ["Desvio", "deviation"], ["Média", "mean"]].map(([label, key]) => [
              h("dt", {}, label), h("dd", {}, channel.angular?.[key] == null ? "—" : `${fmt.signed(channel.angular[key])}°`),
            ])))) : null,
        ordinary.length ? table([
          { label: "Série / TF", value: (x) => `${x.name} · ${x.timeframe}` }, { label: "Valor", num: true, value: (x) => (typeof x.value === "number" && x.value !== 0 && Math.abs(x.value) < 0.01 ? x.value.toPrecision(4) : fmt.num(x.value, 4)) },
          { label: "Unidade", value: (x) => x.unit || "—" }, { label: "Disponível / fechamento", value: (x) => x.source_end || x.observation_time || "—" },
          { label: "Estado", value: (x) => x.state || "—" }, { label: "Recebimento comprovado", value: (x) => (x.historical_receipt_proven ? "sim" : "não") },
        ], ordinary) : null,
        h("p", { class: "hint muted" }, `Recebidos neste candle: ${c.received_events.length} · janelas de publicação: ${c.publication_windows.length} · períodos de fonte ativos: ${c.source_periods.length}. Causa do preço: não inferida.`),
        c.execution ? executionView(c.execution) : null);
      renderReceipts();
    } catch (error) {
      if (reading === candleRequest && opened === study && !disposed) clear(candleResult, h("p", { class: "muted" }, `Candle indisponível: ${error.message}`));
    }
  }

  // --- execução vinculada e cronologia dos recibos ---------------------------------------------------------
  let linkedRun = null, pendingRunSnapshot = null, runRows = [], receiptsPage = 0;
  async function listRuns() {
    try {
      const data = await api("/api/studies/runs");
      if (!data.available) { runStatus.textContent = data.message || "Base indisponível."; return; }
      runRows = data.items;
      clear(runSelect, runRows.length ? runRows.map((r) => h("option", { value: r.run_id }, `${r.robot_key} · ${r.symbol} · ${r.timeframe} · ${r.created_at} · ${r.run_id.slice(0, 8)}`))
        : h("option", { value: "" }, "Nenhuma execução gravada"));
      runStatus.textContent = "Até 50 execuções recentes. Escolha a mesma grade e snapshot da análise; vínculo incompatível é recusado.";
    } catch (error) { runStatus.textContent = `Execuções indisponíveis: ${error.message}`; }
  }
  function analyzeRun() {
    const run = runRows.find((r) => r.run_id === runSelect.value);
    if (!run) { runStatus.textContent = "Liste e escolha uma execução."; return; }
    const row = inventory.find((r) => r.symbol === run.symbol && r.timeframe_name === run.timeframe);
    if (!row) { runStatus.textContent = `A série ${run.symbol} ${run.timeframe} não está no inventário desta base.`; return; }
    series.value = `${row.symbol}|${row.timeframe_name}`; describeSeries(row, inventory.basis);
    pendingRunSnapshot = run.run_id;
    runStatus.textContent = `Analisando o snapshot da execução ${run.run_id.slice(0, 8)} (sem capturar outro). Salve o resultado e vincule a execução.`;
    compute();
  }
  async function linkRun() {
    const runId = runSelect.value;
    if (!runId) { runStatus.textContent = "Liste e escolha uma execução."; return; }
    if (!opened || !opened.report) { runStatus.textContent = "Abra o estudo gravado da mesma análise antes de vincular."; return; }
    runStatus.textContent = "Conciliando observações do run com o snapshot da grade principal…";
    try {
      const v = await api(studyUrl(`/execution?run=${encodeURIComponent(runId)}`));
      linkedRun = runId; setButtons();
      runStatus.textContent = `Execução ${runId.slice(0, 8)} vinculada: ${v.events} observação(ões) em ${v.candles_with_events.length} candle(s)` +
        `${v.outside_or_after_cut ? `, ${v.outside_or_after_cut} fora da grade ou depois do corte` : ""} · base ${v.observation_basis} · moeda ${v.currency || "não declarada"} · recibo ${v.receipt_sha256.slice(0, 12)}. ${v.limitations.join(" ")}`;
      if (v.candles_with_events.length) inspectCandle(v.candles_with_events[0]);
    } catch (error) { linkedRun = null; setButtons(); runStatus.textContent = `Execução não vinculada: ${error.message}`; }
  }
  const KIND_LABEL = { entry: "Entrada", exit: "Saída", mark: "Marcação", partial: "Parcial" };
  const PHASE_LABEL = { open: "Abertura", intrabar: "Intrabar", close: "Fechamento" };
  const CAPITAL_LABEL = { account_balance: "Saldo", floating_equity: "Patrimônio", performance_equity: "Patrimônio em cotas" };
  function executionView(x) {
    const capital = Object.entries(x.capital || {}).map(([k, v]) => `${CAPITAL_LABEL[k] || k}: ${fmt.num(v, 2)}`).join(" · ");
    return [h("h3", { class: "section" }, `Execução ${x.run_id.slice(0, 8)} neste candle`),
      x.events.length ? table([
        { label: "Evento observado / modelo", value: (e) => KIND_LABEL[e.kind] || e.kind || "—" }, { label: "Fase", value: (e) => PHASE_LABEL[e.phase] || e.phase || "—" },
        { label: "Preço fill", num: true, value: (e) => fmt.num(e.fill_price, 2) }, { label: "Volume fill", num: true, value: (e) => fmt.num(e.fill_volume, 2) },
        { label: "SL inicial gravado", num: true, value: (e) => fmt.num(e.initial_stop_price, 2) }, { label: "TP inicial gravado", num: true, value: (e) => fmt.num(e.initial_target_price, 2) },
        { label: "Resultado acumulado", num: true, value: (e) => fmt.num(e.net_pnl, 2) }, { label: "Disponibilidade do produtor", value: (e) => e.available_at_utc },
      ], x.events) : h("p", { class: "muted" }, "Sem observação da execução neste candle."),
      h("p", { class: "hint muted" }, `Capital gravado: ${capital || "sem registro neste candle"}${x.currency ? ` (${x.currency})` : ""} · base ${x.observation_basis === "modeled_execution_order" ? "sequência do modelo" : x.observation_basis} · sem aceite operacional.`)];
  }
  // "Cronologia das fontes" do Tk: recibos dos canais vinculados, 50 por página; a linha leva ao candle.
  function renderReceipts() {
    const report = opened && opened.report;
    const rows = report ? report.channels.flatMap((c) => (c.receipt_events || []).map((e) => ({ c, e }))) : [];
    if (!rows.length) { clear(receiptsBox); return; }
    const pages = Math.max(1, Math.ceil(rows.length / 50));
    receiptsPage = Math.min(receiptsPage, pages - 1);
    const key = report.selection.timeline_basis === "publication" ? "publication_bar_index" : "receipt_bar_index";
    clear(receiptsBox, h("h3", { class: "section" }, "Cronologia das fontes"),
      h("div", { class: "toolbar" },
        h("button", { disabled: receiptsPage === 0, onclick: () => { receiptsPage -= 1; renderReceipts(); } }, "← Recibos"),
        h("button", { disabled: receiptsPage + 1 >= pages, onclick: () => { receiptsPage += 1; renderReceipts(); } }, "Recibos →"),
        h("span", { class: "hint muted" }, `${rows.length} recibos · página ${receiptsPage + 1} de ${pages}`)),
      table([
        { label: "Série", value: ({ c }) => c.name }, { label: "Disponibilidade", value: ({ e }) => e.available_at },
        { label: "Valor", num: true, value: ({ e }) => fmt.num(e.value, 4) }, { label: "Revisão", value: ({ e }) => e.revision ?? "—" },
        { label: "Candle", value: ({ e }) => (e[key] === null || e[key] === undefined ? "fora" : h("button", { class: "link", onclick: () => inspectCandle(e[key]) }, String(e[key]))) },
        { label: "Estado", value: ({ e }) => e.state },
      ], rows.slice(receiptsPage * 50, (receiptsPage + 1) * 50)));
  }

  async function importSnapshot() {
    const file = snapshotInput.files && snapshotInput.files[0];
    snapshotInput.value = "";
    if (!file) return;
    const row = current();
    if (!row) { linkStatus.textContent = "Escolha a série do ativo antes de vincular."; return; }
    if (links.length && linkTarget !== row.symbol) { linkStatus.textContent = `Os vínculos pertencem a ${linkTarget}; retire-os antes de mudar a associação.`; return; }
    const relationship = linkRelation.value.trim();
    if (!relationship) { linkStatus.textContent = "Descreva o vínculo antes de importar."; return; }
    if (file.size > 64 * 1024 * 1024) { linkStatus.textContent = "Snapshot excede 64 MiB; exporte uma janela menor antes de importar."; return; }
    linkStatus.textContent = "Importando snapshot existente; nada é coletado nem classificado…";
    try {
      const result = await api("/api/studies/link-snapshot", { method: "POST", body: { snapshot: await file.text() } });
      const item = { manifest_id: result.manifest_id, features: result.features, relationship };
      if (!links.find((l) => JSON.stringify(l) === JSON.stringify(item))) links.push(item);
      linkTarget = row.symbol; saveLinks(); renderLinks();
      linkStatus.textContent = `Snapshot ${result.symbol} ${result.timeframe} (${result.manifest_id.slice(0, 12)}) importado e vinculado a ${row.symbol}. Use Calcular estudo para incluir no relatório.`;
    } catch (error) { linkStatus.textContent = `Snapshot não vinculado: ${error.message}`; }
  }

  function renderStored() {
    if (!storedCatalog.length) { clear(storedList, h("p", { class: "muted" }, "Nenhuma versão gravada nesta base.")); return; }
    clear(storedList, storedCatalog.map((item) => {
      const key = JSON.stringify([item.feature_id, item.algorithm_version]);
      const name = item.name_status === "UNVERIFIED_LEGACY_NAME" ? "Nome não verificável" : item.name || item.feature_id;
      return h("label", { title: `${item.feature_id} @ ${item.algorithm_version} · ${item.origin} · ${item.metadata_state} · unidade ${item.unit || "não declarada"}` },
        h("input", { type: "checkbox", checked: storedKeys.has(key), onchange: (e) => {
          if (e.target.checked) storedKeys.add(key); else storedKeys.delete(key);
          writePref({ stored_features: [...storedKeys].map((k) => JSON.parse(k)) });
        } }), name, h("span", { class: "muted" }, ` ${item.feature_id} @ ${item.algorithm_version} · ${item.family || "—"}`));
    }));
  }

  function renderCompare() {
    if (!catalog) return;
    clear(compareList, catalog.strategies.map((item) => h("label", { title: `padrão ${JSON.stringify(item.params)} · aquecimento ${item.warmup} barras` },
      h("input", { type: "checkbox", checked: compareKeys.has(item.key), onchange: (e) => {
        if (e.target.checked) compareKeys.add(item.key); else compareKeys.delete(item.key);
        writePref({ compare: [...compareKeys] });
      } }), `${item.name}`, h("span", { class: "muted" }, ` ${item.key} · padrão`))));
  }

  function inStudyContext({ id }) {
    const scope = plotCatalog.get(id)?.pilot;
    const row = current();
    return !scope || (row?.symbol === scope.symbol && row.timeframe_name === scope.timeframe);
  }

  function renderFeatures() {
    const available = catalog.indicators.filter(inStudyContext);
    pilot.hidden = !available.some(({ id }) => plotCatalog.get(id)?.angular_output);
    picker.render(available.map((ind) => {
      const plot = plotCatalog.get(ind.id);
      const formula = `v${ind.algorithm_version} · aquecimento ${ind.warmup} ${ind.warmup_unit} · ${ind.formula}`;
      return { id: ind.id, label: ind.name, unit: ind.unit, group: ind.family, ...plot,
        plot: plot?.plot || "study", detail: plot?.plot ? formula : `${formula} · Somente no estudo calculado` };
    }));
    updateIndicatorStatus();
  }

  function updateIndicatorStatus() {
    const row = current();
    const frozen = chartData?.kind === "report";
    const limit = catalog?.limits.features || 8;
    loadPreview.disabled = !row || previewAuto.checked || frozen || Boolean(job) || submitting;
    previewAuto.disabled = !row || frozen || Boolean(job) || submitting;
    const previewable = catalog?.indicators.filter((ind) => inStudyContext(ind) && plotCatalog.get(ind.id)?.plot) || [];
    const chosen = previewable.filter(({ id }) => selected.has(id)).length;
    allPreview.checked = previewable.length > 0 && chosen === previewable.length;
    allPreview.indeterminate = chosen > 0 && !allPreview.checked;
    pilot.disabled = Boolean(job) || submitting;
    allPreview.disabled = !row || frozen || !previewable.length || Boolean(job) || submitting;
    previewMode.hidden = !frozen;
    previewMode.disabled = !row || Boolean(job) || submitting;
    runButton.disabled = Boolean(job) || submitting || selected.size > limit;
    picker.update(selected);
    const pending = !frozen && !previewAuto.checked &&
      (previewApplied.size !== selected.size || [...selected].some((id) => !previewApplied.has(id)));
    const studyOnly = [...selected].filter((id) => !plotCatalog.get(id)?.plot).length;
    indicatorStatus.textContent = `${selected.size} selecionados · estudo até ${limit}` +
      (studyOnly ? ` · ${studyOnly} apenas no cálculo` : "") +
      (frozen ? " · resultado congelado exibido" : pending ? " · use Carregar" : "");
  }

  function selectIndicators(ids, checked) {
    for (const id of ids) {
      if (checked) selected.add(id);
      else selected.delete(id);
    }
    writePref({ features: [...selected] });
    updateIndicatorStatus();
    if (previewAuto.checked && chartData?.kind !== "report" && !job && !submitting) schedulePreview();
  }

  function schedulePreview() {
    clearTimeout(previewTimer);
    // A seleção mais recente vale também durante o intervalo de debounce.
    preview?.abort();
    previewTimer = setTimeout(() => drawPreview(current(), selected), 120);
  }

  function showPreview() {
    if (notes.dirty) { toast("Salve as anotações antes de abrir a prévia da base.", "bad"); return; }
    drawPreview(current(), selected);
  }

  allPreview.addEventListener("change", () => {
    const ids = catalog.indicators.filter((ind) => inStudyContext(ind) && plotCatalog.get(ind.id)?.plot).map(({ id }) => id);
    selectIndicators(ids, allPreview.checked);
    if (!previewAuto.checked) drawPreview(current(), selected);
  });

  previewAuto.addEventListener("change", () => {
    writePref({ autoIndicators: previewAuto.checked });
    clearTimeout(previewTimer);
    if (previewAuto.checked) schedulePreview();
    else if (preview) {
      preview.abort();
      chartMeta.textContent = "Carregamento automático desativado. Use Carregar para aplicar a seleção.";
    }
    updateIndicatorStatus();
  });
  function redrawCurrent() {
    if (!chartData) return;
    const range = chart.timeScale().getVisibleLogicalRange();
    drawIndicators();
    if (range) chart.timeScale().setVisibleLogicalRange(range);
  }
  grouped.addEventListener("change", () => {
    writePref({ groupIndicators: grouped.checked });
    redrawCurrent();
    chartScroll.scrollTop = 0;
  });

  // --- gráfico -------------------------------------------------------------------------------------------
  function ensureChart() {
    if (chart) return;
    const c = chartColors();
    // Tamanho controlado aqui (sem autoSize): o gráfico recebe a altura final antes dos dados e desenha uma vez,
    // em vez de desenhar no tamanho antigo e de novo quando o ResizeObserver percebe a mudança.
    chart = window.LightweightCharts.createChart(chartBox, {
      width: chartBox.clientWidth, height: chartBox.clientHeight, crosshair: { mode: 0 },
      ...chartOptions(c),
    });
    candles = chart.addSeries(window.LightweightCharts.CandlestickSeries, { upColor: c.up, downColor: c.down, borderUpColor: c.up, borderDownColor: c.down, wickUpColor: c.up, wickDownColor: c.down });
    indicatorChart = createIndicatorChart({ chart, chartBox, chartScroll, paneJump, jumpControl, angularReadout, angularView,
      onAngularEvent: (event, index) => { angularSelected = event ? { source: event.source, index } : null; renderAngularEventRows(); },
      onLayout: () => notes.refreshPane() });
    indicatorChart.setPriceSeries(candles);
    // Duplo clique leva ao candle (como no Tk); não durante uma ferramenta de anotação nem na prévia da base.
    chart.subscribeDblClick((param) => {
      if (!param || param.logical === undefined || param.logical === null || param.paneIndex !== candles.getPane().paneIndex() || chartBox.classList.contains("annotating")) return;
      if (!opened || !opened.report || chartBox.dataset.loaded !== `study|${opened.report.analysis_id}`) return;
      inspectCandle(Math.round(param.logical));
      candleBox.scrollIntoView({ block: "nearest" });
    });
    let pending = 0;
    resizer = new ResizeObserver(() => {
      cancelAnimationFrame(pending);
      pending = requestAnimationFrame(() => {
        const w = chartBox.clientWidth, h = chartBox.clientHeight;
        if (chart && (w !== size.w || h !== size.h)) {
          size = { w, h };
          chart.resize(w, h);
          indicatorChart.refreshEventCursor();
        }
      });
    });
    resizer.observe(chartBox);
  }
  function resetLines() {
    indicatorChart?.reset();
    chartData = null;
    volumeStatus.hidden = true;
  }

  function message(text) { chartMsg.textContent = text || ""; chartMsg.hidden = !text; }

  function drawIndicators() {
    const { bars: drawnBars, indicators, angularLinks } = chartData;
    const decimals = chartPriceDecimals(drawnBars);
    candles.applyOptions({ priceFormat: { type: "price", precision: decimals, minMove: 10 ** -decimals } });
    indicatorChart.draw(indicators, drawnBars, grouped.checked, decimals, styleOrder, angularLinks);
    // O mapa de anotações precisa refletir as instâncias atuais das séries depois de mudar o layout.
    notes.refreshSeriesVisibility();
    const note = [...new Set(indicators.map(realVolumeStatus).filter(Boolean))].join(" ");
    volumeStatus.textContent = note;
    volumeStatus.hidden = !note;
    const w = chartBox.clientWidth, h = chartBox.clientHeight;
    if (w !== size.w || h !== size.h) { size = { w, h }; chart.resize(w, h); }
    updateIndicatorStatus();
  }

  // A prévia usa a API de gráfico, com abertura no relógio da base. O relatório congelado usa fechamento UTC.
  async function drawPreview(row, wanted) {
    if (!row || job || submitting || disposed) return;
    clearTimeout(previewTimer);
    const mine = ++seq;
    preview?.abort();
    const controller = new AbortController();
    preview = controller;
    const nextApplied = new Set(wanted);
    chartMeta.textContent = "Carregando barras e indicadores da base…";
    try {
      const ids = [...wanted].filter((id) => plotCatalog.get(id)?.plot);
      const params = new URLSearchParams({ symbol: row.symbol, timeframe: row.timeframe_name,
        count: String(Math.min(5000, Number(bars.value) || 500)), source: "base", indicators: ids.join(",") });
      const period = dates.body();
      for (const k of ["date_from", "date_to"]) if (period[k]) params.set(k, period[k]);
      const data = await api(`/api/chart/bars?${params}`, { signal: controller.signal });
      if (mine !== seq || controller.signal.aborted) return;
      ensureChart();
      const sameWindow = chartData?.kind === "preview" && chartBox.dataset.loaded === `preview|${data.symbol}|${data.timeframe}`;
      const range = sameWindow && chartData.bars.length === data.bars.length ? chart.timeScale().getVisibleLogicalRange() : null;
      notes.detach("Prévia da base. Salve ou reabra um estudo para anotar.");
      indicatorChart.setHidden([]);
      angularRows = [];
      angularEvents.hidden = angularOutcomes.hidden = true;
      if (!sameWindow) indicatorChart.clearEvent();
      chartData = { kind: "preview", bars: data.bars, indicators: data.indicators };
      previewApplied = nextApplied;
      writePref({ previewFeatures: [...previewApplied] });
      message("");
      candles.setData(data.bars.map(({ time, open, high, low, close }) => ({ time, open, high, low, close })));
      drawIndicators();
      if (range) chart.timeScale().setVisibleLogicalRange(range);
      else { chart.timeScale().fitContent(); chartScroll.scrollTop = 0; }
      chartMeta.textContent = `Prévia: ${data.symbol} · ${data.timeframe} · ${data.bars.length} barras da base · eixo: abertura no relógio ${data.clock}.`;
      chartBox.dataset.loaded = `preview|${data.symbol}|${data.timeframe}`;
      setButtons();
    } catch (error) {
      if (mine !== seq || controller.signal.aborted || error.name === "AbortError") return;
      if (chartData?.kind !== "report") {
        if (chart) { candles.setData([]); resetLines(); }
        delete chartBox.dataset.loaded;
        message(error.message);
      } else toast(error.message, "bad");
      chartMeta.textContent = "Falha ao carregar a prévia.";
      setButtons();
    } finally {
      if (preview === controller) preview = null;
    }
  }

  function drawReport(report, label) {
    ensureChart(); message("");
    angularRows = [];
    angularEvents.hidden = angularOutcomes.hidden = true;
    indicatorChart.clearEvent();
    const times = report.times.map(epoch);
    const drawnBars = report.prices.map(([open, high, low, close], i) => ({ time: times[i], open, high, low, close }));
    chartData = { kind: "report", bars: drawnBars, indicators: studyChartChannels(report, times, plotCatalog),
      angularLinks: report.angular_lag_links };
    indicatorChart.setHidden([]);
    candles.setData(drawnBars.map((bar) => (bar.open === null ? { time: bar.time } : bar)));
    drawIndicators();
    chart.timeScale().fitContent();
    chartScroll.scrollTop = 0;
    const pop = report.populations[0], several = report.populations.length > 1;
    const clockLabel = pop.clock.broker_timezone ? `${pop.clock.broker_timezone}, horário sazonal` : `offset ${pop.clock.broker_utc_offset_hours} h`;
    chartMeta.textContent = `${label}: ${report.symbol} · grade ${report.grid_timeframe}${several ? " (" + report.populations.map((p) => p.timeframe).join(", ") + ")" : ""} · ${report.times.length} barras fechadas até o corte · eixo: fechamento nominal em UTC (relógio da base ${pop.clock.storage_basis}, ${clockLabel}).`;
    chartBox.dataset.loaded = `study|${report.analysis_id}`;
    return { times };
  }

  // --- estado por barra: da contagem WARMUP do registro, dos nulos e do corte -------------------------------
  function strip(ch) {
    const warm = (ch.states && ch.states.WARMUP) || 0;
    const kinds = ch.values.map((v, i) => (!ch.eligibility.eligible ? "inelegivel" : i < warm && v === null ? "aquecimento" : v === null ? "sem_dado" : "confirmado"));
    const runs = [];
    for (const kind of kinds) { const last = runs[runs.length - 1]; if (last && last.kind === kind) last.n += 1; else runs.push({ kind, n: 1 }); }
    const fill = { confirmado: "good", aquecimento: "warn", sem_dado: "bad", inelegivel: "muted" };
    return h("div", { class: "state-strip", role: "img", "aria-label": runs.map((r) => `${r.kind} ${r.n}`).join(", ") },
      runs.map((r) => h("span", { title: `${r.kind.replace("_", " ")}: ${r.n} barra(s)`, style: `flex:${r.n};background:var(--${fill[r.kind]})` })));
  }

  // O gráfico sai neste quadro; identidade e tabelas de canais (centenas de nós) entram no quadro seguinte, para o
  // layout delas não cair dentro do desenho do gráfico. Um desenho mais novo cancela a montagem pendente.
  function renderResult(report, extra = {}) {
    const drawn = drawReport(report, extra.study ? `Estudo ${extra.study.study_id} r${extra.study.revision}` : "Resultado calculado (não salvo)");
    const token = ++panelToken;
    requestAnimationFrame(() => setTimeout(() => { if (token === panelToken) buildPanels(report, extra); }, 0));
    return drawn;
  }

  function buildPanels(report, extra) {
    const pop = report.populations[0];
    const quality = pop.quality && pop.quality.capabilities ? Object.entries(pop.quality.capabilities).map(([k, v]) => `${k}: ${v.state}`) : [];
    const forming = pop.selected_rows - pop.closed_rows;
    clear(identity, h("h3", {}, "Identidade e fonte"), h("dl", { class: "kv" },
      h("dt", {}, "analysis_id"), h("dd", { class: "mono" }, report.analysis_id),
      extra.study ? [h("dt", {}, "Estudo"), h("dd", {}, `${extra.study.title} · ${extra.study.study_id} · revisão ${extra.study.revision} · salvo ${fmt.dateTime(extra.study.created_at)}`)] : [],
      h("dt", {}, "Produtor"), h("dd", {}, `${report.angular_integrity_sha256 ? "laboratory.angular.analyze" : "laboratory.service.analyze"} · laboratório v${report.laboratory_version} · fórmulas ${short(report.formula_source_sha256)}`),
      h("dt", {}, "Timeframes"), h("dd", {}, report.populations.map((p) => `${p.timeframe}: ${p.closed_rows} barras fechadas`).join(" · ") + ` · grade ${report.grid_timeframe}`),
      h("dt", {}, report.selection.strategies ? "Estratégias" : "Estratégia"), h("dd", {}, report.selection.strategies
        ? report.selection.strategies.map((item) => `${item.key} ${JSON.stringify(item.params)}`).join(" · ") + " · comparação de intenções, não trades, fills nem PnL"
        : report.selection.strategy ? `${report.selection.strategy.key} ${JSON.stringify(report.selection.strategy.params)} · intenções do gerador, não trades, fills nem PnL` : "nenhuma"),
      report.selection.linked_sources ? [h("dt", {}, "Fontes vinculadas"), h("dd", { class: "mono" }, report.selection.linked_sources.map((l) => `${String(l.manifest_id).slice(0, 12)} · ${l.features.map(([id, v]) => `${id}@${v}`).join(", ")}`).join(" · ") + ` · perspectiva ${report.selection.timeline_basis}`)] : [],
      report.selection.stored_features ? [h("dt", {}, "Fatos gravados"), h("dd", { class: "mono" }, report.selection.stored_features.map(([id, version]) => `${id} @ ${version}`).join(" · "))] : [],
      h("dt", {}, "Snapshot (store)"), h("dd", { class: "mono" }, report.selection.manifests.join(", ")),
      h("dt", {}, "Corte (as_of)"), h("dd", {}, report.selection.as_of),
      h("dt", {}, "Janela congelada"), h("dd", {}, `${pop.first_open_utc} → ${pop.last_close_utc} (UTC) · ${pop.closed_rows} barras fechadas` + (forming > 0 ? ` · ${forming} barra(s) depois do corte ou em formação excluída(s)` : "")),
      extra.window ? [h("dt", {}, "Pedido"), h("dd", {}, `${extra.window.requested_bars} barras de ${fmt.int(extra.window.series_rows)} gravadas · ${extra.window.start} → ${extra.window.end} (relógio da base)` + (extra.window.reduced ? " · série menor que o pedido: janela reduzida ao histórico inteiro" : ""))] : [],
      h("dt", {}, "Fonte"), h("dd", {}, `${pop.source.provider} · namespace ${pop.source.namespace} · servidor ${pop.source.server || "não declarado"} (${pop.source.server_status || "—"}) · ${pop.source.derivation}`),
      h("dt", {}, "Relógio"), h("dd", {}, pop.clock.broker_timezone
        ? `gravação ${pop.clock.storage_basis} · ${pop.clock.broker_timezone} · aberturas UTC congeladas`
        : `gravação ${pop.clock.storage_basis} · offset ${pop.clock.broker_utc_offset_hours} h (${pop.clock.offset_state})`),
      h("dt", {}, "Qualidade da fonte"), h("dd", {}, quality.join(" · ") || "—"),
      h("dt", {}, "Qualificação"), h("dd", {}, "Exploratório: disponibilidade histórica não comprovada, observações não independentes, sem aceite operacional.")));
    const columns = [
      { label: "TF", value: (c) => c.timeframe }, { label: "Canal", value: (c) => c.name }, { label: "Parâmetros", value: (c) => Object.entries(c.parameters).map(([k, v]) => `${k}=${v}`).join(", ") },
      { label: "Unidade", value: (c) => c.unit }, { label: "Versão", value: (c) => c.algorithm_version },
      { label: "Aquec.", num: true, value: (c) => fmt.int(c.warmup) },
      { label: "Estados", value: (c) => Object.entries(c.states).map(([k, v]) => `${k} ${v}`).join(", ") },
      { label: "Valores", num: true, value: (c) => `${fmt.int(c.available)}/${fmt.int(c.total)}` }, { label: "Cobertura", num: true, value: (c) => fmt.pct(c.coverage) },
      { label: "Elegibilidade", value: (c) => `${c.eligibility.status}${c.eligibility.eligible ? "" : " (inelegível)"}` },
      { label: "Estado por barra", value: (c) => strip(c) },
      { label: "Diagnóstico", wrap: true, value: (c) => (c.diagnosis ? `${c.diagnosis.message} ${c.diagnosis.action}` : "—") },
      { label: "Desenho", value: (c) => (extra.study ? notes.seriesCell(c.id) : "—") },
    ];
    clear(channelsBox, h("h3", { class: "section" }, "Canais"),
      h("p", { class: "hint muted" }, "Faixa por barra: verde = valor confirmado (barra fechada até o corte), amarelo = aquecimento do indicador, vermelho = falta de dado, cinza = série inelegível. Barras depois do corte não entram no estudo."),
      report.selection.linked_sources ? h("p", { class: "notice" }, `Fontes vinculadas por associação declarada (${report.selection.linked_sources.map((l) => l.relationship).join("; ")}), não por equivalência de instrumento. Perspectiva: ${report.selection.timeline_basis === "publication" ? "publicação retrospectiva — usa o que só se soube depois" : "recebimento no candle"}. Cada observação é um pulso; o valor não é carregado de um candle ao outro.`) : null,
      report.selection.stored_features ? h("p", { class: "notice" }, "Canais armazenados usam fatos/versões congelados e a disponibilidade declarada em cada decisão; não são recalculados. Preços e fórmulas locais continuam descritivos. Correlação não é acerto, lucro nem regra de compra/venda.") : null,
      table(columns, report.channels));
    renderComparison(report);
    renderAngularEvents(report, Boolean(extra.study));
    renderAngularOutcomes(report.angular_outcomes);
  }

  function angularChannelName(channel) {
    if (!channel.id.startsWith("M15:angular.")) return null;
    return channel.name.replace(/^(Ângulo|Desvio angular) · /, "");
  }

  function openAngularCandle(index) {
    if (index == null || index < 0) return;
    inspectCandle(index);
    candleBox.scrollIntoView({ block: "nearest" });
  }

  function renderAngularEvents(report, saved) {
    const channels = new Map();
    for (const channel of report.channels.filter((item) => item.angular)) {
      const source = channel.parameters.source_indicator;
      if (!channels.has(source) || channel.feature.endsWith(".angle")) channels.set(source, channel);
    }
    angularEvents.hidden = !channels.size;
    angularSaved = saved;
    angularRows = [...channels].flatMap(([source, channel]) => channel.angular.flatMap((point, index) =>
      point?.event === 1 || point?.event === -1 ? [{ ...point, source, index }] : []));
    angularRows.sort((a, b) => b.index - a.index);
    renderAngularEventRows();
  }

  function renderAngularEventRows() {
    if (angularEvents.hidden) return;
    const current = (item) => item.index === angularSelected?.index && item.source === angularSelected?.source;
    const latest = angularRows.slice(0, 25);
    const pinned = latest.some(current) ? null : angularRows.find(current);
    const select = (item) => {
      if (angularView.settings().focus) angularView.selectFocus(item.source);
      indicatorChart.selectEvent(chartData.bars[item.index].time, item.source);
    };
    clear(angularEvents, h("h3", {}, "Eventos de angulação"),
      h("p", { class: "hint muted" }, `${angularRows.length} entradas nas caudas · últimas ${latest.length} · fechamento nominal UTC`),
      table([
        { label: "Fechamento UTC", value: (e) => fmt.dateTime(e.closed_at_utc) },
        { label: "Indicador", value: (e) => angularSources.get(e.source).label },
        { label: "Direção", value: directionBadge },
        { label: "Cauda", value: (e) => tailLabel(e.event) },
        { label: "Ângulo (°)", num: true, value: (e) => fmt.signed(e.angle) },
        { label: "Desvio (°)", num: true, value: (e) => fmt.signed(e.deviation) },
        { label: "Ações", value: (e) => h("span", { class: "angular-event-row-actions" },
          h("button", { class: "link", "aria-current": current(e) ? "true" : "false", onclick: () => {
            select(e);
            chartFrame.scrollIntoView({ block: "start" });
            chartScroll.focus({ preventScroll: true });
          } }, current(e) ? "Localizado no gráfico" : "Localizar no gráfico"),
          angularSaved ? h("button", { class: "link", onclick: () => { select(e); openAngularCandle(e.index); } }, "Ver candle") : null) },
      ], pinned ? [pinned, ...latest] : latest, { empty: "Nenhuma entrada nas caudas nesta janela." }));
  }

  function renderAngularOutcomes(rows) {
    angularOutcomes.hidden = !rows?.length;
    if (angularOutcomes.hidden) return;
    const sources = [...new Set(rows.map((row) => row.source))];
    const source = h("select", { "aria-label": "Grupo da resposta do preço" }, sources.map((id) =>
      h("option", { value: id }, angularSources.get(id)?.label ?? "Dois ou mais indicadores na mesma barra")));
    const horizon = h("select", { "aria-label": "Horizonte da resposta do preço" },
      [1, 4, 8].map((bars) => h("option", { value: bars }, `${bars * 15} min`)));
    horizon.value = "4";
    const labels = { up: "Aclive", down: "Declive", mixed: "Direções diferentes", flat: "Sem inclinação", reference: "Referência sem evento" };
    const result = h("div");
    function draw() {
      const selected = rows.filter((row) => row.source === source.value && row.horizon === Number(horizon.value));
      clear(result, table([
        { label: "Direção do evento", value: (row) => row.direction === "up" || row.direction === "down"
          ? directionBadge({ angle: row.direction === "up" ? 1 : -1 }) : labels[row.direction] },
        { label: "Barras", num: true, value: (row) => fmt.int(row.n) },
        { label: "Preço em alta", num: true, value: (row) => fmt.pct(row.up_rate) },
        { label: "Retorno mediano (pb)", num: true, value: (row) => row.median_return == null ? "—" : fmt.signed(row.median_return * 10000) },
        { label: "Viradas", num: true, value: (row) => row.reversal_n ? `${fmt.pct(row.reversal_rate)} · ${fmt.int(row.reversal_n)} barras elegíveis` : "—" },
      ], selected));
    }
    source.addEventListener("change", draw);
    horizon.addEventListener("change", draw);
    clear(angularOutcomes, h("summary", {}, "Resposta histórica do preço por direção angular"),
      h("p", { class: "hint muted" }, "Estatística descritiva da janela do estudo. A referência usa barras elegíveis sem evento. Virada é a inversão do retorno entre janelas de mesma duração antes e depois da barra. Lacunas e mudanças de dia UTC ficam de fora. Os horizontes podem se sobrepor."),
      h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Grupo", source),
        h("label", { class: "chip" }, "Horizonte", horizon)), result);
    draw();
  }

  // Comparação de intenções (selection.strategies): mesmas barras, TF, janela e corte para todas; contagens do
  // gerador e concordância sem defasagem entre pares do mesmo TF, como o relatório canônico as calcula.
  function renderComparison(report) {
    const listed = report.selection.strategies;
    if (!listed) { clear(comparisonBox); return; }
    const params = new Map(listed.map((item) => [item.key, item.params]));
    const rows = report.channels.filter((c) => c.rule === "candidate");
    const byId = new Map(rows.map((c) => [c.id, c]));
    const scope = report.selection.comparison || {};
    const pairs = (report.strategy_pairs || []).filter((p) => byId.has(p.left) && byId.has(p.right));
    const label = (id) => { const c = byId.get(id); return `${c.timeframe} ${c.feature.replace("strategy:", "")}`; };
    clear(comparisonBox, h("h3", { class: "section" }, "Comparação de estratégias"),
      h("p", { class: "hint muted" }, [scope.scope, scope.intention, scope.operation, scope.execution, scope.costs].filter(Boolean).join(" · ")),
      table([
        { label: "TF", value: (c) => c.timeframe }, { label: "Estratégia", value: (c) => `${c.name} (${c.feature.replace("strategy:", "")})` },
        { label: "Parâmetros", value: (c) => JSON.stringify(params.get(c.feature.replace("strategy:", "")) || c.parameters) },
        { label: "Aquec.", num: true, value: (c) => fmt.int(c.warmup) },
        { label: "Compra", num: true, value: (c) => (c.candidate_counts ? fmt.int(c.candidate_counts.long) : "—") },
        { label: "Venda", num: true, value: (c) => (c.candidate_counts ? fmt.int(c.candidate_counts.short) : "—") },
        { label: "Valores", num: true, value: (c) => `${fmt.int(c.available)}/${fmt.int(c.total)}` }, { label: "Cobertura", num: true, value: (c) => fmt.pct(c.coverage) },
        { label: "Elegibilidade", value: (c) => `${c.eligibility.status}${c.eligibility.eligible ? "" : " (inelegível)"}` },
        { label: "Diagnóstico", wrap: true, value: (c) => (c.diagnosis ? `${c.diagnosis.message} ${c.diagnosis.action}` : "—") },
      ], rows),
      pairs.length ? [h("p", { class: "hint muted section" }, "Concordância sem defasagem entre intenções do mesmo TF (descritiva: co-movimento, não previsão). Ativos = barras em que as duas têm intenção diferente de neutro."),
        table([
          { label: "Par", value: (p) => `${label(p.left)} × ${label(p.right)}` }, { label: "Pares", num: true, value: (p) => fmt.int(p.n_pairs) },
          { label: "Concordância", num: true, value: (p) => fmt.pct(p.agreement) }, { label: "Ativos", num: true, value: (p) => fmt.int(p.active_pairs) },
          { label: "Concordância ativa", num: true, value: (p) => fmt.pct(p.active_agreement) },
          { label: "Correlação", num: true, value: (p) => fmt.num(p.correlation, 3) },
          { label: "Estado", value: (p) => `${p.state}${p.reason ? " · " + p.reason : ""}` },
        ], pairs)] : h("p", { class: "hint muted" }, "Sem pares entre estratégias do mesmo TF nesta projeção (relatório completo em Exportar JSON)."));
  }

  function setButtons() {
    const running = Boolean(job) || submitting;
    stopButton.disabled = !running;
    dateFrom.disabled = dateTo.disabled = dates.select.disabled = running;
    updateIndicatorStatus();
    saveButton.disabled = running || !lastJob;
    reviseButton.disabled = running || !lastJob || !opened || !opened.study_id;
    verifyButton.disabled = running || !opened || !opened.report;
    exportLink.hidden = !opened || !opened.report;
    // Pares e relatório HTML valem para o estudo gravado que está desenhado, não para um resultado novo não salvo.
    const showingOpened = Boolean(opened && opened.report && chartBox.dataset.loaded === `study|${opened.report.analysis_id}`);
    pairsButton.disabled = running || !showingOpened || pairsBusy;
    pairsHtml.hidden = !showingOpened;
    for (const button of Object.values(protocolButtons)) button.disabled = running || !showingOpened || protocolBusy;
    protocolButtons.evaluate.disabled = protocolButtons.evaluate.disabled || !protocolId;
    protocolHtml.hidden = !showingOpened || !protocolReceiptKey;
    // O HTML leva a avaliação registrada e a execução vinculada quando existem (report --evaluation/--execution).
    const extras = linkedRun ? { run: linkedRun } : {};
    if (showingOpened && protocolReceiptKey) protocolHtml.href = `/api/studies/${encodeURIComponent(opened.study_id)}/report.html?${new URLSearchParams({ revision: String(opened.revision), protocol: protocolId, key: protocolReceiptKey, ...extras })}`;
    if (opened && opened.report) pairsHtml.href = `/api/studies/${encodeURIComponent(opened.study_id)}/report.html?${new URLSearchParams({ revision: String(opened.revision), ...extras })}`;
    runReceipt.hidden = !showingOpened || !linkedRun;
    if (showingOpened && linkedRun) runReceipt.href = studyUrl(`/execution.json?run=${encodeURIComponent(linkedRun)}`);
    if (opened && opened.report) exportLink.href = `/api/studies/${encodeURIComponent(opened.study_id)}/report.json?revision=${opened.revision}`;
  }

  // --- cálculo -------------------------------------------------------------------------------------------
  function abandon(note) {
    seq += 1;
    clearTimeout(previewTimer);
    preview?.abort();
    submitting = false;
    if (timer) { clearTimeout(timer); timer = null; }
    if (job) { api(`/api/studies/jobs/${job.job_id}`, { method: "DELETE" }).catch(() => {}); job = null; if (note) progress.textContent = note; }
    setButtons();
  }

  async function compute() {
    const row = current();
    if (!row) { progress.textContent = "Escolha uma série gravada."; return; }
    abandon();
    const mine = seq;
    let strategy;
    try { strategy = strategyChoice(); } catch (error) { progress.textContent = error.message; return; }
    const compare = [...compareKeys].filter((key) => !strategy || key !== strategy.key);
    const stored_features = [...storedKeys].map((key) => JSON.parse(key));
    if (links.length && linkTarget !== row.symbol) { progress.textContent = `Os vínculos foram escolhidos para ${linkTarget}. Retire-os ou refaça a associação para ${row.symbol}.`; return; }
    if (!selected.size && !strategy && !compare.length && !stored_features.length && !links.length) { progress.textContent = "Escolha ao menos um indicador, um fato gravado, uma fonte vinculada ou uma estratégia."; return; }
    if (selected.size > catalog.limits.features) { progress.textContent = `Escolha até ${catalog.limits.features} indicadores para calcular o estudo.`; return; }
    const runSnapshot = pendingRunSnapshot; pendingRunSnapshot = null;
    const body = { symbol: row.symbol, timeframe: row.timeframe_name, timeframes: runSnapshot ? [row.timeframe_name] : [row.timeframe_name, ...extraTfs], bars: Number(bars.value), features: [...selected], stored_features: runSnapshot ? [] : stored_features, strategy, compare };
    if (runSnapshot) body.run_snapshot = runSnapshot;
    else if (dates.select.value === "custom") Object.assign(body, dates.body());
    if (links.length) Object.assign(body, { linked_sources: links, timeline_basis: linkBasis.value });
    submitting = true;
    setButtons();
    progress.textContent = "Enviando o pedido…";
    try {
      const created = await api("/api/studies/jobs", { method: "POST", body });
      if (mine !== seq) { api(`/api/studies/jobs/${created.job_id}`, { method: "DELETE" }).catch(() => {}); return; }
      submitting = false;
      job = created;
      setButtons();
      poll(mine, performance.now());
    } catch (error) { if (mine === seq) { progress.textContent = `Pedido recusado: ${error.message}`; submitting = false; job = null; setButtons(); } }
  }

  async function poll(mine, started) {
    if (mine !== seq || !job) return;
    try {
      const state = await api(`/api/studies/jobs/${job.job_id}`);
      if (mine !== seq) return;
      const elapsed = ((performance.now() - started) / 1000).toFixed(1);
      if (state.state === "na_fila" || state.state === "executando") {
        progress.textContent = `Calculando ${state.request.symbol} ${state.request.timeframe}: ${JOB_STAGE[state.stage] || state.stage} · ${elapsed} s`;
        timer = setTimeout(() => poll(mine, started), 200);
        return;
      }
      if (state.state !== "concluido") {
        job = null;
        progress.textContent = state.state === "cancelado" ? "Cálculo interrompido; nada foi gravado como estudo." : `Estudo não calculado (${state.error.state}): ${state.error.message}`;
        setButtons();
        return;
      }
      const full = await api(`/api/studies/jobs/${state.job_id}?report=true&view=tela`);
      if (mine !== seq) return;
      job = null;
      lastJob = full;
      progress.textContent = `Calculado em ${full.elapsed_s} s no servidor · analysis_id ${short(full.analysis_id)} · ainda não salvo.`;
      clear(banner, h("div", { class: "notice info" }, "Resultado calculado e ainda não salvo. Salve para reabrir depois com a mesma identidade."));
      clear(verifyBox); clear(revisionsBox);
      notes.detach("Resultado não salvo: salve o estudo para anotar (as anotações pertencem à revisão gravada).");
      renderResult(full.report, { window: full.window });
      resetPairs("Pares valem para a análise gravada: salve o resultado para calcular.");
      setButtons();
    } catch (error) {
      if (mine !== seq) return;
      job = null; progress.textContent = `Acompanhamento falhou: ${error.message}`; setButtons();
    }
  }

  function stop() { abandon("Cálculo interrompido a pedido; nada foi gravado como estudo."); }

  // --- persistência --------------------------------------------------------------------------------------
  async function save(asRevision) {
    if (!lastJob) return;
    // Estudo novo não herda o título do estudo aberto: sem edição do usuário, a base gera o título descritivo
    // (ativo, TFs, indicadores, estratégias e fatos). Revisão mantém o título do estudo.
    const typed = title.value.trim();
    const body = { job_id: lastJob.job_id, title: !asRevision && opened && typed === openedTitle ? "" : typed };
    if (asRevision && opened) body.study_id = opened.study_id;
    try {
      const result = await api("/api/studies", { method: "POST", body });
      toast(result.message);
      await reopen(result.study_id, result.revision);
      loadSaved();
    } catch (error) { toast(`Não salvo: ${error.message}`, "bad"); }
  }

  async function reopen(studyId, revision) {
    abandon();
    const mine = seq;
    progress.textContent = "Reabrindo o estudo gravado…";
    try {
      const data = await api(`/api/studies/${encodeURIComponent(studyId)}?view=tela${revision ? `&revision=${revision}` : ""}`);
      // O índice de salvos pode chegar antes do inventário. Aguarde os
      // controles para restaurar a seleção sem perder um clique mais recente.
      await formReady;
      if (mine !== seq) return;
      localStorage.setItem(OPEN, JSON.stringify({ study_id: data.study_id, revision: data.revision }));
      opened = { study_id: data.study_id, revision: data.revision, report: data.report, request:data.request };
      if (pairsFor !== `${data.study_id}|${data.revision}`) resetPairs();
      lastJob = null;                          // um resultado não salvo de outra seleção não vira revisão deste estudo
      const [kind, text] = STATUS[data.status] || ["", data.status];
      clear(banner, h("div", { class: `notice ${kind}`, role: "status", dataset: { status: data.status } },
        h("strong", {}, `Estado: ${data.status.replace(/_/g, " ")}. `), text,
        h("ul", {}, data.checks.map((c) => h("li", {}, `${c.check}${c.manifest_id ? " " + short(c.manifest_id) : ""}: ${c.state} — ${c.message}`)))));
      clear(revisionsBox, h("h3", { class: "section" }, "Revisões"), table([
        { label: "Rev.", num: true, value: (r) => r.revision }, { label: "analysis_id", value: (r) => short(r.analysis_id) },
        { label: "TFs", value: (r) => (r.request.timeframes || [r.request.timeframe]).join(", ") },
        { label: "Indicadores", value: (r) => [...(r.request.features || []), ...(r.request.stored_features || []).map(([id, version]) => `${id}@${version} (gravado)`)].join(", ") || "—" },
        { label: "Estratégia", value: (r) => (r.request.strategy ? r.request.strategy.key : "—") },
        { label: "Barras", num: true, value: (r) => r.request.bars ?? "—" },
        { label: "Origem", value: (r) => (r.request.imported ? `importado (${r.request.filename || "arquivo"})` : "calculado") },
        { label: "Corte", value: (r) => r.request.as_of }, { label: "Salvo", value: (r) => fmt.dateTime(r.created_at) },
        { label: "", value: (r) => (r.revision === data.revision ? h("strong", {}, "aberta") : h("button", { class: "link", onclick: () => reopen(data.study_id, r.revision) }, "Abrir")) },
      ], data.revisions));
      clear(verifyBox);
      title.value = data.title; openedTitle = data.title;
      if (data.report) {
        const row = inventory.find((r) => r.symbol === data.report.symbol && r.timeframe_name === data.report.grid_timeframe);
        series.value = row ? `${row.symbol}|${row.timeframe_name}` : "";
        describeSeries(row, inventory.basis, data.request);
        selected.clear(); (data.request.features || []).forEach((f) => selected.add(f)); bars.value = String(data.request.bars || bars.value);
        extraTfs.clear(); (data.request.timeframes || []).slice(1).forEach((tf) => extraTfs.add(tf)); renderTfs();
        const listed = data.report.selection.strategies;
        const main = data.request.strategy || (listed && !data.request.compare ? listed[0] : null);
        strategySel.value = main ? main.key : "";
        paramsInput.value = JSON.stringify(main ? main.params || {} : {}); drawNamedParams();
        const frozen = data.report.selection.linked_sources || [];
        links = frozen.map((s) => ({ manifest_id: s.manifest_id, features: s.features, relationship: s.relationship }));
        linkTarget = frozen.length ? data.report.symbol : null;
        if (frozen.length) linkBasis.value = data.report.selection.timeline_basis || "received";
        renderLinks();
        storedKeys.clear();
        (data.request.stored_features || data.report.selection.stored_features || []).forEach((pair) => storedKeys.add(JSON.stringify(pair)));
        renderStored();
        compareKeys.clear();
        (data.request.compare || (listed ? listed.slice(main ? 1 : 0).map((item) => item.key) : [])).forEach((key) => compareKeys.add(key));
        renderCompare();
        if (catalog) renderFeatures();
        notes.detach();
        const drawn = renderResult(data.report, { study: { ...data, revision: data.revision }, window: data.request.window });
        notes.attach({ study_id: data.study_id, revision: data.revision }, { chart, candles, times: drawn.times, saved: data.annotations });
        progress.textContent = `Estudo ${data.study_id} revisão ${data.revision} reaberto sem recalcular · analysis_id ${short(data.report.analysis_id)}.`;
      } else {
        clear(identity); clear(comparisonBox); clear(channelsBox); notes.detach("Relatório incompatível: nada a anotar.");
        if (chart) { candles.setData([]); resetLines(); }
        delete chartBox.dataset.loaded;
        message("Relatório incompatível: nada a desenhar.");
        progress.textContent = "";
      }
      setButtons();
    } catch (error) {
      if (mine !== seq) return;
      localStorage.removeItem(OPEN);
      progress.textContent = `Estudo não reaberto: ${error.message}`;
    }
  }

  async function verify() {
    if (!opened) return;
    const mine = seq;
    clear(verifyBox, h("p", { class: "muted" }, "Recalculando pelo serviço canônico com os mesmos snapshots, indicadores e corte…"));
    verifyButton.disabled = true;
    try {
      const v = await api(`/api/studies/${encodeURIComponent(opened.study_id)}/verify?revision=${opened.revision}`, { method: "POST", body: {} });
      if (mine !== seq) return;
      clear(verifyBox, h("div", { class: `notice ${v.match ? "info" : "bad"}`, role: "status", dataset: { match: String(v.match) } },
        h("strong", {}, v.match ? "Igual ao serviço canônico. " : "DIVERGENTE do serviço canônico. "),
        `${v.producer} · gravado ${short(v.stored_analysis_id)} × recalculado ${short(v.recomputed_analysis_id)} · ${v.elapsed_s} s · ${v.checked_at}`,
        v.match ? null : h("p", {}, `Campos diferentes: ${v.differing_keys.join(", ")}`),
        h("ul", {}, v.channels.map((c) => h("li", {}, `${c.id}: valores ${c.values_equal ? "iguais" : "diferentes"} (${c.available}/${c.total})${c.events_equal === undefined ? "" : c.events_equal ? " · eventos iguais" : " · eventos diferentes"}`)))));
    } catch (error) { if (mine === seq) clear(verifyBox, errorBox(error)); }
    setButtons();
  }

  function loadSaved() {
    api("/api/studies").then((data) => {
      if (!data.available) { clear(savedBox, h("div", { class: "notice" }, data.message || "Base indisponível.")); return; }
      clear(savedBox, table([
        { label: "Título", value: (r) => r.title }, { label: "Ativo", value: (r) => r.symbol }, { label: "TF", value: (r) => r.timeframe },
        { label: "Revisões", num: true, value: (r) => r.revisions }, { label: "analysis_id", value: (r) => short(r.analysis_id) },
        { label: "Atualizado", value: (r) => fmt.dateTime(r.updated_at) },
        { label: "", value: (r) => h("button", { class: "link", "aria-label": `Reabrir ${r.title}`, onclick: () => reopen(r.study_id) }, "Reabrir") },
      ], data.items, { empty: "Nenhum estudo salvo ainda." }));
    }).catch((e) => clear(savedBox, errorBox(e)));
  }

  // --- início --------------------------------------------------------------------------------------------
  setButtons();
  // Fatos gravados vêm da base (sem cache): falha aqui não impede o resto da tela.
  renderLinks(); searchLinks();
  api("/api/studies/stored-catalog").then((data) => {
    storedCatalog = data.available ? data.items : [];
    for (const key of [...storedKeys]) if (!storedCatalog.find((x) => JSON.stringify([x.feature_id, x.algorithm_version]) === key)) storedKeys.delete(key);
    if (data.available) renderStored(); else clear(storedList, h("p", { class: "muted" }, data.message || "Fatos gravados indisponíveis nesta base."));
  }).catch((error) => clear(storedList, h("p", { class: "muted" }, `Fatos gravados indisponíveis: ${error.message}`)));
  const formReady = Promise.all([inventoryRequest, api("/api/studies/catalog"),
    api("/api/chart/catalog").catch(() => null)]).then(([inv, cat, plot]) => {
    if (disposed) return;
    for (const [i, ind] of (plot?.indicators || []).entries()) {
      plotCatalog.set(ind.id, ind);
      styleOrder.set(ind.id, i);
    }
    catalog = cat;
    if (!Array.isArray(context.features)) cat.default_features.slice(0, 2).forEach((f) => selected.add(f));
    for (const id of [...selected]) if (!cat.indicators.find((i) => i.id === id)) selected.delete(id);
    renderFeatures();
    for (const item of cat.strategies) strategySel.append(h("option", { value: item.key, title: `aquecimento ${item.warmup} barras · ${JSON.stringify(item.params)}` }, `${item.name} (${item.key})`));
    if (strategyPref && cat.strategies.find((x) => x.key === strategyPref.key)) { strategySel.value = strategyPref.key; paramsInput.value = JSON.stringify(strategyPref.params || {}); }
    drawNamedParams();
    for (const key of [...compareKeys]) if (!cat.strategies.find((x) => x.key === key)) compareKeys.delete(key);
    renderCompare();
    if (!inv.available) { clear(series, h("option", { value: "" }, "Base indisponível")); message(inv.message || "Base indisponível."); return; }
    inventory = inv.items.filter((r) => r.timeframe_name);
    inventory.basis = inv.time_basis;
    clear(series, inventory.length ? inventory.map((r) => h("option", { value: `${r.symbol}|${r.timeframe_name}` }, `${r.symbol} · ${r.timeframe_name} · ${fmt.int(r.rows)} barras`)) : h("option", { value: "" }, "Nenhuma série gravada"));
    if (!inventory.length) { message("Sem séries na base: extraia dados no MT5 Extração e volte."); return; }
    const want = inventory.find((r) => r.symbol === context.symbol && r.timeframe_name === context.timeframe);
    if (context.symbol && !want) progress.textContent = `A série lembrada (${context.symbol} ${context.timeframe}) não está mais na base; escolha outra.`;
    if (want) series.value = `${want.symbol}|${want.timeframe_name}`;
    else if (fromData) series.value = "";
    describeSeries(current(), inv.time_basis);
    for (const id of selected) if (!inStudyContext({ id })) selected.delete(id);
    renderFeatures();
    renderTfs();
    if (seq !== 0) return;  // a escolha explícita tem prioridade sobre a prévia e a memória
    const remembered = (() => { try { return JSON.parse(localStorage.getItem(OPEN) || "null"); } catch { return null; } })();
    if (exact) return;
    if (remembered && !fromData) reopen(remembered.study_id, remembered.revision);
    else drawPreview(current(), previewAuto.checked ? selected : previewApplied);
  }).catch((e) => container.prepend(errorBox(e)));
  loadSaved();
  if(exact)reopen(exact.study_id,exact.revision);

  // Tema: só recolore o que já está desenhado (redesenhar perderia anotações ainda não salvas).
  const onTheme = () => {
    if (!chart) return;
    const c = chartColors();
    chart.applyOptions(chartOptions(c));
    candles.applyOptions({ upColor: c.up, downColor: c.down, borderUpColor: c.up, borderDownColor: c.down, wickUpColor: c.up, wickDownColor: c.down });
    indicatorChart.theme();
  };
  document.addEventListener("mt5p:theme", onTheme);
  // "Abrir análise…": o arquivo vira estudo novo; a API confere a identidade e não recalcula nada.
  fileInput.addEventListener("change", async () => {
    const file = fileInput.files && fileInput.files[0];
    fileInput.value = "";
    if (!file) return;
    if (file.size > 32 * 1024 * 1024) { toast("Arquivo acima de 32 MiB.", "bad"); return; }
    progress.textContent = `Conferindo ${file.name}…`;
    try {
      const result = await api("/api/studies/import", { method: "POST", body: { report: await file.text(), filename: file.name } });
      toast(result.message);
      await reopen(result.study_id, result.revision);
      loadSaved();
    } catch (error) { progress.textContent = `Análise não aberta: ${error.message}`; toast(`Análise não aberta: ${error.message}`, "bad"); }
  });
  const cleanup=() => { disposed = true; abandon(); panelToken += 1; notes.detach(); if (preview) preview.abort(); document.removeEventListener("mt5p:theme", onTheme); if (resizer) resizer.disconnect(); indicatorChart?.dispose(); fullscreen.dispose(); if (chart) chart.remove(); };
  cleanup.context=()=>{
    const row=current();
    if(!row)return null;
    const report=lastJob?.report||opened?.report;
    const frozen=chartData?.kind==="report"&&report?.symbol===row.symbol&&report.grid_timeframe===row.timeframe_name;
    const pop=frozen?report.populations.find(x=>x.timeframe===row.timeframe_name):null;
    return {symbol:row.symbol,timeframe:row.timeframe_name,requested:frozen?(lastJob?.window?.requested_bars??opened?.request?.bars??Number(bars.value)):Number(bars.value),rows:pop?.closed_rows??row.rows,
      start:pop?.first_open_utc??row.start,end:pop?.last_close_utc??row.end,source:pop?.source?.provider??"base local · "+row.table,
      clock:frozen?"UTC":inventory.basis==="utc"?"UTC (base)":"relógio da corretora",
      state:frozen?(lastJob?"Calculado, não salvo":"Estudo salvo"):"Preparação",
      cut:frozen?report.selection.as_of:null,identity:frozen?(lastJob?report.analysis_id:`${opened.study_id} r${opened.revision} · ${report.analysis_id}`):null};
  };
  return cleanup;
}
