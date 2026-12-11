// Laboratório › Consultas da base: catálogo, inventário paginado, fontes, derivadas de dia exato, execuções gravadas
// com comparação e preset × ativos, como mt5x laboratory catalog|inventory|sources|derived|runs|compare-runs|
// preset-assets. Mesmos serviços e o mesmo `data` da CLI; a tela só formata. Nada aqui roda backtest ou envia ordem.
import { api, clear, cssVar, errorBox, fmt, h, table, toast } from "../core.js";

const TABS = [["catalogo", "Catálogo"], ["inventario", "Inventário"], ["fontes", "Fontes"], ["derivadas", "Derivadas"], ["execucoes", "Execuções"], ["preset", "Preset × ativos"]];
const STATES = ["", "STORED", "COMPUTABLE", "STORED_ONLY", "UNAVAILABLE"];
const PRESET_COLORS = ["series0", "series1", "series2", "bad", "warn", "accent", "good", "ink2"];

export function renderLabQueries(root) {
  const tabs = h("div", { class: "tabs", role: "tablist" });
  const content = h("div");
  let stopTab;
  clear(root, h("section", { class: "card", "aria-label": "Consultas da base" }, h("h2", {}, "Consultas da base", h("span", { class: "right" }, "mt5x laboratory")),
    h("p", { class: "hint muted" }, "O que o Laboratório conhece e o que está gravado: catálogo de indicadores e estratégias, inventário de características, fontes de barras, tempos de dia exato, execuções gravadas e a mesma composição entre ativos. Só leitura."),
    tabs, content));
  const show = (id) => {
    stopTab?.();
    sessionStorage.setItem("mt5p.labQueriesTab", id);
    clear(tabs, TABS.map(([key, label]) => h("button", { role: "tab", "aria-selected": key === id ? "true" : "false", onclick: () => show(key) }, label)));
    const panel = h("div", {}, h("p", { class: "muted" }, "Carregando…"));
    clear(content, panel);
    stopTab = id === "preset" ? preset(panel) : undefined;
    if (id !== "preset") ({ catalogo, inventario, fontes, derivadas, execucoes })[id](panel);
  };
  const saved = sessionStorage.getItem("mt5p.labQueriesTab");
  show(TABS.some(([id]) => id === saved) ? saved : "catalogo");
  return () => stopTab?.();
}

async function catalogo(panel) {
  try {
    const c = await api("/api/lab/catalog");
    clear(panel, h("p", { class: "hint" }, `Laboratório v${c.laboratory_version} · ${c.indicators.length} indicador(es) · ${c.stored_indicators.length} indicador(es) gravado(s) · ${c.strategies.length} estratégia(s).`),
      h("h3", {}, "Indicadores"), table([{ label: "ID", value: (i) => i.feature_id }, { label: "Nome", value: (i) => i.name }, { label: "Família", value: (i) => i.family },
        { label: "Versão", value: (i) => i.algorithm_version }, { label: "Fórmula", wrap: true, value: (i) => i.formula || "—" }], c.indicators, { maxHeight: "300px" }),
      h("h3", {}, "Estratégias"), table([{ label: "Chave", value: (s) => s.key }, { label: "Nome", value: (s) => s.name || s.key },
        { label: "Parâmetros", wrap: true, value: (s) => Object.keys(s.parameters || {}).join(", ") || "—" }], c.strategies, { maxHeight: "260px" }),
      h("h3", {}, "Limites"), h("dl", { class: "kv" }, Object.entries(c.limits || {}).map(([k, v]) => [h("dt", {}, k), h("dd", {}, typeof v === "object" ? JSON.stringify(v) : String(v))])),
      h("ul", { class: "hint muted" }, (c.limitations || []).map((x) => h("li", {}, x))));
  } catch (error) { clear(panel, errorBox(error)); }
}

function inventario(panel) {
  const query = h("input", { type: "search", placeholder: "buscar característica", size: 22, "aria-label": "Buscar no inventário" });
  const family = h("select", { "aria-label": "Família" }, h("option", { value: "" }, "todas as famílias"));
  const state = h("select", { "aria-label": "Estado" }, STATES.map((s) => h("option", { value: s }, s || "todos os estados")));
  const symbol = h("input", { type: "text", placeholder: "ativo", size: 10, "aria-label": "Ativo" });
  const tf = h("input", { type: "text", placeholder: "TF", size: 5, "aria-label": "Timeframe" });
  const out = h("div");
  const cursors = [""];
  let families = false;
  const load = async (page) => {
    const p = new URLSearchParams({ page_size: "50" });
    for (const [k, el] of [["query", query], ["family", family], ["state", state], ["symbol", symbol], ["tf", tf]]) if (el.value.trim()) p.set(k, el.value.trim());
    if (cursors[page]) p.set("cursor", cursors[page]);
    try {
      const r = await api(`/api/lab/inventory?${p}`);
      if (!families) { r.families.forEach((f) => family.append(h("option", { value: f }, f))); families = true; }
      cursors[page + 1] = r.next_cursor || null;
      clear(out, h("p", { class: "hint" }, `${fmt.int(r.matched)} de ${fmt.int(r.total)} característica(s) · ${Object.entries(r.counts || {}).map(([k, v]) => `${k} ${v}`).join(" · ")}${r.reason ? ` · ${r.reason}` : ""}`),
        table([{ label: "Característica", value: (i) => i.feature_id }, { label: "Nome", value: (i) => i.name }, { label: "Família", value: (i) => i.family },
          { label: "Versão", value: (i) => i.algorithm_version }, { label: "Unidade", value: (i) => i.unit || "—" }, { label: "Estado", value: (i) => i.state || "—" }], r.items, { maxHeight: "420px", empty: "Nada com esses filtros." }),
        h("div", { class: "toolbar" }, h("button", { disabled: page === 0, onclick: () => load(page - 1) }, "← Página"), h("span", { class: "hint muted" }, `página ${page + 1}`),
          h("button", { disabled: !r.next_cursor, onclick: () => load(page + 1) }, "Página →")));
    } catch (error) { clear(out, errorBox(error)); }
  };
  clear(panel, h("div", { class: "toolbar" }, query, family, state, symbol, tf, h("button", { class: "primary", onclick: () => { cursors.length = 1; load(0); } }, "Buscar")), out);
  load(0);
}

async function fontes(panel) {
  try {
    const r = await api("/api/lab/sources");
    clear(panel, table([{ label: "Ativo", value: (s) => s.symbol }, { label: "TF", value: (s) => s.timeframe }, { label: "Barras", num: true, value: (s) => fmt.int(s.rows) },
      { label: "De", value: (s) => fmt.dateTime(s.start) }, { label: "Até", value: (s) => fmt.dateTime(s.end) }], r.sources, { maxHeight: "420px", empty: "Nenhuma tabela de barras." }),
      h("p", { class: "hint muted" }, r.source_scope));
  } catch (error) { clear(panel, errorBox(error)); }
}

async function derivadas(panel) {
  let index;
  try { index = await api("/api/lab/derived"); } catch (error) { clear(panel, errorBox(error)); return; }
  const symbols = [...new Set(index.series.map((s) => s.symbol))];
  const symbol = h("select", { "aria-label": "Ativo das derivadas" }, symbols.map((s) => h("option", { value: s }, s)));
  const boxes = h("div", { class: "toolbar" });
  const fillTfs = () => clear(boxes, index.series.filter((s) => s.symbol === symbol.value).map((s) => h("label", { class: "check" }, h("input", { type: "checkbox", value: s.timeframe }), s.timeframe)));
  symbol.addEventListener("change", fillTfs); fillTfs();
  const out = h("div");
  const chosen = () => [...boxes.querySelectorAll("input:checked")].map((i) => i.value);
  const run = async (relations) => {
    const p = new URLSearchParams({ symbol: symbol.value });
    chosen().forEach((t) => p.append("tf", t));
    if (relations) p.set("relations", "true"); else p.set("head", "5");
    try {
      const r = await api(`/api/lab/derived?${p}`);
      if (r.kind === "stored_exact_day_comparison") {
        clear(out, h("p", { class: "hint" }, `${r.symbol} · grade ${r.grid_timeframe} · ${fmt.int(r.bars)} fechamentos · ${r.grid_gap_count} intervalo(s) sem grupo completo. ${r.note}`),
          h("p", { class: "hint muted" }, "Comparação sincronizada no fechamento do tempo mais curto. Não cria candles nem congela snapshot."),
          h("pre", { class: "code" }, JSON.stringify({ ...r, bars_detail: undefined }, null, 1).slice(0, 6000)));
      } else {
        clear(out, h("p", { class: "hint" }, r.note), table([{ label: "TF", value: (s) => s.timeframe }, { label: "Barras completas", num: true, value: (s) => fmt.int(s.rows) },
          { label: "Intervalos sem grupo", num: true, value: (s) => fmt.int(s.gaps) }, { label: "De", value: (s) => fmt.dateTime(s.start) }, { label: "Até", value: (s) => fmt.dateTime(s.end) }], r.series));
      }
    } catch (error) { clear(out, errorBox(error)); }
  };
  clear(panel, h("p", { class: "hint muted" }, `${index.note}. ${index.series.length ? "" : "Nenhuma barra de dia exato gravada; gere com mt5x resample --session-aware. Esta leitura não cria candles."}`),
    table([{ label: "Ativo", value: (s) => s.symbol }, { label: "TF", value: (s) => s.timeframe }, { label: "Barras", num: true, value: (s) => fmt.int(s.rows) },
      { label: "De", value: (s) => fmt.dateTime(s.start) }, { label: "Até", value: (s) => fmt.dateTime(s.end) }], index.series, { maxHeight: "220px", empty: "Sem séries de dia exato." }),
    symbols.length ? h("div", { class: "toolbar section" }, h("label", { class: "chip" }, "Ativo", symbol), boxes,
      h("button", { onclick: () => run(false) }, "Resumo"), h("button", { onclick: () => run(true) }, "Comparar sincronizado")) : null, out);
}

async function execucoes(panel) {
  const out = h("div");
  const compareOut = h("div");
  const mode = h("select", { "aria-label": "Modo da comparação" }, h("option", { value: "same_preset" }, "mesmo preset entre ativos"), h("option", { value: "same_asset" }, "mesmo ativo"));
  const marks = new Map();
  let offset = 0;
  const load = async () => {
    try {
      const r = await api(`/api/lab/runs?${new URLSearchParams({ offset: String(offset), limit: "50" })}`);
      clear(out, table([{ label: "", value: (x) => { const box = h("input", { type: "checkbox", checked: marks.has(x.run_id), "aria-label": `Marcar ${x.run_id}`, onchange: (e) => { if (e.target.checked) marks.set(x.run_id, x); else marks.delete(x.run_id); } }); return box; } },
        { label: "Run", value: (x) => x.run_id.slice(0, 12) }, { label: "Robô", value: (x) => x.robot_key }, { label: "Ativo · TF", value: (x) => `${x.symbol} ${x.timeframe}` },
        { label: "Origem", value: (x) => x.source }, { label: "Dados", value: (x) => `${String(x.data_start).slice(0, 10)} a ${String(x.data_end).slice(0, 10)}` }, { label: "Gravado em", value: (x) => fmt.dateTime(x.created_at) }],
        r.runs, { maxHeight: "360px", empty: "Nenhuma execução gravada." }),
        h("div", { class: "toolbar" }, h("button", { disabled: offset === 0, onclick: () => { offset = Math.max(0, offset - 50); load(); } }, "← Mais novas"),
          h("button", { disabled: r.runs.length < 50, onclick: () => { offset += 50; load(); } }, "Mais antigas →"), h("span", { class: "hint muted" }, `a partir da ${offset + 1}ª · só metadados; nenhum backtest é aberto`)));
    } catch (error) { clear(out, errorBox(error)); }
  };
  const compare = async () => {
    const ids = [...marks.keys()];
    if (ids.length < 2 || ids.length > 8) { toast("Marque de 2 a 8 execuções.", "warn"); return; }
    const p = new URLSearchParams({ mode: mode.value }); ids.forEach((id) => p.append("run", id));
    try {
      const c = await api(`/api/lab/compare-runs?${p}`);
      clear(compareOut, h("p", { class: c.compatible ? "hint" : "notice" }, c.compatible ? "Comparáveis pelo modo escolhido." : `Não comparáveis: ${(c.reasons || []).join("; ")}`),
        table([{ label: "Run", value: (r) => r.run_id.slice(0, 12) }, { label: "Ativo · TF", value: (r) => `${r.symbol} ${r.timeframe}` },
          { label: "Barras", num: true, value: (r) => fmt.int(r.interval && r.interval.bars) }, { label: "Composição", value: (r) => (r.composition_hash ? r.composition_hash.slice(0, 12) : "não gravada") },
          { label: "Fator de lucro", value: (r) => r.profit_factor_status || "—" }, { label: "Revisão", wrap: true, value: (r) => r.revision_reason || "—" }], c.rows),
        h("ul", { class: "hint muted" }, (c.limitations || []).map((x) => h("li", {}, x))),
        h("a", { class: "btn", download: "", href: `/api/lab/compare-runs.html?${p}` }, "Baixar comparação HTML"));
    } catch (error) { clear(compareOut, errorBox(error)); }
  };
  clear(panel, out, h("div", { class: "toolbar section" }, h("label", { class: "chip" }, "Modo", mode), h("button", { class: "primary", onclick: compare }, "Comparar marcadas")),
    h("p", { class: "hint muted" }, "O mesmo de laboratory compare-runs: só recibos gravados, sem ranking por lucro."), compareOut);
  load();
}

function presetPoints(curve) {
  const points = new Map();
  curve.times.forEach((date, i) => {
    const iso = date.replace(" ", "T");
    // Datas sem fuso usam o relógio gravado, independente do fuso do navegador.
    const unzoned = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?$/.test(iso);
    const time = Math.floor(Date.parse(unzoned ? `${iso}Z` : iso) / 1000);
    const value = curve.fraction[i];
    if (Number.isFinite(time) && Number.isFinite(value)) points.set(time, { time, value });
  });
  return [...points.values()].sort((a, b) => a.time - b.time);
}

function drawPresetChart(target, group) {
  const byAsset = new Map();
  for (const run of group.runs) {
    if (!run.curve || byAsset.has(run.symbol)) continue;
    const points = presetPoints(run.curve);
    if (points.length >= 2) byAsset.set(run.symbol, { run, points });
  }
  if (byAsset.size < 2) {
    clear(target, h("p", { class: "notice warn" }, "O gráfico precisa de curvas gravadas com pelo menos dois pontos em dois ativos desta revisão."));
    return;
  }
  const library = window.LightweightCharts;
  if (!library?.createChart) {
    clear(target, h("p", { class: "notice warn" }, "Biblioteca do gráfico indisponível."));
    return;
  }

  const assets = [...byAsset.values()].slice(0, PRESET_COLORS.length).map(({ run, points }, i) => ({
    label: `${run.symbol} · ${run.timeframe}`, basis: run.curve.basis, points, color: PRESET_COLORS[i],
  }));
  const title = `Patrimônio por ativo · revisão ${group.body_hash.slice(0, 12)}`;
  const box = h("div", { class: "chart-box small", role: "img", "aria-label": `${title}: ${assets.map((asset) => asset.label).join(", ")}` });
  clear(target, h("section", { class: "section", "aria-label": "Curvas do preset por ativo" },
    h("h3", {}, title),
    h("p", { class: "hint muted" }, "Última execução com curva por ativo nesta revisão. A escala mostra o patrimônio em % da base de cada curva, sem conversão de moedas. As janelas podem diferir."),
    h("div", { class: "toolbar", role: "list", "aria-label": "Legenda das curvas" }, assets.map(({ label, basis, color }) =>
      h("span", { class: "chip", role: "listitem", title: basis === "initial_equity" ? "100% = capital inicial" : "100% = primeiro ponto gravado" },
        h("span", { "aria-hidden": "true", style: `color: var(--${color})` }, "━"), label))),
    byAsset.size > assets.length ? h("p", { class: "hint muted" }, `Exibindo ${assets.length} de ${byAsset.size} ativos com curva nesta revisão.`) : null,
    box));
  const palette = () => ({
    layout: { background: { color: cssVar("surface") }, textColor: cssVar("ink2"), attributionLogo: true },
    grid: { vertLines: { color: cssVar("grid") }, horzLines: { color: cssVar("grid") } },
  });
  const chart = library.createChart(box, { autoSize: true, ...palette(), timeScale: { timeVisible: true } });
  const series = assets.map(({ label, points, color }) => {
    const line = chart.addSeries(library.LineSeries, { color: cssVar(color), title: label, lineWidth: 2,
      priceFormat: { type: "custom", formatter: (value) => fmt.pct(value, 2), minMove: 0.0001 },
      priceLineVisible: false, lastValueVisible: false });
    line.setData(points);
    return line;
  });
  chart.timeScale().fitContent();
  const refreshTheme = () => {
    chart.applyOptions(palette());
    series.forEach((line, i) => line.applyOptions({ color: cssVar(assets[i].color) }));
  };
  document.addEventListener("mt5p:theme", refreshTheme);
  return () => {
    document.removeEventListener("mt5p:theme", refreshTheme);
    chart.remove();
  };
}

function preset(panel) {
  const scope = new AbortController();
  const { signal } = scope;
  const robot = h("select", { "aria-label": "Robô", disabled: true });
  const out = h("div");
  let stopChart;
  const discard = () => {
    stopChart?.();
    stopChart = undefined;
    clear(out);
  };
  robot.addEventListener("change", discard);
  const go = async () => {
    discard();
    robot.disabled = button.disabled = true;
    clear(out, h("p", { role: "status", class: "muted" }, "Comparando execuções gravadas…"));
    try {
      const r = await api(`/api/lab/preset-assets?${new URLSearchParams({ robot: robot.value })}`, { signal });
      if (signal.aborted) return;
      const groups = r.groups || [];
      const chartTarget = h("div");
      clear(out, h("div", { class: `notice ${r.reason ? "warn" : "info"}` }, r.title || r.reason || r.status),
        r.title && r.reason ? h("p", { class: "hint" }, r.reason) : null, chartTarget,
        h("p", { class: "hint muted" }, r.notice || ""),
        groups.length ? table([{ label: "Revisão (composição)", value: (g) => g.body_hash.slice(0, 12) }, { label: "Ativos", value: (g) => g.symbols.join(", ") },
          { label: "Execuções", num: true, value: (g) => fmt.int(g.runs.length) }, { label: "Escala", value: (g) => g.scale }], groups) : null,
        (r.unproven || []).length ? h("p", { class: "hint" }, `${r.unproven.length} execução(ões) sem revisão comprovada (sem composição gravada).`) : null);
      if (groups[0]?.symbols.length >= 2) stopChart = drawPresetChart(chartTarget, groups[0]);
    } catch (error) {
      if (!signal.aborted) clear(out, errorBox(error));
    } finally {
      robot.disabled = button.disabled = false;
    }
  };
  const button = h("button", { class: "primary", disabled: true, onclick: go }, "Comparar ativos");
  clear(panel, h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Robô", robot), button),
    h("p", { class: "hint muted" }, "O mesmo de laboratory preset-assets: prova só com a composição gravada, sem o ativo no hash."), out);
  api("/api/robots", { signal }).then(({ items = [] }) => {
    if (signal.aborted) return;
    clear(robot, items.map((r) => h("option", { value: r.key }, `${r.name} (${r.key})`)));
    if (items.length) robot.disabled = button.disabled = false;
    else clear(out, h("p", { class: "hint muted" }, "Nenhum robô disponível para consulta."));
  }).catch((error) => {
    if (!signal.aborted) clear(out, errorBox(error));
  });
  return () => { scope.abort(); discard(); };
}
