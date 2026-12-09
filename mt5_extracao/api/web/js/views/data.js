// Dados (§11.7, MP-PAR-01/03): inventário da base, qualidade por bloco, resample offline e exportação, pelos serviços de
// mt5x tables/quality/resample/export e das exportações do Tk. Extração, atualização, ticks e book seguem no MT5 Extração.
import { api, clear, errorBox, fmt, h, soonCard, table, viewHeader } from "../core.js";

const FORMATS = [["csv", "CSV"], ["excel", "Excel (.xlsx)"], ["parquet", "Parquet"], ["duckdb", "DuckDB"]];
const MULTI = [["xlsx", "Excel (uma aba por tabela)"], ["csv", "CSV em .zip (com index.json)"], ["duckdb", "DuckDB"]];

export function render(main) {
  const body = h("div");
  const filter = h("input", { type: "search", placeholder: "Filtrar ativo…", "aria-label": "Filtrar ativo" });
  const detail = h("div");
  const resampleBox = h("div");
  const multiBox = h("div");
  clear(main, viewHeader("Dados", "O que existe na base de barras, a qualidade dos blocos extraídos, o resample offline e a exportação, pelos mesmos serviços do MT5 Extração. Extrair, atualizar, ticks e book continuam lá até a paridade da F9."),
    h("div", { class: "toolbar" }, filter, h("button", { onclick: () => load(true) }, "Atualizar lista")), body, detail,
    h("section", { class: "card section", "aria-label": "Resample" }, h("h2", {}, "Resample offline", h("span", { class: "right" }, "mesmo serviço de mt5x resample")),
      h("p", { class: "hint muted" }, "Monta timeframes maiores a partir do menor já extraído, com as regras do MT5 (spread = o menor do período). As séries montadas aparecem como montadas no inventário. O modo por sessão exige o terminal e segue no MT5 Extração."), resampleBox),
    h("section", { class: "card section", "aria-label": "Exportar múltiplas tabelas" }, h("h2", {}, "Exportar múltiplas tabelas", h("span", { class: "right" }, "mesmo exportador do MT5 Extração")), multiBox),
    h("div", { class: "grid two section" },
      soonCard("Extração e atualização", "Primeira carga, incremental, retomada por bloco, lacunas, fallback M1 e fontes públicas B3/cripto, com origem, relógio e cobertura (MP-DAT-02).", "F9"),
      soonCard("Backup e restauro", "Backup cifrado, restauro e mesclagem da base local (MP-DAT-03).", "F9")));
  let items = [];
  const columns = [
    { label: "Ativo", value: (r) => r.symbol }, { label: "Timeframe", value: (r) => r.timeframe },
    { label: "Barras", num: true, value: (r) => fmt.int(r.rows) },
    { label: "Início", value: (r) => fmt.dateTime(r.start) }, { label: "Fim", value: (r) => fmt.dateTime(r.end) },
    { label: "Tabela", value: (r) => r.table },
    { label: "Gráfico", value: (r) => (r.timeframe_name ? h("button", { class: "link", "aria-label": `Abrir ${r.symbol} ${r.timeframe} no gráfico`, onclick: () => openChart(r) }, "Abrir no gráfico") : "—") },
    { label: "Estudo", value: (r) => (r.timeframe_name ? h("button", { class: "link", "aria-label": `Estudar ${r.symbol} ${r.timeframe} no Laboratório`, onclick: () => openStudy(r) }, "Estudar no Laboratório") : "—") },
    { label: "Série", value: (r) => h("span", {}, h("button", { class: "link", "aria-label": `Qualidade de ${r.table}`, onclick: () => showQuality(r) }, "Qualidade"), " ",
      h("button", { class: "link", "aria-label": `Exportar ${r.table}`, onclick: () => showExport(r) }, "Exportar")) },
  ];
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
          { label: "Exemplos", wrap: true, value: (b) => Object.entries(b.examples).map(([k, v]) => `${k}: ${v.slice(0, 3).join(", ")}`).join(" · ") || "—" },
        ], q.blocks, { maxHeight: "360px" }) : null,
        h("p", { class: "hint muted" }, q.lines[q.lines.length - 1].trim())));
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
    const q = filter.value.trim().toUpperCase();
    const rows = q ? items.filter((r) => r.symbol.toUpperCase().includes(q)) : items;
    clear(body, h("p", { class: "muted" }, `${rows.length} série(s)`), table(columns, rows, { empty: "Nenhuma série na base.", maxHeight: "640px" }));
  };
  filter.addEventListener("input", draw);
  function load(fresh, tools = true) {
    clear(body, h("p", { class: "muted" }, "Carregando inventário…"));
    api(`/api/data/inventory${fresh ? "?fresh=true" : ""}`).then((inv) => {
      if (!inv.available) { clear(body, h("div", { class: "notice" }, inv.message)); return; }
      items = inv.items;
      draw(); if (tools) renderResample(); renderMulti();
      body.prepend(h("p", { class: "hint muted" }, `Relógio da base: ${inv.time_basis === "utc" ? "UTC" : "servidor (broker)"}.`));
    }).catch((e) => clear(body, errorBox(e)));
  }
  load(false);
}
