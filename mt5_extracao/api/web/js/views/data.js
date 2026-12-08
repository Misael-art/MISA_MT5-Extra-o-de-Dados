// Dados (§11.7, MP-PAR-01): inventário da base em leitura; extração e atualização seguem no MT5 Extração (F9).
import { api, clear, errorBox, fmt, h, soonCard, table, viewHeader } from "../core.js";

export function render(main) {
  const body = h("div");
  const filter = h("input", { type: "search", placeholder: "Filtrar ativo…", "aria-label": "Filtrar ativo" });
  clear(main, viewHeader("Dados", "O que existe na base de barras, em leitura. Extrair, atualizar, ticks, book, qualidade, resample e exportação continuam no MT5 Extração até a paridade da F9."),
    h("div", { class: "toolbar" }, filter, h("button", { onclick: () => load(true) }, "Atualizar lista")), body,
    h("div", { class: "grid two section" },
      soonCard("Extração e atualização", "Primeira carga, incremental, retomada por bloco, lacunas, fallback M1 e fontes públicas B3/cripto, com origem, relógio e cobertura (MP-DAT-02).", "F9"),
      soonCard("Exportação e gestão local", "CSV, XLSX, Parquet, DuckDB, exportação múltipla, backup cifrado e restauro (MP-DAT-03).", "F9")));
  let items = [];
  const columns = [
    { label: "Ativo", value: (r) => r.symbol }, { label: "Timeframe", value: (r) => r.timeframe },
    { label: "Barras", num: true, value: (r) => fmt.int(r.rows) },
    { label: "Início", value: (r) => fmt.dateTime(r.start) }, { label: "Fim", value: (r) => fmt.dateTime(r.end) },
    { label: "Tabela", value: (r) => r.table },
    { label: "Gráfico", value: (r) => (r.timeframe_name ? h("button", { class: "link", "aria-label": `Abrir ${r.symbol} ${r.timeframe} no gráfico`, onclick: () => openChart(r) }, "Abrir no gráfico") : "—") },
    { label: "Estudo", value: (r) => (r.timeframe_name ? h("button", { class: "link", "aria-label": `Estudar ${r.symbol} ${r.timeframe} no Laboratório`, onclick: () => openStudy(r) }, "Estudar no Laboratório") : "—") },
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
  const draw = () => {
    const q = filter.value.trim().toUpperCase();
    const rows = q ? items.filter((r) => r.symbol.toUpperCase().includes(q)) : items;
    clear(body, h("p", { class: "muted" }, `${rows.length} série(s)`), table(columns, rows, { empty: "Nenhuma série na base.", maxHeight: "640px" }));
  };
  filter.addEventListener("input", draw);
  function load(fresh) {
    clear(body, h("p", { class: "muted" }, "Carregando inventário…"));
    api(`/api/data/inventory${fresh ? "?fresh=true" : ""}`).then((inv) => {
      if (!inv.available) { clear(body, h("div", { class: "notice" }, inv.message)); return; }
      items = inv.items;
      draw();
      body.prepend(h("p", { class: "hint muted" }, `Relógio da base: ${inv.time_basis === "utc" ? "UTC" : "servidor (broker)"}.`));
    }).catch((e) => clear(body, errorBox(e)));
  }
  load(false);
}
