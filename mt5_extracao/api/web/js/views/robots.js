// Robôs (§8, §11.7): catálogo, detalhe como o painel do robô do Tk, backtest Python, reler e importar, pelos serviços de
// mt5x robots. Iniciar, pausar, zerar e parar ficam para a F8 (executor e travas); nada aqui opera robôs ou envia ordem.
import { api, clear, errorBox, fmt, h, soonCard, table, viewHeader } from "../core.js";

const num = (v, d = 2) => (v === null || v === undefined || Number.isNaN(Number(v)) ? "—" : Number(v).toFixed(d).replace(".", ","));
const pct = (v) => (v === null || v === undefined ? "—" : `${num(Number(v) * 100, 1)}%`);

function equity(points) {
  const values = (points || []).map((p) => (typeof p === "number" ? p : p.equity ?? p[1])).filter((v) => Number.isFinite(v));
  if (values.length < 2) return null;
  const min = Math.min(...values), max = Math.max(...values), w = 640, hgt = 120, span = max - min || 1;
  const d = values.map((v, i) => `${(i / (values.length - 1) * w).toFixed(1)},${(hgt - (v - min) / span * hgt).toFixed(1)}`).join(" ");
  const svg = document.createElementNS("http://www.w3.org/2000/svg", "svg");
  svg.setAttribute("viewBox", `0 0 ${w} ${hgt}`); svg.setAttribute("role", "img"); svg.setAttribute("aria-label", "Curva de patrimônio do backtest");
  svg.style.width = "100%"; svg.style.maxWidth = "640px";
  const line = document.createElementNS("http://www.w3.org/2000/svg", "polyline");
  line.setAttribute("points", d); line.setAttribute("fill", "none"); line.setAttribute("stroke", "currentColor"); line.setAttribute("stroke-width", "1.5");
  svg.append(line);
  return svg;
}

export function render(main) {
  const body = h("div");
  const detail = h("div");
  const importPath = h("input", { type: "text", placeholder: "caminho de um .mq5/.ex5 ou de uma pasta de robôs neste computador", "aria-label": "Caminho para importar", style: "min-width:420px" });
  const status = h("p", { class: "hint muted", role: "status" });
  clear(main, viewHeader("Robôs", "Catálogo dos robôs do projeto, o detalhe de cada um e o backtest das estratégias Python com a sua base. Nada nesta tela inicia, pausa ou para robôs."),
    h("div", { class: "toolbar" }, h("button", { onclick: () => load(true) }, "Reler o catálogo"), importPath, h("button", { onclick: () => importNow() }, "Importar")), status,
    h("div", { class: "section" }, body), detail,
    h("div", { class: "grid two section" },
      soonCard("Robôs em operação", "Cartões por implantação com estado, sinal de vida, posição, resultado do dia e só as ações válidas para o estado (MP-ROB-13).", "F8"),
      soonCard("Bateria, Strategy Tester, presets e PLAY DEMO", "Bateria de segurança, backtest e replay no Tester e PLAY com as mesmas travas do MT5 Extração (MP-PAR-05).", "F8/F9")));
  let inventory = [];

  async function importNow() {
    try {
      const r = await api("/api/robots/import", { method: "POST", body: { path: importPath.value } });
      status.textContent = `${r.folder ? "Pasta adicionada" : "Robô importado"}: ${r.robots.map((x) => `${x.name} (${x.key})`).join(", ")}.`;
      load(true);
    } catch (error) { status.textContent = `Importação recusada: ${error.message}`; }
  }

  function load(fresh) {
    clear(body, h("p", { class: "muted" }, "Carregando catálogo…"));
    api(`/api/robots${fresh ? "?fresh=true" : ""}`).then((data) => {
      if (!data.available) { clear(body, h("div", { class: "notice" }, `Catálogo indisponível: ${data.message}`)); return; }
      clear(body, h("p", { class: "muted" }, `${data.items.length} robô(s). ${data.live}`), table([
        { label: "Robô", value: (r) => h("button", { class: "link", onclick: () => open(r.key) }, r.name) }, { label: "Chave", value: (r) => r.key }, { label: "Tipo", value: (r) => r.kind },
        { label: "Etapa", value: (r) => r.stage }, { label: "Versão", value: (r) => r.version || "—" },
        { label: "Timeframes", value: (r) => r.timeframes.join(", ") || "—" }, { label: "Mercados", value: (r) => r.markets || "—" },
        { label: "Risco", value: (r) => r.risk }, { label: "Presets", num: true, value: (r) => fmt.int(r.presets) },
        { label: "Backtests", num: true, value: (r) => fmt.int(r.runs) }, { label: "Baterias", num: true, value: (r) => fmt.int(r.checks) },
        { label: "Avisos", wrap: true, value: (r) => r.notes.join(" · ") || "—" },
      ], data.items, { maxHeight: "520px" }));
    }).catch((e) => clear(body, errorBox(e)));
  }

  function runView(run, box) {
    if (!run) { clear(box, h("p", { class: "hint muted" }, "Escolha o ativo e o período e clique em \"Rodar backtest\".")); return; }
    const m = run.metrics;
    const compare = h("div");
    clear(box, h("div", { class: "toolbar" },
      [["Operações", fmt.int(m.trades)], ["Acerto", pct(m.win_rate)], ["Profit factor", num(m.profit_factor)], ["Expectativa (R)", num(m.expectancy_r)],
        ["Resultado", pct(m.return_pct)], ["Queda máxima", pct(m.max_drawdown_pct)]].map(([k, v]) => h("span", { class: "chip" }, `${k} ${v}`))),
      equity(run.equity),
      h("p", { class: "hint" }, `${run.symbol} ${run.timeframe} · ${fmt.int(run.bars)} barras · ${run.data_start.slice(0, 10)} a ${run.data_end.slice(0, 10)} · rodado em ${run.created_at.slice(0, 16)}`),
      h("ul", { class: "hint muted" }, run.notes.map((n) => h("li", {}, n))),
      run.batch_id ? h("button", { onclick: () => showCompare(run.batch_id, compare) }, "Comparar lote desta revisão") : null, compare);
  }

  async function showCompare(batch, box) {
    try {
      const c = (await api(`/api/campaigns/${encodeURIComponent(batch)}/comparison`)).comparison;
      clear(box, h("p", { class: c.compatible ? "hint" : "notice" }, `Lote ${batch.slice(0, 12)} · ${Object.entries(c.counts).map(([k, v]) => `${k} ${v}`).join(" · ")}${c.compatible ? "" : ` · não comparável: ${c.reasons.join("; ")}`}`),
        h("a", { class: "btn", download: "", href: `/api/campaigns/${encodeURIComponent(batch)}/comparison.html` }, "Baixar comparação HTML"));
    } catch (error) { clear(box, errorBox(error)); }
  }

  async function open(key, preset = "") {
    clear(detail, h("p", { class: "muted" }, "Carregando robô…"));
    try {
      const r = await api(`/api/robots/${encodeURIComponent(key)}?${new URLSearchParams(preset ? { preset } : {})}`);
      const source = h("select", { "aria-label": "Valores de" }, h("option", { value: "" }, "Padrões do código"), r.presets.map((p) => h("option", { value: p, selected: p === r.preset }, `Preset ${p}`)));
      source.addEventListener("change", () => open(key, source.value));
      const runBox = h("div");
      const facts = [r.kind_label, r.version ? `versão ${r.version}` : "", r.regime, r.timeframes.join(", "), r.markets, `estágio: ${r.stage}`].filter(Boolean).join(" · ");
      clear(detail, h("section", { class: "card section", "aria-label": "Detalhe do robô" },
        h("h2", {}, r.name, h("span", { class: "right" }, r.key)), h("p", { class: "hint" }, facts),
        h("p", {}, r.description || "Sem descrição."), r.notes.length ? h("ul", { class: "notice" }, r.notes.map((n) => h("li", {}, `⚠ ${n}`))) : null,
        h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Valores", source), h("strong", {}, `Risco: ${r.risk.level}`)),
        h("p", { class: "hint muted" }, `${r.risk.summary} A classe vem dos parâmetros; não é garantia.`),
        table([{ label: "Grupo", value: (i) => i.group || "—" }, { label: "Parâmetro", value: (i) => i.name }, { label: "Valor", value: (i) => i.value + (i.changed ? " *" : "") },
          { label: "Comentário", wrap: true, value: (i) => i.comment || "" }], r.inputs, { empty: "Sem parâmetros legíveis (robô sem código-fonte).", maxHeight: "300px" }),
        r.path ? h("p", { class: "hint muted mono" }, `${r.path}${r.files > 1 ? ` · ${r.files} arquivo(s): fonte, includes e presets` : ""}`) : null,
        h("h3", { class: "section" }, "Testes"),
        r.can_backtest_here ? backtestForm(r, runBox) : h("p", { class: "hint" }, "Robô MQL5: backtest e replay rodam no Strategy Tester do MT5, em sessão própria; seguem no MT5 Extração (mt5x robots backtest)."),
        runBox,
        r.results.length ? table([{ label: "Ativo", value: (v) => v.symbol }, { label: "TF", value: (v) => v.timeframe }, { label: "Validação", value: (v) => (v.approved ? "✓ aprovada" : "✕ reprovada") },
          { label: "PF", num: true, value: (v) => num(v.profit_factor) }, { label: "Operações", num: true, value: (v) => fmt.int(v.trades) }, { label: "DD", num: true, value: (v) => pct(v.max_drawdown) }], r.results) : null,
        h("div", { class: "toolbar section" }, h("a", { class: "btn", href: "#/laboratorio" }, "Validar estratégias… (Laboratório › Validar e comparar)"), h("a", { class: "btn", href: "#/dossie" }, "Dossiê")),
        r.runs.length ? h("details", {}, h("summary", {}, `Backtests gravados (${r.runs.length})`), table([
          { label: "Quando", value: (x) => x.created_at.slice(0, 16) }, { label: "Ativo · TF", value: (x) => `${x.symbol} · ${x.timeframe}` },
          { label: "Operações", num: true, value: (x) => fmt.int(x.metrics.trades) }, { label: "PF", num: true, value: (x) => num(x.metrics.profit_factor) },
          { label: "Resultado", num: true, value: (x) => pct(x.metrics.return_pct) }, { label: "", value: (x) => h("button", { class: "link", onclick: () => runView(x, runBox) }, "Ver") }], r.runs)) : null,
        r.checks.length ? h("p", { class: "hint" }, `Bateria mais recente: ${r.checks[0].approved ? "aprovada" : "reprovada"} em ${String(r.checks[0].created_at).slice(0, 16)} (${r.checks[0].symbol || "—"} ${r.checks[0].timeframe || ""}).`) : null));
      runView(r.runs[0] || null, runBox);
    } catch (error) { clear(detail, errorBox(error)); }
  }

  function backtestForm(r, box) {
    const symbols = [...new Set(inventory.filter((x) => x.timeframe_name).map((x) => x.symbol))].sort();
    const symbol = h("select", { "aria-label": "Ativo do backtest" }, symbols.map((s) => h("option", { value: s }, s)));
    const tf = h("select", { "aria-label": "Timeframe do backtest" });
    const period = h("select", { "aria-label": "Período do backtest" }, r.periods.map((p) => h("option", { value: p, selected: p === "Tudo" }, p)));
    const fill = () => clear(tf, inventory.filter((x) => x.symbol === symbol.value && x.timeframe_name).map((x) => h("option", { value: x.timeframe_name }, x.timeframe_name)));
    symbol.addEventListener("change", fill); fill();
    const go = h("button", { class: "primary", disabled: !symbols.length, onclick: async () => {
      go.disabled = true; clear(box, h("p", { class: "hint muted" }, `Rodando ${r.name} em ${symbol.value} (${tf.value})…`));
      try { const res = await api(`/api/robots/${encodeURIComponent(r.key)}/backtest`, { method: "POST", body: { symbol: symbol.value, timeframe: tf.value, period: period.value } }); runView(res.run, box); load(false); }
      catch (error) { clear(box, h("p", { class: "notice bad" }, `Não foi possível rodar: ${error.message}. O resultado exibido não foi atualizado.`)); }
      finally { go.disabled = false; }
    } }, "Rodar backtest");
    return h("div", {}, h("p", { class: "hint muted" }, "Backtest com as barras da sua base, custos e lote pelo risco. Não garante resultado futuro."),
      h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Ativo", symbol), h("label", { class: "chip" }, "TF", tf), h("label", { class: "chip" }, "Período", period), go));
  }

  api("/api/data/inventory").then((inv) => { inventory = inv.items || []; }).catch(() => {}).finally(() => load(false));
}
