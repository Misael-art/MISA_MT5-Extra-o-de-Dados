// Performance (§11.5, §14, §18.1.7): fatos nativos da conta projetados em operações; métricas de
// trade_analytics.stats com METRIC_VERSION. A tela só formata; nenhum número é recalculado aqui (INV-9).
import { api, card, clear, cssVar, downloadCsv, errorBox, fmt, h, metric, soonCard, table, toast, viewHeader } from "../core.js";

const PF_STATUS = { ok: "", defined: "", no_losses: "sem perdas", no_trades: "sem operações", invalid_pnl: "PnL inválido", legacy: "legado sem denominador" };

export function accountPicker(onChange) {
  const select = h("select", { "aria-label": "Conta", onchange: () => onChange(select.value) });
  api("/api/facts/accounts").then((data) => {
    const items = data.accounts || [];
    clear(select, h("option", { value: "" }, "Conta do terminal conectado"),
      items.map((a) => h("option", { value: `${a.login}|${a.server}` }, `${a.login} · ${a.server} (${a.deals} deals gravados)`)));
  }).catch(() => {});
  return select;
}

export function syncButton(after) {
  const button = h("button", {
    title: "Lê o histórico de deals do terminal conectado e grava os fatos que faltam em _mt5p_account_deals (aditivo, idempotente).",
    onclick: async () => {
      button.disabled = true;
      try {
        const result = await api("/api/facts/sync", { method: "POST", body: { days: 3650 } });
        toast(result.message, !result.ok ? "bad" : result.state === "parcial" ? "warn" : "");
        if (after) after();
      } catch (error) { toast(error.message, "bad"); }
      button.disabled = false;
    } }, "Sincronizar histórico da conta");
  return button;
}

export function render(main, { store }) {
  let account = "";
  let magic = "";
  const body = h("div");
  const picker = accountPicker((value) => { account = value; load(); });
  const magicSelect = h("select", { "aria-label": "Robô ou magic", onchange: () => { magic = magicSelect.value; load(); } }, h("option", { value: "" }, "Todos os magics"));
  clear(main, viewHeader("Performance", "Resultado da conta a partir dos deals gravados pelo MT5 (fatos nativos). O recorte, a amostra e os custos aparecem junto de cada número; o ruim tem o mesmo destaque do bom."),
    h("div", { class: "toolbar" }, picker, magicSelect, syncButton(() => load()), h("span", { class: "muted" }, "Período: barra global")),
    body);

  let chart = null;
  async function load() {
    clear(body, h("p", { class: "muted" }, "Carregando…"));
    const params = new URLSearchParams({ days: store.period });
    if (account) { const [login, server] = account.split("|"); params.set("login", login); params.set("server", server); }
    if (magic) params.set("magic", magic);
    let data;
    try { data = await api(`/api/performance?${params}`); } catch (error) { clear(body, errorBox(error)); return; }
    if (data.error) {
      clear(body, h("div", { class: "notice" }, data.error, " ", store.terminal && store.terminal.state === "conectado" ? "Use “Sincronizar histórico da conta”." : ""));
      return;
    }
    const currentMagic = magicSelect.value;
    clear(magicSelect, h("option", { value: "" }, "Todos os magics"), data.magics.map((m) => h("option", { value: String(m), selected: String(m) === currentMagic }, m === 0 ? "0 · manual" : `Magic ${m}`)));
    const s = data.summary;
    const pfStatus = PF_STATUS[s.profit_factor_status] ?? s.profit_factor_status;
    const seal = h("div", { class: "seal" },
      h("span", {}, `Conta ${data.account.login} · ${data.account.server}`), h("span", {}, `${data.deals} deals`), h("span", {}, `${s.n} operações fechadas`),
      h("span", {}, "custos incluídos (comissão, taxa, swap)"), h("span", {}, `métricas v${s.metric_version ?? "?"}`),
      s.small_sample ? h("span", { class: "warn" }, `amostra insuficiente (< ${s.min_trades})`) : null,
      data.reversals ? h("span", { class: "warn" }, `${data.reversals} reversão(ões) completa(s) em netting: uma operação com duas pernas`) : null,
      data.incomplete_count ? h("span", { class: "bad" }, `${data.incomplete_count} operação(ões) incompleta(s) fora dos totais, do ranking, das sequências e do Calendário`) : null);
    const incompleteColumns = [
      { label: "Posição", value: (r) => String(r.position_id) }, { label: "Ativo", value: (r) => r.symbol },
      { label: "Magics", value: (r) => r.magics.join(", ") },
      { label: "Motivo", wrap: true, value: (r) => r.reasons.map((x) => x.message).join("; ") },
      { label: "Deals", value: (r) => r.deals.join(", ") }];
    const reasonCounts = Object.entries(data.incomplete_reasons || {}).map(([code, n]) => `${code}: ${n}`).join(" · ");
    const curveBox = h("div", { class: "chart-box small", role: "img", "aria-label": "Resultado acumulado por operação fechada" });
    const rankingColumns = [
      { label: "Robô / magic", value: (r) => r.label },
      { label: "Origem", value: (r) => r.origin },
      { label: "Ativos", value: (r) => r.symbols.join(", ") },
      { label: "Líquido", num: true, value: (r) => fmt.signed(r.net), cls: (r) => fmt.signClass(r.net), csv: (r) => r.net },
      { label: "Bruto", num: true, value: (r) => fmt.signed(r.gross), csv: (r) => r.gross },
      { label: "Custos", num: true, value: (r) => fmt.num(r.costs), csv: (r) => r.costs },
      { label: "Nº", num: true, value: (r) => fmt.int(r.n), csv: (r) => r.n },
      { label: "Acerto (sobre o total)", num: true, value: (r) => fmt.pct(r.win_rate), csv: (r) => r.win_rate },
      { label: "Fator de lucro", num: true, value: (r) => (r.profit_factor === null || r.profit_factor === undefined ? PF_STATUS[r.profit_factor_status] || "—" : fmt.num(r.profit_factor)), csv: (r) => r.profit_factor ?? r.profit_factor_status },
      { label: "Payoff", num: true, value: (r) => fmt.num(r.payoff), csv: (r) => r.payoff },
      { label: "Expectativa", num: true, value: (r) => fmt.signed(r.expectancy), csv: (r) => r.expectancy },
      { label: "DD por operação", num: true, value: (r) => fmt.num(r.drawdown_trade_money), csv: (r) => r.drawdown_trade_money },
      { label: "Última saída (servidor)", value: (r) => fmt.serverTime(r.last_exit), csv: (r) => fmt.serverTime(r.last_exit) },
      { label: "Amostra", value: (r) => (r.small_sample ? "insuficiente" : "ok"), cls: (r) => (r.small_sample ? "warn" : "") },
    ];
    const opColumns = [
      { label: "Posição", value: (r) => String(r.position_id) },
      { label: "Ativo", value: (r) => r.symbol }, { label: "Lado", value: (r) => r.side },
      { label: "Magic", num: true, value: (r) => String(r.magic) },
      { label: "Volume", num: true, value: (r) => fmt.num(r.volume) },
      { label: "Entrada (servidor)", value: (r) => fmt.serverTime(r.entry_time, true) },
      { label: "Saída (servidor)", value: (r) => (r.exit_time ? fmt.serverTime(r.exit_time, true) : "aberta") },
      { label: "Bruto", num: true, value: (r) => fmt.signed(r.gross) },
      { label: "Custos", num: true, value: (r) => fmt.num(r.costs) },
      { label: "Líquido", num: true, value: (r) => fmt.signed(r.net), cls: (r) => fmt.signClass(r.net) },
      { label: "Deals", value: (r) => r.deals.join(", ") },
      { label: "Estado", value: (r) => r.status + (r.partial ? " (saída parcial)" : ""), cls: (r) => (r.status === "incompleta" ? "bad" : r.status === "aberta" ? "warn" : "") },
      { label: "Obs.", wrap: true, value: (r) => [r.reversal ? `reversão (${r.legs} pernas)` : "", ...r.reasons.map((x) => x.message)].filter(Boolean).join("; ") },
    ];
    clear(body,
      seal,
      h("p", { class: "hint muted" }, data.scope),
      h("div", { class: "grid cards section" },
        metric("Resultado líquido", fmt.signed(s.net ?? 0), "Σ das operações fechadas", fmt.signClass(s.net)),
        metric("Resultado bruto", fmt.signed(s.gross ?? 0), "sem comissão, taxa e swap"),
        metric("Custos", fmt.num(s.costs ?? 0), `comissão ${fmt.num(s.commission)} · taxa ${fmt.num(s.fee)} · swap ${fmt.num(s.swap)}`),
        metric("Taxa de acerto (sobre o total)", fmt.pct(s.win_rate), `${s.wins ?? 0} ganhos · ${s.losses ?? 0} perdas · ${s.zeros ?? 0} zeradas · D16 pendente`),
        metric("Fator de lucro", s.profit_factor === null || s.profit_factor === undefined ? (pfStatus || "—") : fmt.num(s.profit_factor), pfStatus ? `status: ${pfStatus}` : ""),
        metric("Payoff · expectativa", `${fmt.num(s.payoff)} · ${fmt.signed(s.expectancy)}`, "por operação"),
        metric("Drawdown por operação", fmt.num(s.drawdown_trade_money ?? 0), "em moeda, curva de operações fechadas", s.drawdown_trade_money ? "bad" : ""),
        metric("Maiores sequências", `${s.streaks ? s.streaks.wins : 0} ganhos · ${s.streaks ? s.streaks.losses : 0} perdas`, "ordem: saída, depois ticket"),
        metric("Abertas", fmt.int(data.open.length), "saldo restante; saídas parciais fora dos totais"),
        metric("Incompletas", fmt.int(data.incomplete_count), reasonCounts || "sem casos", data.incomplete_count ? "bad" : "")),
      h("div", { class: "grid two section" },
        card("Resultado acumulado por operação fechada", curveBox),
        soonCard("Curva intradiária de 1 s", "Patrimônio segundo a segundo, consolidada × por robô, depende do coletor residente (MP-PERF-01/02).", "F3/F4")),
      h("section", { class: "card section" }, h("h2", {}, "Ranking por robô / magic", h("span", { class: "right" },
        h("button", { onclick: () => downloadCsv("mt5plus-ranking.csv", rankingColumns, data.ranking) }, "Exportar CSV"))), table(rankingColumns, data.ranking)),
      data.incomplete_count ? h("section", { class: "card section" }, h("h2", {}, "Incompletas (fora das métricas)"), table(incompleteColumns, data.incomplete)) : null,
      h("section", { class: "card section" }, h("h2", {}, "Operações", h("span", { class: "right" }, `${data.operations.length} mais recentes`)), table(opColumns, data.operations)),
      soonCard("Conferência com o relatório do MT5", "Quadro com os rótulos do relatório nativo, valor MT5 Plus × MT5 e causa medida de cada diferença (§14.4).", "F4"));
    if (chart) chart.remove();
    const L = window.LightweightCharts;
    chart = L.createChart(curveBox, { autoSize: true, layout: { background: { color: cssVar("surface") }, textColor: cssVar("ink2"), attributionLogo: true },
      grid: { vertLines: { color: cssVar("grid") }, horzLines: { color: cssVar("grid") } }, timeScale: { timeVisible: true } });
    const line = chart.addSeries(L.BaselineSeries, { baseValue: { type: "price", price: 0 }, topLineColor: cssVar("good"), bottomLineColor: cssVar("bad"),
      topFillColor1: "transparent", topFillColor2: "transparent", bottomFillColor1: "transparent", bottomFillColor2: "transparent" });
    // Saídas no mesmo segundo: o eixo exige tempo crescente; mantém a última de cada segundo (ordem saída→ticket).
    const points = [];
    for (const p of data.curve) { if (points.length && points[points.length - 1].time === p.time) points.pop(); points.push({ time: p.time, value: p.value }); }
    line.setData(points);
    chart.timeScale().fitContent();
  }
  load();
  const off = store.on((_, keys) => { if (keys.includes("period")) load(); });
  return () => { off(); if (chart) chart.remove(); };
}
