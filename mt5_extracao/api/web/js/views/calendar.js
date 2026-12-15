import { simulationDetails } from "./simulation.js";
import { chartOptions, resultChartFrame, themeChart } from "../chart_frame.js";
// Calendário de resultados (§11.6, MP-CAL-01/02, §18.1.7): grade mensal e visão anual dia a dia, com valor e cor por dia
// (escala divergente com texto, não só cor), o mesmo recorte de Performance e agrupamento declarado (saída ou entrada).
// O dia aberto mostra o resultado por robô e por ativo, a curva do dia e as operações. Os números vêm de
// collector.projection (calendar e calendar_day); a tela só desenha. Nada aqui envia, altera ou cancela ordens.
import { api, card, clear, cssVar, errorBox, fmt, h, metric, table, viewHeader } from "../core.js";
import { accountPicker, duration, magicLabel, multiPicker, revisionNotice, syncButton, syncEvidence } from "./performance.js";

const MONTHS = ["janeiro", "fevereiro", "março", "abril", "maio", "junho", "julho", "agosto", "setembro", "outubro", "novembro", "dezembro"];
const DOW = ["seg", "ter", "qua", "qui", "sex", "sáb", "dom"];
const pad = (n) => String(n).padStart(2, "0");

export function render(main) {
  let account = "";
  let origin = "";
  let grouping = sessionStorage.getItem("mt5p.calendarGrouping") || "saída";
  let mode = sessionStorage.getItem("mt5p.calendarMode") || "mes";
  let year = null;
  let month = null;
  let data = null;
  let openDate = null;
  let cleanupDay = null;
  let dayRequest = 0;
  const dropDay = () => { cleanupDay?.(); cleanupDay = null; };
  const body = h("div");
  const detail = h("div");
  const picker = accountPicker((value) => {
    account = value;
    magics.set([]);
    symbols.set([]);
    data = null;
    openDate = null;
    year = null;
    month = null;
    dropDay();
    clear(body);
    clear(detail);
    load();
  });
  const originSelect = h("select", { "aria-label": "Origem", onchange: () => { origin = originSelect.value; load(); } },
    h("option", { value: "" }, "Manual e automático"), h("option", { value: "manual" }, "Só manual (magic 0)"), h("option", { value: "automático" }, "Só automático"));
  const magics = multiPicker("Robôs/magics", () => load());
  const symbols = multiPicker("Ativos", () => load());
  const groupingSelect = h("select", { "aria-label": "Agrupamento do dia", onchange: () => { grouping = groupingSelect.value; sessionStorage.setItem("mt5p.calendarGrouping", grouping); load(); } },
    h("option", { value: "saída", selected: grouping === "saída" }, "Dia da saída"), h("option", { value: "entrada", selected: grouping === "entrada" }, "Dia da entrada"));
  const simulation = simulationDetails();
  clear(main, viewHeader("Calendário", "Resultado líquido por dia das operações fechadas, na data do relógio que o MT5 grava no deal (servidor, pela convenção do projeto; não conferido em terminal real). O agrupamento pela saída ou pela entrada é declarado; a sessão do instrumento ainda não define o dia."),
    simulation.element,
    h("div", { class: "toolbar" }, picker, originSelect, magics.el, symbols.el, groupingSelect, syncButton(() => load(), () => account)), body, h("div", { class: "section" }, detail));

  const params = () => {
    const p = new URLSearchParams({ grouping });
    if (account) { const [login, server] = JSON.parse(account); p.set("login", login); p.set("server", server); }
    if (origin) p.set("origin", origin);
    if (magics.values().length) p.set("magic", magics.values().join(","));
    if (symbols.values().length) p.set("symbol", symbols.values().join(","));
    return p;
  };
  let seq = 0;
  async function load() {
    const mine = ++seq;
    dayRequest++;
    let next;
    try { next = await api(`/api/calendar?${params()}`); } catch (error) { if (mine === seq) { dropDay(); clear(detail); clear(body, errorBox(error)); } return; }
    if (mine !== seq) return;
    data = next;
    if (data.error) { dropDay(); clear(body, h("div", { class: "notice" }, data.error)); clear(detail); return; }
    magics.set((data.magics_text ?? data.magics).map((m) => [String(m), magicLabel(m, data.magic_tags), data.magic_tags?.[m]?.color]));
    symbols.set(data.symbols.map((s) => [s, s]));
    const last = data.days.length ? data.days[data.days.length - 1].date : new Date().toISOString().slice(0, 10);
    year = year ?? Number(last.slice(0, 4));
    month = month ?? Number(last.slice(5, 7)) - 1;
    draw();
    if (openDate) showDay(openDate); else clear(detail);
  }

  // Escala divergente: intensidade pelo |líquido| relativo ao maior |líquido| diário do ano mostrado; o valor vai escrito.
  const tone = (net, top) => {
    if (net === null || net === undefined || !top) return "";
    const share = Math.round(10 + 45 * Math.min(Math.abs(net) / top, 1));
    return net === 0 ? "" : `background: color-mix(in srgb, var(--${net > 0 ? "good" : "bad"}) ${share}%, var(--surface))`;
  };

  function draw() {
    const byDate = new Map(data.days.map((d) => [d.date, d]));
    const yearDays = data.days.filter((d) => d.date.startsWith(String(year)));
    const top = Math.max(0, ...yearDays.map((d) => Math.abs(d.net)));
    const yearCell = data.years.find((y) => y.year === String(year));
    const f = data.filters;
    const scope = [f.origin ? `origem ${f.origin}` : null, f.magic.length ? `magics ${(f.magic_text ?? f.magic).join(", ")}` : null, f.symbol.length ? `ativos ${f.symbol.join(", ")}` : null].filter(Boolean).join(" · ") || "todas as origens, magics e ativos";
    const modeSwitch = h("div", { class: "toolbar" }, [["mes", "Mês"], ["ano", "Ano"]].map(([key, label]) => h("button", {
      "aria-pressed": mode === key ? "true" : "false", onclick: () => { mode = key; sessionStorage.setItem("mt5p.calendarMode", key); draw(); } }, label)));
    const nav = mode === "mes"
      ? [h("button", { "aria-label": "Mês anterior", onclick: () => { month -= 1; if (month < 0) { month = 11; year -= 1; } draw(); } }, "◀"),
        h("strong", {}, `${MONTHS[month]} de ${year}`),
        h("button", { "aria-label": "Próximo mês", onclick: () => { month += 1; if (month > 11) { month = 0; year += 1; } draw(); } }, "▶")]
      : [h("strong", {}, `Ano ${year}`)];
    clear(body,
      h("div", { class: "seal" }, h("span", {}, `Conta ${data.account.login_text ?? data.account.login} · ${data.account.server}`), h("span", {}, `dia da ${data.grouping}`), h("span", {}, `recorte: ${scope}`),
        h("span", {}, `relógio: ${data.clock.basis}`), h("span", { class: "warn" }, data.clock.note),
        data.excluded.incompleta ? h("span", { class: "bad" }, `${data.excluded.incompleta} incompleta(s) fora`) : null,
        data.excluded.aberta ? h("span", {}, `${data.excluded.aberta} aberta(s) fora`) : null),
      syncEvidence(data.last_sync),
      revisionNotice(data.fact_revisions),
      h("div", { class: "toolbar section" }, modeSwitch, ...nav, h("span", { class: "spacer" }),
        h("button", { "aria-label": "Ano anterior", onclick: () => { year -= 1; draw(); } }, `◀ ${year - 1}`),
        h("button", { "aria-label": "Próximo ano", onclick: () => { year += 1; draw(); } }, `${year + 1} ▶`)),
      h("div", { class: "grid cards section" },
        metric(`Resultado de ${year}`, yearCell ? fmt.signed(yearCell.net) : "—", yearCell ? `${yearCell.n} operação(ões) em ${yearCell.days} dia(s)` : "sem operações no ano", yearCell ? fmt.signClass(yearCell.net) : ""),
        metric("Dias positivos · negativos", yearCell ? `${yearCell.positive_days} · ${yearCell.negative_days}` : "—", "dias com operação fechada"),
        metric("Custos no ano", yearCell ? fmt.num(yearCell.costs) : "—", "comissão, taxa e swap"),
        mode === "mes" ? monthMetric() : null),
      mode === "mes" ? monthGrid(byDate, top) : yearGrid(byDate, top),
      h("p", { class: "hint" }, `Cor: verde para positivo, vermelho para negativo, mais forte quanto maior o |resultado| frente ao maior dia de ${year}${top ? ` (${fmt.num(top)})` : ""}. O valor está escrito em cada dia.`));
  }

  function monthMetric() {
    const m = data.months.find((x) => x.month === `${year}-${pad(month + 1)}`);
    return metric(`Resultado de ${MONTHS[month]}`, m ? fmt.signed(m.net) : "—", m ? `${m.n} operação(ões) · ${m.positive_days} dia(s) +, ${m.negative_days} dia(s) −` : "sem operações no mês", m ? fmt.signClass(m.net) : "");
  }

  function dayButton(date, cell, top, compact) {
    const [, mm, dd] = date.split("-").map(Number);
    const label = cell ? `${dd} de ${MONTHS[mm - 1]}: ${fmt.signed(cell.net)}, ${cell.n} operação(ões), melhor ${fmt.signed(cell.best)}, pior ${fmt.signed(cell.worst)}` : `${dd} de ${MONTHS[mm - 1]}: sem operações`;
    const open = date === openDate ? " open" : "";
    if (compact) {
      return h(cell ? "button" : "div", { class: `cal-mini${cell ? " has" : ""}${open}`, style: cell ? tone(cell.net, top) : null, title: label, "aria-label": label, onclick: cell ? () => showDay(date) : null },
        cell ? fmt.signed(cell.net, 0) : String(dd));
    }
    return h(cell ? "button" : "div", { class: `cal-day${cell ? " has" : ""}${open}`, style: cell ? tone(cell.net, top) : null, "aria-label": label, onclick: cell ? () => showDay(date) : null },
      h("span", { class: "d" }, String(dd)),
      cell ? h("span", { class: `v ${fmt.signClass(cell.net)}` }, fmt.signed(cell.net)) : null,
      cell ? h("span", { class: "n" }, `${cell.n} op · ${cell.wins}G/${cell.losses}P${cell.zeros ? `/${cell.zeros}Z` : ""}`) : null,
      cell && cell.n > 1 ? h("span", { class: "n" }, `${fmt.signed(cell.worst)} a ${fmt.signed(cell.best)}`) : null);
  }

  function cellsOf(y, m, byDate, top, compact) {
    const offset = (new Date(Date.UTC(y, m, 1)).getUTCDay() + 6) % 7;
    const daysIn = new Date(Date.UTC(y, m + 1, 0)).getUTCDate();
    const cells = [];
    for (let i = 0; i < offset; i++) cells.push(h("div", { class: compact ? "cal-mini out" : "cal-day out", "aria-hidden": "true" }));
    for (let d = 1; d <= daysIn; d++) {
      const date = `${y}-${pad(m + 1)}-${pad(d)}`;
      cells.push(dayButton(date, byDate.get(date), top, compact));
    }
    return cells;
  }

  function monthGrid(byDate, top) {
    return h("div", { class: "cal-grid section", role: "grid", "aria-label": `Calendário de ${MONTHS[month]} de ${year}` }, DOW.map((d) => h("div", { class: "dow" }, d)), cellsOf(year, month, byDate, top, false));
  }

  function yearGrid(byDate, top) {
    return h("div", { class: "cal-year section" }, MONTHS.map((name, i) => {
      const m = data.months.find((x) => x.month === `${year}-${pad(i + 1)}`);
      return h("section", { class: "card cal-month" },
        h("h3", {}, h("button", { class: "link", onclick: () => { month = i; mode = "mes"; sessionStorage.setItem("mt5p.calendarMode", mode); draw(); } }, name),
          h("span", { class: `right ${m ? fmt.signClass(m.net) : "muted"}` }, m ? `${fmt.signed(m.net)} · ${m.n} op` : "—")),
        h("div", { class: "cal-mini-grid", role: "grid", "aria-label": `${name} de ${year}` }, DOW.map((d) => h("div", { class: "dow" }, d[0])), cellsOf(year, i, byDate, top, true)));
    }));
  }

  async function showDay(date) {
    const mine = ++dayRequest;
    openDate = date;
    if (data) draw();
    const p = params();
    p.set("date", date);
    let d;
    try { d = await api(`/api/calendar/day?${p}`); }
    catch (error) { if (mine === dayRequest) { dropDay(); clear(detail, errorBox(error)); } return; }
    if (mine !== dayRequest) return;
    dropDay();
    if (d.error) { clear(detail, h("div", { class: "notice" }, d.error)); return; }
    const s = d.summary;
    if (!s.n) { clear(detail, card(`Dia ${fmt.isoDate(date)}`, h("p", { class: "muted" }, "Sem operações fechadas neste dia no recorte atual."))); return; }
    const groupColumns = (label) => [{ label, value: (g) => g.label }, { label: "Nº", num: true, value: (g) => fmt.int(g.n) },
      { label: "Líquido", num: true, value: (g) => fmt.signed(g.net), cls: (g) => fmt.signClass(g.net) },
      { label: "Bruto", num: true, value: (g) => fmt.signed(g.gross) }, { label: "Custos", num: true, value: (g) => fmt.num(g.costs) },
      { label: "Ganhos · perdas", num: true, value: (g) => `${g.wins} · ${g.losses}` }];
    const curveBox = h("div", { class: "chart-box small", role: "img", "aria-label": `Resultado acumulado do dia ${fmt.isoDate(date)}` });
    const frame = resultChartFrame(curveBox);
    clear(detail, h("section", { class: "card" }, h("h2", {}, `Dia ${fmt.isoDate(date)}`, h("span", { class: "right" }, `dia da ${d.grouping}`,
      h("button", { "aria-label": "Fechar o dia", onclick: () => { openDate = null; dayRequest++; dropDay(); clear(detail); draw(); } }, "Fechar"))),
      h("div", { class: "grid cards" },
        metric("Resultado líquido", fmt.signed(s.net), `${s.n} operação(ões) fechada(s)`, fmt.signClass(s.net)),
        metric("Bruto · custos", `${fmt.signed(s.gross)} · ${fmt.num(s.costs)}`, `comissão ${fmt.num(s.commission)} · taxa ${fmt.num(s.fee)} · swap ${fmt.num(s.swap)}`),
        metric("Ganhos · perdas · zeradas", `${s.wins} · ${s.losses} · ${s.zeros}`, `Métricas v${s.metric_version}`),
        metric("Taxa de acerto (sobre o total)", fmt.pct(s.win_rate)),
        metric("Taxa de acerto (sobre decididas)", fmt.pct(s.win_rate_decided),
          s.win_rate_decided == null ? "Sem operações decididas" : "Ganhadoras ÷ (ganhadoras + perdedoras)"),
        metric("Execuções", `${d.by_magic.length} robô(s) · ${d.by_symbol.length} ativo(s)`, d.excluded.aberta || d.excluded.incompleta ? `fora: ${d.excluded.aberta} aberta(s), ${d.excluded.incompleta} incompleta(s)` : "nenhuma aberta ou incompleta no dia")),
      h("div", { class: "grid two section" },
        card("Curva do dia (por operação fechada)", frame.element, h("p", { class: "hint" }, "Acumulado na ordem de saída. A curva de 1 s depende do coletor (F3).")),
        h("div", {}, card("Por robô / magic", table(groupColumns("Robô / magic"), d.by_magic)), h("div", { class: "section" }, card("Por ativo", table(groupColumns("Ativo"), d.by_symbol))))),
      h("div", { class: "section" }, card("Operações do dia", table([
        { label: "Posição", value: (o) => String(o.position_id_text ?? o.position_id) }, { label: "Ativo", value: (o) => o.symbol }, { label: "Lado", value: (o) => o.side },
        { label: "Magic", num: true, value: (o) => String(o.magic_text ?? o.magic) }, { label: "Entrada (servidor)", value: (o) => fmt.serverTime(o.entry_time, true) },
        { label: "Saída (servidor)", value: (o) => fmt.serverTime(o.exit_time, true) }, { label: "Duração", value: (o) => duration(o.duration_s) },
        { label: "Bruto", num: true, value: (o) => fmt.signed(o.gross) }, { label: "Custos", num: true, value: (o) => fmt.num(o.costs) },
        { label: "Líquido", num: true, value: (o) => fmt.signed(o.net), cls: (o) => fmt.signClass(o.net) }], d.operations, { maxHeight: "360px" })))));
    const L = window.LightweightCharts;
    const options = chartOptions();
    const chart = L.createChart(curveBox, { autoSize: true, ...options, timeScale: { ...options.timeScale, secondsVisible: true } });
    const points = [];
    for (const p2 of d.curve) { if (points.length && points[points.length - 1].time === p2.time) points.pop(); points.push({ time: p2.time, value: p2.value }); }
    const colors = () => ({ topLineColor: cssVar("good"), bottomLineColor: cssVar("bad") });
    const series = chart.addSeries(L.BaselineSeries, { baseValue: { type: "price", price: 0 }, ...colors(),
      topFillColor1: "transparent", topFillColor2: "transparent", bottomFillColor1: "transparent", bottomFillColor2: "transparent", pointMarkersVisible: true });
    series.setData(points);
    const cleanupChart = themeChart(chart, () => { chart.timeScale().applyOptions({ secondsVisible: true }); series.applyOptions(colors()); });
    cleanupDay = () => { frame.dispose(); cleanupChart(); };
    chart.timeScale().fitContent();
    detail.scrollIntoView({ behavior: "smooth", block: "nearest" });
  }

  load();
  return () => { simulation.dispose(); seq++; dayRequest++; dropDay(); };
}
