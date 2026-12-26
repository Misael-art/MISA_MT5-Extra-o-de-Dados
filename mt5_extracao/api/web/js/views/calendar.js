import { observationText, resultFormat } from "../observations.js";
import { simulationDetails } from "./simulation.js";
import { chartOptions, resultChartFrame, themeChart } from "../chart_frame.js";
// Calendário de resultados (§11.6, MP-CAL-01/02, §18.1.7): grade mensal e visão anual dia a dia, com valor e cor por dia
// (escala divergente com texto, não só cor), o mesmo recorte de Performance e agrupamento declarado (saída ou entrada).
// O dia aberto mostra o resultado por robô e por ativo, a curva do dia e as operações. Os números vêm de
// collector.projection (calendar e calendar_day); a tela só desenha. Nada aqui envia, altera ou cancela ordens.
import { api, card, clear, cssVar, errorBox, fmt, h, metric, table, viewHeader } from "../core.js";
import { duration, factFilters, revisionNotice, scopeHeader, syncEvidence } from "./performance.js";

const MONTHS = ["janeiro", "fevereiro", "março", "abril", "maio", "junho", "julho", "agosto", "setembro", "outubro", "novembro", "dezembro"];
const DOW = ["seg", "ter", "qua", "qui", "sex", "sáb", "dom"];
const pad = (n) => String(n).padStart(2, "0");

export function render(main, { store }) {
  let reference = false;
  let selectedDays = new Map(), observations = new Map();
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
  const detail = h("div", { id: "calendar-detail", class: "calendar-detail", role: "region", tabindex: "-1",
    "aria-label": "Detalhe do dia", hidden: true, onkeydown: e => {
      if (e.key === "Escape" && !e.defaultPrevented && !document.fullscreenElement) {
        e.preventDefault();
        closeDay();
      }
    } });
  function markDay() {
    for (const button of body.querySelectorAll("button[data-date]")) {
      const open = button.dataset.date === openDate;
      button.classList.toggle("open", open);
      button.setAttribute("aria-expanded", String(open));
    }
  }
  function closeDay(restore = true) {
    const origin = body.querySelector(`button[data-date="${openDate}"]`);
    openDate = null;
    dayRequest++;
    dropDay();
    clear(detail);
    detail.hidden = true;
    markDay();
    if (restore && origin) {
      origin.focus({ preventScroll: true });
      origin.scrollIntoView({ block: "nearest", behavior: "instant" });
    }
  }
  function showDetail() {
    detail.focus({ preventScroll: true });
    detail.scrollIntoView({ block: "start", behavior: "instant" });
  }
  const closeButton = () => h("button", { "aria-label": "Fechar o dia", onclick: () => closeDay() }, "Fechar");
  const filters = factFilters(store, () => load(), () => {
    openDate = year = month = null;
    reference = false;
  });
  const groupingSelect = h("select", { "aria-label": "Agrupamento do dia", onchange: () => { grouping = groupingSelect.value; sessionStorage.setItem("mt5p.calendarGrouping", grouping); load(); } },
    h("option", { value: "saída", selected: grouping === "saída" }, "Dia da saída"), h("option", { value: "entrada", selected: grouping === "entrada" }, "Dia da entrada"));
  const simulation = simulationDetails();
  clear(main, viewHeader("Calendário", "Conta gravada · dias do servidor. O período filtra as saídas. Mudar o agrupamento redistribui essas mesmas operações."),
    simulation.element, h("div", { class: "toolbar history-controls" }, filters.elements, groupingSelect, filters.sync),
    body, h("div", { class: "section" }, detail));

  const params = () => {
    const p = filters.params();
    p.set("grouping", grouping);
    return p;
  };
  let seq = 0;
  async function load() {
    const mine = ++seq;
    dayRequest++;
    dropDay();
    detail.hidden = true;
    clear(detail);
    clear(body, h("p", { role: "status" }, "Consultando o recorte…"));
    let next;
    try { next = await api(`/api/calendar?${params()}`); } catch (error) { if (mine === seq) { dropDay(); clear(detail); clear(body, errorBox(error)); } return; }
    if (mine !== seq) return;
    data = next;
    if (data.error) { dropDay(); clear(body, h("div", { class: "notice" }, data.error)); clear(detail); return; }
    filters.apply(data);
    selectedDays = new Map(data.selection.days.map(d => [d.date, d]));
    observations = new Map((data.observations || []).map(o => [o.date, o]));
    const last = data.selection.days.at(-1)?.date ?? data.days.at(-1)?.date ?? new Date(data.window.today * 1000).toISOString().slice(0, 10);
    year = year ?? Number(last.slice(0, 4));
    month = month ?? Number(last.slice(5, 7)) - 1;
    draw();
    if (openDate && data.days.some(d => d.date === openDate)) showDay(openDate);
    else { openDate = null; clear(detail); }
  }

  // Escala divergente: intensidade pelo |líquido| relativo ao maior |líquido| diário do ano mostrado; o valor vai escrito.
  const tone = (net, top) => {
    if (!net || !top) return "--tone:var(--ink2);--share:0%";
    const share = Math.round(100 * Math.min(Math.abs(net) / top, 1));
    return `--tone:var(--${net > 0 ? "good" : "bad"});--share:${share}%`;
  };

  function draw() {
    if (openDate && !openDate.startsWith(mode === "mes" ? `${year}-${pad(month + 1)}-` : `${year}-`)) closeDay(false);
    const byDate = new Map(data.days.map((d) => [d.date, d]));
    const yearDays = data.days.filter((d) => d.date.startsWith(String(year)));
    const top = Math.max(0, ...yearDays.map(d => Math.abs((!reference && selectedDays.get(d.date) || d).net)));
    const yearCell = data.years.find((y) => y.year === String(year));
    const bounded = data.window.start != null;
    const cut = data.selection;
    const modeSwitch = h("div", { class: "toolbar" }, [["mes", "Mês"], ["ano", "Ano"]].map(([key, label]) => h("button", {
      "aria-pressed": mode === key ? "true" : "false", onclick: () => { mode = key; sessionStorage.setItem("mt5p.calendarMode", key); draw(); } }, label)));
    const nav = mode === "mes"
      ? [h("button", { "aria-label": "Mês anterior", onclick: () => { month -= 1; if (month < 0) { month = 11; year -= 1; } draw(); } }, "◀"),
        h("strong", {}, `${MONTHS[month]} de ${year}`),
        h("button", { "aria-label": "Próximo mês", onclick: () => { month += 1; if (month > 11) { month = 0; year += 1; } draw(); } }, "▶")]
      : [h("strong", {}, `Ano ${year}`)];
    clear(body,
      scopeHeader(data, cut),
      h("div", { class: "seal" },
        h("span", {}, `dia da ${data.grouping} · sessão do instrumento não verificada`),
        cut.incomplete ? h("span", { class: "bad" }, `${cut.incomplete} incompleta(s) fora`) : null,
        cut.open ? h("span", {}, `${cut.open} aberta(s) fora`) : null),
      syncEvidence(data.last_sync),
      revisionNotice(data.fact_revisions),
      h("div", { class: "toolbar section" }, modeSwitch, ...nav, h("span", { class: "spacer" }),
        h("button", { "aria-label": "Ano anterior", onclick: () => { year -= 1; draw(); } }, `◀ ${year - 1}`),
        h("button", { "aria-label": "Próximo ano", onclick: () => { year += 1; draw(); } }, `${year + 1} ▶`)),
      h("div", { class: "calendar-reference" },
        mode === "mes" ? referenceTotals(MONTHS[month], data.months.find(m => m.month === `${year}-${pad(month + 1)}`)) : null,
        referenceTotals(String(year), yearCell)),
      h("div", { class: "toolbar calendar-key" },
        bounded && h("button", { "aria-pressed": String(reference), onclick: () => {
          reference = !reference; closeDay(false); draw();
        } }, reference ? "Voltar ao recorte" : "Ver dias completos"),
        h("span", { class: "hint" }, bounded ? (reference ? "Grade de referência · dias completos, independente do período." :
          "Datas sublinhadas pertencem ao recorte. As demais exibem a referência completa.") : "Dias completos do histórico."),
        h("span", { class: "hint" }, `+ ganho · − perda · 0 zerado. A faixa compara o valor absoluto com o maior exibido em ${year} (${yearDays.length ? fmt.num(top) : "—"}).`)),
      h("div", { class: "calendar-board" }, mode === "mes" ? monthGrid(byDate, top) : yearGrid(byDate, top)));
  }

  function referenceTotals(name, totals) {
    const count = (n, unit, plural = unit + "s") => String(n) + " " + (n === 1 ? unit : plural);
    return h("div", {}, h("span", {}, `Referência · ${name} ${name === String(year) ? "(ano inteiro)" : "(mês inteiro)"}`),
      totals ? [
        h("strong", { class: fmt.signClass(totals.net) }, fmt.signed(totals.net)),
        h("span", {}, `${count(totals.n, "operação", "operações")} · custos ${fmt.num(totals.costs)}`),
        h("span", {}, `${count(totals.days, "dia")} · ${count(totals.positive_days, "positivo")} · ${count(totals.negative_days, "negativo")} · ${count(totals.zero_days, "zerado")}`),
      ] : h("span", {}, "Sem operações"));
  }

  function dayButton(date, full, top, compact) {
    const cut = selectedDays.get(date);
    const inRange = !reference && data.window.start != null && (grouping === "entrada" ? !!cut :
      date >= new Date(data.window.start * 1000).toISOString().slice(0, 10) &&
      date <= new Date(data.window.end * 1000).toISOString().slice(0, 10));
    const cell = !reference && cut ? cut : full;
    const scope = !reference && cut ? "recorte" : "dia inteiro de referência";
    const [, mm, dd] = date.split("-").map(Number);
    const observation = observations.get(date);
    const empty = observationText(observation);
    const label = cell ? `${dd} de ${MONTHS[mm - 1]}: ${fmt.signed(cell.net)}, ${cell.n} operação(ões), melhor ${fmt.signed(cell.best)}, pior ${fmt.signed(cell.worst)}` : `${dd} de ${MONTHS[mm - 1]} · ${empty}`;
    const open = (date === openDate ? " open" : "") + (inRange && (cut || !full) ? " in-range" : "");
    const description = `${label} · ${scope}` + (cell && observation && !reference ? ` · ${observationText(observation)}` : "");
    const active = cell ? { "aria-expanded": String(date === openDate), "aria-controls": detail.id, onclick: () => showDay(date) } : {};
    if (compact) {
      return h(cell ? "button" : "div", { class: `cal-mini${cell ? " has" : ""}${open}`, style: cell ? tone(cell.net, top) : null,
        title: description, "aria-label": description, dataset: { date }, ...active },
        String(dd), cell ? h("span", { class: fmt.signClass(cell.net) }, cell.net > 0 ? "+" : cell.net < 0 ? "−" : "0") : null);
    }
    const weekday = DOW[(new Date(date + "T00:00Z").getUTCDay() + 6) % 7];
    return h(cell ? "button" : "div", { class: `cal-day${cell ? " has" : ""}${open}`, style: cell ? tone(cell.net, top) : null, "aria-label": description, dataset: { date }, ...active },
      h("span", { class: "d" }, String(dd), h("span", { class: "weekday" }, " " + weekday)),
      cell ? h("span", { class: `v ${fmt.signClass(cell.net)}` }, fmt.signed(cell.net))
        : h("span", { class: "n" }, observation?.state === "sem_operacao" ? "Sem operação" : observation?.coverage === "parcial" ? "Incompleto" : "Sem dados"),
      cell ? h("span", { class: "n" }, `${cell.n} op · ${cell.wins}G/${cell.losses}P${cell.zeros ? `/${cell.zeros}Z` : ""}`) : null,
      cell && cell.n > 1 ? h("span", { class: "n bounds" }, `${fmt.signed(cell.worst)} a ${fmt.signed(cell.best)}`) : null);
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
    return h("div", { class: "cal-grid section", role: "group", "aria-label": `Calendário de ${MONTHS[month]} de ${year}` }, DOW.map((d) => h("div", { class: "dow" }, d)), cellsOf(year, month, byDate, top, false));
  }

  function yearGrid(byDate, top) {
    return h("div", { class: "cal-year section" }, MONTHS.map((name, i) => {
      const m = data.months.find((x) => x.month === `${year}-${pad(i + 1)}`);
      return h("section", { class: "card cal-month" },
        h("h3", {}, h("button", { class: "link", onclick: () => { month = i; mode = "mes"; sessionStorage.setItem("mt5p.calendarMode", mode); draw(); } }, name),
          h("span", { class: `right ${m ? fmt.signClass(m.net) : "muted"}` }, m ? `${fmt.signed(m.net)} · ${m.n} op` : "—")),
        h("div", { class: "cal-mini-grid", role: "group", "aria-label": `${name} de ${year}` }, DOW.map((d) => h("div", { class: "dow" }, d[0])), cellsOf(year, i, byDate, top, true)));
    }));
  }

  async function showDay(date) {
    const mine = ++dayRequest;
    openDate = date;
    markDay();
    const origin = body.querySelector(`button[data-date="${date}"]`);
    const intendedFocus = document.activeElement;
    const reveal = () => {
      if (document.activeElement === intendedFocus || document.activeElement === origin) showDetail();
    };
    const p = params();
    p.set("date", date);
    p.set("revision", data.revision);
    p.set("reference", String(reference || !selectedDays.has(date)));
    dropDay();
    detail.hidden = false;
    detail.setAttribute("aria-label", `Dia ${fmt.isoDate(date)}`);
    clear(detail, h("p", { role: "status" }, "Consultando o dia…"), closeButton());
    let d;
    try { d = await api(`/api/calendar/day?${p}`); }
    catch (error) {
      if (mine === dayRequest) {
        clear(detail, errorBox(error), h("button", { onclick: load }, "Atualizar grade"), closeButton());
        reveal();
      }
      return;
    }
    if (mine !== dayRequest) return;
    dropDay();
    if (d.error) { clear(detail, errorBox(d.error), closeButton()); reveal(); return; }
    const s = d.summary;
    if (!s.n) { clear(detail, card(`Dia ${fmt.isoDate(date)}`, h("p", { class: "muted" }, "Sem operações fechadas neste dia no recorte atual."), closeButton())); reveal(); return; }
    const groupColumns = (label) => [{ label, value: (g) => g.label }, { label: "Nº", num: true, value: (g) => fmt.int(g.n) },
      { label: "Líquido", num: true, value: (g) => fmt.signed(g.net), cls: (g) => fmt.signClass(g.net) },
      { label: "Bruto", num: true, value: (g) => fmt.signed(g.gross) }, { label: "Custos", num: true, value: (g) => fmt.num(g.costs) },
      { label: "Ganhos · perdas", num: true, value: (g) => `${g.wins} · ${g.losses}` }];
    const curveBox = h("div", { class: "chart-box small", role: "img", "aria-label": `Resultado acumulado do dia ${fmt.isoDate(date)}` });
    const frame = resultChartFrame(curveBox);
    clear(detail, h("section", { class: "card" }, h("h2", {}, `Dia ${fmt.isoDate(date)}`, h("span", { class: "right" }, `dia da ${d.grouping} · ${d.reference ? "referência completa" : d.window.label}`,
      closeButton())),
      h("div", { class: "grid cards" },
        metric("Resultado líquido", fmt.signed(s.net), `${s.n} ${s.n === 1 ? "operação fechada" : "operações fechadas"}`, fmt.signClass(s.net)),
        metric("Bruto · custos", `${fmt.signed(s.gross)} · ${fmt.num(s.costs)}`, `comissão ${fmt.num(s.commission)} · taxa ${fmt.num(s.fee)} · swap ${fmt.num(s.swap)}`),
        metric("Ganhos · perdas · zeradas", `${s.wins} · ${s.losses} · ${s.zeros}`, `Métricas v${s.metric_version}`),
        metric("Taxa de acerto (sobre o total)", fmt.pct(s.win_rate)),
        metric("Taxa de acerto (sobre decididas)", fmt.pct(s.win_rate_decided),
          s.win_rate_decided == null ? "Sem operações decididas" : "Ganhadoras ÷ (ganhadoras + perdedoras)"),
        metric("Execuções", `${d.by_magic.length} ${d.by_magic.length === 1 ? "origem" : "origens"} · ${d.by_symbol.length} ${d.by_symbol.length === 1 ? "ativo" : "ativos"}`, d.excluded.aberta || d.excluded.incompleta ? `fora: ${d.excluded.aberta} aberta(s), ${d.excluded.incompleta} incompleta(s)` : "nenhuma aberta ou incompleta no dia")),
      h("div", { class: "grid two section" },
        card("Curva do dia (por operação fechada)", frame.element, h("p", { class: "hint" }, "Acumulado na ordem de saída. A curva de 1 s depende do coletor (F3).")),
        h("div", {}, card("Por origem", table(groupColumns("Origem / magic"), d.by_magic)), h("div", { class: "section" }, card("Por ativo", table(groupColumns("Ativo"), d.by_symbol))))),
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
    const series = chart.addSeries(L.BaselineSeries, { lineType: L.LineType.WithSteps, priceFormat: resultFormat, baseValue: { type: "price", price: 0 }, ...colors(),
      topFillColor1: "transparent", topFillColor2: "transparent", bottomFillColor1: "transparent", bottomFillColor2: "transparent", pointMarkersVisible: true });
    series.setData(points);
    const cleanupChart = themeChart(chart, () => { chart.timeScale().applyOptions({ secondsVisible: true }); series.applyOptions(colors()); });
    cleanupDay = () => { frame.dispose(); cleanupChart(); };
    chart.timeScale().fitContent();
    reveal();
  }

  load();
  const off = store.on((_, keys) => {
    if (!keys.includes("period")) return;
    openDate = year = month = null;
    reference = false;
    load();
  });
  return () => { off(); simulation.dispose(); seq++; dayRequest++; dropDay(); };
}
