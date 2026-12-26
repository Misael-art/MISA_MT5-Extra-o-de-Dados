// Leituras visuais dos resultados de collector.projection. Nenhuma série oculta muda os totais.
import { api, clear, cssVar, errorBox, fmt, h, table } from "./core.js";

const dayStates = { positivo: "Positivo", negativo: "Negativo", zerado: "Zerado", sem_operacao: "Sem operação",
  sem_dados: "Sem dados", incompleto: "Sem conclusão" };
const evidence = { consultado: "Dia consultado", parcial: "Cobertura incompleta", desconhecida: "Cobertura desconhecida" };

export function observationText(item) {
  return item ? `${dayStates[item.state]} · ${evidence[item.coverage]}` : "Sem dados · cobertura desconhecida";
}

export const resultFormat = { type: "custom", minMove: .01, formatter: v => fmt.signed(v) };

// Último valor de fechamento disponível até o instante da consulta. Antes da primeira saída o valor é ausente.
function asOf(points, t) {
  let lo = 0, hi = points.length;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    if (points[mid].time <= t) lo = mid + 1;
    else hi = mid;
  }
  return points[lo - 1];
}

export function eventCursor(curves, unit, reduced) {
  const times = [...new Set(curves.flatMap(c => c.points.map(p => p.time)))].sort((a, b) => a - b);
  const range = h("input", { type: "range", min: 0, max: Math.max(0, times.length - 1), value: times.length - 1,
    "aria-label": "Instante de fechamento", disabled: times.length < 2 });
  const stamp = h("strong");
  const readout = h("div", { class: "curve-readout" });
  const difference=h("div",{class:"hint",role:"status"});
  const pin=h("button",{disabled:times.length<2,onclick:()=>{reference=reference==null?times[current]:null;pin.textContent=reference==null?"Fixar ponto de comparação":"Limpar ponto de comparação";current=null;update();}},"Fixar ponto de comparação");
  const element = h("div", { class: "event-cursor" }, range, stamp, readout,pin,difference,
    reduced && h("span", { class: "warn" }, "Leitura dos pontos preservados na redução visual."));
  let hidden = new Set(), current, reference=null;
  function update(time, active) {
    if (active) hidden = new Set(curves.map((_, i) => i).filter(i => !active.includes(i)));
    const index = time == null ? Number(range.value) : times.indexOf(time);
    if (index < 0 || !times.length || (current === index && !active)) return;
    current = index;
    range.value = String(index);
    const t = times[index];
    stamp.textContent = `${fmt.serverTime(t, true)} · servidor · ${unit}`;
    const labels = [];
    clear(readout, curves.map((curve, i) => {
      const p = asOf(curve.points, t);
      const text = p ? fmt.signed(p.value) : "Sem saída";
      const note = !p || p.time === t ? "" : ` desde ${fmt.serverTime(p.time)}`;
      const visible = !hidden.has(i);
      labels.push(`${curve.label} ${text}${note}${visible ? "" : " (oculta)"}`);
      return h("span", {}, curve.label, " ", h("strong", { class: fmt.signClass(p?.value) }, text),
        note, visible ? "" : " · oculta");
    }));
    if(reference!=null)clear(difference,`Comparação desde ${fmt.serverTime(reference,true)} · diferença dos valores acumulados exibidos: `,curves.map((c,i)=>{
      const first=asOf(c.points,reference),last=asOf(c.points,t);
      return h("span",{},`${c.label}: ${first&&last?fmt.signed(last.value-first.value):"sem dois pontos"}${hidden.has(i)?" (oculta)":""} · `);
    }));
    else clear(difference);
    range.setAttribute("aria-valuetext", [stamp.textContent, ...labels].join(" · "));
  }
  range.addEventListener("input", () => update());
  update();
  return { element, update };
}

export function dailyExplorer(data, params, refresh) {
  const days = new Map(data.daily.map(d => [d.date, d]));
  const list = data.observations.map(o => ({ ...o, day: days.get(o.date) }));
  const select = h("select", { "aria-label": "Data do resultado" }, list.map(o =>
    h("option", { value: o.date }, `${fmt.isoDate(o.date)} · ${dayStates[o.state]}`)));
  const note = h("span", { class: "hint" });
  const target = h("div", { class: "day-inspection", tabindex: "-1" });
  const open = h("button", { onclick: () => show(select.value, open) }, "Abrir dia");
  const toolbar = h("div", { class: "toolbar" }, select, open, note);
  const detail = h("details", {}, h("summary", {}, "Consultar resultados por dia em tabela"));
  let ticket = 0;
  function choose(date) {
    const item = list.find(o => o.date === date);
    if (!item) return;
    select.value = date;
    open.disabled = !item.day;
    note.textContent = observationText(item) + (item.day ? ` · ${item.day.n} operação(ões) · ${fmt.signed(item.day.net)}` : "");
    ++ticket;
    clear(target);
  }
  async function show(date, origin) {
    choose(date);
    if (!days.has(date)) return;
    const mine = ++ticket;
    clear(target, h("p", { role: "status" }, "Consultando as saídas do dia…"));
    const query = params();
    query.set("date", date);
    query.set("grouping", "saída");
    try {
      const day = await api(`/api/calendar/day?${query}`);
      if (mine !== ticket || !target.isConnected) return;
      if (day.error || day.operations_digest !== data.operations_digest) {
        clear(target, h("p", { class: "notice", role: "alert" }, "O recorte mudou. Atualize antes de comparar. ",
          h("button", { onclick: refresh }, "Atualizar resultados")));
      } else {
        clear(target, h("div", { class: "toolbar" }, h("h3", {}, `Saídas de ${fmt.isoDate(date)} · ${day.summary.n} operação(ões)`),
          h("strong", { class: fmt.signClass(day.summary.net) }, `Líquido ${fmt.signed(day.summary.net)}`),
          h("button", { onclick: () => { clear(target); origin.focus(); } }, "Fechar saídas")),
          table([
            { label: "Saída no servidor", value: r => fmt.serverTime(r.exit_time, true) },
            { label: "Ativo", value: r => r.symbol },
            { label: "Origem", value: r => String(r.magic_text ?? r.magic) === "0" ? "Manual" : `Magic ${r.magic_text ?? r.magic}` },
            { label: "Bruto", value: r => fmt.signed(r.gross), num: true },
            { label: "Custos", value: r => fmt.signed(r.costs), num: true },
            { label: "Líquido", value: r => fmt.signed(r.net), num: true, cls: r => fmt.signClass(r.net) },
            { label: "Posição", value: r => r.position_id_text ?? r.position_id },
          ], day.operations));
      }
    } catch (error) {
      if (mine !== ticket || !target.isConnected) return;
      clear(target, errorBox(error), h("button", { onclick: () => show(date, origin) }, "Consultar novamente"));
    }
    target.focus({ preventScroll: true });
    target.scrollIntoView({ block: "center" });
  }
  select.addEventListener("change", () => choose(select.value));
  detail.addEventListener("toggle", () => {
    if (!detail.open || detail.querySelector("table")) return;
    detail.append(table([
      { label: "Data", value: o => o.day ? h("button", { class: "link", onclick: e => show(o.date, e.currentTarget) }, fmt.isoDate(o.date)) : fmt.isoDate(o.date) },
      { label: "Estado", value: observationText },
      { label: "Operações", num: true, value: o => fmt.int(o.day?.n ?? (o.state === "sem_operacao" ? 0 : null)) },
      ...[["Bruto", "gross"], ["Custos", "costs"], ["Líquido", "net"]].map(([label, key]) =>
        ({ label, num: true, value: o => fmt.signed(o.day?.[key]), cls: o => fmt.signClass(o.day?.[key]) })),
    ], list));
  });
  choose(data.daily.at(-1)?.date ?? list.at(-1)?.date);
  const description = h("div", { class: "daily-info" },
    h("strong", {}, `${data.daily.length} dias com operações · ${data.summary.n} operações fechadas`),
    h("span", {}, "● Zerado · Espaço sem barra indica ausência de fechamento elegível. Consulte a cobertura na tabela."));
  return { description, toolbar, target, detail,
    plot(chart) {
      const L = window.LightweightCharts;
      const bars = chart.addSeries(L.HistogramSeries, { priceLineVisible: false, priceFormat: resultFormat });
      const markers = L.createSeriesMarkers(bars, []);
      const paint = () => {
        bars.setData(list.map(o => o.day ? { time: o.date, value: o.day.net, color: cssVar(o.day.net > 0 ? "good" : o.day.net < 0 ? "bad" : "ink") }
          : { time: o.date }));
        markers.setMarkers(list.filter(o => o.state === "zerado").map(o => ({
          time: o.date, position: "inBar", shape: "circle", color: cssVar("ink"), size: 1, text: "0",
        })));
      };
      chart.subscribeClick(event => {
        if (!event.time) return;
        const date = typeof event.time === "string" ? event.time :
          [event.time.year, event.time.month, event.time.day].map(n => String(n).padStart(2, "0")).join("-");
        show(date, open);
      });
      paint();
      chart.timeScale().fitContent();
      return paint;
    } };
}
