import { chartOptions, resultChartFrame, themeChart } from "../chart_frame.js";
import { clear, cssVar, fmt, h } from "../core.js";

// Eixo ordinal do diário de SIM. O recibo tem hora própria, mesmo quando
// a execução só foi confirmada após o reinício e a troca de dia UTC.
export function simulationPrice(events, selection = {}, onSelect = null) {
  const L = window.LightweightCharts;
  const rows = events.filter(e => e.deal || e.state === "COTACAO");
  if (!L || !rows.length) return null;
  const box = h("div", { class: "chart-box small", role: "region", "aria-label": "Preços e negócios confirmados de SIM" });
  const detail = h("span", { role: "status", class: "hint" });
  const select = h("select", { "aria-label": "Evento no gráfico de SIM" },
    rows.map(e => h("option", { value: e.seq }, `#${e.seq} · ${e.deal ? "Negócio " + e.deal.ticket : "Cotação"}`)));
  const follow = h("button", { type: "button" }, "Seguir último evento");
  const frame = resultChartFrame(box, [select, follow, detail]);
  const bySeq = new Map(rows.map(e => [e.seq, e]));
  const label = seq => `#${fmt.int(seq)}`;
  const points = rows.map(e => ({ time: e.seq, value: (e.deal || e.command).price }));
  let cleanup, markers;

  function describe(event) {
    const deal = event.deal;
    const time = new Date(deal?.time_msc ?? event.time_msc).toISOString().replace("T", " ").replace("Z", " UTC");
    const description = deal
      ? `${deal.entry ? "Saída" : "Entrada"} · ${deal.type ? "venda" : "compra"} · negócio ${deal.ticket} · posição ${deal.position_id} · ${deal.volume} a ${fmt.num(deal.price)}`
      : `Cotação · ${fmt.num(event.command.price)}`;
    clear(detail, `${description} · evento ${event.seq} · ${time}`);
  }

  function selectPoint() {
    const current = select.value===""?null:bySeq.get(Number(select.value));
    if(current)describe(current);
    else clear(detail,"Ponto de patrimônio selecionado sem cotação ou negócio correspondente.");
    markers?.setMarkers(rows.flatMap(e => {
      if (!e.deal && current !== e) return [];
      const sell = Boolean(e.deal?.type);
      return [{ time: e.seq, shape: !e.deal ? "circle" : sell ? "arrowDown" : "arrowUp",
        color: cssVar(!e.deal ? "ink" : sell ? "down" : "up"), position: sell ? "aboveBar" : "belowBar",
        text: e === current ? label(e.seq) : "", size: e === current ? 1.3 : 0.7 }];
    }));
  }

  function choose() {
    const row = bySeq.get(Number(select.value));
    if(!row)return;
    selection.request = row.command.request_id;selection.initial=false;
    follow.disabled = false;
    selectPoint();onSelect?.(row.seq,false);
  }
  follow.onclick = () => {
    selection.request = null;selection.initial=false;
    follow.disabled = true;
    select.value = String(rows.at(-1).seq);
    selectPoint();onSelect?.(rows.at(-1).seq,true);
  };
  // O número pode voltar a ser usado após uma restauração. O pedido
  // distingue o evento escolhido de outro que tenha a mesma sequência.
  const pinned = rows.find(row => row.command.request_id === selection.request);
  if (!pinned) selection.request = null;
  follow.disabled = !pinned;
  select.value = String((pinned || rows.at(-1)).seq);
  select.addEventListener("change", choose);
  selectPoint();
  return {
    element: frame.element,
    setSelected(seq,following=false){
      select.value=bySeq.has(seq)?String(seq):"";
      follow.disabled=following;selectPoint();
    },
    draw() {
      const options = chartOptions();
      const chart = L.createChart(box, { autoSize: true, ...options, localization: { timeFormatter: label },
        timeScale: { ...options.timeScale, tickMarkFormatter: label } });
      const series = chart.addSeries(L.LineSeries, { color: cssVar("series0"), lineWidth: 2,
        pointMarkersVisible: true, priceLineVisible: false, priceFormat: { type: "price", precision: 0, minMove: 1 } });
      series.setData(points);
      markers = L.createSeriesMarkers(series);
      selectPoint();
      chart.timeScale().fitContent();
      chart.subscribeClick(({ time }) => {
        if (!bySeq.has(time)) return;
        select.value = String(time);
        choose();
      });
      cleanup = themeChart(chart, () => {
        series.applyOptions({ color: cssVar("series0") });
        selectPoint();
      });
    },
    dispose() { frame.dispose(); cleanup?.(); },
  };
}
