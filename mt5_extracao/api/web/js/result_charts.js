import { cssVar, fmt, h } from "./core.js";
import { chartOptions, primaryChartButton, promoteChartPane, resultChartFrame, themeChart } from "./chart_frame.js";

export function comparisonChart(box, curves, controls = [], { priceFormat, reference, cursor } = {}) {
  const L = window.LightweightCharts;
  const group = h("input", { type: "checkbox", checked: true });
  const status = h("span", { class: "hint muted", role: "status" });
  const checks = curves.map(({ label, title, color }, index) => {
    const input = h("input", { type: "checkbox", checked: true });
    const sample = h("span", { "aria-hidden": true, style: `color: var(--${color})` }, ["━", "┅", "┈"][index % 3]);
    return { input, label: h("label", { class: "chip", title }, input, sample, label) };
  });
  const selection = h("div", { class: "result-curve-list", role: "group", "aria-label": "Curvas visíveis" }, checks.map(({ label }) => label));
  const frame = resultChartFrame(box, [controls, h("label", { class: "chip" }, group, "Plotar agrupado"), selection, status]);
  let chart, cleanup, entries = [], previousLayout = null;
  let primaryIndex = null, controlFrame = 0;

  function markPrimary(entry, scroll = false) {
    primaryIndex = entry.index;
    promoteChartPane(chart, entry.series.getPane());
    if (scroll) box.parentElement.scrollTop = 0;
    cancelAnimationFrame(controlFrame);
    controlFrame = requestAnimationFrame(() => {
      for (const item of entries) {
        if (!item.control) continue;
        const cell = item.series.getPane().getHTMLElement()?.cells[1];
        if (!cell) continue;
        if (cell !== item.control.parentElement) cell.append(item.control);
        item.button.setAttribute("aria-pressed", String(item.index === primaryIndex));
      }
    });
  }
  const active = () => checks.flatMap(({ input }, i) => input.checked ? [i] : []);

  function draw() {
    const visible = active();
    group.disabled = visible.length > 12;
    group.checked ||= group.disabled;
    status.textContent = visible.length > 12 ? "Selecione até 12 curvas para separar em painéis." :
      !visible.length ? "Selecione uma curva para exibir." : "";
    cursor?.update(null, visible);
    const layout = group.checked ? "grouped" : visible.join(",");
    if (layout === previousLayout && chart) {
      entries.forEach(({ series, index }) => series.applyOptions({ visible: checks[index].input.checked }));
      return;
    }
    const range = chart?.timeScale().getVisibleRange();
    cancelAnimationFrame(controlFrame);
    cleanup?.();
    previousLayout = layout;
    box.style.setProperty("--result-chart-height", `${Math.max(300, 290 + (visible.length - 1) * 135 * Number(!group.checked))}px`);
    chart = L.createChart(box, { autoSize: true, ...chartOptions() });
    if (cursor) chart.subscribeCrosshairMove(({ time }) => { if (time != null) cursor.update(time); });
    const indices = group.checked ? curves.map((_, index) => index) : visible;
    entries = indices.map((index, pane) => {
      const { label, color, points } = curves[index];
      const series = chart.addSeries(L.LineSeries, { color: cssVar(color), title: label, lineWidth: 2,
        lineStyle: [L.LineStyle.Solid, L.LineStyle.Dashed, L.LineStyle.Dotted][index % 3],
        ...(priceFormat ? { priceFormat } : {}),
        ...(cursor ? { lineType: L.LineType.WithSteps, pointMarkersVisible: true, pointMarkersRadius: 3 } : {}),
        priceLineVisible: false,
        lastValueVisible: !group.checked || curves.length <= 4, visible: checks[index].input.checked }, group.checked ? 0 : pane);
      series.setData(points);
      if (reference !== undefined && (!group.checked || pane === 0)) series.createPriceLine({
        price: reference, lineWidth: 1, lineStyle: L.LineStyle.Dotted, color: cssVar("muted"), axisLabelVisible: false,
      });
      const entry = { series, index };
      if (!group.checked && visible.length > 1) {
        entry.button = primaryChartButton(label, () => markPrimary(entry, true));
        entry.control = h("div", { class: "result-pane-label" }, entry.button, h("span", { class: "operate-pane-title" }, label));
      }
      return entry;
    });
    if (!group.checked && entries.length) markPrimary(entries.find((entry) => entry.index === primaryIndex) || entries[0]);
    if (range && entries.some(({ index }) => curves[index].points.length)) chart.timeScale().setVisibleRange(range);
    else chart.timeScale().fitContent();
    cleanup = themeChart(chart, () => entries.forEach(({ series, index }) => series.applyOptions({ color: cssVar(curves[index].color) })));
  }

  if (cursor) frame.element.append(cursor.element);
  selection.addEventListener("change", draw);
  group.addEventListener("change", draw);
  return { element: frame.element, draw, dispose() { cancelAnimationFrame(controlFrame); frame.dispose(); cleanup?.(); } };
}

// A curva existente já representa a sequência gravada de patrimônio. O eixo
// ordinal conserva inclusive execuções sem timestamp e pontos no mesmo instante.
export function equityChart(points,title="Curva de patrimônio do backtest",link=null){
  const L=window.LightweightCharts;
  const data=(points||[]).flatMap((point,index)=>{
    const value=typeof point==="number"?point:point?.equity??point?.[1];
    const time=link?point?.seq:index+1;
    return Number.isFinite(value)&&Number.isFinite(time)?[{time,value}]:[];
  });
  if(!L||data.length<2)return null;
  const box=h("div",{class:"chart-box small",role:"region","aria-label":title});
  const select=link?h("select",{"aria-label":"Evento na curva de patrimônio"},data.map(p=>h("option",{value:p.time},`#${p.time} · ${p.time===0?"Capital inicial":"Evento"} · ${fmt.num(p.value)}`))):null;
  if(select)select.addEventListener("change",()=>link.choose(Number(select.value)));
  const frame=resultChartFrame(box,[select,h("span",{class:"hint muted"},link?"Eixo horizontal: sequência do diário · vertical: patrimônio SIM":"Eixo horizontal: posição na curva gravada")]);
  let cleanup,markers,chosen=null;
  function setSelected(seq){
    chosen=seq;
    if(select)select.value=data.some(p=>p.time===seq)?String(seq):"";
    if(markers)markers.setMarkers(data.some(p=>p.time===seq)?[{time:seq,position:"inBar",color:cssVar("accent"),shape:"circle",text:"#"+seq,size:1.1}]:[]);
  }
  return {element:frame.element,setSelected,
    draw(){
      const label=position=>link?`#${fmt.int(position)}`:fmt.int(position);
      const chart=L.createChart(box,{autoSize:true,...chartOptions(),localization:{timeFormatter:label},timeScale:{...chartOptions().timeScale,tickMarkFormatter:label}});
      const format=()=>({lineColor:cssVar("series0"),topColor:cssVar("series0")+"38",bottomColor:"transparent"});
      const series=chart.addSeries(L.AreaSeries,{...format(),priceLineVisible:false,priceFormat:{type:"custom",minMove:.01,formatter:v=>fmt.num(v)}});
      series.setData(data);
      chart.timeScale().fitContent();
      if(link){
        markers=L.createSeriesMarkers(series);
        chart.subscribeClick(({time})=>{if(data.some(p=>p.time===time))link.choose(time);});
        setSelected(chosen);
      }
      cleanup=themeChart(chart,()=>{series.applyOptions(format());if(link)setSelected(chosen);});
    },
    dispose(){frame.dispose();cleanup?.();markers=null;}
  };
}
