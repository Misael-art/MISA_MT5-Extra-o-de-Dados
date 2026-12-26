import { cssVar, h, toast } from "./core.js";
import { visualPalette } from "./views/operate_visual.js";

export function chartColors() {
  return { bg: cssVar("surface"), ink: cssVar("ink2"), grid: cssVar("grid"), border: cssVar("border"), up: cssVar("up"), down: cssVar("down") };
}

export function chartPriceDecimals(bars) {
  const values = bars.slice(-50).flatMap(({ open, high, low, close }) => [open, high, low, close]);
  return Math.min(6, Math.max(0, ...values.filter(Number.isFinite).map((value) => {
    const [significant, exponent] = String(value).split("e");
    return (significant.split(".")[1] || "").length - Number(exponent || 0);
  })));
}

export function chartOptions(c = chartColors()) {
  const palette = visualPalette();
  const fontSize = Math.round(parseFloat(getComputedStyle(document.documentElement).fontSize) * .78125);
  return {
    layout: { background: { color: c.bg }, textColor: c.ink, fontSize, fontFamily: getComputedStyle(document.body).fontFamily,
      attributionLogo: true, panes: { separatorColor: palette.slate + "9e", separatorHoverColor: c.grid } },
    localization: { locale: "pt-BR" },
    grid: { vertLines: { color: palette.neutral + "0d" }, horzLines: { color: palette.neutral + "0d" } },
    leftPriceScale: { borderColor: c.border }, rightPriceScale: { borderColor: c.border },
    timeScale: { borderColor: c.border, timeVisible: true, secondsVisible: false, lockVisibleTimeRangeOnResize: true },
  };
}

export function fullscreenButton({ onChange, onError = (message) => toast(message, "bad") } = {}) {
  let frame;
  const element = h("button", { type: "button", "aria-pressed": false, onclick: async () => {
    try {
      if (document.fullscreenElement === frame) await document.exitFullscreen();
      else await frame.requestFullscreen();
    } catch { onError("O navegador não permitiu abrir ou sair da tela cheia."); }
  } }, "Tela cheia");
  function update() {
    const active = document.fullscreenElement === frame;
    element.textContent = active ? "Sair da tela cheia" : "Tela cheia";
    element.setAttribute("aria-pressed", String(active));
    onChange?.();
  }
  return { element, attach(target) {
    frame = target;
    document.addEventListener("fullscreenchange", update);
  }, dispose() {
    document.removeEventListener("fullscreenchange", update);
    if (document.fullscreenElement === frame) document.exitFullscreen().catch(() => {});
  } };
}

// Moldura para curvas de comparação, resultados da conta e patrimônio.
export function resultChartFrame(box, controls = []) {
  const fullscreen = fullscreenButton();
  const element = h("section", { class: "result-chart-frame", "aria-label": box.getAttribute("aria-label") },
    h("div", { class: "toolbar result-chart-controls" }, controls, fullscreen.element), h("div", { class: "result-chart-scroll" }, box));
  fullscreen.attach(element);
  return { element, dispose: fullscreen.dispose };
}

export function themeChart(chart, updateSeries) {
  const update = () => { chart.applyOptions(chartOptions()); updateSeries?.(); };
  document.addEventListener("mt5p:theme", update);
  return () => { document.removeEventListener("mt5p:theme", update); chart.remove(); };
}

export function primaryChartButton(title, onSelect) {
  const label = `Tornar ${title} o gráfico principal`;
  return h("button", { type: "button", class: "chart-primary", title: label, "aria-label": label,
    "aria-pressed": false, onclick: onSelect });
}

export function promoteChartPane(chart, pane, stretch = 3) {
  const scale = chart.timeScale?.();
  const range = scale?.getVisibleLogicalRange();
  pane.moveTo(0);
  for (const other of chart.panes()) {
    const factor = other === pane ? stretch : 1;
    if (other.getStretchFactor() !== factor) other.setStretchFactor(factor);
  }
  if (range) scale.setVisibleLogicalRange(range);
}
