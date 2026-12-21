// Identificação e cobertura do inventário comum a Dados e Backtests.
import { fmt, h, table } from "./core.js";

export const seriesName = r => `${r.symbol} ${r.timeframe_name || r.timeframe}`;

export function coverageText(r, compact = false) {
  if (!r.start || !r.end) return "Cobertura indisponível";
  const label = d => fmt.isoDate(d) + (compact ? "" : " " + fmt.dateTime(d).slice(11, 16));
  return `${label(r.start)} a ${label(r.end)}`;
}

export function qualityText(r) {
  const q = r.quality;
  if (!q?.blocks) return h("div", { class: "muted" }, q?.unreadable ? "Relatório ilegível" : "Sem relatório");
  return h("div", { class: q.problems || q.unreadable ? "warn" : "muted" },
    `${q.problems}/${q.blocks} blocos com alerta`,
    h("div", {}, q.gaps === null ? "Lacunas desconhecidas" : `${fmt.int(q.gaps)} lacuna(s) informada(s)`),
    q.unreadable > 0 && h("div", {}, `${q.unreadable} ilegível(is)`));
}

export function seriesReview(series, basis) {
  return table([
    { label: "Série selecionada", value: seriesName },
    { label: "Barras", num: true, value: r => fmt.int(r.rows) },
    { label: basis === "utc" ? "Cobertura UTC" : "Cobertura no servidor", value: r => coverageText(r) },
    { label: "Atualidade", value: r => r.texts[4] },
    { label: "Qualidade", value: qualityText },
  ], series, { maxHeight: "17rem" });
}

export function revealReview(element) {
  element.focus({ preventScroll: true });
  element.scrollIntoView({ block: "center" });
}
