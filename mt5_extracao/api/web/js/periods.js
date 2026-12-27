import { h } from "./core.js";
import { coverageText } from "./series.js";

export function clockText(clock) {
  if (!clock) return "Relógio sem registro";
  if (clock.broker_timezone) return "Servidor · " + clock.broker_timezone;
  const hours = clock.broker_utc_offset_hours ?? clock.broker_utc_offset;
  if (clock.offset_state !== "declared" || !Number.isFinite(hours)) return "Servidor · fuso não declarado";
  const minutes = Math.round(Math.abs(hours)*60);
  const pad = v => String(v).padStart(2,"0");
  return "Servidor · UTC" + (hours >= 0 ? "+" : "−") + pad(Math.floor(minutes/60)) + ":" + pad(minutes%60);
}

// A seleção visual em datas não deve truncar o horário exato da primeira/última barra.
export function periods(from, to, label, changed, { multiple = false, query = null, clock = null } = {}) {
  const select = h("select", { "aria-label": label },
    h("option", { value: "full" }, multiple ? "Base completa por série" : "Base completa"),
    multiple && h("option", { value: "common" }, "Período comum"),
    h("option", { value: "custom" }, "Personalizado"));
  const hint = h("span", { class: "hint muted" });
  let series = [];
  if (query && (query.get("date_from") || query.get("date_to"))) {
    select.value = "custom";
    from.value = query.get("date_from") || "";
    to.value = query.get("date_to") || "";
  }
  function sync(list = series) {
    series = list.filter(r => r?.start && r?.end);
    if (select.value === "custom") {
      hint.textContent = "Datas editadas · dias inteiros no relógio da série" + (clock ? " · " + clockText(clock) : "");
      return;
    }
    const common = select.value === "common";
    const starts = series.map(r => r.start).sort(), ends = series.map(r => r.end).sort();
    const start = starts.at(common ? -1 : 0), end = ends.at(common ? 0 : -1);
    from.value = start?.slice(0, 10) || "";
    to.value = end?.slice(0, 10) || "";
    hint.textContent = !series.length ? "Selecione uma fonte disponível." :
      start > end ? "Sem período comum." :
      (common ? "Interseção bruta · " : series.length > 1 ? "Extremos das bases · " : clock ? "" : "Servidor · ") +
      coverageText({ start, end }) + (clock ? " · " + clockText(clock) : "") + (common ? " · confira o aquecimento na revisão" : "");
  }
  for (const field of [from, to]) {
    const custom = () => { select.value = "custom"; sync(); changed(); };
    field.addEventListener("input", custom);
    field.addEventListener("change", custom);
  }
  select.addEventListener("change", () => { sync(); changed(); });
  function body() {
    return { period_mode: select.value,
      date_from: select.value === "custom" ? from.value || null : null,
      date_to: select.value === "custom" ? to.value || null : null };
  }
  return { sync, body, select, hint, controls: h("label", { class: "chip" }, "Período", select) };
}

export function seriesQuery(series, selection) {
  const q = new URLSearchParams({ symbol: series.symbol, tf: series.timeframe_name || series.timeframe });
  for (const k of ["date_from", "date_to"]) if (selection?.[k]) q.set(k, selection[k]);
  return q;
}
