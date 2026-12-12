import { clear, h } from "../core.js";
import { indicatorScaleGroups, indicatorVisualNote } from "./operate_visual.js";

export function createIndicatorPicker(indicatorList, { idPrefix, selectIndicators }) {
  const indicatorBoxes = new Map(), scaleBoxes = [];

  function indicatorRow(ind, unit) {
    const box = h("input", { type: "checkbox", value: ind.id, disabled: !ind.plot,
      onchange: () => selectIndicators([ind.id], box.checked) });
    if (ind.plot) indicatorBoxes.set(ind.id, box);
    const note = indicatorVisualNote(ind.id);
    return h("label", { class: ind.plot ? "ind-row" : "ind-row off",
      title: ind.plot ? [ind.id, ind.unit, ind.detail, note].filter(Boolean).join(" · ") : ind.reason },
      box, h("span", { class: "ind-row-text" }, ind.label, unit ? h("small", {}, unit) : null),
      ind.plot ? null : h("span", { class: "badge soon" }, ind.blocked ? "bloqueado" : (ind.unavailableLabel || "F5")));
  }

  function render(catalog) {
    indicatorBoxes.clear();
    scaleBoxes.length = 0;
    const scales = indicatorScaleGroups(catalog).map(({ title, unit, items }, index) => {
      if (items.length === 1) return indicatorRow(items[0], unit);
      const ids = items.map(({ id }) => id);
      const box = h("input", { type: "checkbox", "aria-label": `Selecionar ${title}`,
        onchange: () => selectIndicators(ids, box.checked) });
      const count = h("span", { class: "ind-scale-count", "aria-hidden": "true" });
      scaleBoxes.push({ ids, box, count });
      const rows = h("div", { class: "ind-scale-rows", id: `${idPrefix}-scale-${index}`, hidden: true },
        items.map((ind) => indicatorRow(ind)));
      const toggle = h("button", { type: "button", class: "ind-scale-toggle", "aria-expanded": "false", "aria-controls": rows.id,
        onclick: () => {
          rows.hidden = !rows.hidden;
          toggle.setAttribute("aria-expanded", String(!rows.hidden));
          if (rows.hidden) return;
          const viewport = indicatorList.getBoundingClientRect();
          const headerRoom = toggle.getBoundingClientRect().top - viewport.top;
          const hiddenRows = rows.getBoundingClientRect().bottom - viewport.bottom;
          indicatorList.scrollTop += Math.max(0, Math.min(headerRoom, hiddenRows));
        } },
        h("span", { class: "ind-row-text" }, title, unit ? h("small", {}, unit) : null), count);
      return h("section", { class: "ind-scale", "aria-label": title },
        h("div", { class: "ind-scale-head" }, box, toggle), rows);
    });
    const unavailable = catalog.filter((ind) => !ind.plot);
    clear(indicatorList, scales, unavailable.length ? h("details", { class: "ind-scale ind-unavailable" },
      h("summary", {}, "Indicadores indisponíveis"), h("div", { class: "ind-scale-rows" }, unavailable.map((ind) => indicatorRow(ind)))) : null);
  }

  function update(selected) {
    for (const [id, box] of indicatorBoxes) box.checked = selected.has(id);
    for (const { ids, box, count } of scaleBoxes) {
      const checked = ids.filter((id) => selected.has(id)).length;
      box.checked = checked === ids.length;
      box.indeterminate = checked > 0 && !box.checked;
      count.textContent = `${checked}/${ids.length}`;
    }
  }

  return { render, update };
}
