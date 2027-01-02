import { clear, h } from "../core.js";
import { indicatorScaleGroups, indicatorVisualNote, strokeSample, visualPalette } from "./operate_visual.js";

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

// Em Operar, o mesmo indicador mantém o traço entre leituras. As cores
// de direção e de limites continuam pertencendo ao indicador.
export function indicatorAppearance(prefs, refresh, training) {
  const key = "mt5p.lineStyles.v1";
  const colors = new Map([["amber", "Âmbar"], ["sky", "Azul"], ["violet", "Violeta"],
    ["volume", "Rosa"], ["lips", "Verde"], ["neutral", "Neutra"]]);
  const widths = new Map([["1", "1 px"], ["2", "2 px"], ["3", "3 px"], ["4", "4 px"]]);
  const dashes = new Map([["solid", []], ["dash", [6, 4]], ["dot", [2, 3]]]);
  const saved = new Map();
  const clean = (value) => {
    const style = {};
    if (colors.has(value?.tone)) style.tone = value.tone;
    if (widths.has(value?.width)) style.width = value.width;
    if (dashes.has(value?.pattern)) style.pattern = value.pattern;
    return style;
  };
  try {
    const raw = JSON.parse(prefs.getItem(key));
    if (Array.isArray(raw)) {
      for (const row of raw) if (typeof row?.id === "string") saved.set(row.id, clean(row));
    }
  } catch { /* Sem preferências legíveis, usar o estilo original. */ }
  const field = (label, options) => h("select", { "aria-label": label, onchange: preview },
    h("option", { value: "" }, "Padrão"), [...options].map(([value, name]) => h("option", { value }, name)));
  const tone = field("Cor da linha", colors);
  const width = field("Espessura da linha", widths);
  const pattern = field("Padrão da linha", new Map([["solid", "Contínua"], ["dash", "Traços"], ["dot", "Pontos"]]));
  const sample = h("canvas", { width: 200, height: 36, "aria-hidden": true });
  const notice = h("small", { role: "status" });
  const picker = h("select", { "aria-label": "Linha no gráfico", onchange: () => choose(picker.value) });
  const options = new Map();
  const toggle = h("button", { type: "button", hidden: true, "aria-expanded": "false",
    onclick: () => { if (panel.hidden) open(picker.value); else cancel(); } }, "Ajustar linhas");
  const panel = h("div", { class: "line-preferences", hidden: true, role: "group", "aria-label": "Aparência das linhas",
    onkeydown: (e) => { if (e.key === "Escape") { e.preventDefault(); e.stopPropagation(); cancel(); toggle.focus(); } } },
    h("label", {}, "Indicador", picker), h("label", {}, "Cor", tone), h("label", {}, "Largura", width),
    h("label", {}, "Traço", pattern), h("div", { class: "line-example" }, sample, notice),
    h("div", { class: "toolbar wrap" },
      h("button", { type: "button", class: "primary", onclick: save }, "Salvar traço"),
      h("button", { type: "button", onclick: cancel }, "Desfazer prévia"),
      h("button", { type: "button", onclick: () => { tone.value = width.value = pattern.value = ""; preview(); } }, "Padrão da linha")));
  let draft = null, signature = "";
  const hint = () => tone.disabled ? "As cores de alta e baixa são fixas."
    : options.get(picker.value)?.coloring ? "As cores dos alertas permanecem." : "";
  function paint() {
    const item = options.get(picker.value);
    if (panel.hidden || !item) return;
    const style = { ...item.original };
    apply({ ...item, style });
    const ctx = sample.getContext("2d");
    ctx.setTransform(2, 0, 0, 2, 0, 0);
    ctx.clearRect(0, 0, 100, 18);
    const palette = visualPalette();
    if (style.coloring === "zero") {
      strokeSample(ctx, { ...style, tone: "positive" }, palette, 2, 9, 45);
      strokeSample(ctx, { ...style, tone: "negative" }, palette, 53, 9, 45);
    } else strokeSample(ctx, style, palette, 2, 9, 96);
  }
  function preview() {
    draft = clean({ tone: tone.disabled ? "" : tone.value, width: width.value, pattern: pattern.value });
    notice.textContent = ("Prévia no gráfico. " + hint()).trim();
    paint();
    refresh();
  }
  function choose(id) {
    const item = options.get(id);
    if (!item) return;
    const revert = draft !== null;
    draft = null;
    picker.value = id;
    tone.disabled = item.coloring === "zero";
    const values = saved.get(id);
    tone.value = tone.disabled ? "" : values?.tone || "";
    width.value = values?.width || "";
    pattern.value = values?.pattern || "";
    notice.textContent = hint();
    paint();
    if (revert) refresh();
  }
  function open(id) {
    if (!options.has(id)) return;
    panel.hidden = false;
    toggle.setAttribute("aria-expanded", "true");
    choose(id);
    picker.focus({ preventScroll: true });
    panel.scrollIntoView({ block: "nearest" });
  }
  function cancel() {
    const revert = draft !== null;
    panel.hidden = true;
    toggle.setAttribute("aria-expanded", "false");
    draft = null;
    if (revert) refresh();
  }
  function save() {
    const id = picker.value;
    if (!options.has(id)) return;
    if (draft !== null) {
      const values = new Map(saved);
      if (Object.keys(draft).length) values.set(id, draft);
      else values.delete(id);
      try {
        prefs.setItem(key, JSON.stringify([...values].map(([id, value]) => ({ id, ...value }))));
      } catch {
        notice.textContent = "Não foi possível salvar. Confira o armazenamento do navegador.";
        return;
      }
      if (values.has(id)) saved.set(id, draft);
      else saved.delete(id);
      draft = null;
    }
    notice.textContent = training ? "Traço salvo nesta aba do treino." : "Traço salvo neste navegador.";
  }
  function supports({ ind, style }) {
    return !ind.angular_output && !ind.pulse && !ind.key && style.kind !== "histogram";
  }
  function sync(items) {
    const list = items.filter(supports).map(({ ind, style }) => [ind.id, ind.label, style]);
    const next = JSON.stringify(list);
    if (next === signature) return;
    signature = next;
    draft = null;
    const prior = picker.value;
    options.clear();
    clear(picker, list.map(([id, label, style]) => {
      options.set(id, { ind: { id }, original: { ...style }, coloring: style.coloring });
      return h("option", { value: id }, label);
    }));
    toggle.hidden = !list.length;
    if (toggle.hidden) cancel();
    else choose(options.has(prior) ? prior : list[0][0]);
  }
  function apply(item) {
    if (!supports(item)) return;
    const { ind, style, original } = item;
    const value = draft && picker.value === ind.id ? draft : saved.get(ind.id);
    style.tone = style.coloring === "zero" ? original.tone : value?.tone || original.tone;
    style.width = value?.width ? Number(value.width) : original.width;
    style.dash = dashes.get(value?.pattern) || original.dash;
  }
  return { toggle, panel, sync, apply, open, supports, paint };
}
