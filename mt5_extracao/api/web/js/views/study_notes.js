// Anotações do estudo (LAB-08): linhas, regiões e notas amarradas ao analysis_id da revisão aberta.
// O formato é o de laboratory/annotations.Study (o mesmo do MT5 Extração e de `laboratory study`): x em dias UTC
// desde 1970 (data do matplotlib), y na escala de preço do painel principal. A API valida e grava; esta tela só
// edita a lista e desenha. Séries ocultas ficam em hidden_series, sem recalcular a análise.
import { api, clear, cssVar, h, table, toast } from "../core.js";

const KIND = { hline: "Linha horizontal", vline: "Linha vertical", region: "Região", note: "Nota" };
const DAY = 86400;
const when = (x) => (Number.isFinite(x) ? new Date(x * DAY * 1000).toISOString().slice(0, 16).replace("T", " ") + " UTC" : "—");

export function createNotes({ chartBox }) {
  const layer = h("div", { class: "notes-layer", "aria-hidden": "true" });
  chartBox.append(layer);
  const status = h("span", { class: "muted", role: "status" });
  const textInput = h("input", { type: "text", maxlength: "500", placeholder: "Texto da anotação (obrigatório na nota)", "aria-label": "Texto da anotação", style: "min-width:220px" });
  const tools = {};
  const toolbar = h("div", { class: "toolbar", role: "toolbar", "aria-label": "Ferramentas de anotação" },
    h("strong", {}, "Anotar:"), textInput,
    ...Object.entries(KIND).map(([kind, label]) => (tools[kind] = h("button", { "aria-pressed": "false", onclick: () => setMode(kind) }, label))),
    h("button", { onclick: () => undo(), title: "Desfaz a última mudança de anotação ou de visibilidade" }, "Desfazer"),
    h("button", { class: "primary", onclick: () => save() }, "Salvar anotações"), status);
  const list = h("div");
  const element = h("section", { class: "section", "aria-label": "Anotações do estudo" }, h("h3", {}, "Anotações"), toolbar, list);

  let chart = null, candles = null, times = [], study = null, owner = null, series = new Map();
  let mode = null, pendingX = null, history = [], dirty = false, priceLines = [], unsubscribe = [];

  function enabled(on, reason) {
    for (const button of toolbar.querySelectorAll("button")) button.disabled = !on;
    if (!on) { status.textContent = reason || ""; setMode(null); }
  }
  enabled(false, "Salve o estudo para anotar: as anotações pertencem à revisão gravada.");

  function setMode(kind) {
    mode = mode === kind ? null : kind;
    pendingX = null;
    for (const [k, button] of Object.entries(tools)) button.setAttribute("aria-pressed", String(k === mode));
    chartBox.classList.toggle("annotating", Boolean(mode));
    if (mode) status.textContent = mode === "region" ? "Clique no início e depois no fim da região." : `Clique no gráfico para pôr: ${KIND[mode].toLowerCase()}.`;
  }

  function remember() { history.push(JSON.stringify({ items: study.items, hidden: study.hidden_series })); history = history.slice(-100); }
  function changed(message) { dirty = true; status.textContent = (message ? message + " · " : "") + "anotações não salvas"; draw(); renderList(); }
  function nextId() { return Math.max(0, ...study.items.map((i) => i.id)) + 1; }

  // Clique do DOM, não o do gráfico: a biblioteca descarta o segundo de dois cliques próximos (vira duplo
  // clique), o que perdia o fim de uma região marcada depressa. Converte pela própria escala do gráfico e só
  // aceita o painel de preço; a repetição exata no mesmo ponto (duplo clique) é ignorada.
  let lastClick = null;
  function onClick(event) {
    if (!mode || !study || !chart) return;
    const box = chartBox.getBoundingClientRect();
    const px = event.clientX - box.left, py = event.clientY - box.top;
    if (px < 0 || px > chart.timeScale().width() || py < 0 || py > chart.panes()[0].getHeight()) {
      status.textContent = "Clique dentro do painel de preço."; return;
    }
    const now = performance.now();
    if (lastClick && now - lastClick.t < 600 && Math.abs(lastClick.x - px) < 3 && Math.abs(lastClick.y - py) < 3) return;
    lastClick = { t: now, x: px, y: py };
    const time = chart.timeScale().coordinateToTime(px);
    if (time === null || time === undefined) { status.textContent = "Clique sobre as barras do estudo."; return; }
    const x = Number(time) / DAY;
    const y = candles.coordinateToPrice(py);
    if (mode === "region" && pendingX === null) { pendingX = x; status.textContent = "Agora clique no fim da região."; return; }
    let item;
    const text = textInput.value.trim().slice(0, 500);
    if (mode === "hline") item = { kind: "hline", y, text };
    else if (mode === "vline") item = { kind: "vline", x, text };
    else if (mode === "region") {
      if (pendingX === x) { status.textContent = "Região exige início e fim diferentes."; return; }
      item = { kind: "region", x0: Math.min(pendingX, x), x1: Math.max(pendingX, x), text };
    } else {
      if (!text) { status.textContent = "Nota exige texto: escreva no campo ao lado de Anotar e clique de novo."; textInput.focus(); return; }
      item = { kind: "note", x, y, text };
    }
    if (y === null && (item.kind === "hline" || item.kind === "note")) { status.textContent = "Clique dentro do painel de preço."; return; }
    remember();
    study.items.push({ id: nextId(), ...item });
    pendingX = null;
    changed(`${KIND[item.kind]} adicionada`);
  }

  // Posição horizontal pela barra mais próxima: estudos vindos do Tk podem ter x entre barras.
  function xCoordinate(x) {
    if (!times.length) return null;
    const target = x * DAY;
    let lo = 0, hi = times.length - 1;
    while (lo < hi) { const mid = (lo + hi) >> 1; if (times[mid] < target) lo = mid + 1; else hi = mid; }
    const index = lo > 0 && Math.abs(times[lo - 1] - target) < Math.abs(times[lo] - target) ? lo - 1 : lo;
    return chart.timeScale().timeToCoordinate(times[index]);
  }

  function draw() {
    for (const line of priceLines) candles.removePriceLine(line);
    priceLines = [];
    layer.replaceChildren();
    if (!study || !chart) return;
    const color = cssVar("accent");
    for (const item of study.items) {
      if (item.kind === "hline") {
        priceLines.push(candles.createPriceLine({ price: item.y, color, lineWidth: 1, lineStyle: 2, axisLabelVisible: true, title: item.text || `#${item.id}` }));
      } else if (item.kind === "vline") {
        const x = xCoordinate(item.x);
        if (x !== null) layer.append(h("div", { class: "note-vline", style: `left:${x}px`, title: item.text || `#${item.id}` }));
      } else if (item.kind === "region") {
        const a = xCoordinate(item.x0), b = xCoordinate(item.x1);
        if (a !== null && b !== null) layer.append(h("div", { class: "note-region", style: `left:${Math.min(a, b)}px;width:${Math.max(1, Math.abs(b - a))}px` }, item.text ? h("span", {}, item.text) : null));
      } else {
        const x = xCoordinate(item.x), y = candles.priceToCoordinate(item.y);
        if (x !== null && y !== null) layer.append(h("div", { class: "note-text", style: `left:${x}px;top:${y}px` }, item.text));
      }
    }
    for (const [id, s] of series) s.applyOptions({ visible: !study.hidden_series.includes(id) && !study.removed_series.includes(id) });
  }

  function renderList() {
    if (!study) { clear(list); return; }
    clear(list, table([
      { label: "#", num: true, value: (i) => i.id }, { label: "Tipo", value: (i) => KIND[i.kind] },
      { label: "Tempo", value: (i) => (i.kind === "region" ? `${when(i.x0)} → ${when(i.x1)}` : i.kind === "hline" ? "—" : when(i.x)) },
      { label: "Preço", num: true, value: (i) => (i.y === undefined ? "—" : i.y.toFixed(5)) },
      { label: "Texto", value: (i) => i.text || "—" },
      { label: "", value: (i) => h("span", {},
        h("button", { class: "link", title: "Troca o texto pelo do campo ao lado de Anotar", onclick: () => editText(i.id) }, "Usar texto do campo"), " ",
        h("button", { class: "link", onclick: () => removeItem(i.id) }, "Excluir")) },
    ], study.items, { empty: "Sem anotações nesta revisão." }),
    study.hidden_series.length ? h("p", { class: "hint muted" }, `Séries ocultas no desenho (a análise não muda): ${study.hidden_series.join(", ")}`) : null);
  }

  function editText(id) {
    const item = study.items.find((i) => i.id === id);
    const text = textInput.value.trim();
    if (item.kind === "note" && !text) { status.textContent = "Escreva o novo texto no campo ao lado de Anotar e clique em Texto."; textInput.focus(); return; }
    remember(); item.text = text.slice(0, 500); changed(`Texto de #${id} trocado pelo do campo`);
  }
  function removeItem(id) { remember(); study.items = study.items.filter((i) => i.id !== id); changed("Anotação excluída"); }
  function undo() {
    const last = history.pop();
    if (!last) { status.textContent = "Nada a desfazer."; return; }
    const state = JSON.parse(last); study.items = state.items; study.hidden_series = state.hidden; changed("Desfeito");
  }

  async function save() {
    if (!study || !owner) return;
    try {
      const result = await api(`/api/studies/${encodeURIComponent(owner.study_id)}/annotations?revision=${owner.revision}`, { method: "POST", body: { study } });
      dirty = false; status.textContent = result.message; toast(result.message);
    } catch (error) { status.textContent = `Não salvas: ${error.message}`; toast(`Anotações não salvas: ${error.message}`, "bad"); }
  }

  return {
    element,
    get dirty() { return dirty; },
    // Liga às séries desenhadas do estudo aberto; `saved` = {state, study} vindo da reabertura.
    attach(target, { chart: c, candles: k, times: t, series: s, saved }) {
      this.detach();
      chart = c; candles = k; times = t; series = s; owner = target; history = []; dirty = false;
      study = saved && saved.study ? JSON.parse(JSON.stringify(saved.study)) : null;
      if (!study) { enabled(false, saved ? `Anotações gravadas incompatíveis: ${saved.message}` : ""); renderList(); return; }
      study.hidden_series = study.hidden_series || []; study.removed_series = study.removed_series || []; study.items = study.items || [];
      enabled(true);
      status.textContent = saved.state === "gravadas" ? `${study.items.length} anotação(ões) gravada(s) nesta revisão.` : "Sem anotações gravadas nesta revisão.";
      chartBox.addEventListener("click", onClick);
      const redraw = () => requestAnimationFrame(draw);
      chart.timeScale().subscribeVisibleLogicalRangeChange(redraw);
      const observer = new ResizeObserver(redraw); observer.observe(chartBox);
      unsubscribe = [() => chartBox.removeEventListener("click", onClick), () => chart.timeScale().unsubscribeVisibleLogicalRangeChange(redraw), () => observer.disconnect()];
      draw(); renderList();
    },
    detach(reason) {
      for (const off of unsubscribe) { try { off(); } catch { /* gráfico já removido */ } }
      unsubscribe = [];
      if (candles) for (const line of priceLines) { try { candles.removePriceLine(line); } catch { /* série removida */ } }
      priceLines = []; layer.replaceChildren(); study = null; owner = null; series = new Map(); renderList();
      enabled(false, reason);
    },
    isHidden(id) { return Boolean(study && study.hidden_series.includes(id)); },
    toggleSeries(id) {
      if (!study) return;
      remember();
      study.hidden_series = study.hidden_series.includes(id) ? study.hidden_series.filter((x) => x !== id) : [...study.hidden_series, id].sort();
      changed(`Série ${id} ${study.hidden_series.includes(id) ? "oculta" : "visível"}`);
    },
  };
}
