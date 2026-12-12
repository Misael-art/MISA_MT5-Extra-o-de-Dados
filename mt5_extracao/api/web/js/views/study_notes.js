// Anotações do estudo (LAB-08): linhas, regiões e notas amarradas ao analysis_id da revisão aberta.
// O formato é o de laboratory/annotations.Study (o mesmo do MT5 Extração e de `laboratory study`): x em dias UTC
// desde 1970 (data do matplotlib), y na escala de preço do painel principal. A API valida e grava; esta tela só
// edita a lista e desenha, com as mesmas operações do modelo: selecionar, mover a geometria inteira, redimensionar
// a borda de uma região, excluir, desfazer, ocultar/remover séries da vista e vista (zoom) gravada com o estudo.
import { api, clear, cssVar, h, table, toast } from "../core.js";

const KIND = { hline: "Linha horizontal", vline: "Linha vertical", region: "Região", note: "Nota" };
const DAY = 86400;
const MAX_ITEMS = 500;       // laboratory.annotations.MAX_ITEMS
const TOLERANCE = 6;         // px para acertar linha ou borda
const when = (x) => (Number.isFinite(x) ? new Date(x * DAY * 1000).toISOString().slice(0, 16).replace("T", " ") + " UTC" : "—");

export function createNotes({ chartBox, onSeriesVisibility }) {
  const layer = h("div", { class: "notes-layer", "aria-hidden": "true" });
  chartBox.append(layer);
  chartBox.tabIndex = 0;
  chartBox.setAttribute("aria-label", "Gráfico do estudo. Com uma anotação selecionada: setas movem (Shift: 10 barras), Alt+setas laterais mudam o fim da região (Shift+Alt: o início), Delete exclui, Esc solta, [ e ] trocam a seleção, Ctrl+Z desfaz.");
  const status = h("span", { class: "muted", role: "status" });
  const textInput = h("input", { type: "text", maxlength: "500", placeholder: "Texto da anotação (obrigatório na nota)", "aria-label": "Texto da anotação", style: "min-width:220px" });
  const fileInput = h("input", { type: "file", accept: "application/json,.json", hidden: true, "aria-label": "Arquivo de estudo", onchange: () => openFile() });
  const exportLink = h("a", { class: "btn", download: "", title: "Arquivo do estudo como gravado (formato de `laboratory study`)" }, "Exportar estudo");
  const tools = {};
  const toolbar = h("div", { class: "toolbar", role: "toolbar", "aria-label": "Ferramentas de anotação" },
    h("strong", {}, "Anotar:"), textInput,
    ...Object.entries(KIND).map(([kind, label]) => (tools[kind] = h("button", { "aria-pressed": "false", onclick: () => setMode(kind) }, label))),
    h("button", { onclick: () => undo(), title: "Desfaz a última mudança de anotação ou de visibilidade (Ctrl+Z no gráfico)" }, "Desfazer"),
    h("button", { onclick: () => restoreSeries(), title: "Devolve à vista as séries removidas" }, "Restaurar séries"),
    h("button", { class: "primary", onclick: () => save(), title: "Grava anotações, séries ocultas/removidas e a vista (zoom) atual nesta revisão" }, "Salvar anotações"),
    exportLink, h("button", { onclick: () => fileInput.click(), title: "Abre um estudo exportado (Tk, CLI ou prévia) da mesma análise" }, "Abrir estudo"), fileInput, status);
  const list = h("div");
  const element = h("section", { class: "section", "aria-label": "Anotações do estudo" }, h("h3", {}, "Anotações"),
    h("p", { class: "hint muted" }, "Sem ferramenta ativa, clique numa anotação para selecioná-la; arraste para mover e arraste a borda de uma região para redimensionar. Só o painel de preço recebe anotações."),
    toolbar, list);

  let chart = null, candles = null, times = [], study = null, owner = null;
  let mode = null, pendingX = null, history = [], dirty = false, unsubscribe = [];
  let priceLines = new Map(), nodes = new Map(), shown = new Set(), accent = "";   // desenho atual, por id
  let selected = null, drag = null, suppressClick = false;
  const cells = new Map();     // canal → célula "Desenho" na tabela de canais, atualizada a cada mudança

  function enabled(on, reason) {
    for (const button of toolbar.querySelectorAll("button")) button.disabled = !on;
    exportLink.hidden = !on;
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

  function snapshot(items = study.items) { return JSON.stringify({ items, hidden: study.hidden_series, removed: study.removed_series }); }
  function remember(items) { history.push(snapshot(items)); history = history.slice(-100); }
  function changed(message) { dirty = true; status.textContent = (message ? message + " · " : "") + "anotações não salvas"; draw(); renderList(); }
  function nextId() { return Math.max(0, ...study.items.map((i) => i.id)) + 1; }
  function item(id) { return (study && study.items.find((i) => i.id === id)) || null; }

  // --- geometria: coordenadas locais, painel de preço e barra mais próxima --------------------------------
  function priceCell() { return candles?.getPane().getHTMLElement()?.cells[1]; }
  function local(event) {
    const box = priceCell()?.getBoundingClientRect();
    return box ? { px: event.clientX - box.left, py: event.clientY - box.top } : { px: -1, py: -1 };
  }
  function inPrice({ px, py }) {
    return px >= 0 && px <= chart.timeScale().width() && py >= 0 && py <= candles.getPane().getHeight();
  }
  function refreshPane() {
    const cell = priceCell();
    if (cell && layer.parentElement !== cell) cell.append(layer);
  }
  function barAt(px) {
    const logical = chart.timeScale().coordinateToLogical(px);
    if (logical === null || logical === undefined || !times.length) return null;
    return Math.min(times.length - 1, Math.max(0, Math.round(logical)));
  }
  function nearestBar(x) {
    const target = x * DAY;
    let lo = 0, hi = times.length - 1;
    while (lo < hi) { const mid = (lo + hi) >> 1; if (times[mid] < target) lo = mid + 1; else hi = mid; }
    return lo > 0 && Math.abs(times[lo - 1] - target) < Math.abs(times[lo] - target) ? lo - 1 : lo;
  }
  const barTime = (index) => times[Math.min(times.length - 1, Math.max(0, index))] / DAY;
  // Posição horizontal pela barra mais próxima: estudos vindos do Tk podem ter x entre barras.
  function xCoordinate(x) { return times.length ? chart.timeScale().timeToCoordinate(times[nearestBar(x)]) : null; }
  const first = () => times[0] / DAY, last = () => times[times.length - 1] / DAY;
  const clampX = (x) => Math.min(last(), Math.max(first(), x));

  // Mesma precedência do modelo (Study.hit): linhas e bordas vencem o interior de uma região sobreposta.
  function hitTest({ px, py }) {
    let best = null;
    const consider = (distance, id, edge = null) => { if (distance <= 1 && (!best || distance < best.d)) best = { d: distance, id, edge }; };
    const box = priceCell().getBoundingClientRect();
    for (const node of layer.children) {
      if (!node.classList.contains("note-text")) continue;
      const r = node.getBoundingClientRect();
      if (px >= r.left - box.left && px <= r.right - box.left && py >= r.top - box.top && py <= r.bottom - box.top) consider(0, Number(node.dataset.id));
    }
    for (const it of study.items) {
      if (it.kind === "hline") { const y = candles.priceToCoordinate(it.y); if (y !== null) consider(Math.abs(y - py) / TOLERANCE, it.id); }
      else if (it.kind === "vline") { const x = xCoordinate(it.x); if (x !== null) consider(Math.abs(x - px) / TOLERANCE, it.id); }
      else if (it.kind === "region") {
        const a = xCoordinate(it.x0), b = xCoordinate(it.x1);
        if (a === null || b === null) continue;
        const da = Math.abs(a - px), db = Math.abs(b - px);
        if (Math.min(da, db) <= TOLERANCE) consider(Math.min(da, db) / TOLERANCE * 0.4, it.id, da <= db ? "x0" : "x1");
        else if (px > Math.min(a, b) && px < Math.max(a, b)) consider(0.5, it.id);
      }
    }
    return best;
  }

  // --- criação por clique --------------------------------------------------------------------------------
  // Clique do DOM, não o do gráfico: a biblioteca descarta o segundo de dois cliques próximos (vira duplo
  // clique), o que perdia o fim de uma região marcada depressa. Converte pela própria escala do gráfico e só
  // aceita o painel de preço; a repetição exata no mesmo ponto (duplo clique) é ignorada.
  let lastClick = null;
  function onClick(event) {
    if (event.target.closest(".chart-primary, .operate-legend-item")) return;
    if (suppressClick) { suppressClick = false; return; }
    if (!mode || !study || !chart) return;
    const p = local(event);
    if (!inPrice(p)) { status.textContent = "Clique dentro do painel de preço."; return; }
    const now = performance.now();
    if (lastClick && now - lastClick.t < 600 && Math.abs(lastClick.x - p.px) < 3 && Math.abs(lastClick.y - p.py) < 3) return;
    lastClick = { t: now, x: p.px, y: p.py };
    const time = chart.timeScale().coordinateToTime(p.px);
    if (time === null || time === undefined) { status.textContent = "Clique sobre as barras do estudo."; return; }
    const x = Number(time) / DAY;
    const y = candles.coordinateToPrice(p.py);
    if (mode === "region" && pendingX === null) { pendingX = x; status.textContent = "Agora clique no fim da região."; return; }
    if (study.items.length >= MAX_ITEMS) { status.textContent = `Limite de ${MAX_ITEMS} anotações por estudo.`; return; }
    let added;
    const text = textInput.value.trim().slice(0, 500);
    if (mode === "hline") added = { kind: "hline", y, text };
    else if (mode === "vline") added = { kind: "vline", x, text };
    else if (mode === "region") {
      if (pendingX === x) { status.textContent = "Região exige início e fim diferentes."; return; }
      added = { kind: "region", x0: Math.min(pendingX, x), x1: Math.max(pendingX, x), text };
    } else {
      if (!text) { status.textContent = "Nota exige texto: escreva no campo ao lado de Anotar e clique de novo."; textInput.focus(); return; }
      added = { kind: "note", x, y, text };
    }
    if (y === null && (added.kind === "hline" || added.kind === "note")) { status.textContent = "Clique dentro do painel de preço."; return; }
    remember();
    const id = nextId();
    study.items.push({ id, ...added });
    pendingX = null; selected = id;
    changed(`${KIND[added.kind]} #${id} adicionada`);
  }

  // --- selecionar, mover e redimensionar com o mouse ---------------------------------------------------------
  // Fase de captura no quadro do gráfico: um mousedown sobre uma anotação não chega à biblioteca (não vira
  // arrasto do gráfico); fora delas, o gráfico arrasta e dá zoom como sempre.
  function onDown(event) {
    if (event.button !== 0 || !study || !chart || mode || event.target.closest(".chart-primary, .operate-legend-item")) return;
    const p = local(event);
    if (!inPrice(p)) return;
    const hit = hitTest(p);
    if (!hit) { if (selected !== null) { selected = null; draw(); renderList(); } return; }
    event.stopPropagation(); event.preventDefault();
    chartBox.focus({ preventScroll: true });
    selected = hit.id;
    const it = item(hit.id);
    drag = { id: hit.id, edge: hit.edge, startBar: barAt(p.px), startPrice: candles.coordinateToPrice(p.py), origin: { ...it }, moved: false, frame: 0, last: p };
    window.addEventListener("mousemove", onMove);
    window.addEventListener("mouseup", onUp, { once: true });
    draw(); renderList();
    status.textContent = `${KIND[it.kind]} #${it.id} selecionada` + (hit.edge ? ` · borda ${hit.edge === "x0" ? "inicial" : "final"}` : "");
  }
  function onMove(event) {
    if (!drag) return;
    drag.last = local(event);
    if (!drag.frame) drag.frame = requestAnimationFrame(applyDrag);
  }
  function applyDrag() {
    if (!drag) return;
    drag.frame = 0;
    const it = item(drag.id);
    if (!it) return;
    const pane = candles.getPane().getHeight();
    const bar = barAt(Math.min(chart.timeScale().width(), Math.max(0, drag.last.px)));
    const price = candles.coordinateToPrice(Math.min(pane, Math.max(0, drag.last.py)));   // preso ao painel de preço
    if (bar === null || drag.startBar === null) return;
    const dx = (times[bar] - times[drag.startBar]) / DAY;
    const dy = price !== null && drag.startPrice !== null ? price - drag.startPrice : 0;
    const o = drag.origin;
    let next;
    if (drag.edge) {
      const moved = clampX(o[drag.edge] + dx), other = drag.edge === "x0" ? o.x1 : o.x0;
      if (moved === other) return;                                   // região nunca fica com largura zero
      next = { x0: Math.min(moved, other), x1: Math.max(moved, other) };
    } else if (o.kind === "hline") next = { y: o.y + dy };
    else if (o.kind === "vline") next = { x: clampX(o.x + dx) };
    else if (o.kind === "region") {
      const shift = Math.min(last() - o.x1, Math.max(first() - o.x0, dx));   // move inteira, sem sair das barras
      next = { x0: o.x0 + shift, x1: o.x1 + shift };
    } else next = { x: clampX(o.x + dx), y: o.y + dy };
    if (Object.entries(next).every(([k, v]) => it[k] === v)) return;
    if (!drag.moved) { remember(study.items.map((i) => (i.id === drag.id ? drag.origin : i))); drag.moved = true; }
    Object.assign(it, next);
    dirty = true; draw();
  }
  function onUp() {
    window.removeEventListener("mousemove", onMove);
    if (!drag) return;
    if (drag.frame) { cancelAnimationFrame(drag.frame); applyDrag(); }
    const it = item(drag.id), moved = drag.moved, edge = drag.edge;
    drag = null;
    suppressClick = true; setTimeout(() => { suppressClick = false; }, 0);
    if (moved && it) changed(`${KIND[it.kind]} #${it.id} ${edge ? "redimensionada" : "movida"}`);
  }
  // Cursor de mover/redimensionar sobre anotações (uma verificação por quadro). Com botão pressionado o gráfico
  // está sendo arrastado: o teste mediria a camada recém-movida (layout forçado a cada quadro) sem servir para nada.
  let hoverFrame = 0, hoverPoint = null, cursor = "";
  function onHover(event) {
    if (!study || drag || mode || event.buttons) return;
    hoverPoint = local(event);
    if (hoverFrame) return;
    hoverFrame = requestAnimationFrame(() => {
      hoverFrame = 0;
      const hit = study && chart && inPrice(hoverPoint) ? hitTest(hoverPoint) : null;
      const next = !hit ? "" : hit.edge ? "ew-resize" : "move";
      if (next !== cursor) { cursor = next; chartBox.style.cursor = next; }
    });
  }

  // --- teclado ---------------------------------------------------------------------------------------------
  function onKey(event) {
    if (!study || event.target !== chartBox) return;
    const key = event.key;
    if ((event.ctrlKey || event.metaKey) && key.toLowerCase() === "z") { event.preventDefault(); undo(); return; }
    if (key === "Escape") { if (mode) setMode(null); selected = null; draw(); renderList(); status.textContent = "Seleção solta."; return; }
    if (key === "[" || key === "]") {
      if (!study.items.length) return;
      event.preventDefault();
      const ids = study.items.map((i) => i.id);
      const at = ids.indexOf(selected);
      selected = ids[at < 0 ? (key === "]" ? 0 : ids.length - 1) : (at + (key === "]" ? 1 : -1) + ids.length) % ids.length];
      const it = item(selected);
      draw(); renderList(); status.textContent = `${KIND[it.kind]} #${it.id} selecionada${it.text ? ": " + it.text : ""}`;
      return;
    }
    const it = item(selected);
    if (!it) return;
    if (key === "Delete" || key === "Backspace") { event.preventDefault(); removeItem(it.id); return; }
    const steps = event.shiftKey ? 10 : 1;
    if (key === "ArrowLeft" || key === "ArrowRight") {
      event.preventDefault();
      const sign = key === "ArrowRight" ? 1 : -1;
      let next;
      if (event.altKey && it.kind === "region") {
        const edge = event.shiftKey ? "x0" : "x1";
        const moved = barTime(nearestBar(it[edge]) + sign), other = edge === "x0" ? it.x1 : it.x0;
        if (moved === other) return;
        next = { x0: Math.min(moved, other), x1: Math.max(moved, other) };
      } else if (it.kind === "hline") return;
      else if (it.kind === "region") {
        const a = nearestBar(it.x0), b = nearestBar(it.x1);
        const delta = sign > 0 ? Math.min(steps, times.length - 1 - b) : -Math.min(steps, a);
        if (!delta) return;
        next = { x0: barTime(a + delta), x1: barTime(b + delta) };
      } else next = { x: barTime(nearestBar(it.x) + sign * steps) };
      if (Object.entries(next).every(([k, v]) => it[k] === v)) return;
      remember(); Object.assign(it, next); changed(`${KIND[it.kind]} #${it.id} ${event.altKey ? "redimensionada" : "movida"}`);
    } else if ((key === "ArrowUp" || key === "ArrowDown") && "y" in it) {
      event.preventDefault();
      const top = candles.coordinateToPrice(0), bottom = candles.coordinateToPrice(candles.getPane().getHeight());
      if (top === null || bottom === null) return;
      const step = Math.abs(top - bottom) / 100 * steps;           // 1% da escala visível (Shift: 10%)
      remember(); it.y += key === "ArrowUp" ? step : -step; changed(`${KIND[it.kind]} #${it.id} movida`);
    }
  }

  // --- desenho -----------------------------------------------------------------------------------------------
  // Posição por transform (sem layout) e linhas/regiões em camada própria do compositor: no pan a região
  // translúcida da altura do gráfico era repintada a cada quadro. Incremental: é chamado a cada quadro de arrasto e de pan. Só muda o que mudou — opções de série e de linha de
  // preço pedem um redesenho inteiro do gráfico, e ler variável CSS depois de mexer no DOM força recálculo de estilo.
  function clearDrawing() {
    if (candles) for (const { line } of priceLines.values()) { try { candles.removePriceLine(line); } catch { /* série removida */ } }
    priceLines = new Map(); nodes = new Map(); shown = new Set(); layer.replaceChildren();
  }
  function node(id, cls) {
    let el = nodes.get(id);
    if (!el) { el = h("div", { dataset: { id } }); nodes.set(id, el); layer.append(el); }
    if (el.className !== cls) el.className = cls;
    el.hidden = false;
    return el;
  }
  function setText(el, text) { if (el.textContent !== text) el.textContent = text; }
  function draw() {
    if (!study || !chart) { clearDrawing(); return; }
    refreshPane();
    const seen = new Set();
    for (const it of study.items) {
      seen.add(it.id);
      const sel = it.id === selected, mark = sel ? " selected" : "";
      if (it.kind === "hline") {
        const opts = { price: it.y, color: accent, lineWidth: sel ? 2 : 1, lineStyle: sel ? 0 : 2, axisLabelVisible: true, title: it.text || `#${it.id}` };
        const key = JSON.stringify(opts), current = priceLines.get(it.id);
        if (!current) priceLines.set(it.id, { line: candles.createPriceLine(opts), key });
        else if (current.key !== key) { current.line.applyOptions(opts); current.key = key; }
      } else if (it.kind === "vline") {
        const x = xCoordinate(it.x);
        const el = node(it.id, "note-vline" + mark);
        el.hidden = x === null; el.title = it.text || `#${it.id}`;
        if (x !== null) el.style.transform = `translateX(${x}px)`;
      } else if (it.kind === "region") {
        const a = xCoordinate(it.x0), b = xCoordinate(it.x1);
        const el = node(it.id, "note-region" + mark);
        el.hidden = a === null || b === null;
        if (!el.hidden) {
          const width = `${Math.max(1, Math.abs(b - a))}px`;
          el.style.transform = `translateX(${Math.min(a, b)}px)`;
          if (el.style.width !== width) el.style.width = width;
        }
        if (it.text) { if (!el.firstChild) el.append(h("span")); setText(el.firstChild, it.text); } else if (el.firstChild) el.replaceChildren();
      } else {
        const x = xCoordinate(it.x), y = candles.priceToCoordinate(it.y);
        const el = node(it.id, "note-text" + mark);
        el.hidden = x === null || y === null;
        if (!el.hidden) el.style.transform = `translate(${x}px, ${y}px) translate(-50%, -120%)`;
        setText(el, it.text);
      }
    }
    for (const [id, entry] of priceLines) if (!seen.has(id)) { candles.removePriceLine(entry.line); priceLines.delete(id); }
    for (const [id, el] of nodes) if (!seen.has(id)) { el.remove(); nodes.delete(id); }
    const hidden = new Set([...study.hidden_series, ...study.removed_series]);
    if (hidden.size !== shown.size || [...hidden].some((id) => !shown.has(id))) {
      shown = hidden;
      onSeriesVisibility(hidden);
    }
  }

  // Célula "Desenho" da tabela de canais: ocultar/mostrar, remover da vista ou restaurar, sempre no estado atual.
  function seriesCell(id) {
    const cell = cells.get(id) || h("span", {});
    cells.set(id, cell);
    if (!study) { clear(cell, "—"); return cell; }
    if (study.removed_series.includes(id)) {
      clear(cell, h("span", { class: "muted" }, "removida · "), h("button", { class: "link", "aria-label": `Restaurar ${id} na vista`, onclick: () => restoreSeries() }, "restaurar"));
      return cell;
    }
    const hidden = study.hidden_series.includes(id);
    clear(cell, h("button", { class: "link", "aria-label": `Alternar ${id} no desenho`, onclick: () => toggleSeries(id) }, hidden ? "mostrar" : "ocultar"), " ",
      h("button", { class: "link", "aria-label": `Remover ${id} da vista`, title: "Fora do desenho e da legenda; Restaurar séries devolve", onclick: () => removeSeries(id) }, "remover"));
    return cell;
  }

  function renderList() {
    for (const id of cells.keys()) seriesCell(id);
    if (!study) { clear(list); return; }
    clear(list, table([
      { label: "#", num: true, value: (i) => i.id }, { label: "Tipo", value: (i) => KIND[i.kind] },
      { label: "Tempo", value: (i) => (i.kind === "region" ? `${when(i.x0)} → ${when(i.x1)}` : i.kind === "hline" ? "—" : when(i.x)) },
      { label: "Preço", num: true, value: (i) => (i.y === undefined ? "—" : i.y.toFixed(5)) },
      { label: "Texto", value: (i) => i.text || "—" },
      { label: "", value: (i) => h("span", {},
        h("button", { class: "link", "aria-pressed": String(i.id === selected), title: "Seleciona e leva o foco ao gráfico (setas movem)", onclick: () => { selected = i.id; draw(); renderList(); chartBox.focus({ preventScroll: true }); status.textContent = `${KIND[i.kind]} #${i.id} selecionada · use as setas no gráfico`; } }, i.id === selected ? "Selecionada" : "Selecionar"), " ",
        h("button", { class: "link", title: "Troca o texto pelo do campo ao lado de Anotar", onclick: () => editText(i.id) }, "Usar texto do campo"), " ",
        h("button", { class: "link", onclick: () => removeItem(i.id) }, "Excluir")) },
    ], study.items, { empty: "Sem anotações nesta revisão." }),
    study.hidden_series.length ? h("p", { class: "hint muted" }, `Séries ocultas no desenho (a análise não muda): ${study.hidden_series.join(", ")}`) : null,
    study.removed_series.length ? h("p", { class: "hint muted" }, `Séries removidas da vista: ${study.removed_series.join(", ")}`) : null,
    study.view && study.view.xlim ? h("p", { class: "hint muted" }, `Vista gravada: ${when(study.view.xlim[0])} → ${when(study.view.xlim[1])}`) : null);
  }

  function editText(id) {
    const it = item(id);
    const text = textInput.value.trim();
    if (it.kind === "note" && !text) { status.textContent = "Escreva o novo texto no campo ao lado de Anotar e clique em Texto."; textInput.focus(); return; }
    remember(); it.text = text.slice(0, 500); changed(`Texto de #${id} trocado pelo do campo`);
  }
  function removeItem(id) {
    remember(); study.items = study.items.filter((i) => i.id !== id);
    if (selected === id) selected = null;
    changed(`Anotação #${id} excluída`);
  }
  function toggleSeries(id) {
    if (!study) return;
    remember();
    study.hidden_series = study.hidden_series.includes(id) ? study.hidden_series.filter((x) => x !== id) : [...study.hidden_series, id].sort();
    changed(`Série ${id} ${study.hidden_series.includes(id) ? "oculta" : "visível"}`);
  }
  function removeSeries(id) {
    if (!study || study.removed_series.includes(id)) return;
    remember();
    study.removed_series = [...study.removed_series, id].sort();
    study.hidden_series = study.hidden_series.filter((x) => x !== id);
    changed(`Série ${id} removida da vista`);
  }
  function restoreSeries() {
    if (!study) return;
    if (!study.removed_series.length) { status.textContent = "Nenhuma série removida."; return; }
    remember(); study.removed_series = []; changed("Séries restauradas");
  }
  function undo() {
    const previous = history.pop();
    if (!previous) { status.textContent = "Nada a desfazer."; return; }
    const state = JSON.parse(previous);
    study.items = state.items; study.hidden_series = state.hidden; study.removed_series = state.removed || [];
    if (!item(selected)) selected = null;
    changed("Desfeito");
  }

  // A vista (zoom) é gravada com o estudo, como no Tk (Study.view.xlim); não entra no desfazer.
  function currentView() {
    const view = { ...(study.view || {}) };
    const range = chart.timeScale().getVisibleRange();
    if (range && Number(range.to) > Number(range.from)) view.xlim = [Number(range.from) / DAY, Number(range.to) / DAY];
    return view;
  }
  function applyView() {
    const xlim = study && study.view && study.view.xlim;
    if (!xlim || !times.length) return false;
    try { chart.timeScale().setVisibleRange({ from: Math.round(xlim[0] * DAY), to: Math.round(xlim[1] * DAY) }); return true; } catch { return false; }
  }

  function load(saved) {
    study = JSON.parse(JSON.stringify(saved));
    study.hidden_series = study.hidden_series || []; study.removed_series = study.removed_series || []; study.items = study.items || []; study.view = study.view || {};
  }

  async function save() {
    if (!study || !owner) return;
    study.view = currentView();
    try {
      const result = await api(`/api/studies/${encodeURIComponent(owner.study_id)}/annotations?revision=${owner.revision}`, { method: "POST", body: { study } });
      if (result.study) load(result.study);
      if (!item(selected)) selected = null;
      dirty = false; status.textContent = `${result.message} · vista gravada`; toast(result.message);
      draw(); renderList();
    } catch (error) { status.textContent = `Não salvas: ${error.message}`; toast(`Anotações não salvas: ${error.message}`, "bad"); }
  }

  // "Abrir estudo" do Tk: a API confere que o arquivo pertence a esta análise (Study.from_json) antes de gravar.
  // O arquivo é gravado na revisão ao abrir; o estado anterior fica no Desfazer e volta ao salvar de novo.
  async function openFile() {
    const file = fileInput.files && fileInput.files[0];
    fileInput.value = "";
    if (!file || !study || !owner) return;
    if (dirty) { status.textContent = "Salve ou desfaça as mudanças antes de abrir um estudo de arquivo."; return; }
    let parsed;
    try { parsed = JSON.parse(await file.text()); } catch { status.textContent = `${file.name} não é JSON.`; return; }
    try {
      const result = await api(`/api/studies/${encodeURIComponent(owner.study_id)}/annotations?revision=${owner.revision}`, { method: "POST", body: { study: parsed } });
      remember();
      load(result.study || parsed);
      selected = null; dirty = false;
      const zoomed = applyView();
      status.textContent = `${file.name}: ${result.message}${zoomed ? " · vista do arquivo aplicada" : ""} · Desfazer e Salvar voltam ao anterior`;
      draw(); renderList();
    } catch (error) { status.textContent = `${file.name} recusado: ${error.message}`; toast(`Estudo recusado: ${error.message}`, "bad"); }
  }

  return {
    element,
    get dirty() { return dirty; },
    // Liga às séries desenhadas do estudo aberto; `saved` = {state, study} vindo da reabertura.
    attach(target, { chart: c, candles: k, times: t, saved }) {
      this.detach();
      chart = c; candles = k; times = t; owner = target; history = []; dirty = false; accent = cssVar("accent");
      if (!saved || !saved.study) { study = null; enabled(false, saved ? `Anotações gravadas incompatíveis: ${saved.message}` : ""); renderList(); return; }
      load(saved.study);
      exportLink.href = `/api/studies/${encodeURIComponent(target.study_id)}/study.json?revision=${target.revision}`;
      enabled(true);
      const zoomed = applyView();
      status.textContent = (saved.state === "gravadas" ? `${study.items.length} anotação(ões) gravada(s) nesta revisão.` : "Sem anotações gravadas nesta revisão.") + (zoomed ? " Vista gravada aplicada." : "");
      chartBox.addEventListener("click", onClick);
      chartBox.addEventListener("mousedown", onDown, true);
      chartBox.addEventListener("mousemove", onHover);
      chartBox.addEventListener("keydown", onKey);
      let pending = 0;
      const redraw = () => { if (!pending) pending = requestAnimationFrame(() => { pending = 0; draw(); }); };
      const onTheme = () => { accent = cssVar("accent"); draw(); };
      chart.timeScale().subscribeVisibleLogicalRangeChange(redraw);
      const observer = new ResizeObserver(redraw); observer.observe(chartBox);
      document.addEventListener("mt5p:theme", onTheme);
      unsubscribe = [() => chartBox.removeEventListener("click", onClick), () => chartBox.removeEventListener("mousedown", onDown, true),
        () => chartBox.removeEventListener("mousemove", onHover), () => chartBox.removeEventListener("keydown", onKey),
        () => chart.timeScale().unsubscribeVisibleLogicalRangeChange(redraw), () => observer.disconnect(),
        () => document.removeEventListener("mt5p:theme", onTheme), () => cancelAnimationFrame(pending)];
      draw(); renderList();
    },
    detach(reason) {
      for (const off of unsubscribe) { try { off(); } catch { /* gráfico já removido */ } }
      unsubscribe = [];
      window.removeEventListener("mousemove", onMove);
      drag = null; cursor = ""; chartBox.style.cursor = "";
      clearDrawing(); study = null; owner = null; selected = null;
      cells.clear(); renderList();
      enabled(false, reason);
    },
    refreshSeriesVisibility() {
      onSeriesVisibility(study ? [...study.hidden_series, ...study.removed_series] : []);
    },
    refreshPane,
    seriesCell,
    isHidden(id) { return Boolean(study && (study.hidden_series.includes(id) || study.removed_series.includes(id))); },
    toggleSeries,
  };
}
