// Desenhos de Operar. Cada ponto pertence ao tempo de uma vela e à escala de preço.
// O próprio gráfico projeta as coordenadas ao mudar zoom, painéis ou tamanho.
import { api, clear, fmt, h } from "../core.js";

const modes = {
  cursor: "Cursor", horizontal: "Horizontal", vertical: "Vertical", line: "Linha", ray: "Raio", arrow: "Seta",
  box: "Retângulo", fib: "Fibonacci", ruler: "Régua", pen: "Caneta", text: "Texto",
};
const choice = (name, items) => h("select", { "aria-label": name },
  Object.entries(items).map(([value, label]) => h("option", { value }, label)));
const button = (name, onclick) => h("button", { type: "button", onclick }, name);

function paint(ctx, media, scale, series, item, precision) {
  const xy = item.points.map(([time, price]) => [scale.timeToCoordinate(time), series.priceToCoordinate(price)]);
  if (xy.some(([x, y]) => !Number.isFinite(x) || !Number.isFinite(y))) return;
  const [[x, y], [u, v] = [x, y]] = xy;
  const dx = u-x, dy = v-y;
  const path = points => {
    ctx.beginPath();
    for (const [a,b] of points) ctx.lineTo(a,b);
    ctx.stroke();
  };
  ctx.save();
  ctx.lineWidth = item.width;
  ctx.fillStyle = ctx.strokeStyle = item.color;
  ctx.lineJoin = ctx.lineCap = "round";
  ctx.font = "600 " + item.font + "px sans-serif";
  const label = (text, a, b) => {
    const width = Math.min(media.width - 10, ctx.measureText(text).width);
    ctx.fillText(text, Math.min(a + 5, media.width - width - 5), Math.max(item.font, b - 5), width);
  };
  if (item.kind === "horizontal") {
    path([[0, y], [media.width, y]]);
    label(fmt.num(item.points[0][1], precision), 0, y);
  } else if (item.kind === "vertical") path([[x, 0], [x, media.height]]);
  else if (item.kind === "text") label(item.text, x, y);
  else if (item.kind === "box") {
    ctx.globalAlpha = .12;
    ctx.fillRect(x, y, dx, dy);
    ctx.globalAlpha = 1;
    ctx.strokeRect(x, y, dx, dy);
  } else if (item.kind === "fib") {
    // Divisões geométricas da seleção manual, sem gerar indicador ou sinal.
    for (const fraction of [0, .236, .382, .5, .618, .786, 1]) {
      const py = y + dy * fraction;
      path([[x, py], [u, py]]);
      label(fmt.num(fraction * 100, 1) + "%", Math.max(x,u), py);
    }
  } else if (item.kind === "ray") {
    const k = dx ? ((dx > 0 ? media.width : 0)-x)/dx : dy ? ((dy > 0 ? media.height : 0)-y)/dy : 1;
    path([[x, y], [x + k*dx, y + k*dy]]);
  } else {
    path(xy);
    if (item.kind === "arrow") {
      const a = Math.atan2(dy,dx), length = 10 + item.width;
      const head = angle => [u - Math.cos(angle)*length, v - Math.sin(angle)*length];
      path([head(a-.5), [u, v], head(a+.5)]);
    }
    if (item.kind === "ruler" && item.points.length === 2) {
      const start = item.points[0][1], diff = item.points[1][1] - start;
      label(fmt.signed(diff, precision) + " · " + fmt.pct(diff/start, 2), u, v);
    }
  }
  ctx.restore();
}

export function chartDrawings(box, at, bars, precision) {
  const mode = choice("Ferramenta de desenho", modes);
  const width = choice("Espessura do traço", { 1: "1 px", 2: "2 px", 3: "3 px", 4: "4 px", 5: "5 px" });
  const font = choice("Tamanho da anotação", { 12: "12 px", 14: "14 px", 16: "16 px", 20: "20 px", 24: "24 px" });
  width.value = 2;
  const color = h("input", { type: "color", value: "#347fc2", "aria-label": "Cor do traço" });
  const note = h("input", { type: "text", maxlength: 140, placeholder: "Texto no gráfico", "aria-label": "Texto no gráfico", hidden: true });
  const repeat = h("input", { type: "checkbox" });
  const status = h("div", { role: "status", class: "flow-note" });
  const selection = choice("Desenho selecionado", {});
  const undoButton = button("Desfazer", undo);
  const remove = button("Excluir traço", () => change(items.filter((_, n) => n !== Number(selection.value))));
  const style = button("Aplicar estilo", () => change(items.map((item,n) =>
    n === Number(selection.value) ? { ...item, ...appearance() } : item)));
  const wipe = button("Limpar desenhos", () => change([]));
  const saveButton = button("Salvar desenhos", save);
  const toolbar = h("div", { class: "trade-drawings", hidden: true },
    h("div", { class: "toolbar" }, mode, color, width, font, note, h("label", {}, repeat, "Contínuo"), undoButton),
    h("div", { class: "toolbar" }, selection, style, remove, wipe, saveButton), status);
  const toggle = button("Desenhos", () => {
    toolbar.hidden = !toolbar.hidden;
    toggle.setAttribute("aria-expanded", String(!toolbar.hidden));
    if (toolbar.hidden) stop();
  });
  toggle.disabled = true;
  toggle.setAttribute("aria-expanded", "false");
  let scale, series, redraw, revision, url, generation = 0, saving, draft, pointer, anchor;
  let items = [], history = [], original, problem;
  const view = { zOrder: () => "top", renderer: () => ({
    draw(target) {
      if (!series || (!items.length && !draft)) return;
      target.useMediaCoordinateSpace(({ context, mediaSize }) => {
        for (const item of items) paint(context, mediaSize, scale, series, item, precision());
        if (draft) paint(context, mediaSize, scale, series, draft, precision());
      });
    },
  }) };
  const primitive = { attached({ requestUpdate }) { redraw = requestUpdate; }, paneViews: () => [view] };

  function attach(chart, price) {
    if (series) series.detachPrimitive(primitive);
    series = price;
    scale = chart.timeScale();
    series.attachPrimitive(primitive);
  }
  const appearance = () => ({ color: color.value, width: Number(width.value), font: Number(font.value) });
  function tools(message) {
    const dirty = items !== original;
    const active = mode.value !== "cursor";
    box.classList.toggle("is-drawing", active);
    note.hidden = mode.value !== "text";
    toggle.textContent = "Desenhos" + (items.length ? " · " + items.length : "") + (dirty ? " *" : "");
    undoButton.disabled = !history.length;
    selection.disabled = remove.disabled = style.disabled = wipe.disabled = !items.length;
    saveButton.disabled = !dirty || !url || saving || revision == null;
    const hint = active ? (mode.value === "pen" ? "Arraste sobre o preço." :
      ["text", "vertical", "horizontal"].includes(mode.value) ? "Clique na vela." : "Marque o primeiro e o segundo ponto.") + " Esc encerra." :
      "Escolha a ferramenta. Ctrl+Z desfaz com o gráfico em foco.";
    status.textContent = (message || hint) + (url ? (problem || (dirty ? " Alterações sem salvar." : "")) :
      " Replay isolado · desenhos temporários.");
    redraw?.();
  }
  function list(message) {
    const current = selection.value;
    clear(selection, items.map((obj, n) => h("option", { value: n }, (n+1) + " · " + modes[obj.kind])));
    selection.value = current && Number(current) < items.length ? current : String(items.length-1);
    tools(message);
  }
  function change(next) {
    if (next.length > 100 || next.reduce((n, item) => n + item.points.length, 0) > 2048) {
      tools("Limite de 100 desenhos ou 2.048 pontos. Exclua traços para continuar."); return;
    }
    history.push(items);
    if (history.length > 50) history.shift();
    items = next;
    list();
  }
  function stop() {
    if (pointer != null && box.hasPointerCapture(pointer)) box.releasePointerCapture(pointer);
    pointer = anchor = draft = null;
    mode.value = "cursor";
    tools();
  }
  function undo() {
    stop();
    if (history.length) { items = history.pop(); list(); }
  }
  function reset() {
    generation++;
    url = null;
    items = original = [];
    history = [];
    problem = "";
    saving = false;
    revision = null;
    stop();
    toggle.disabled = toolbar.hidden = true;
    toggle.setAttribute("aria-expanded", "false");
    note.value = "";
    list();
  }
  async function bind(data, replay = false) {
    reset();
    toggle.disabled = false;
    if (replay) return;
    const id = generation;
    const { source, symbol, timeframe } = data;
    url = "/api/chart/drawings?" + new URLSearchParams({ source, symbol, timeframe });
    tools("Carregando desenhos…");
    try {
      const saved = await api(url);
      if (generation !== id) return;
      revision = saved.version;
      if (items !== original) {
        items = [...saved.items, ...items];
        history = [saved.items];
        original = saved.items;
      } else items = original = saved.items;
      list();
    } catch {
      if (generation !== id) return;
      problem = " Base indisponível para desenhos. Edição temporária.";
      tools();
    }
  }
  async function save() {
    if (saveButton.disabled) return;
    const current = items, id = generation;
    saving = true;
    tools("Salvando…");
    try {
      const data = await api(url, { method: "POST", body: { version: revision, items: current } });
      if (generation !== id) return;
      original = current;
      revision = data.version;
      saving = false;
      tools("Desenhos salvos · versão " + revision + ".");
    } catch (error) {
      if (generation !== id) return;
      saving = false;
      tools(error.message);
    }
  }
  function point(e) {
    const p = at(e);
    if (!p || p.price == null || p.price <= 0 || p.logical == null) return null;
    const row = bars()[Math.round(p.logical)];
    return row ? [row.time, p.price] : null;
  }
  function commit() {
    const item = draft;
    anchor = draft = pointer = null;
    if (!repeat.checked) mode.value = "cursor";
    selection.value = "";
    change([...items, item]);
  }
  mode.onchange = () => {
    draft = pointer = anchor = null;
    tools();
    if (mode.value === "text") note.focus();
  };
  box.addEventListener("keydown", e => {
    if (e.target.closest("input, textarea, select, button")) return;
    if (e.key === "Escape") stop();
    if (e.ctrlKey && e.key.toLowerCase() === "z" && history.length) {
      e.preventDefault(); e.stopPropagation(); undo();
    }
  }, true);
  function handle(e) {
    if (mode.value === "cursor" || toolbar.hidden || e.target.closest("button, input, select, a")) return false;
    e.preventDefault(); e.stopPropagation();
    return true;
  }
  box.addEventListener("pointerdown", e => {
    if (e.button || !handle(e)) return;
    const p = point(e), kind = mode.value;
    if (!p) { tools("Marque um ponto sobre as velas visíveis."); return; }
    if (kind === "text" && !note.value.trim()) { note.focus(); tools("Informe o texto primeiro."); return; }
    box.focus({ preventScroll: true });
    if (anchor && kind !== "pen") { draft.points = [anchor, p]; commit(); return; }
    draft = { kind, points: [p], text: kind === "text" ? note.value.trim() : "", ...appearance() };
    if (["horizontal", "vertical", "text"].includes(kind)) { commit(); return; }
    anchor = p;
    if (kind === "pen") {
      pointer = e.pointerId;
      box.setPointerCapture(pointer);
    } else tools("Clique no fim do traço ou use Esc para cancelar.");
  }, true);
  box.addEventListener("pointermove", e => {
    if (!anchor || !draft || !handle(e)) return;
    const p = point(e);
    if (!p) return;
    if (draft.kind === "pen") {
      if (e.pointerId !== pointer || draft.points.length >= 256) return;
      draft.points.push(p);
    } else draft.points = [anchor, p];
    redraw?.();
  }, true);
  box.addEventListener("pointerup", e => {
    if (pointer !== e.pointerId || !handle(e)) return;
    if (draft?.points.length > 1) commit();
    else stop();
  }, true);
  box.addEventListener("pointercancel", e => { if (pointer === e.pointerId) stop(); }, true);
  return { toggle, toolbar, attach, bind, reset };
}
