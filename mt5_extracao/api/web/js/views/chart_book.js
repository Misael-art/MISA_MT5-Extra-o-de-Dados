// Consulta independente da escada ao vivo. Os tempos pertencem ao coletor
// e os preços ao arquivo. Nenhuma posição, alça ou envio neste diálogo.
import { api, clear, cssVar, fmt, h } from "../core.js";

const button = (label, onclick) => h("button", { type: "button", onclick }, label);
const utc = stamp => new Date(stamp).toISOString().replace("T", " ").slice(0, 23);
const numeric = new Intl.NumberFormat("pt-BR", { maximumFractionDigits: 12 });
const value = n => n == null ? "—" : numeric.format(n);

export function bookHistory(getSymbol) {
  const status = h("div", { class: "flow-note", role: "status" });
  const heading = h("strong");
  const heat = h("canvas", { role: "img", "aria-label": "Concentração de ofertas limitadas por preço e fotografia" });
  const cursor = h("input", { type: "range", min: 0, step: 1, "aria-label": "Instante do livro gravado" });
  const stamp = h("output", { class: "num" });
  const levels = h("tbody"), table = h("table", { "aria-label": "Ofertas da fotografia selecionada" },
    h("thead", {}, h("tr", {}, ["Compra", "Preço", "Venda"].map(t => h("th", { scope: "col" }, t)))), levels);
  const label = h("div", { class: "flow-note" });
  const previous = button("Anterior", () => show(-1)), next = button("Próxima", () => show(1));
  const earlier = button("Mais antigas", () => load([...pages, data.before]));
  const later = button("Mais recentes", () => load(pages.slice(0, -1)));
  const newest = button("Últimas", () => load([]));
  const stage = h("div", { class: "book-stage", hidden: true },
    h("section", {}, h("div", { class: "book-key" }, h("span", { class: "good" }, "Compra"),
      h("span", { class: "bad" }, "Venda"), "Cor mais intensa indica maior quantidade."),
      heat, h("div", { class: "book-slider" }, previous, cursor, next),
      h("div", { class: "toolbar" }, stamp), label),
    h("div", { class: "book-snapshot" }, table));
  const dialog = h("dialog", { class: "book-history", "aria-label": "Livro gravado" },
    h("div", { class: "toolbar" }, heading, earlier, later, newest, button("Fechar histórico", () => dialog.close())),
    status, stage,
    h("p", { class: "hint" }, "Base local · horários UTC da coleta. Cada coluna representa uma leitura. " +
      "Os preços são os registrados na janela. Ausência de registro não confirma ausência de ofertas. " +
      "Sem confirmação de conta ou de sequência entre coletas. Apenas consulta."));
  let data, controller, symbol, pages = [];
  const axis = 98;
  function draw() {
    if (!dialog.open || !data || stage.hidden) return;
    const index = cursor.valueAsNumber;
    const q = data.items[index];
    const w = heat.clientWidth, height = heat.clientHeight;
    if (w <= axis || height <= 0) return;
    const ratio = window.devicePixelRatio || 1;
    heat.width = Math.round(w * ratio);
    heat.height = Math.round(height * ratio);
    const ctx = heat.getContext("2d");
    ctx.scale(ratio, ratio);
    const visible = Math.max(12, Math.floor(height / 12));
    const center = data.prices.indexOf(q.bid ?? q.ask);
    const top = Math.max(0, Math.min(center - Math.floor(visible/2), data.prices.length - visible));
    const shown = data.prices.slice(top, top+visible);
    const px = (w-axis)/data.items.length, py = height / Math.max(shown.length, 1);
    const good = cssVar("good"), bad = cssVar("bad"), ink = cssVar("ink2");
    const background = [cssVar("page"), cssVar("surface")];
    ctx.font = "11px monospace";
    ctx.textAlign = "right";
    ctx.textBaseline = "middle";
    const rows = new Map();
    shown.forEach((p, i) => {
      rows.set(p, i * py);
      ctx.fillStyle = background[i % 2];
      ctx.fillRect(0, py*i, w, py);
      ctx.fillStyle = p === q.bid ? good : p === q.ask ? bad : ink;
      ctx.fillText(value(p), axis-8, py*(i+.5), axis-10);
    });
    data.items.forEach((sample, j) => {
      for (const row of sample.levels) {
        const y = rows.get(row.price);
        if (y === undefined) continue;
        const half = row.bid && row.ask ? py/2 : py;
        for (const [n, color, start] of [[row.ask, bad, y], [row.bid, good, y+py-half]]) {
          if (!n) continue;
          ctx.fillStyle = color;
          ctx.globalAlpha = .18 + .82 * n / data.peak;
          ctx.fillRect(axis + j*px, start, Math.max(1, px-1), Math.max(1, half-1));
        }
      }
    });
    ctx.globalAlpha = 1;
    ctx.strokeStyle = cssVar("ink");
    ctx.strokeRect(axis + index*px + .5, .5, px-1, height-1);
    label.textContent = (q.crossed ? "Ofertas cruzadas. " : "") +
      (q.levels.length ? "Compra " + value(q.bid) + " · Venda " + value(q.ask) : "Sem níveis limitados nesta fotografia.") +
      (shown.length < data.prices.length ? " · Faixa central da seleção" : "");
  }
  function show(move = 0) {
    if (!data) return;
    cursor.value = String(cursor.valueAsNumber + move);
    const index = cursor.valueAsNumber;
    const selected = data.items[index];
    previous.disabled = !index;
    next.disabled = index === data.items.length-1;
    stamp.textContent = utc(selected.stamp) + " UTC · " + (index + 1) + " de " + data.items.length;
    cursor.setAttribute("aria-valuetext", stamp.textContent);
    clear(levels, selected.levels.map(row => h("tr", {},
      h("td", { class: "good" }, value(row.bid)), h("td", {}, value(row.price)), h("td", { class: "bad" }, value(row.ask)))));
    draw();
  }
  async function load(history) {
    controller?.abort();
    controller = new AbortController();
    const signal = controller.signal;
    const params = new URLSearchParams({ symbol });
    if (history.length) params.set("before", String(history.at(-1)));
    earlier.disabled = later.disabled = newest.disabled = stage.hidden = true;
    status.textContent = "Consultando a base…";
    try {
      const result = await api("/api/chart/book?" + params, { signal });
      if (signal.aborted || !dialog.open || result.symbol !== symbol) return;
      data = result;
      pages = history;
      earlier.disabled = !data.before;
      later.disabled = !pages.length;
      const gap = data.gap_min_ms == null ? "Um instante" : "Intervalos de " +
        fmt.int(data.gap_min_ms) + " a " + fmt.int(data.gap_max_ms) + " ms";
      status.textContent = gap + " · até " + data.level_limit + " níveis por lado · maior quantidade " + value(data.peak);
      stage.hidden = false;
      cursor.max = String(data.items.length - 1);
      cursor.value = cursor.max;
      show();
    } catch (error) {
      if (!signal.aborted) status.textContent = error.message;
    } finally {
      if (!signal.aborted) newest.disabled = false;
    }
  }
  heat.onclick = event => {
    if (!data || event.offsetX < axis || heat.clientWidth <= axis) return;
    cursor.value = String(Math.floor((event.offsetX - axis) * data.items.length / (heat.clientWidth-axis)));
    show();
  };
  cursor.oninput = () => show();
  const observer = new ResizeObserver(draw);
  function dispose() {
    controller?.abort();
    observer.disconnect();
    document.removeEventListener("mt5p:theme", draw);
    dialog.close();
    dialog.remove();
    data = null;
    pages = [];
    clear(levels);
  }
  dialog.onclose = () => { if (!dialog.open) dispose(); };
  const open = button("Livro gravado", () => {
    symbol = getSymbol();
    if (!symbol || dialog.open) return;
    heading.textContent = "Livro gravado · " + symbol;
    document.body.append(dialog);
    dialog.showModal();
    observer.observe(heat);
    document.addEventListener("mt5p:theme", draw);
    load([]);
  });
  open.setAttribute("aria-haspopup", "dialog");
  return { open, dispose };
}
