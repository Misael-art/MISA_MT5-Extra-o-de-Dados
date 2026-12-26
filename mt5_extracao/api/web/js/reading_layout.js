// Preferências locais de leitura. Só a aba atual conserva o recorte que identifica uma conta.
import { clear, confirmDialog, h, toast } from "./core.js";

const prefix = "mt5p.layout.v1.";
const geometryKey = "mt5p.curveBounds";
const choices = {
  theme: ["sistema", "claro", "escuro"], density: ["confortavel", "compacta"], scale: ["1", "1.15", "1.3"],
  motion: ["on", "off"], period: ["0", "today", "7", "30", "24h", "year", "365"],
  indicatorsGrouped: ["true", "false"],
};
const tabs = {
  calendarMode: ["mes", "ano"], calendarGrouping: ["saída", "entrada"],
  performanceTab: ["conta", "patrimonio", "ordens", "livro", "simulacao"],
  primaryResult: ["acumulado", "diario"], curveMode: ["consolidada", "origem"],
};

function read(storage, key, fallback) {
  try { return JSON.parse(storage.getItem(key)) ?? fallback; } catch { return fallback; }
}

function pick(storage, options) {
  return Object.fromEntries(Object.entries(options).map(([key, list]) => {
    const value = storage.getItem("mt5p." + key);
    return [key, list.includes(value) ? value : list[0]];
  }));
}

function columns(raw) {
  return Array.isArray(raw) ? raw.filter(c => typeof c === "string" && /^[a-zA-Z]+$/.test(c)).slice(0, 40) : [];
}

function currentLayout(name) {
  return { name, look: pick(localStorage, choices), tabs: pick(sessionStorage, tabs),
    hidden: columns(read(localStorage, "mt5p.rankingHidden", [])), bounds: read(localStorage, geometryKey, null) };
}

function valid(layout) {
  const matches = (fields, options) => Object.entries(options).every(([key, list]) => list.includes(fields?.[key]));
  return typeof layout?.name === "string" && !!layout.name.trim() && layout.name.length <= 48 &&
    matches(layout.look, choices) && matches(layout.tabs, tabs);
}

export function readingLayouts(store, repaint) {
  const name = h("input", { type: "text", maxlength: 48, autocomplete: "off", "aria-label": "Nome do layout", required: true });
  const keep = h("input", { type: "checkbox" });
  const output = h("p", { role: "status", class: "hint" });
  const list = h("div", { class: "reading-layouts" });
  function apply(layout, context) {
    const update = (storage, fields, values) => {
      for (const key of Object.keys(fields)) storage.setItem("mt5p." + key, values[key]);
    };
    update(localStorage, choices, layout.look);
    update(sessionStorage, tabs, layout.tabs);
    localStorage.setItem("mt5p.rankingHidden", JSON.stringify(columns(layout.hidden)));
    localStorage.setItem(geometryKey, JSON.stringify(layout.bounds || null));
    if (context) sessionStorage.setItem("mt5p.history", context);
    store.set({ period: layout.look.period });
    repaint();
  }
  function getList() {
    return Object.keys(localStorage).filter(key => key.startsWith(prefix)).map(key => ({
      key, value: read(localStorage, key, null), context: sessionStorage.getItem(key),
    })).filter(entry => valid(entry.value)).sort((a, b) => a.value.name.localeCompare(b.value.name, "pt-BR"));
  }
  function draw() {
    const saved = getList();
    clear(list, saved.length ? saved.map(({ key, value, context }) => {
      const restore = h("button", { "aria-label": "Aplicar layout " + value.name, onclick: () => {
        if (!localStorage.getItem(key)) { draw(); clear(output, "O layout foi removido em outra aba."); return; }
        const back = currentLayout("Anterior");
        const history = sessionStorage.getItem("mt5p.history");
        apply(value, context);
        const undo = h("button", { onclick: () => {
          if (!history) sessionStorage.removeItem("mt5p.history");
          apply(back, history);
          clear(output, "Aparência anterior restaurada.");
          restore.focus();
        } }, "Desfazer aplicação");
        clear(output, "Layout aplicado. Confira os filtros ao voltar à conta. ", undo);
        undo.focus();
      } }, "Aplicar");
      const remove = h("button", { "aria-label": "Excluir layout " + value.name, onclick: async () => {
        if (!await confirmDialog(`Excluir o layout “${value.name}” deste navegador?`)) return;
        localStorage.removeItem(key);
        sessionStorage.removeItem(key);
        draw();
        name.focus();
        clear(output, "Layout excluído.");
      } }, "Excluir");
      return h("div", { class: "toolbar" }, h("strong", {}, value.name),
        h("span", { class: "hint" }, [value.look.theme, value.look.density === "compacta" ? "compacta" : "confortável",
          `${Math.round(Number(value.look.scale) * 100)}%`, context ? "inclui filtros da conta nesta aba" : "mantém a conta atual"].join(" · ")),
        restore, remove);
    }) : h("p", { class: "hint" }, "Sem layouts salvos neste endereço."));
  }
  const save = h("form", { onsubmit: e => {
    e.preventDefault();
    const label = name.value.trim();
    if (!label || getList().some(item => item.value.name.toLocaleLowerCase("pt-BR") === label.toLocaleLowerCase("pt-BR"))) {
      clear(output, "Escolha um nome novo para o layout.");
      name.focus();
      return;
    }
    const id = prefix + crypto.randomUUID();
    try {
      const context = keep.checked && sessionStorage.getItem("mt5p.history");
      if (context) sessionStorage.setItem(id, context);
      localStorage.setItem(id, JSON.stringify(currentLayout(label)));
      name.value = "";
      keep.checked = false;
      draw();
      clear(output, `Layout ${label} salvo.`, !context && " Os filtros da conta continuam independentes.");
    } catch {
      sessionStorage.removeItem(id);
      clear(output, "O navegador não pôde salvar este layout. Confira o espaço para dados locais.");
    }
  } }, h("label", { class: "check" }, keep, "Incluir conta e filtros do histórico apenas nesta aba"),
  h("div", { class: "toolbar section" }, h("label", {}, "Nome do layout ", name),
    h("button", { class: "primary", type: "submit" }, "Salvar layout")));
  draw();
  return h("section", { class: "card section" }, h("h2", {}, "Layouts de leitura"),
    h("p", {}, "Guarde tema, escala, densidade, animações, período, abas de Performance e Calendário, gráfico principal, janela da curva, agrupamento e colunas por origem."),
    h("p", { class: "hint" }, "Ficam neste navegador e endereço. A janela da curva só abre quando você pede. As preferências não carregam ordens, parâmetros de execução ou estudos."),
    save, output, list);
}

// A área disponível é a do monitor atual. Recebe coordenadas absolutas, inclusive negativas.
export function fitBounds(raw, display) {
  const fit = (value, low, high) => Math.max(low, Math.min(high, Math.round(value)));
  const { availWidth: w, availHeight: h, availLeft: x = 0, availTop: y = 0 } = display;
  const width = fit(Number.isFinite(raw?.width) ? raw.width : w * .72, Math.min(w, 480), w);
  const height = fit(Number.isFinite(raw?.height) ? raw.height : h * .65, Math.min(h, 340), h);
  const fits = Number.isFinite(raw?.left) && Number.isFinite(raw?.top) &&
    raw.left >= x && raw.top >= y && raw.left + width <= x + w && raw.top + height <= y + h;
  return { width, height, left: fits ? Math.round(raw.left) : Math.round(x + (w - width) / 2),
    top: fits ? Math.round(raw.top) : Math.round(y + (h - height) / 2) };
}

// Um único gráfico vivo. O navegador adota o mesmo painel e o devolve ao fechar ou ao trocar o recorte.
export function detachableCurve(frame, title, context) {
  const button = h("button", { type: "button", class: "detach-curve", onclick: open }, "Destacar curva");
  const mark = h("div", { class: "curve-return", hidden: true }, "Curva na janela auxiliar. ",
    h("button", { onclick: () => dock(true) }, "Trazer de volta"));
  frame.querySelector(".result-chart-controls").append(button);
  frame.before(mark);
  let child = null;
  function dock(focus, closing = false) {
    if (!child) return;
    const popup = child;
    child = null;
    try {
      if (popup.innerWidth && popup.innerHeight) {
        localStorage.setItem(geometryKey, JSON.stringify({ width: popup.innerWidth, height: popup.innerHeight,
          left: popup.screenX, top: popup.screenY }));
      }
    } catch { /* O navegador pode estar fechando a janela. */ }
    mark.after(frame);
    mark.hidden = true;
    button.hidden = false;
    frame.classList.remove("detached");
    if (!closing) popup.close();
    if (focus) button.focus({ preventScroll: true });
  }
  function open() {
    if (child || document.fullscreenElement) return;
    const bounds = fitBounds(read(localStorage, geometryKey, null), screen);
    const options = Object.entries(bounds).map(([k, v]) => k + "=" + v).join(",");
    const popup = window.open("", "_blank", "popup," + options);
    if (!popup) { toast("Janela bloqueada. Permita pop-ups para este endereço ou use Tela cheia.", "bad"); return; }
    child = popup;
    popup.opener = null;
    const doc = popup.document;
    doc.documentElement.lang = "pt-BR";
    doc.title = title + " · MT5 Plus";
    doc.head.append(document.querySelector('link[rel="stylesheet"]').cloneNode(true));
    doc.documentElement.style.cssText = document.documentElement.style.cssText;
    Object.assign(doc.documentElement.dataset, document.documentElement.dataset);
    doc.body.className = "curve-window";
    const back = h("button", { onclick: () => dock(true) }, "Reacoplar curva");
    doc.body.append(h("header", {}, h("div", { class: "toolbar" }, h("h1", { class: "view-title" }, title), back),
      h("div", { class: "hint" }, context)));
    button.hidden = true;
    mark.hidden = false;
    frame.classList.add("detached");
    doc.body.append(frame);
    popup.addEventListener("pagehide", () => { if (child === popup) dock(true, true); }, { once: true });
    back.focus();
  }
  function dispose() { dock(false); window.removeEventListener("pagehide", dispose); }
  window.addEventListener("pagehide", dispose);
  return dispose;
}
