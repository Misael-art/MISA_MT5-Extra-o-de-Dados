import { h, clear, fmt, toast, api } from "../core.js";
import { fitBounds } from "../reading_layout.js";

// O navegador move o próprio gráfico, sem abrir outra sessão ou assinatura.
// A boleta e as ordens permanecem sempre na janela principal.
export function detachablePrice({ frame, scroll, chart, toolbar, meta, ribbon, ticket }) {
  const key = "mt5p.priceBounds";
  const toggle = h("button", { type: "button", class: "trade-detach",
    title: "Abrir o gráfico de consulta em outra janela", onclick: open }, "Destacar gráfico");
  const place = h("aside", { class: "trade-chart-return", hidden: true },
    h("span", {}, "Gráfico em outra janela · consulta"),
    h("button", { type: "button", onclick: () => child?.focus() }, "Mostrar janela"),
    h("button", { type: "button", onclick: () => dock(true) }, "Reacoplar gráfico"));
  toolbar.before(toggle);
  scroll.before(place);
  let child = null, views, palette;
  function dock(focus = false, closing = false) {
    if (!child) return;
    const win = child;
    child = null;
    views?.disconnect();
    palette?.disconnect();
    document.removeEventListener("visibilitychange", status);
    try {
      if (win.innerWidth && win.innerHeight) localStorage.setItem(key, JSON.stringify({
        width: win.innerWidth, height: win.innerHeight, left: win.screenX, top: win.screenY,
      }));
    } catch { /* A janela já pode estar fechando. */ }
    place.after(scroll);
    frame.classList.remove("has-price-window");
    place.hidden = true;
    toggle.hidden = ticket.open;
    if (!closing && !win.closed) win.close();
    if (focus) chart.focus({ preventScroll: true });
  }
  function status() {
    if (!child) return;
    if (child.closed) { dock(); return; }
    const doc = child.document;
    const caption = meta.textContent || "Carregando gráfico…";
    const heading = doc.querySelector("h1");
    if (heading.textContent !== caption) heading.textContent = caption;
    const stale = !ribbon.hidden && ribbon.classList.contains("is-stale");
    const warning = doc.querySelector('[role="status"]');
    const paused = document.hidden && !ribbon.hidden;
    warning.hidden = !(paused || stale);
    warning.textContent = paused ? "Leitura suspensa. Mostre a janela principal para retomar."
      : stale ? ribbon.querySelector(".flow-status").textContent || "Cotação indisponível." : "";
  }
  function appearance() {
    if (!child || child.closed) return;
    const root = child.document.documentElement;
    root.style.cssText = document.documentElement.style.cssText;
    Object.assign(root.dataset, document.documentElement.dataset);
  }
  function open() {
    if (child || ticket.open || document.fullscreenElement) return;
    if (!chart.dataset.loaded) { toast("Carregue um gráfico antes de destacar."); return; }
    let geometry;
    try { geometry = JSON.parse(localStorage.getItem(key)); } catch { /* Usar a tela atual. */ }
    const bounds = fitBounds(geometry, screen);
    const features = Object.entries(bounds).map(([name, value]) => name + "=" + value).join(",");
    const win = window.open("", "_blank", "popup," + features);
    if (!win) { toast("Janela bloqueada. Permita pop-ups para este endereço ou use Tela cheia.", "bad"); return; }
    child = win;
    win.opener = null;
    const doc = win.document;
    doc.documentElement.lang = "pt-BR";
    doc.title = "Gráfico de consulta · MT5 Plus";
    for (const link of document.querySelectorAll('link[rel="stylesheet"]')) {
      doc.head.append(h("link", { rel: "stylesheet", href: link.href }));
    }
    doc.body.className = "trade-price-window";
    const back = h("button", { type: "button", onclick: () => dock(true) }, "Reacoplar gráfico");
    doc.body.append(h("header", {}, h("div", {},
      h("h1", {}), h("span", { class: "hint" }, "Consulta · controles na mesa principal"),
      h("div", { role: "status", hidden: true })), back));
    appearance();
    frame.classList.add("has-price-window");
    toggle.hidden = true;
    place.hidden = false;
    doc.body.append(scroll);
    status();
    views = new MutationObserver(status);
    views.observe(meta, { childList: true, subtree: true, characterData: true });
    views.observe(ribbon, { attributes: true, attributeFilter: ["hidden", "class"] });
    views.observe(ribbon.querySelector(".flow-status"), { childList: true, subtree: true, characterData: true });
    palette = new MutationObserver(appearance);
    palette.observe(document.documentElement, { attributes: true });
    document.addEventListener("visibilitychange", status);
    win.addEventListener("pagehide", () => { if (child === win) dock(true, true); }, { once: true });
    chart.focus({ preventScroll: true });
  }
  function sync() {
    if (ticket.open) dock();
    toggle.hidden = ticket.open;
  }
  function dispose() {
    dock();
    ticket.removeEventListener("toggle", sync);
    window.removeEventListener("pagehide", dispose);
  }
  sync();
  ticket.addEventListener("toggle", sync);
  window.addEventListener("pagehide", dispose);
  return { dock, dispose };
}


// Mudar só o valor do nó evita refazer a árvore de estilos da mesa a
// cada negócio. Uma mensagem de erro pode conter também um link.
export function setText(node, text) {
  const first = node.firstChild;
  if (first?.nodeType === Node.TEXT_NODE && !first.nextSibling && text !== "") {
    if (first.data !== text) first.data = text;
  } else if (node.textContent !== text) node.textContent = text;
}


// O limite esquerdo oferece uma nova leitura. O movimento por si só não
// inicia uma sincronização no MT5 nem altera o cursor de uma carteira.
export function olderBars({ box, zoom, ticket, latest, apply }) {
  let selected, controller, edge = false, interacted = false;
  const choice = h("option", { value: "earlier", disabled: true }, "Mais histórico");
  const prior = h("button", { class: "trade-older", type: "button", hidden: true, onclick: read });
  zoom.append(choice);
  box.append(prior);
  function refresh() {
    const visible = Boolean(selected) && !ticket.open;
    prior.hidden = !visible || !edge || !interacted;
    choice.disabled = !visible || !!controller;
    prior.disabled = !!controller;
    if (visible) {
      const where = selected.source === "terminal" ? "MT5" : "Base";
      prior.textContent = controller ? "Lendo…" : "+ Histórico · " + where;
      const hint = (selected.source === "terminal" ? "Pode sincronizar o MT5. " : "") +
        "Consultar até " + selected.count + " barras sem mudar o período.";
      prior.title = choice.title = hint;
      choice.textContent = "Mais histórico · " + where;
    }
  }
  function update(range) {
    const start = !!range && range.from < 3;
    if (start !== edge) { edge = start; refresh(); }
  }
  function gesture() {
    if (!interacted && selected) { interacted = true; refresh(); }
  }
  for (const type of ["pointerdown", "wheel", "keydown"]) {
    box.addEventListener(type, gesture, { capture: true, passive: true });
  }
  function reset() {
    controller?.abort();
    controller = selected = null;
    interacted = false;
    refresh();
  }
  function bind(data, params, requested) {
    reset();
    if (requested >= 5000 || !["terminal", "base"].includes(data.source) ||
        data.indicators.some(i => i.angular_output)) return;
    const count = Math.min(5000, Math.max(requested + 500, requested * 2));
    selected = { params: new URLSearchParams(params), source: data.source, count, data };
    refresh();
  }
  async function read() {
    if (!selected || controller || ticket.open) return;
    const { params, source, count, data } = selected;
    const current = source === "terminal" ? latest() : null;
    const cursor = data.bars.at(-1).time;
    if (source === "terminal" && (!current || current.bar.time !== cursor)) {
      toast("Aguarde a cotação atual desta série para pedir mais histórico.", "bad");
      return;
    }
    const request = controller = new AbortController();
    const signal = request.signal;
    refresh();
    try {
      params.set("source", source);
      params.set("count", count);
      let response;
      if (current) {
        const { symbol, timeframe } = data;
        const values = await api("/api/chart/indicators", { method: "POST", signal,
          body: { source, symbol, timeframe, count, book: current.book, cursor,
            indicators: data.indicators.map(item => item.id) } });
        if (signal.aborted || ticket.open) return;
        if (latest()?.book !== current.book || values.book !== current.book ||
            values.cursor !== cursor || latest()?.bar.time !== cursor) {
          throw new Error("A fonte ou a vela mudou. Confira a série e solicite novamente.");
        }
        response = { ...data, bars: values.history, indicators: values.indicators };
        if (values.indicators.length) response.closed_through = values.last_open;
      } else {
        response = await api("/api/chart/bars?" + params, { signal });
      }
      if (signal.aborted || ticket.open) return;
      if (response.symbol !== data.symbol || response.timeframe !== data.timeframe ||
          response.source !== source || response.bars.at(-1)?.time !== cursor || data.bars.at(-1)?.time !== cursor) {
        throw new Error("Série alterada. Carregue o gráfico novamente.");
      }
      if (response.bars[0]?.time >= data.bars[0].time) {
        reset();
        toast("Não há velas anteriores disponíveis para este recorte.");
        return;
      }
      if (current) response.bars[response.bars.length-1] = data.bars.at(-1);
      apply(response, count, params);
      bind(response, params, count);
    } catch (error) {
      if (!signal.aborted) toast(error.message, "bad");
    } finally {
      if (controller === request) { controller = null; refresh(); }
    }
  }
  return { bind, reset, read, update, gesture, interrupt: () => controller?.abort() };
}

// A cruz pode estar sobre uma escala com pontos deslocados. Nunca usar a
// vela vizinha se o instante sob o cursor não pertencer à série de preços.
export function candleInspector(box, getBars, precision) {
  // Um movimento da cruz só altera os textos. Manter as células inclusive
  // na vela em formação, em que apenas os ticks podem mudar.
  const stamp = h("strong"), ticks = h("b");
  const cells = [["Abertura", "open"], ["Máxima", "high"], ["Mínima", "low"], ["Fechamento", "close"]]
    .map(([name, key]) => ({ name, key, value: h("b") }));
  const tickRow = h("span", {}, "Ticks ", ticks);
  const tip = h("div", { class: "trade-candle", hidden: true }, stamp,
    cells.map(c => h("span", {}, c.name, " ", c.value)), tickRow);
  box.append(tip);
  let bar;
  function hide() { if (bar) tip.hidden = true; bar = null; }
  function show(row) {
    if (bar === row) return;
    if (!row) return hide();
    bar = row;
    const digits = precision();
    setText(stamp, fmt.serverTime(row.time, true));
    for (const cell of cells) setText(cell.value, row[cell.key].toFixed(digits));
    const volume = Number.isSafeInteger(row.volume) && row.volume >= 0;
    if (volume) setText(ticks, fmt.int(row.volume));
    if (tickRow.hidden === volume) tickRow.hidden = !volume;
    if (tip.hidden) tip.hidden = false;
  }
  function move({ point, time, logical }) {
    if (!point || !Number.isFinite(time)) return hide();
    const bars = getBars();
    let row = bars[logical];
    if (row?.time !== time) {
      let lo = 0, hi = bars.length;
      while (lo < hi) {
        const mid = (lo + hi) >> 1;
        if (bars[mid].time < time) lo = mid + 1;
        else hi = mid;
      }
      row = bars[lo];
    }
    if (row?.time !== time) return hide();
    tip.classList.toggle("right", point.x < box.clientWidth * .42);
    show(row);
  }
  box.addEventListener("pointerleave", hide);
  return { move, hide, refresh(row) { if (bar?.time === row.time) show(row); } };
}

// Pesquisa exclusivamente o catálogo visível na própria tela. A troca passa
// pelo mesmo evento do seletor, inclusive a interrupção do acompanhamento SIM.
export function instrumentSearch(select) {
  const button = h("button", { type: "button", title: "Buscar ativo (/ com foco no gráfico)",
    disabled: true, "aria-haspopup": "dialog", "aria-label": "Buscar ativo" }, "Buscar");
  const box = h("input", { type: "search", role: "combobox", autofocus: true, autocomplete: "off",
    "aria-label": "Código ou descrição do ativo", placeholder: "Código ou descrição",
    "aria-autocomplete": "list", "aria-expanded": "true", "aria-controls": "trade-search-list" });
  const info = h("small", { role: "status" });
  const list = h("div", { id: "trade-search-list", role: "listbox", "aria-label": "Ativos encontrados" });
  const modal = h("dialog", { class: "trade-search", "aria-label": "Buscar ativo" },
    h("div", { class: "toolbar" }, h("strong", {}, "Buscar ativo"),
      h("button", { type: "button", onclick: () => modal.close() }, "Fechar")),
    box, info, list, h("p", { class: "hint" },
      "A troca mantém a origem escolhida e fecha a boleta SIM. O diário fica salvo."));
  const fold = text => text.normalize("NFD").replace(/\p{M}/gu, "").toUpperCase();
  let rows, chosen = 0;
  function use(name) {
    modal.close();
    if (select.value === name) return;
    select.value = name;
    select.dispatchEvent(new Event("change"));
  }
  function highlight(n) {
    const nodes = list.children;
    nodes[chosen]?.setAttribute("aria-selected", "false");
    chosen = Math.max(0, Math.min(nodes.length - 1, n));
    if (!nodes.length) return box.removeAttribute("aria-activedescendant");
    const current = nodes[chosen];
    current.setAttribute("aria-selected", "true");
    box.setAttribute("aria-activedescendant", current.id);
    if (modal.open) current.scrollIntoView({ block: "nearest" });
  }
  function filter() {
    const term = fold(box.value.trim());
    const matches = rows.filter(row => row.lookup.includes(term));
    const score = row => row.code === term ? 0 : row.code.startsWith(term) ? 1 : 2;
    if (term) matches.sort((a, b) => score(a) - score(b));
    info.textContent = matches.length ? (matches.length > 20 ? "20 de " : "") + matches.length +
      " · ↑ ↓ para escolher · Enter para abrir" : "Nenhum ativo encontrado neste catálogo.";
    clear(list, matches.slice(0, 20).map(({ name, description, scope }, n) =>
      h("div", { id: "trade-match-" + n, role: "option", "aria-selected": "false", onclick: () => use(name) },
        h("strong", {}, name), h("span", {}, description), h("small", {}, scope))));
    highlight(0);
  }
  box.oninput = filter;
  box.onkeydown = e => {
    if (e.isComposing) return;
    if (e.key === "Enter") list.children[chosen]?.click();
    else if (e.key === "ArrowDown" || e.key === "ArrowUp") highlight(chosen + (e.key === "ArrowDown" ? 1 : -1));
    else return;
    e.preventDefault();
  };
  modal.onclose = () => { if (!modal.open) modal.remove(); };
  button.onclick = () => {
    button.parentElement.after(modal);
    box.value = "";
    filter();
    list.scrollTop = 0;
    modal.showModal();
    box.focus();
  };
  return { button, load(data) {
    const quotes = new Map(data.symbols.map(s => [s.name, s]));
    const recorded = new Set(data.base_series.map(s => s.symbol));
    rows = Array.from(select.options).filter(o => o.value).map(({ value: name }) => {
      const description = String(quotes.get(name)?.description || "");
      const terminal = data.symbols_source === "terminal" && quotes.has(name);
      const scope = terminal ? (recorded.has(name) ? "MT5 e base" : "MT5") : "Base";
      return { name, description, scope, code: fold(name), lookup: fold(name + " " + description) };
    });
    button.disabled = !rows.length;
  } };
}

// Tamanhos salvos por origem. Os limites dependem do monitor e protegem o
// gráfico quando uma mesa salva em tela grande volta numa janela menor.
export function resizeDesk(layout, frame, dock) {
  const report = new Map();
  const sizes = new ResizeObserver(entries => {
    for (const { target } of entries) report.get(target)();
  });
  function split(key, label, panel, minimum, fraction, maximum, vertical = true) {
    const property = "--trade-" + key;
    const storage = "mt5p.desk." + key;
    const coord = e => vertical ? e.clientX : e.clientY;
    const size = () => vertical ? panel.offsetWidth : panel.offsetHeight;
    const bounds = () => {
      const rem = parseFloat(getComputedStyle(document.documentElement).fontSize);
      const low = Math.round(minimum * rem);
      const high = Math.min(maximum * rem, fraction * (vertical ? innerWidth : innerHeight));
      return [low, Math.max(low, Math.round(high))];
    };
    const bar = h("div", { class: "trade-divider divider-" + key, role: "separator", tabindex: 0,
      "aria-orientation": vertical ? "vertical" : "horizontal", "aria-label": label,
      title: label + " · arraste ou use as setas. Enter ou duplo clique restaura o tamanho." });
    const saved = Number(localStorage.getItem(storage));
    if (Number.isSafeInteger(saved) && saved > 0) layout.style.setProperty(property, saved + "px");
    report.set(panel, () => {
      if (!bar.offsetWidth || !size()) return;
      const [low, high] = bounds();
      bar.setAttribute("aria-valuemin", low);
      bar.setAttribute("aria-valuemax", high);
      bar.setAttribute("aria-valuenow", size());
      bar.setAttribute("aria-valuetext", size() + " px");
    });
    sizes.observe(panel);
    function apply(value, persist) {
      const [low, high] = bounds();
      const px = Math.max(low, Math.min(high, Math.round(value)));
      layout.style.setProperty(property, px + "px");
      if (persist) localStorage.setItem(storage, px);
    }
    function reset() {
      layout.style.removeProperty(property);
      localStorage.removeItem(storage);
    }
    let drag;
    bar.onpointerdown = e => {
      if (e.button !== 0 || !e.isPrimary) return;
      drag = { id: e.pointerId, start: coord(e), initial: size(), old: layout.style.getPropertyValue(property) };
      bar.setPointerCapture(e.pointerId);
      bar.focus({ preventScroll: true });
    };
    bar.onpointermove = e => {
      if (drag?.id === e.pointerId) apply(drag.initial + drag.start - coord(e), false);
    };
    bar.onpointerup = e => {
      if (drag?.id !== e.pointerId) return;
      if (coord(e) !== drag.start) apply(drag.initial + drag.start - coord(e), true);
      else layout.style.setProperty(property, drag.old);
      drag = null;
    };
    bar.onlostpointercapture = () => {
      if (drag) layout.style.setProperty(property, drag.old);
      drag = null;
    };
    bar.ondblclick = reset;
    bar.onkeydown = e => {
      if (e.key === "Enter") reset();
      else if (e.key === (vertical ? "ArrowLeft" : "ArrowUp")) apply(size() + 12, true);
      else if (e.key === (vertical ? "ArrowRight" : "ArrowDown")) apply(size() - 12, true);
      else return;
      e.preventDefault();
    };
    return bar;
  }
  frame.after(split("side", "Largura da boleta", layout.querySelector(".trade-side"), 18.75, .32, 30));
  dock.append(split("depth", "Largura da escada", dock.querySelector(".flow-content"), 19, .31, 31),
    split("tape", "Altura da fita", dock.querySelector(".trade-tape"), 11, .33, 23, false));
  return () => sizes.disconnect();
}
