import { api, clear, fmt, h, table } from "../core.js";

const pairs = [["H1", "M20"], ["M30", "M10"], ["M15", "M5"], ["M10", "M3"], ["M5", "M2"], ["M3", "M1"]];
const sideClass = (side) => side === "compra" ? "good" : "bad";
const sideName = (side) => side === "compra" ? "Compra" : "Venda";

export function superAtrSignals(inventory) {
  const stored = localStorage.getItem("mt5p.symbol");
  const symbolId = "super-atr-live-symbols";
  const symbol = h("input", { "aria-label": "Ativo dos sinais", list: symbolId, value: stored || "EURUSD",
    maxlength: "64", autocomplete: "off" });
  const list = h("datalist", { id: symbolId }, [...new Set(inventory.map((x) => x.symbol))]
    .sort().map((x) => h("option", { value: x })));
  const timeframe = h("select", { "aria-label": "Par dos sinais" }, pairs.map(([major, minor]) =>
    h("option", { value: major, selected: major === "M15" }, `${major} / ${minor}`)));
  const status = h("p", { class: "hint", role: "status" });
  const latest = h("div", { class: "toolbar" });
  const history = h("div");
  const panel = h("section", { "aria-label": "Sinais em tempo real", class: "section" },
    h("h3", {}, "Sinais em tempo real"),
    h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Ativo", symbol, list),
      h("label", { class: "chip" }, "Maior / menor", timeframe)),
    h("p", { class: "hint" }, "Barras M1 do terminal. O cruzamento contrário indica saída e nova entrada. A posição mostrada é a do sinal."),
    status, latest, history);
  let timer, request, stopped = false, previous, editing = false;
  const updateInterval = 1000;

  async function refresh() {
    if (stopped || document.hidden || request || editing) return;
    const selected = symbol.value.trim();
    if (!selected) return;
    const controller = new AbortController();
    request = controller;
    try {
      const major = timeframe.value;
      const query = new URLSearchParams({ symbol: selected, timeframe: major });
      const data = await api(`/api/robots/super-atr/signals?${query}`, { signal: controller.signal });
      if (stopped || request !== controller || symbol.value.trim() !== selected || timeframe.value !== major) return;
      if (data.symbol !== selected || data.major !== major) throw new Error("Resposta de outro ativo ou período. Aguarde a nova leitura.");
      const signature = JSON.stringify(data);
      if (signature !== previous) {
        previous = signature;
        render(data);
      }
    } catch (error) {
      if (error.name !== "AbortError" && request === controller) {
        previous = undefined;
        render({ message: error.message });
      }
    } finally {
      if (request === controller) {
        request = null;
        if (!stopped && !document.hidden) timer = setTimeout(refresh, updateInterval);
      }
    }
  }

  function render(data) {
    if (data.state !== "ok") {
      status.textContent = data.message || "Escolha um ativo observado no MT5.";
      clear(latest); clear(history);
      return;
    }
    const stamp = fmt.dateTime(data.last_complete_at);
    status.textContent = data.message || `Última M1 fechada às ${stamp} · relógio do servidor. Aguardando o próximo fechamento.`;
    const event = data.events[0];
    clear(latest, h("strong", {}, `${data.symbol} · ${data.major}/${data.minor}`),
      h("span", { class: "chip" }, data.position ? `Posição sinalizada · ${sideName(data.position)}` : "Aguardando cruzamento"),
      event ? h("strong", { class: sideClass(event.entry) }, `${event.entry === "compra" ? "▲" : "▼"} ${sideName(event.entry)}`) : null,
      event?.exit ? h("span", { class: "chip" }, `Saída da ${event.exit}`) : null,
      event ? h("span", { class: "hint" }, `${fmt.dateTime(event.at)} · ${event.live ? "observado ao vivo" : "histórico do terminal"}`) : null);
    clear(history, table([
      { label: "Horário do servidor", value: (row) => fmt.dateTime(row.at) },
      { label: "Saída", value: (row) => row.exit ? `Encerrar ${row.exit}` : "—" },
      { label: "Entrada", value: (row) => h("strong", { class: sideClass(row.entry) }, `${row.entry === "compra" ? "▲" : "▼"} ${sideName(row.entry)}`) },
      { label: "Recepção", value: (row) => row.live ? "Ao vivo" : "Histórico" },
    ], data.events, { empty: "Nenhum cruzamento nas barras recebidas.", maxHeight: "260px" }));
  }

  function restart() {
    clearTimeout(timer);
    request?.abort();
    request = null;
    previous = undefined;
    render({ message: editing ? "Confirme o ativo para consultar os sinais." : symbol.value.trim() ? "Aguardando barras fechadas do MT5…" : "Informe o símbolo conforme aparece no MT5." });
    refresh();
  }

  symbol.addEventListener("input", () => { editing = true; restart(); });
  function commitSymbol() {
    if (!editing) return;
    editing = false;
    restart();
  }
  symbol.addEventListener("change", () => { editing = false; restart(); });
  symbol.addEventListener("blur", commitSymbol);
  symbol.addEventListener("keydown", event => {
    if (event.key === "Enter" && !event.isComposing) commitSymbol();
  });
  timeframe.addEventListener("change", restart);
  document.addEventListener("visibilitychange", restart);
  restart();
  return { panel, dispose() {
    stopped = true;
    clearTimeout(timer);
    request?.abort();
    document.removeEventListener("visibilitychange", restart);
  } };
}
