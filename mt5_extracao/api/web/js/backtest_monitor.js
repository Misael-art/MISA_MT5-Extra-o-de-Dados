import { api, clear, fmt, h } from "./core.js";

const pct = value => value == null ? "—" : fmt.num(value, Number.isInteger(value) ? 0 : 1) + "%";
const duration = s => s == null ? "—" : s < 60 ? s + " s" :
  s < 3600 ? Math.floor(s / 60) + " min " + s % 60 + " s" : Math.floor(s / 3600) + " h " + Math.floor(s % 3600 / 60) + " min";
const meter = (value, label) => h("progress", { max: 100, value, "aria-label": label });
const small = text => h("small", {}, text);
const cell = (...content) => h("td", { class: "num" }, ...content);
const outcome = (amount, stamp) => cell(h("span", { class: fmt.signClass(amount) }, fmt.signed(amount)),
  stamp && h("small", { title: stamp }, fmt.dateTime(stamp).slice(0, 16)));

function detail(r) {
  const colour = { "concluído": "good", "reutilizado": "good", "falhou": "bad", "interrompido": "warn" }[r.state] || "";
  const waiting = r.state === "fila";
  const estimate = waiting || r.state === "executando";
  const factor = r.pf_state === "no_losses" ? "Sem perdas" : fmt.num(r.pf);
  return h("tr", { class: "bt-" + r.state },
    h("td", {}, h("strong", {}, r.name), small(r.group)),
    h("td", {}, h("span", { class: "bt-state " + colour }, r.state),
      h("span", { class: "bt-percent" }, pct(r.percent)),
      meter(r.percent, "Progresso de " + r.name)),
    cell(estimate ? duration(r.eta) : "—", waiting && r.eta != null && small("duração")),
    cell(factor), cell(fmt.pct(r.dd, 2), r.floating_dd != null && small("Flut. " + fmt.pct(r.floating_dd, 2))),
    cell(fmt.money(r.balance, r.currency), r.initial != null && small("Inicial " + fmt.num(r.initial))),
    cell(h("span", { class: fmt.signClass(r.net) }, fmt.signed(r.net))),
    cell(fmt.num(r.volume, 3)), outcome(r.worst, r.worst_time), outcome(r.best, r.best_time),
    cell(fmt.int(r.wins) + " / " + fmt.int(r.count)), cell(fmt.pct(r.hit)));
}

export function startMonitor() {
  const root = document.getElementById("backtest-monitor");
  const auto = h("input", { type: "checkbox" });
  const preference = "mt5plus.backtests.recolher";
  try { auto.checked = localStorage.getItem(preference) === "1"; } catch { /* sessão privada */ }
  let expanded = false, busy = false, urgent = false, timer, last, dismissed;
  const summary = h("button", { class: "bt-summary", "aria-expanded": "false", "aria-controls": "bt-details" });
  const hide = h("button", { title: "Dispensar monitor", "aria-label": "Dispensar monitor" }, "×");
  const body = h("tbody");
  const headers = ["Teste", "Progresso", "Estimativa", "PF", "DD máx.", "Saldo", "Líquido", "Pico lotes",
    "Maior perda", "Maior ganho", "Vitórias / Op.", "Acerto"];
  const box = h("div", { id: "bt-details", hidden: true },
    h("div", { class: "bt-scroll", tabindex: 0, role: "region", "aria-label": "Resultados por execução" },
      h("table", {}, h("thead", {}, h("tr", {}, headers.map((name, i) =>
        h("th", { scope: "col", class: i > 1 ? "num" : "" }, name)))), body)),
    h("div", { class: "bt-help" }, "PF e DD por operação encerrada · Saldo sem aportes · Pico em lotes · Horários da série · Estimativas por barras · — sem medição"));
  const alert = h("span", { role: "status", class: "warn" });
  clear(root, h("div", { class: "bt-bar" }, summary, alert, h("label", { title: "Reduzir a barra ao terminar" },
    auto, "Recolher ao terminar"), hide), box);

  function draw(data) {
    const finished = !data.active;
    root.hidden = !data.total || (finished && dismissed === data.version);
    if (root.hidden) { last = data; clear(body); return; }
    if (last?.version !== data.version) clear(body);
    if (finished && last?.active && auto.checked) expanded = false;
    const compact = finished && auto.checked && !expanded;
    const issues = data.failed || data.interrupted;
    const status = finished ? (issues ? "Encerrado com pendências" : "Concluído") : "Em execução";
    hide.hidden = !finished;
    box.hidden = !expanded;
    summary.setAttribute("aria-expanded", String(expanded));
    clear(summary, h("strong", {}, "Backtests ", expanded ? "▴" : "▾"),
      h("span", { class: issues ? "warn" : finished ? "good" : "bt-live" }, status),
      h("span", {}, data.completed + " de " + data.total + (data.completed === 1 ? " concluído" : " concluídos")),
      data.reused > 0 && h("span", {}, data.reused + (data.reused === 1 ? " reutilizado" : " reutilizados")),
      !finished && h("span", {}, data.running + " em curso · " + data.pending + " na fila"),
      data.failed > 0 && h("span", { class: "bad" }, "Falhas " + data.failed),
      data.interrupted > 0 && h("span", { class: "warn" }, "Interrompidos " + data.interrupted),
      !compact && meter(data.percent, "Progresso geral"),
      h("strong", { class: "bt-live" }, pct(data.percent)),
      !finished && h("span", {}, data.eta == null ? "Estimando…" : "≈ " + duration(data.eta)));
    if (!expanded) clear(body);
    if (expanded && data.rows.length) {
      // Atualizar apenas linhas alteradas, mantendo a rolagem e o foco no contêiner.
      data.rows.forEach((row, i) => {
        const signature = JSON.stringify(row);
        const old = body.children[i];
        if (old?.signature === signature) return;
        const tr = detail(row);
        tr.signature = signature;
        if (old) old.replaceWith(tr);
        else body.append(tr);
      });
      while (body.children.length > data.rows.length) body.lastChild.remove();
    }
    last = data;
  }

  function schedule(delay) {
    clearTimeout(timer);
    timer = setTimeout(poll, delay);
  }
  async function poll() {
    if (busy) { urgent = true; return; }
    busy = true;
    const controller = new AbortController();
    const deadline = setTimeout(() => controller.abort(), 5000);
    try {
      const data = await api("/api/backtests/monitor?details=" + expanded, { signal: controller.signal });
      alert.textContent = "";
      root.classList.remove("bt-stale");
      if (!expanded || data.rows.length || !data.total) draw(data);
      else urgent = true;
    } catch {
      alert.textContent = "Desatualizado · reconectando";
      root.classList.add("bt-stale");
    } finally {
      clearTimeout(deadline);
      busy = false;
      schedule(urgent ? 0 : last?.active ? 800 : 4000);
      urgent = false;
    }
  }
  summary.onclick = () => {
    expanded = !expanded;
    if (last) draw(last);
    schedule(0);
  };
  hide.onclick = () => { dismissed = last.version; root.hidden = true; expanded = false; };
  auto.onchange = () => {
    try { localStorage.setItem(preference, auto.checked ? "1" : "0"); } catch { /* sessão privada */ }
    if (last) draw(last);
  };
  window.addEventListener("backtest-request", () => schedule(100));
  document.addEventListener("visibilitychange", () => { if (!document.hidden) schedule(0); });
  poll();
}
