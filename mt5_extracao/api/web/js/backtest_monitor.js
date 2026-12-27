import { api, clear, confirmDialog, fmt, h, toast } from "./core.js";

const pct = value => value == null ? "—" : fmt.num(value, Number.isInteger(value) ? 0 : 1) + "%";
const duration = s => s == null ? "—" : s < 60 ? s + " s" :
  s < 3600 ? Math.floor(s / 60) + " min " + s % 60 + " s" : Math.floor(s / 3600) + " h " + Math.floor(s % 3600 / 60) + " min";
const meter = (value, label) => h("progress", { max: 100, value, "aria-label": label });
const small = text => h("small", {}, text);
const cell = (...content) => h("td", { class: "num" }, ...content);
const outcome = (amount, stamp) => cell(h("span", { class: fmt.signClass(amount) }, fmt.signed(amount)),
  stamp && h("small", { title: stamp }, fmt.dateTime(stamp).slice(0, 16)));

function buttons(item, command) {
  const target = item.id || null;
  const name = target ? item.name : "todos os testes";
  const toggle = item.paused ? "Retomar" : "Pausar";
  const button = (label, action, symbol) => h("button", { title: label + " " + name,
    "aria-label": label + " " + name, onclick: () => command(action, target, name) }, target ? symbol : label);
  return h("span", { class: "bt-actions" }, button(toggle, item.paused ? "resume" : "pause", item.paused ? "▶" : "Ⅱ"),
    button("Parar", "stop", "■"));
}

function detail(r, command) {
  const colour = { "concluído": "good", "reutilizado": "good", "falhou": "bad", "interrompido": "warn" }[r.state] || "";
  const waiting = r.state === "fila";
  const estimate = waiting || r.state === "executando";
  const factor = r.pf_state === "no_losses" ? "Sem perdas" : fmt.num(r.pf);
  return h("tr", { class: "bt-" + r.state },
    h("td", {}, h("strong", {}, r.name), small([r.group, r.batch_id?.slice(0, 12), r.exploratory && "Exploratório"].filter(Boolean).join(" · "))),
    h("td", {}, h("span", { class: "bt-state " + colour }, r.state),
      h("span", { class: "bt-percent" }, pct(r.percent)),
      meter(r.percent, "Progresso de " + r.name)),
    cell(r.stoppable && buttons(r, command)),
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
  const commands = h("span", { class: "bt-commands" });
  const headers = ["Teste", "Progresso", "Ações", "Estimativa", "PF", "DD máx.", "Saldo", "Líquido", "Pico lotes",
    "Maior perda", "Maior ganho", "Vitórias / Op.", "Acerto"];
  const size = 50, times = [];
  let offset = 0, sampleVersion = null, sampleErrors = 0;
  let measuring = false, visibleSince = performance.now(), checkingUntil = 0;
  document.addEventListener("visibilitychange", () => { visibleSince = performance.now(); });
  const metrics = h("span", { id: "bt-latency" });
  const scope = h("span", {role:"status"});
  let reveal = null, opening = false;
  const move = (value, running = false) => {
    if (sending) return;
    reveal = { running, version:last.version };
    offset = value;
    ++change;
    schedule(0);
  };
  const prev = h("button", {onclick: () => move(Math.max(0, offset-size))}, "Anteriores");
  const next = h("button", {onclick: () => move(offset+size)}, "Próximos");
  const locate = h("button", {onclick: () => move(Math.floor(last.running_index/size)*size, true)}, "Em curso");
  const pager = h("div", {hidden:true}, h("div", {class:"toolbar"}, prev, scope, next, locate));
  const loading = h("span", {role:"status", hidden:true}, "Carregando os testes…");
  const query = () => "?offset=" + offset + "&limit=" + size;
  function measure(data, started) {
    if (sampleVersion !== data.version) {
      metrics.textContent = "";
      times.length = sampleErrors = 0;
      sampleVersion = data.version;
      measuring = false;
      delete metrics.dataset.finished;
    }
    // As consultas de manutenção após o fim não compõem a amostra do lote.
    if (data.active) checkingUntil = 0;
    if (!data.active && !measuring) {
      if (data.total && !times.length && !metrics.dataset.finished) {
        metrics.textContent = " · Sem amostra de latência durante a execução visível";
      }
      return;
    }
    measuring = data.active;
    if (document.hidden || started < visibleSince) return;
    requestAnimationFrame(() => requestAnimationFrame(() => {
      if (document.hidden || started < visibleSince || sampleVersion !== data.version) return;
      if (!data.active) metrics.dataset.finished = "true";
      times.push(performance.now() - started);
      if (times.length > 120) times.shift();
      const sorted = [...times].sort((a, b) => a-b);
      const p95 = sorted[Math.ceil(times.length*.95)-1];
      metrics.className = p95 > 2000 || sampleErrors ? "warn" : "";
      metrics.textContent = " · Atualização até o quadro seguinte p95 " + Math.ceil(p95) + " ms em " +
        times.length + " consulta(s) concluída(s) na aba visível · falhas durante a execução " + sampleErrors;
    }));
  }
  const box = h("div", { id: "bt-details", hidden: true }, loading, pager,
    h("div", { class: "bt-scroll", tabindex: 0, role: "region", "aria-label": "Resultados por execução" },
      h("table", {}, h("thead", {}, h("tr", {}, headers.map((name, i) =>
        h("th", { scope: "col", class: i > 1 ? "num" : "" }, name)))), body)),
    h("div", { class: "bt-help" }, "Retomada automática de testes Python com plano salvo · Pausas manuais são mantidas · PF e DD por operação encerrada · Saldo sem aportes · Pico em lotes · Horários da série · Estimativas por barras · — sem medição", metrics));
  const alert = h("span", { role: "status", class: "warn" });
  clear(root, h("div", { class: "bt-bar" }, summary, commands, alert, h("label", { title: "Reduzir a barra ao terminar" },
    auto, "Recolher ao terminar"), hide), box);

  let change = 0, sending = false, restarting = false;
  async function control(action, target, name) {
    if (sending || !last || root.classList.contains("bt-stale")) return;
    const revision = last.revision;
    if (action === "stop" && !await confirmDialog("Parar " + name + "? Os resultados concluídos serão mantidos. Para continuar depois, use Pausar.")) return;
    sending = true;
    ++change;
    commands.inert = body.inert = true;
    try {
      draw(await api("/api/backtests/monitor" + query(), { method:"POST", body:{ action, revision, target } }));
    } catch (e) { toast(e.message, "bad"); }
    finally { ++change; commands.inert = body.inert = sending = false; schedule(0); }
  }

  function draw(data) {
    const finished = !data.active;
    if (last?.completed !== data.completed && data.completed) window.dispatchEvent(new Event("individual-update"));
    root.hidden = !data.total || (finished && dismissed === data.version);
    if (root.hidden) { last = data; clear(body); return; }
    if (last?.version !== data.version) clear(body);
    if (finished && last?.active && auto.checked) expanded = false;
    const compact = finished && auto.checked && !expanded;
    const issues = data.failed || data.interrupted;
    if (last?.revision !== data.revision || last?.controllable !== data.controllable || last?.paused !== data.paused)
      clear(commands, data.controllable > 0 && buttons({ paused: data.paused === data.controllable }, control));
    const status = finished ? (issues ? "Encerrado com pendências" : "Concluído") : data.paused && data.paused === data.controllable ? "Pausa solicitada" : "Em execução";
    hide.hidden = !finished;
    box.hidden = !expanded;
    summary.setAttribute("aria-expanded", String(expanded));
    clear(summary, h("strong", {}, "Backtests ", expanded ? "▴" : "▾"),
      h("span", { class: issues ? "warn" : finished ? "good" : "bt-live" }, status),
      h("span", {}, data.completed + " de " + data.total + (data.completed === 1 ? " concluído" : " concluídos")),
      data.reused > 0 && h("span", {}, data.reused + (data.reused === 1 ? " reutilizado" : " reutilizados")),
      data.excluded > 0 && h("span", { class: "warn" }, data.excluded + " fora da fila"),
      data.exploratory > 0 && h("span", {}, data.exploratory + " exploratório(s)"),
      !finished && h("span", {}, data.running + " em curso · " + data.pending + " na fila"),
      data.paused > 0 && h("span", {class:"warn"}, "Pausas " + data.paused),
      data.failed > 0 && h("span", { class: "bad" }, "Falhas " + data.failed),
      data.interrupted > 0 && h("span", { class: "warn" }, "Interrompidos " + data.interrupted),
      !compact && meter(data.percent, "Progresso geral"),
      h("strong", { class: "bt-live" }, pct(data.percent)),
      !finished && h("span", {}, data.eta == null ? "Estimando…" : "≈ " + duration(data.eta)));
    offset = data.offset || 0;
    const waiting = expanded && !data.rows.length && data.total > 0;
    loading.hidden = !waiting;
    box.setAttribute("aria-busy", String(waiting));
    pager.hidden = !expanded || waiting || data.total <= size;
    scope.textContent = pager.hidden ? "" : (offset+1) + " a " + Math.min(offset+size, data.total) + " de " + data.total;
    prev.disabled = !offset;
    next.disabled = offset + size >= data.total;
    locate.disabled = data.running_index == null;
    if (!expanded || !data.rows.length) clear(body);
    if (expanded && data.rows.length) {
      if (opening) {
        // Conferir depois de o cabeçalho se adaptar à altura das linhas e ao zoom.
        opening = false;
        const route = location.hash;
        requestAnimationFrame(() => requestAnimationFrame(() => {
          if (expanded && !root.hidden && location.hash === route && summary.getBoundingClientRect().bottom <= 0) {
            summary.scrollIntoView({block:"start", behavior:"instant"});
          }
        }));
      }
      // Atualizar apenas linhas alteradas, mantendo a rolagem e o foco no contêiner.
      data.rows.forEach((row, i) => {
        const signature = JSON.stringify(row);
        const old = body.children[i];
        if (old?.signature === signature) return;
        const tr = detail(row, control);
        if (old && old.children[2].firstChild && tr.children[2].firstChild &&
            old.children[2].textContent === tr.children[2].textContent && old.rowKey === row.id) {
          // Manter o foco na ação mesmo quando os indicadores mudam.
          for (let j = 0; j < tr.cells.length; j++) {
            if (j !== 2) old.cells[j].replaceChildren(...tr.cells[j].childNodes);
          }
          old.className = tr.className;
          old.signature = signature;
          return;
        }
        tr.rowKey = row.id;
        tr.signature = signature;
        if (old) old.replaceWith(tr);
        else body.append(tr);
      });
      while (body.children.length > data.rows.length) body.lastChild.remove();
      if (reveal) {
        // Mover somente a área rolável do monitor, preservando a seleção abaixo.
        const scroll = body.closest(".bt-scroll");
        const row = reveal.running && reveal.version === data.version &&
          data.running_index != null && body.children[data.running_index-offset];
        scroll.scrollTop = 0;
        if (row) {
          const line = row.getBoundingClientRect();
          const pane = scroll.getBoundingClientRect();
          scroll.scrollTop = line.top - pane.top - (pane.height-line.height)/2;
        }
        reveal = null;
      }
    }
    last = data;
  }

  function schedule(delay) {
    clearTimeout(timer);
    timer = setTimeout(poll, delay);
  }
  async function poll() {
    if (busy) { urgent = true; return; }
    if (sending) return;
    const initial = change;
    busy = true;
    const controller = new AbortController();
    const deadline = setTimeout(() => controller.abort(), 5000);
    try {
      const started = performance.now();
      const data = await api("/api/backtests/monitor" + query() + "&details=" + expanded, { signal: controller.signal });
      if (initial !== change) return;
      if (root.classList.contains("bt-stale")) {
        window.dispatchEvent(new Event("individual-update"));
        recover();
      }
      alert.textContent = "";
      root.classList.remove("bt-stale");
      commands.inert = body.inert = false;
      if (!expanded || data.rows.length || !data.total) { draw(data); measure(data, started); }
      else urgent = true;
    } catch {
      if (initial !== change) return;
      if (last?.active && !document.hidden) ++sampleErrors;
      alert.textContent = "Desatualizado · reconectando";
      root.classList.add("bt-stale");
    } finally {
      clearTimeout(deadline);
      busy = false;
      schedule(urgent ? 0 : last?.active ? 800 : performance.now() < checkingUntil ? 200 : 4000);
      urgent = false;
    }
  }
  summary.onclick = () => {
    expanded = !expanded;
    opening = expanded;
    if (last) draw(last);
    schedule(0);
  };
  hide.onclick = () => { dismissed = last.version; root.hidden = true; expanded = false; };
  auto.onchange = () => {
    try { localStorage.setItem(preference, auto.checked ? "1" : "0"); } catch { /* sessão privada */ }
    if (last) draw(last);
  };
  window.addEventListener("backtest-finished", () => {
    // Um controle em curso já solicita uma atualização ao concluir.
    if (sending) return;
    ++change;
    if (last?.active) {
      commands.inert = body.inert = true;
      clear(summary, h("strong", {}, "Backtests"), h("span", {}, "Atualizando monitor…"));
    }
    if (busy) urgent = true;
    else schedule(0);
  });
  window.addEventListener("backtest-request", () => {
    checkingUntil = performance.now() + 2400;
    if (busy) urgent = true;
    else schedule(60);
  });
  document.addEventListener("visibilitychange", () => { if (!document.hidden) schedule(0); });
  // POST autenticado. O serviço só recupera planos Python de proprietários comprovadamente encerrados.
  function recover() {
    if (restarting) return;
    restarting = true;
    api("/api/backtests/monitor", { method: "POST", body: { action: "recover" } })
    .then(result => {
      if (result.resumed) toast("Retomada solicitada · " + result.resumed);
      if (result.blocked) toast("Confira os planos que não puderam ser retomados.", "warn");
    }).catch(() => toast("Recuperação de backtests indisponível. Confira a conexão.", "warn"))
    .finally(() => { restarting = false; schedule(0); });
  }
  window.addEventListener("online", () => schedule(0));
  recover();
  poll();
}
