import { connectionPath } from "../destination.js";
import { openGradientDraft } from "../entry_modes.js";
// Toda execução neste gráfico é de SIM. Rascunhos do lote contêm somente parâmetros de estudo.
import { api, clear, confirmDialog, errorBox, h } from "../core.js";

const endpoint = "/api/simulation/market";
const select = (label, values) => h("select", { "aria-label": label },
  Object.entries(values).map(([value, text]) => h("option", { value }, text)));
const input = (name, value, min = 1, max = 1000000) =>
  h("input", { type: "number", min, max, value, step: 1, "aria-label": name });
const field = (name, node) => h("label", {}, name, node);
const button = (text, onclick) => h("button", { type: "button", onclick }, text);

export function marketDesk(box, series, at, showBars, restore) {
  const host = h("div");
  const panel = h("details", { class: "market-desk", hidden: true },
    h("summary", {}, "Simular neste gráfico"), host);
  let selected, generation = 0, cleanup;
  function stop() {
    generation++;
    cleanup?.();
    cleanup = null;
    clear(host);
  }
  panel.ontoggle = () => {
    stop();
    if (panel.open && selected) open(selected, generation);
    else if (selected) restore();
  };
  async function open(context, id) {
    const valid = () => generation === id && panel.open && panel.isConnected;
    const live = context.source === "terminal";
    const status = h("div", { role: "status", class: "market-status" }, "Conferindo origem…");
    const cadence = h("div", { class: "hint", hidden: !live, title: "Intervalo entre leituras concluídas. Não mede a latência da corretora." });
    let cycle = 0, previousRead = 0, lastSample = 0;
    const warning = h("div", { role: "alert" });
    const body = h("div");
    clear(host, status, cadence, warning, body);
    let snapshot, busy = false, timer, expiry, frozen = true, lines = [], moving, frame;
    const unpaint = () => {
      cancelAnimationFrame(frame);
      for (const { line, handle, owner } of lines) {
        if (owner === series()) owner.removePriceLine(line);
        handle?.remove();
      }
      lines = [];
    };
    const ghost = h("div", { class: "market-ghost", hidden: true });
    const clock = h("div", { class: "candle-clock", hidden: true });
    const toggle = h("input", { type: "checkbox", checked: localStorage.getItem("mt5p.candle") !== "off" });
    toggle.onchange = () => {
      localStorage.setItem("mt5p.candle", toggle.checked ? "on" : "off");
      clock.hidden = !toggle.checked || frozen;
    };
    function candle(q) {
      clock.hidden = !toggle.checked;
      if (!live) { clear(clock, "Replay · vela fechada · 100%"); return; }
      const seconds = q.duration;
      const elapsed = Math.floor(q.server_stamp / 1000) - q.bar.time;
      const fmt = n => [Math.floor(n / 3600), Math.floor(n % 3600 / 60), n % 60].map(x => String(x).padStart(2, "0")).join(":");
      if (!(seconds > elapsed && elapsed >= 0)) { clear(clock, "Sem relógio confirmado"); return; }
      clear(clock, "No tick · " + fmt(elapsed) + " decorridos · faltam " + fmt(seconds - elapsed) +
        " · " + Math.floor(100 * elapsed / seconds) + "%");
    }
    box.append(ghost, clock);
    cleanup = () => {
      clearTimeout(timer);
      clearTimeout(expiry);
      box.removeEventListener("click", pick, true);
      unpaint();
      ghost.remove();
      clock.remove();
    };
    const call = (op, extra = {}) => api(endpoint, { method: "POST",
      body: { ...context, op, ...(snapshot ? { book: snapshot.book } : {}), ...extra } });
    let catalog;
    try {
      catalog = await api("/api/simulation/levels?chart=true");
      if (!valid()) return;
    } catch (error) { if (valid()) clear(status, errorBox(error)); return; }
    const wallet = select("Carteira do gráfico", { 1: "Carteira 1", 2: "Carteira 2" });
    const scope = () => "sim-v1/isolada/QA/11/carteira-" + wallet.value + "/SIM";
    const side = select("Direção SIM", { compra: "Compra", venda: "Venda" });
    const kind = select("Tipo da ordem SIM", catalog.kinds);
    const mode = select("Conta de simulação", catalog.modes);
    const ttl = select("Validade SIM", catalog.validity);
    const volume = input("Unidades SIM", 1, 1, 5);
    const level = input("Preço de entrada SIM", "", 0, 1e12);
    const limit = input("Preço limite SIM", "", 0, 1e12);
    const method = select("Método de saída", Object.fromEntries(Object.entries(catalog.policies).map(
      ([k, [v]]) => [k, k === "trailing_atr" ? "Trailing ATR(14)" : v])));
    const parameter = input("Parâmetro da saída", 1, 1, 60);
    const stopTicks = input("Stop em ticks", 8, 0);
    const targetTicks = input("Alvo em ticks", 12, 0);
    const parts = h("input", { type: "text", placeholder: "50@8, 50@15", "aria-label": "Saídas parciais SIM" });
    const preset = select("Pré-configurações salvas", {});
    const name = h("input", { placeholder: "Nome da saída", maxLength: 40, "aria-label": "Nome da saída" });
    const grid = select("Grade de pesquisa", { none: "Sem grade", gradiente_dinamico: "Grade dinâmica · ATR(14)",
      gradiente_fixo: "Grade fixa · ticks", gradiente_direcional: "Direcional · a favor",
      gradiente_reposicao: "Direcional com reposição",
      gradiente_vetor: "Vetor de lotes · preço médio", gradiente_reancorado: "Reancoragem dinâmica · ATR" });
    const vector = h("input", { "aria-label": "Vetor de lotes", value: "1,2,1" });
    const bandChoice = select("Intervalos harmônicos", { off: "Ocultar faixas", three: "3 intervalos",
      five: "5 intervalos", eight: "8 intervalos", twelve: "12 intervalos" });
    const bandInfo = h("p", { class: "hint", role: "status" });
    const bands = h("details", {}, h("summary", {}, "Gradiente harmônico · geometria"),
      field("Faixas", bandChoice), bandInfo,
      h("p", { class: "hint" }, "Somente geometria sobre fechamentos anteriores. Compras bloqueadas. Para simular estoque, use Harmônico à vista no topo de Operar com uma fita B3."));
    const cashInfo = h("div", { role: "status" });
    const cashInputs = ["Piso em centavos", "Intervalos", "Capital em centavos", "Taxa por lote em centavos", "Vender %"]
      .map((name,i) => input(name, ["", 3, 3000000, 50, 100][i], i === 3 ? 0 : 1, [1e9, 12, 1e11, 1e5, 100][i]));
    const cashArm = button("Armar harmônico SIM", () => cashAction("cash_arm"));
    const cashExit = button("Liquidar estoque SIM", () => cashAction("cash_exit"));
    const cashView = h("details", {}, h("summary", {}, "Harmônico · ação B3 ao vivo"), cashInfo,
      h("div", { class: "market-form" }, cashInputs.map(el => field(el.getAttribute("aria-label"), el))),
      cashArm, cashExit, h("p", { class: "hint" }, "Conta SIM em BRL independente. Lotes de 100. Só negocia no último negócio amostrado, sem garantia de fila. Venda na faixa superior. Um pregão por ciclo."));
    async function cashAction(op) {
      if (busy || frozen || !valid() || !snapshot.cash) return;
      const payload = { revision: snapshot.cash.seq };
      const [low, levels, cash, fee, sell] = cashInputs.map(el => el.valueAsNumber);
      if (op === "cash_arm") payload.cash_plan = { low, levels, cash, fee, sell };
      setBusy(true);
      try {
        const text = op === "cash_arm" ? "Armar " + levels + " parcelas em " + context.symbol + " com R$ " +
          (cash/100).toFixed(2) + ", piso " + prices(low) + ", teto " + prices(snapshot.cash.price) +
          ", taxa por lote R$ " + (fee/100).toFixed(2) + " e venda de " + sell + "%?" :
          "Cancelar compras SIM e vender o estoque nos próximos negócios observados?";
        if (!await confirmDialog(text) || !valid() || frozen) return;
        const data = await call(op, payload);
        if (valid()) accept(data);
      } catch (error) {
        if (valid()) { clear(warning, errorBox(error)); block("Releia o mercado para conferir o estoque."); }
      } finally { setBusy(false); schedule(); }
    }
    function cashStatus(s) {
      cashArm.disabled = !s?.price || !!s.shares || !!s.orders?.some(o => o.remaining);
      cashExit.disabled = !s?.orders?.length || !!s.liquidate;
      if (!s?.price) {
        clear(cashInfo, s?.waiting ? "Aguardando um negócio confirmado com volume." :
          "Exige ação à vista da B3 em BRL com lote de 100 e passo de R$ 0,01.");
        return;
      }
      const money = value => "R$ " + (value/100).toFixed(2);
      clear(cashInfo, h("strong", {}, "Último negócio amostrado " + money(s.price)),
        h("p", {}, "Estoque " + s.shares + " · caixa " + money(s.cash) + " · patrimônio " + money(s.equity)),
        s.liquidate && (s.shares ? "Aguardando venda SIM" : "Estoque zerado"),
        s.orders.map(o => h("div", {}, "H" + o.level + " · " + money(o.limit) + " → " + money(o.target) +
          " · pendentes " + o.remaining)), s.fills.slice(-6).reverse().map(f => h("div", {}, f.side + " SIM " +
          f.amount + " × " + money(f.price) + " · taxa " + money(f.fee))));
    }
    const studying = () => !live && bandChoice.value !== "off";
    bandChoice.onchange = () => {
      if (snapshot && !busy && !frozen) { update(); paint(snapshot.intents); }
    };
    const adds = input("Adições da grade", 2, 1, 4);
    const spacing = input("Espaçamento da grade", 1, 1, 1000);
    const windowStart = h("input", { type: "time", value: "00:00", "aria-label": "Entrada UTC de SIM" });
    const windowEnd = h("input", { type: "time", value: "00:00", "aria-label": "Fim da entrada UTC de SIM" });
    const info = h("p", { class: "hint" }), orders = h("div"), audit = h("div");
    const actions = h("fieldset", { class: "market-actions", disabled: true });
    const start = button("Conferir no gráfico", () => guarded(place));
    const study = button("Levar regras ao backtest", () => guarded(() => place(true)));
    study.hidden = true;
    const next = button("Próximo fechamento", () => sync("next"));
    const label = h("span");
    const levels = h("div", { class: "market-form" });
    const prices = n => (n * snapshot.quote.step).toFixed(digits());
    const digits = () => {
      const [base, exponent] = String(snapshot.quote.step).split("e-");
      return (base.split(".")[1]?.length ?? 0) + Number(exponent || 0);
    };
    const ticks = raw => Math.round(raw / snapshot.quote.step);
    const action = (type, intent, values) => ({ action: type, intent_id: intent, ...values,
      scope: scope(), request_id: crypto.randomUUID(), expected_seq: snapshot.seq });
    const saved = () => snapshot.presets.filter(p => p.scope === scope());
    function list() {
      clear(preset, h("option", { value: "" }, "Escolha uma saída salva"), saved().map((p, i) =>
        h("option", { value: String(i) }, p.name + " · v" + p.version)));
    }
    async function save() {
      const title = name.value.trim();
      if (!title) { clear(warning, "Dê um nome à pré-configuração."); return; }
      if (![stopTicks, targetTicks, parameter].every(el => el.value && el.reportValidity())) {
        clear(warning, "Confira o stop, alvo e parâmetro."); return;
      }
      const version = 1 + saved().filter(p => p.name === title).length;
      const draft = { scope: scope(), name: title, version, stop: stopTicks.valueAsNumber, target: targetTicks.valueAsNumber,
        method: method.value, parameter: parameter.valueAsNumber, parts: parts.value.trim() };
      setBusy(true);
      actions.disabled = true;
      try {
        clear(warning);
        const data = await call("save_exit", { preset: draft });
        if (!valid()) return;
        accept(data);
        preset.value = String(saved().findIndex(p => p.name === title && p.version === version));
        clear(info, "Pré-configuração salva no diário SIM · v" + version);
      } catch (error) {
        if (valid()) { clear(warning, errorBox(error)); block("Releia o diário para conferir a revisão."); }
      } finally { setBusy(false); schedule(); }
    }
    preset.onchange = () => {
      if (!preset.value) return;
      const p = saved()[Number(preset.value)];
      if (!p) return;
      name.value = p.name;
      method.value = p.method;
      parameter.value = p.parameter;
      stopTicks.value = p.stop;
      targetTicks.value = p.target;
      parts.value = p.parts;
      update();
    };
    function update() {
      if (!snapshot) return;
      const q = snapshot.quote;
      const market = ["market", "market_next_open"].includes(kind.value);
      level.disabled = market;
      if (market) level.value = prices(side.value === "compra" ? q.ask : q.bid);
      limit.parentNode.hidden = kind.value !== "stop_limit";
      ttl.disabled = kind.value === "market";
      label.textContent = method.value === "trailing_atr" ? "Múltiplo de ATR" : catalog.policies[method.value][1];
      parameter.parentNode.hidden = !label.textContent;
      targetTicks.disabled = method.value === "alvo_r" || !!parts.value.trim();
      stopTicks.disabled = method.value === "signal_guard";
      adds.parentNode.hidden = spacing.parentNode.hidden = grid.value === "none";
      vector.parentNode.hidden = grid.value !== "gradiente_vetor";
      start.disabled = busy || frozen || studying();
      study.hidden = grid.value === "none" || studying();
      study.disabled = start.disabled;
      if (studying()) {
        clear(info, "Oculte as faixas harmônicas para criar uma nova entrada SIM.");
        return;
      }
      clear(info, grid.value === "none" ? "Shift + clique no preço para criar uma pendente. Arraste as linhas pelo rótulo."
        : "SIM · raiz a mercado ou pendente. As adições aguardam o preenchimento da raiz. " +
          "As parciais usam o saldo da cesta em unidades inteiras. Frações abaixo de uma unidade ficam no último alvo. " +
          "A primeira saída retira as adições pendentes. " + ({
          gradiente_fixo: "Adições contra. Distância fixa em ticks.",
          gradiente_dinamico: "Adições contra. ATR anterior congelado em " + q.atr + " ticks.",
          gradiente_direcional: "Adições a favor por stop. A proteção avança à entrada anterior.",
          gradiente_reposicao: "Até 2 stops a favor. Um retorno por stop, um passo atrás, só após execução.",
          gradiente_vetor: "Uma quantidade por nível, incluindo a entrada. Alvo pela média ponderada. Máximo de cinco unidades SIM.",
          gradiente_reancorado: "ATR inicial de " + q.atr + " ticks. A cada passo a favor, desloca limites e stop até a primeira adição."
        })[grid.value]);
    }
    function pick(e) {
      if (studying() || !valid() || !e.shiftKey || busy || frozen || moving) return;
      const pt = at(e);
      if (!pt?.price) return;
      e.preventDefault();
      e.stopPropagation();
      const n = ticks(pt.price), buy = side.value === "compra";
      const here = buy ? snapshot.quote.ask : snapshot.quote.bid;
      if (n === here) { clear(info, "Escolha um preço diferente da cotação."); return; }
      kind.value = (n > here) === buy ? (kind.value === "stop_limit" ? "stop_limit" : "stop") : "limit";
      level.value = prices(n);
      update();
      clear(info, "Rascunho · " + catalog.kinds[kind.value] + " a " + prices(n));
    }
    function guarded(fn) {
      if (busy || frozen || !valid()) return;
      try { fn(); } catch (error) { clear(warning, errorBox(error)); }
    }
    function place(prepareStudy = false) {
      for (const el of [volume, parameter, stopTicks, targetTicks, level, limit, adds, spacing]) {
        if (!el.disabled && !el.parentNode.hidden && (!el.value || !el.reportValidity())) throw new Error("Confira os campos da proposta.");
      }
      const sign = side.value === "compra" ? 1 : -1;
      const entry = ticks(level.valueAsNumber);
      const back = kind.value === "stop_limit" ? ticks(limit.valueAsNumber) : null;
      const ref = back ?? entry;
      const params = { kind: kind.value, side: side.value, account_mode: mode.value, volume: volume.valueAsNumber,
        level: entry, limit_price: back, validity: ttl.disabled ? "gtc" : ttl.value,
        method: method.value, parameter: parameter.valueAsNumber,
        stop: stopTicks.disabled || !stopTicks.valueAsNumber ? null : ref - sign * stopTicks.valueAsNumber,
        target: targetTicks.disabled || !targetTicks.valueAsNumber ? null : ref + sign * targetTicks.valueAsNumber };
      if (parts.value.trim()) params.targets = parts.value.split(",").map(s => {
        const pair = s.trim().match(/^(\d+)@(\d+)(?:\/(\d+))?$/);
        if (!pair) throw new Error("Parciais em percentual@alvo ou percentual@alvo/stop, em ticks.");
        if (pair[3]) params.stop = null;
        return { percent: Number(pair[1]), price: ref + sign * Number(pair[2]),
          ...(pair[3] ? { stop: ref - sign * Number(pair[3]) } : {}) };
      });
      if (windowStart.value !== windowEnd.value) params.calendar = {
        ranges: [[windowStart.valueAsNumber / 60000, windowEnd.valueAsNumber / 60000]],
        weekdays: [0, 1, 2, 3, 4, 5, 6], month_days: Array.from({ length: 31 }, (_, i) => i + 1) };
      const plan = grid.value === "none" ? null : { mode: grid.value, levels: adds.valueAsNumber, distance: spacing.valueAsNumber };
      if (plan?.mode === "gradiente_vetor") plan.volumes = vector.value.split(",").map(Number);
      review(action("chart.place", crypto.randomUUID(), params), plan, prepareStudy);
    }
    function setBusy(value) {
      if (value) { cycle++; clearTimeout(timer); }
      busy = value;
      next.disabled = value || frozen || live || !snapshot?.remaining;
      bandChoice.disabled = value || frozen;
      start.disabled = value || frozen || studying();
      study.disabled = start.disabled;
    }
    async function review(command, plan, prepareStudy = false) {
      if (busy || !valid() || frozen) return;
      setBusy(true);
      const extra = { command, ...(plan ? { grid: plan } : {}) };
      if (command.action === "chart.place" && preset.value !== "") {
        const p = saved()[Number(preset.value)];
        extra.preset = { name: p.name, version: p.version };
      }
      const old = snapshot.intents.find(i => i.intent_id === command.intent_id);
      let sent = false;
      try {
        if (prepareStudy) {
          const draft = await call("study_preview", extra);
          if (!valid() || frozen) return;
          const title = ["Abrir rascunho de backtest", draft.symbol, draft.timeframe].join(" · ");
          const details = [draft.summary, ...draft.notices,
            "Nenhuma ordem ou revisão é criada. O rascunho substitui o formulário do lote."];
          if (await confirmDialog(title, details) && valid() && !frozen) openGradientDraft(draft);
          return;
        }
        const preview = await call("preview", extra);
        if (!valid() || frozen) return;
        const related = preview.intents.filter(i => i.intent_id === command.intent_id || i.grid_id === command.intent_id);
        paint(related, true);
        const summary = related.map(i => {
          const p = i.protection, c = i.chart;
          return [c.after_fill && "Reposição após execução", catalog.kinds[c.kind], i.side, i.open || i.pending || command.volume || old?.pending,
            "a " + prices(i.entry_price ?? c.level), c.limit_price && "limite " + prices(c.limit_price),
            p?.stop && "stop " + prices(p.stop), p?.target && "alvo " + prices(p.target),
            ...((p?.legs || []).map(t => "saída " + t.volume + " a " + prices(t.price) + " / SL " + prices(t.stop ?? p.stop)))].filter(Boolean).join(" · ");
        }).join(" | ");
        const operation = { "chart.place": "Simular entrada", "chart.move": "Alterar nível",
          "chart.resize": "Alterar volume", "chart.close": old?.grid_id ? "Fechar grade inteira" : "Encerrar posição", cancel: "Cancelar pendente" };
        const prompt = [operation[command.action], context.symbol, context.timeframe, live ? "Mercado observado" : "Reprodução",
          "Carteira " + wallet.value, "revisão " + snapshot.seq,
          extra.preset ? "Saída " + extra.preset.name + " · v" + extra.preset.version : "Saídas do plano",
          ...(plan ? [grid.selectedOptions[0].textContent, info.textContent] : []), summary,
          "Risco conjunto estimado " + preview.reserved_plan + " / 60 ticks",
          "Disponível " + preview.available + " · realizado após a ação " + preview.realized,
          "Comissão SIM 1 tick por unidade por lado. Saltos podem exceder o stop. Exclusivamente local."].join(" · ");
        if (!await confirmDialog(prompt) || !valid() || frozen) return;
        sent = true;
        const data = await call("confirm", extra);
        if (valid()) accept(data);
      } catch (error) {
        if (valid()) {
          clear(warning, errorBox(error));
          if (sent || error.status === 409) block("Releia o diário. Nenhum comando será repetido.");
        }
      } finally {
        setBusy(false);
        if (valid()) { paint(snapshot.intents); schedule(); }
      }
    }
    function paint(items, preview = false) {
      unpaint();
      const owner = series();
      const count = { three: 3, five: 5, eight: 8, twelve: 12 }[bandChoice.value];
      const band = snapshot.harmonic?.[count];
      clear(bandInfo);
      if (count && !band) clear(bandInfo, "Faixa insuficiente para separar os níveis.");
      if (band && owner) {
        clear(bandInfo, "Razão ideal " + band.ratio.toFixed(8) + " · arredondamento para baixo no passo observado.",
          h("div", { class: "harmonic-levels" }, band.levels.map((v, j) => h("span", {}, "H" + j + " · " + prices(v)))));
        band.levels.forEach((v, j) => {
          const line = owner.createPriceLine({ price: Number(prices(v)), color: "#9262cd", lineWidth: 1, lineStyle: 2,
            axisLabelVisible: true, title: "H" + j });
          lines.push({ owner, line });
        });
      }
      if (live && owner && !preview) {
        for (const o of snapshot.cash?.orders || []) {
          if (!o.remaining && o.bought === o.sold) continue;
          const line = owner.createPriceLine({ price: o.limit/100, color: "#9471e9", lineWidth: 2, lineStyle: 2,
            axisLabelVisible: true, title: "SIM H" + o.level });
          lines.push({ owner, line });
        }
      }
      const shared = new Set();
      const add = (i, key, n, title, color, fixed = false) => {
        if (!n || !owner) return;
        const common = i.grid_id && (key === "stop" || key === "target");
        const identity = [i.grid_id, key, n].join("/");
        const duplicate = common && shared.has(identity);
        if (common) shared.add(identity);
        const value = Number(prices(n));
        const line = owner.createPriceLine({ price: value, color, lineWidth: 2, lineStyle: preview || i.pending ? 2 : 0,
          axisLabelVisible: !duplicate, title: (preview ? "Prévia " : "SIM ") + title });
        const handle = button(title + " " + prices(n), () => {});
        handle.className = "market-handle";
        handle.dataset.stage = preview ? "preview" : "confirmed";
        handle.style.borderColor = color;
        handle.disabled = preview || fixed || frozen;
        handle.style.left = ({ stop: 6, target: 35, limit_price: 48 }[key] ?? 64) + "%";
        box.append(handle);
        if (duplicate) handle.hidden = true;
        lines.push({ owner, line, handle, value, duplicate });
        handle.onpointerdown = e => {
          if (e.button || busy || frozen) return;
          e.preventDefault();
          handle.setPointerCapture(e.pointerId);
          moving = e.pointerId;
        };
        handle.onpointermove = e => {
          if (moving !== e.pointerId) return;
          const point = at(e);
          if (!point?.price) return;
          ghost.hidden = false;
          ghost.style.top = point.y + "px";
          ghost.textContent = "Prévia " + prices(ticks(point.price));
        };
        handle.onlostpointercapture = () => { moving = null; ghost.hidden = true; };
        handle.onpointerup = e => {
          if (moving !== e.pointerId) return;
          moving = null;
          ghost.hidden = true;
          const p = at(e)?.price;
          if (!p || frozen || ticks(p) === n) return;
          const price = ticks(p);
          const current = i.side === "compra" ? snapshot.quote.bid : snapshot.quote.ask;
          const field = key !== "position" ? key : (price > current) === (i.side === "compra") ? "target" : "stop";
          review(action("chart.move", i.intent_id, { field, price }));
        };
      };
      for (const i of items.filter(i => i.scope === scope() && (i.open || i.pending))) {
        const c = i.chart, p = i.protection, fixed = !!i.grid_id;
        if (i.open) add(i, "position", i.entry_price, "Posição " + i.open, "#347fc2", fixed || !!p?.legs);
        else {
          add(i, "level", c.level, c.after_fill ? "Reposição" : i.triggered ? "Disparada" : "Pendente", "#b37821", fixed || i.triggered || c.kind === "market_next_open");
          add(i, "limit_price", c.limit_price, "Limite", "#b37821", fixed);
        }
        if (p?.legs) for (const leg of p.legs.filter(l => l.remaining)) {
          add(i, "target", leg.price, "TP " + leg.number, "#138559", true);
          add(i, "stop", leg.stop ?? p.stop, "SL " + leg.number, "#d04949", true);
        } else {
          add(i, "stop", p?.stop, "SL", "#d04949", fixed);
          add(i, "target", p?.target, "TP", "#138559", fixed || c.method === "alvo_r");
        }
      }
      const track = () => {
        if (!valid() || !lines.some(item => item.handle) || owner !== series()) return;
        const rect = owner.getPane().getHTMLElement()?.cells[1]?.getBoundingClientRect();
        if (rect) {
          const offset = rect.top - box.getBoundingClientRect().top;
          for (const item of lines) {
            if (!item.handle || item.duplicate) continue;
            const y = owner.priceToCoordinate(item.value);
            item.handle.hidden = y == null || y < 0 || y > rect.height;
            item.handle.style.top = offset + y + "px";
          }
        }
        frame = requestAnimationFrame(track);
      };
      track();
    }
    function renderOrders() {
      const rows = snapshot.intents.filter(i => i.scope === scope() && (i.pending || i.open));
      clear(orders, ...rows.map(i => {
        const qty = input("Volume da ordem " + i.order, i.pending || i.open, 1, i.pending ? 5 : i.open);
        qty.disabled = !!i.grid_id;
        const edit = (key, n, text) => {
          const boxPrice = input(text + " da ordem " + i.order, n ? prices(n) : "", 0, 1e12);
          boxPrice.step = snapshot.quote.step;
          return [boxPrice, button(text, () => guarded(() => {
            if (boxPrice.value && boxPrice.reportValidity()) review(action("chart.move", i.intent_id,
              { field: key, price: ticks(boxPrice.valueAsNumber) }));
          }))];
        };
        return h("section", { class: "market-order" },
          h("strong", {}, "#" + i.order + " · " + i.side + " · " + (i.open ? "Posição " + i.open : "Pendente " + i.pending)),
          i.chart.after_fill && h("span", {}, snapshot.intents.some(o => o.intent_id === i.chart.after_fill && o.open)
            ? " · Reposição ativa" : " · Reserva condicional"),
          i.exit_preset && h("span", {}, " · Saída " + i.exit_preset.name + " · v" + i.exit_preset.version),
          h("span", {}, " · " + prices(i.entry_price ?? i.chart.level) + " · " + catalog.kinds[i.chart.kind] + (i.triggered ? " · disparada" : "")),
          h("div", { class: "toolbar" }, qty,
            i.pending && !i.grid_id && button("Mudar volume", () => review(action("chart.resize", i.intent_id, { volume: qty.valueAsNumber }))),
            i.pending ? button("Cancelar pendente", () => review(action("cancel", i.intent_id, {}))) :
              button(i.grid_id ? "Fechar grade" : "Encerrar SIM", () => review(action("chart.close", i.intent_id, { volume: qty.valueAsNumber })))),
          !i.grid_id && h("details", {}, h("summary", {}, "Editar níveis"), h("div", { class: "market-form" },
            i.pending && !i.triggered && i.chart.kind !== "market_next_open" && edit("level", i.chart.level, "Entrada"),
            i.chart.limit_price && edit("limit_price", i.chart.limit_price, "Limite"),
            !i.protection?.legs && edit("stop", i.protection?.stop, "Stop"),
            !i.protection?.legs && i.chart.method !== "alvo_r" && edit("target", i.protection?.target, "Alvo"))));
      }));
    }
    function accept(data) {
      const first = !snapshot;
      const changed = first || snapshot.seq !== data.seq;
      // A marcação a mercado muda o total, mas deve preservar a edição em andamento.
      const structure = rows => JSON.stringify(rows, (key, value) => key === "floating" ? undefined : value);
      const redraw = first || snapshot.cash?.seq !== data.cash?.seq || structure(snapshot.intents) !== structure(data.intents) || frozen;
      const refresh = first || snapshot.presets.length !== data.presets.length;
      const prior = preset.value;
      snapshot = data;
      if (refresh) { list(); preset.value = prior; }
      frozen = false;
      clearTimeout(expiry);
      if (live) expiry = setTimeout(() => block("Cotação vencida. Atualize para conferir a fonte."),
        Math.max(0, 10000 - (Date.now() - data.quote.stamp)));
      const q = data.quote;
      if (first) {
        level.step = limit.step = q.step;
      }
      if (changed) showBars(data, first);
      candle(q);
      if (live) cashStatus(data.cash);
      actions.disabled = false;
      next.disabled = busy || live || !data.remaining;
      status.dataset.stamp = String(q.stamp);
      clear(status, context.symbol + " · " + context.timeframe + (live ? " · Terminal · Bid " + prices(q.bid) + " / Ask " + prices(q.ask)
        : " · Reprodução · " + prices(q.bid) + " · faltam " + data.remaining) +
        " · " + new Date(q.stamp).toISOString().slice(0, 19).replace("T", " ") + (live ? " UTC" : " · eixo do servidor") +
        " · revisão " + data.seq);
      if (live && !changed && !redraw && !refresh) return;
      const expanded = !!audit.querySelector("details[open]");
      clear(audit, h("strong", {}, "Conta SIM · realizado " + data.realized + " · flutuante " + data.floating +
        " · risco " + data.reserved_plan + " / 60 ticks"),
        data.intents.some(i => i.grid_id) && h("div", { class: "grid-receipt" },
          data.intents.filter(i => i.grid_id && i.grid_id === i.intent_id).map(root => {
            const group = data.intents.filter(i => i.grid_id === root.intent_id);
            const sum = k => group.reduce((a,i) => a+i[k], 0);
            return h("div", {}, h("strong", {}, grid.querySelector('option[value="' + root.plan.mode + '"]')?.textContent || "Grade"),
              " · abertas " + sum("open") + " · pendentes " + sum("pending"),
              sum("open") ? " · stop " + prices(root.protection.stop) + " · alvo " + prices(root.protection.target) : " · encerrada",
              h("div", {}, group.map(i => (i.open ? "● " : i.pending ? "○ " : "– ") +
                (i.open || i.pending || i.filled) + " × " + prices(i.entry_price ?? i.chart.level)).join("    /    ")));
          })),
        h("details", {}, h("summary", {}, "Recibos e negócios SIM"),
          h("p", {}, "Revisão " + data.digest.slice(0, 12) + " · líquido fechado " + (data.net ?? "—")),
          data.intents.filter(i => i.exit_preset).map(i => h("div", {}, "#" + i.order + " · Saída " +
            i.exit_preset.name + " · v" + i.exit_preset.version)),
          data.deals.slice().reverse().map(d => h("div", {}, "#" + d.ticket + " · " + (d.entry ? "Saída" : "Entrada") +
            " · " + d.volume + " a " + prices(d.price) + " · bruto " + d.profit + " · comissão " + d.commission)),
          data.events.slice().reverse().map(e => h("div", {}, e.seq + " · " + (e.trigger || e.action) + " · " + e.state))));
      audit.querySelector("details").open = expanded;
      if (changed || first) update();
      if (redraw) { renderOrders(); paint(data.intents); }
    }
    function block(message) {
      cycle++;
      previousRead = 0;
      cadence.textContent = "";
      frozen = true;
      next.disabled = true;
      actions.disabled = true;
      clearTimeout(timer);
      clearTimeout(expiry);
      clock.hidden = true;
      clear(status, message);
      unpaint();
    }
    function schedule() {
      clearTimeout(timer);
      if (valid() && live && !frozen && !busy) {
        const wait = document.hidden ? 1200 : Math.max(20, 100 - (performance.now() - lastSample));
        timer = setTimeout(() => sync("sync", true), wait);
      }
    }
    async function sync(op, automatic = false) {
      if (!valid()) return;
      if (busy || moving != null) { schedule(); return; }
      // Uma leitura por vez. A prévia do operador invalida qualquer resposta em trânsito.
      if (!automatic) setBusy(true);
      const reading = ++cycle;
      lastSample = performance.now();
      try {
        const data = await call(op, op === "next" ? { seq: snapshot.seq } : {});
        if (!valid() || reading !== cycle || moving != null) return;
        clear(warning);
        accept(data);
        if (live) {
          const now = performance.now();
          const interval = automatic && previousRead ? Math.round(now - previousRead) + " ms" : "medindo";
          previousRead = now;
          cadence.textContent = "Leitura · " + interval + " · idade do tick na leitura " +
            Math.round(Date.now() - data.quote.stamp) + " ms · amostragem";
        }
      } catch (error) {
        if (valid() && reading === cycle) {
          block(`Simulação suspensa · ${context.symbol} ${context.timeframe} · ${live ? "terminal" : "base local"}`);
          const d = error.data?.diagnostic;
          const inspect = h("a", { href: "#/dados?" + new URLSearchParams({
            symbol: context.symbol, tf: context.timeframe, abrir: "qualidade"
          }) }, "Inspecionar série");
          const stamp = sec => new Date(sec * 1000).toISOString().slice(0, 19).replace("T", " ");
          if (d?.code === "precision" && !live && d.symbol === context.symbol && d.timeframe === context.timeframe) {
            const label = { open: "Abertura", high: "Máxima", low: "Mínima", close: "Fechamento" }[d.field];
            clear(warning, h("div", { class: "notice bad precision-issue" },
              h("strong", {}, error.message),
              h("p", {}, `${label} · ${stamp(d.at)} · ${d.observed}`),
              "Não há precisão comum de 0 a 10 casas nos preços observados.",
              h("p", {}, d.last_compatible == null ? "Sem barra anterior confirmada no trecho." :
                `Última barra compatível em ${stamp(d.last_compatible)}. Horário da série.`),
              inspect, h("p", {}, "Confira a origem, as casas decimais e o passo do contrato. Após corrigir a fonte, use Reler mercado SIM.")));
          } else {
            clear(warning, errorBox(error), live ? h("a", { href: connectionPath }, "Conferir conexão e fuso") : inspect,
              h("p", { class: "hint" }, "Confira a fonte e use Reler mercado SIM antes de agir. O gráfico continua disponível."));
          }
        }
      } finally {
        if (!automatic) setBusy(false);
        if (reading === cycle || !automatic) schedule();
      }
    }
    for (const el of [kind, side, method, grid]) el.addEventListener("change", update);
    parts.oninput = update;
    for (const el of [method, parameter, parts, stopTicks, targetTicks, name]) {
      el.addEventListener("input", () => { preset.value = ""; });
    }
    wallet.onchange = () => {
      name.value = parts.value = "";
      method.value = "ponto_fixo";
      parameter.value = 1;
      stopTicks.value = 8;
      targetTicks.value = 12;
      list(); update(); renderOrders(); paint(snapshot.intents);
    };
    levels.append(field("Carteira", wallet), field("Modo SIM", mode), field("Lado", side), field("Ordem", kind),
      field("Unidades", volume), field("Entrada", level), field("Retorno", limit), field("Prazo", ttl));
    const exits = h("details", {}, h("summary", {}, "Pré-configurar saídas"),
      h("div", { class: "market-form" }, field("Método", method), h("label", {}, label, parameter),
        field("Stop · ticks", stopTicks), field("Alvo · ticks", targetTicks)),
      h("p", { class: "hint" }, "Zero desliga o nível. Parciais em % @ ticks do alvo, separadas por vírgula. Acrescente /ticks para stop individual. Até cinco saídas."),
      parts, name, button("Salvar saída", () => guarded(save)), preset);
    actions.append(levels, exits, h("details", {}, h("summary", {}, "Janela de entrada"),
      field("De", windowStart), field("Até", windowEnd), "Horários iguais permitem o dia todo no relógio da fonte."),
        h("details", {}, h("summary", {}, live ? "Grades · SIM ao vivo" : "Grades · pesquisa"),
          grid, field("Adições", adds), field("Espaçamento · ticks ou múltiplo ATR", spacing), field("Unidades por nível · inicial, adições", vector)),
      ...(live ? [cashView] : [bands]), info, start, study, orders);
    start.className = "primary";
    clear(body, h("p", { class: "hint" }, live ?
      "SIM ao vivo · REAL bloqueada. Bid e ask amostrados com a tela aberta. Saltos entre amostras podem ultrapassar o stop." :
      "SIM · fechamentos da base. Passo inferido dos preços, sem spread nem trajetória intrabar. O histórico não é mercado ao vivo."),
      h("div", { class: "toolbar" }, button("Reler mercado SIM", () => sync("sync")), !live && next, h("label", { class: "clock-toggle" }, toggle, "Tempo e % da vela")),
      audit, actions, h("p", { class: "hint" }, "1 unidade SIM · comissão de 1 tick por lado. Saldo em ticks, sem conversão monetária. Sem envio ao MT5."));
    box.addEventListener("click", pick, true);
    await sync("sync");
  }
  return { panel, reset() { selected = null; stop(); panel.open = false; panel.hidden = true; },
    bind(data) {
      selected = { source: data.source, symbol: data.symbol, timeframe: data.timeframe };
      panel.hidden = false;
    } };
}
