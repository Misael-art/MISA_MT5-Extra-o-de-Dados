import { api, clear, confirmDialog, errorBox, fmt, h, toast } from "../core.js";

const ns = "http://www.w3.org/2000/svg";
const svg = (tag, attrs) => {
  const node = document.createElementNS(ns, tag);
  for (const key in attrs) node.setAttribute(key, attrs[key]);
  return node;
};

export function chartTrading(data, wallet, own, act, state, locked) {
  const body = h("div");
  const panel = h("details", { class: "sim-desk", open: state.open },
    h("summary", {}, "Negociar no gráfico SIM"), body);
  async function render() {
    if (!panel.open || body.childElementCount) return;
    clear(body, h("p", {}, "Lendo métodos de SIM…"));
    try {
      state.catalog ??= await api("/api/simulation/levels?chart=true");
      if (panel.isConnected) draw(body, data, wallet, own, act, state, locked);
    } catch (error) {
      clear(body, errorBox(error), h("button", { onclick: () => { clear(body); render(); } }, "Recarregar métodos"));
    }
  }
  panel.ontoggle = () => {
    if (!panel.isConnected) return;
    state.open = panel.open;
    render();
  };
  if (state.open) queueMicrotask(render);
  return panel;
}

function draw(body, data, wallet, own, act, state, locked) {
  const catalog = state.catalog;
  const mark = data.mark ?? data.entry;
  const min = data.min_price, max = data.max_price;
  const scope = `SIM · conta 11 QA · carteira ${wallet} · revisão ${data.seq}`;
  const rows = own.filter(i => i.chart && (i.pending || i.open));
  const draft = state[wallet] ??= { side: "compra", kind: "market", mode: "hedging", validity: "gtc",
    volume: 1, method: "ponto_fixo", parameter: 1, stop: "", target: "", level: mark, limit_price: mark };
  const select = (label, key, choices) => h("select", { "aria-label": label },
    Object.entries(choices).map(([value, text]) => h("option", { value, selected: draft[key] === value }, text)));
  const number = (label, value, lo = min, hi = max) => h("input", {
    type: "number", "aria-label": label, min: lo, max: hi, step: 1, value });
  const activeMode = data.intents.find(i => i.pending || i.open);
  if (activeMode) draft.mode = activeMode.chart?.account_mode ?? "hedging";
  const mode = select("Modo de conta SIM", "mode", catalog.modes);
  mode.disabled = !!activeMode;
  const side = select("Lado do gráfico", "side", { compra: "Compra", venda: "Venda" });
  const kind = select("Ordem do gráfico", "kind", catalog.kinds);
  const validity = select("Validade da ordem SIM", "validity", catalog.validity);
  const method = select("Gestão no gráfico", "method",
    Object.fromEntries(Object.entries(catalog.policies).map(([key, [label]]) => [key, label])));
  const level = number("Entrada no gráfico", draft.level);
  const limit = number("Retorno Stop Limit", draft.limit_price);
  const volume = number("Volume no gráfico", draft.volume, 1, 5);
  const stop = number("Stop no gráfico", draft.stop);
  const target = number("Alvo no gráfico", draft.target);
  const parameter = number("Parâmetro de gestão", draft.parameter, 1, 60);
  const partials = h("input", { type: "checkbox", checked: draft.partials, "aria-label": "Planejar parciais" });
  const individual = h("input", { type: "checkbox", checked: draft.individual, "aria-label": "Stop por saída" });
  const legs = h("div", { class: "sim-entry-legs" });
  const parts = draft.parts ??= [{ percent: 50, price: "", stop: "" }, { percent: 50, price: "", stop: "" }];
  function drawLegs() {
    const rows = parts.map((part, index) => {
      const n = index + 1;
      const pct = number("Percentual da saída " + n, part.percent, 1, 100);
      const price = number("Preço da saída " + n, part.price);
      const sl = number("Stop da saída " + n, part.stop);
      for (const input of [pct, price, sl]) input.required = true;
      const update = () => Object.assign(part, { percent: pct.value, price: price.value,
        stop: sl.value });
      return h("div", { class: "toolbar", oninput: update, onchange: update },
        h("label", {}, n + " · % ", pct), h("label", {}, "Alvo ", price),
        individual.checked && h("label", {}, "Stop ", sl));
    });
    clear(legs, h("label", {}, individual, " Stop por saída"), rows,
      h("button", { type: "button", disabled: parts.length === 5, onclick: () => {
        parts.push({ percent: "", price: "", stop: "" }); drawLegs();
      } }, "Adicionar saída"),
      h("button", { type: "button", disabled: parts.length === 1, onclick: () => {
        parts.pop(); drawLegs();
      } }, "Remover última"));
  }
  individual.addEventListener("change", () => { drawLegs(); refresh(); });
  drawLegs();
  const start = h("input", { type: "time", required: true, "aria-label": "Início da janela UTC", value: draft.start || "00:00" });
  const end = h("input", { type: "time", required: true, "aria-label": "Fim da janela UTC", value: draft.end || "00:00" });
  const quote = number("Nova cotação no gráfico", mark);
  const hint = h("p", { role: "status", class: "hint" });
  const preview = h("div", { class: "chart-risk", role: "status" });
  const submit = h("button", { class: "primary", type: "submit" }, "Conferir ordem SIM");
  const adjust = h("div", { class: "toolbar" });
  const y = price => (max - price + 1) / (max - min + 2) * 100;
  const plot = h("div", { class: "order-plot", role: "group", "aria-label": "Níveis interativos de SIM" });
  const series = svg("svg", { viewBox: "0 0 1000 100", preserveAspectRatio: "none", "aria-hidden": "true" });
  const ticks = [data.entry, ...data.events.filter(e => e.deal || e.state === "COTACAO")
    .map(e => (e.deal ?? e.command).price)].slice(-100);
  for (let p = max; p >= min; p--) {
    const top = y(p);
    series.append(svg("line", { x1: 0, y1: top, x2: 1000, y2: top, stroke: "var(--grid)", "stroke-width": .2 }));
    if (p % 2 === 0) plot.append(h("span", { class: "plot-tick", style: "top:" + top + "%" }, String(p)));
  }
  const points = ticks.map((p, index) => [32 + 690 * index / Math.max(1, ticks.length - 1), y(p)]);
  series.append(svg("polyline", { points: points.join(" "), fill: "none", stroke: "var(--series0)",
    "vector-effect": "non-scaling-stroke", "stroke-width": 2 }));
  for (const [cx, cy] of points) series.append(svg("ellipse", { cx, cy, rx: 3, ry: .7, fill: "var(--series0)" }));
  plot.append(series);
  const ghost = h("div", { class: "level-guide", hidden: true });
  const draftLine = h("div", { class: "level-guide preview", hidden: true });
  plot.append(ghost, draftLine);
  const valueAt = e => {
    const rect = plot.getBoundingClientRect();
    return Math.max(min, Math.min(max, Math.round(max + 1 - (e.clientY - rect.top) * (max - min + 2) / rect.height)));
  };
  const guide = (node, price, text) => {
    node.hidden = false;
    node.style.top = y(price) + "%";
    node.textContent = text + " " + price;
  };
  async function confirm(message, action, uid, values) {
    const stale = () => !body.isConnected || !!body.closest("[inert]");
    const changed = () => toast("A revisão mudou. Confira o gráfico e confirme novamente.", "warning");
    if (action.startsWith("chart.")) {
      if (state.previewing) return;
      state.previewing = true;
      try {
        const review = await api("/api/simulation/chart/preview", { method: "POST",
          body: { action, scope: "sim-v1/isolada/QA/11/carteira-" + wallet + "/SIM",
            expected_seq: data.seq, request_id: crypto.randomUUID(), intent_id: uid, ...values } });
        if (stale()) return changed();
        message += action === "chart.close"
          ? ` Comissão de saída ${fmt.num(review.commission)} · líquido do volume ${fmt.signed(review.net)}.`
          : ` Referência ${review.price} · stop ${review.stop ?? "—"} (líquido ${fmt.signed(review.net.stop)}) · alvo ${review.target ?? "—"} (líquido ${fmt.signed(review.net.target)}). Risco reservado para a ordem ${fmt.num(review.risk)} · custos de ida e volta ${fmt.num(review.costs)} · saldo de risco disponível ${fmt.num(review.available)}. Estimativa sem saltos de preço.`;
        if (review.manifest) {
          message += ` Plano ${review.manifest} · distância do stop ${review.stop_distance ?? "—"} · ` +
            (review.risk_pct == null ? "carteira sem capital definido." : `${fmt.num(review.risk_pct)}% da carteira.`);
          for (const leg of review.legs) message += ` Saída ${leg.number} · volume ${leg.volume} · stop ${leg.stop ?? review.stop} · alvo ${leg.price}.`;
        }
        clear(hint);
      } catch (error) {
        if (!stale()) clear(hint, errorBox(error));
        return;
      } finally { state.previewing = false; }
    }
    if (!await confirmDialog(scope + ". " + message + " Apenas no diário fictício.")) return;
    if (stale()) return changed();
    if (action === "chart.place") state.selected = uid;
    act(action, uid, values);
  }
  const fields = { level: "Entrada", limit_price: "Limite", stop: "Stop", target: "Alvo" };
  function move(item, field, price) {
    if (field === "position") {
      const direction = (price - mark) * (item.side === "compra" ? 1 : -1);
      if (direction === 0) { clear(hint, "Escolha um preço diferente da cotação."); return; }
      field = direction > 0 ? "target" : "stop";
    }
    const prior = item.protection?.[field] ?? item.chart[field];
    if (price === prior) return;
    confirm(`Ordem ${item.order} · ${item.side} · ${fields[field]} ${prior ?? "ausente"} → ${price}. Intenção ${item.intent_id}.`,
      "chart.move", item.intent_id, { field, price });
  }
  function line(text, price, tone, item, field) {
    const label = text + " · " + price;
    const control = item && field ? h("button", { type: "button", "aria-label": label, disabled: !data.reconciled ||
        (item.pending > 0 && locked) }, label) : h("span", {}, label);
    const row = h("div", { class: "order-level " + tone, style: "top:" + y(price) + "%" }, control);
    plot.append(row);
    if (!field || !item) return;
    function edit() {
      const input = number("Novo preço do nível", price);
      clear(adjust, h("label", {}, label + " → ", input), h("button", { onclick: () => {
        if (input.reportValidity() && input.value !== "") move(item, field, input.valueAsNumber);
      } }, "Conferir alteração"));
      input.onkeydown = e => { if (e.key === "Escape") { clear(adjust); control.focus(); } };
      input.focus();
    }
    let drag;
    control.onpointerdown = e => {
      if (e.button !== 0 || drag != null) return;
      drag = e.pointerId;
      control.setPointerCapture(drag);
      guide(ghost, price, "Prévia");
    };
    control.onpointermove = e => {
      if (e.pointerId === drag) guide(ghost, valueAt(e), "Prévia");
    };
    control.onpointerup = e => {
      if (drag !== e.pointerId) return;
      const next = valueAt(e);
      drag = null;
      ghost.hidden = true;
      if (price !== next) move(item, field, next);
      else edit();
    };
    control.onlostpointercapture = () => { drag = null; ghost.hidden = true; };
    control.onkeydown = e => {
      if (e.key !== "Enter" && e.key !== " ") return;
      e.preventDefault();
      if (!e.repeat) edit();
    };
    control.onclick = e => { if (!e.detail) edit(); };
  }
  line("SIM", mark, "current");
  const focus = rows.find(i => i.intent_id === state.selected) ?? rows.at(-1);
  const choose = h("select", { "aria-label": "Ordem selecionada no gráfico", onchange: () => {
    state.selected = choose.value;
    draw(body, data, wallet, own, act, state, locked);
  } }, rows.map(i => h("option", { value: i.intent_id, selected: i === focus },
    `#${i.order} · ${i.side} · ${catalog.kinds[i.chart.kind]} · ${i.open ? "posição" : "pendente"}`)));
  const controls = h("div", { class: "toolbar" });
  if (focus) {
    const i = focus, c = i.chart, plan = i.protection;
    const fixed = !!plan?.legs;
    if (i.open) line("Posição " + i.open, i.entry_price, "position", i, fixed ? null : "position");
    else {
      if (c.kind !== "market_next_open") line(i.triggered ? "Disparada" : "Pendente", c.level,
        "pending", i, i.triggered ? null : "level");
      if (c.kind === "stop_limit") line("Limite", c.limit_price, "limit", i, "limit_price");
    }
    if (plan?.stop != null) line("Stop", plan.stop, "loss", i, fixed ? null : "stop");
    if (fixed) {
      for (const leg of plan.legs.filter(l => l.remaining)) {
        line("Alvo " + leg.number, leg.price, "profit");
        if (leg.stop != null) line("Stop " + leg.number, leg.stop, "loss");
      }
    } else if (plan?.target != null) line("Alvo", plan.target, "profit", i, c.method === "alvo_r" ? null : "target");
    controls.append(choose, h("span", {}, `${catalog.modes[c.account_mode]} · ${i.state} · ${catalog.policies[c.method][0]}`));
    if (i.pending) {
      const volumeEdit = number("Novo volume da pendente", i.pending, 1, 5);
      const resize = h("button", { disabled: true, onclick: () => {
        if (volumeEdit.value && volumeEdit.reportValidity()) {
          confirm(`Ordem ${i.order} · ${i.side} · volume ${i.pending} → ${volumeEdit.value}. Prazo e disparo preservados.`,
            "chart.resize", i.intent_id, { volume: volumeEdit.valueAsNumber });
        }
      } }, "Conferir volume");
      volumeEdit.oninput = volumeEdit.onchange = () => {
        resize.disabled = locked || !volumeEdit.value || volumeEdit.valueAsNumber === i.pending;
      };
      controls.append(h("label", {}, "Volume pendente ", volumeEdit), resize);
    }
    if (i.pending) controls.append(h("button", { disabled: !data.reconciled, onclick: () =>
      confirm(`Cancelar ordem ${i.order} · volume ${i.pending} · intenção ${i.intent_id}.`, "cancel", i.intent_id, {}) },
    "Cancelar ordem SIM"));
    if (i.open) {
      const qty = number("Volume a encerrar no gráfico", i.open, 1, i.open);
      controls.append(qty, h("button", { disabled: !data.reconciled, onclick: () => {
        if (qty.value && qty.reportValidity()) confirm(`Encerrar ${qty.value} de ${i.open} a ${mark} · posição ${i.position_id}.`,
          "chart.close", i.intent_id, { volume: qty.valueAsNumber });
      } }, "Encerrar no gráfico"));
    }
  }
  function refresh() {
    const market = ["market", "market_next_open"].includes(kind.value);
    level.disabled = market;
    if (market) level.value = mark;
    limit.parentElement.hidden = kind.value !== "stop_limit";
    limit.disabled = limit.parentElement.hidden;
    const param = catalog.policies[method.value][1];
    parameter.parentElement.hidden = !param;
    parameter.disabled = !param;
    parameter.parentElement.firstChild.textContent = param + " ";
    partials.disabled = method.value !== "ponto_fixo";
    const useLegs = partials.checked && !partials.disabled;
    legs.hidden = !useLegs;
    for (const input of legs.querySelectorAll("input")) input.disabled = !useLegs;
    draft.partials = partials.checked;
    draft.individual = individual.checked;
    stop.disabled = method.value === "signal_guard" || (useLegs && individual.checked);
    target.disabled = method.value === "alvo_r" || useLegs;
    validity.disabled = kind.value === "market";
    Object.assign(draft, { start: start.value, end: end.value, side: side.value, kind: kind.value, mode: mode.value, validity: validity.value,
      volume: volume.value, method: method.value, parameter: parameter.value, level: level.value, stop: stop.value,
      target: target.value, limit_price: limit.value });
    const sign = side.value === "compra" ? 1 : -1;
    const available = data.portfolios?.find(p => p.wallet === wallet)?.available ?? data.remaining;
    const missing = (!limit.disabled && !limit.value) || !level.value || !volume.value || (!parameter.disabled && !parameter.value);
    const invalid = !market && (level.valueAsNumber - mark) * sign * (kind.value === "limit" ? -1 : 1) <= 0;
    const unified = mode.value !== "hedging" && activeMode;
    const conflict = unified && (activeMode.scope !== "sim-v1/isolada/QA/11/carteira-" + wallet + "/SIM"
      || activeMode.side !== side.value);
    const reason = locked ? "Entradas suspensas." : conflict ? "Posse única. Confira a carteira e a direção da posição ou pendente." : missing ? "Preencha preço e volume."
      : invalid ? "Preço do lado incorreto da cotação." : "";
    submit.disabled = !!reason;
    clear(preview, reason || `Disponível ${fmt.num(available)}. Confira a prévia antes de confirmar.`);
    draftLine.hidden = true;
    if (!market && level.value && level.validity.valid) guide(draftLine, level.valueAsNumber, "Rascunho");
  }
  const form = h("form", { class: "order-ticket", oninput: refresh, onchange: refresh, onsubmit: e => {
    e.preventDefault();
    refresh();
    if (submit.disabled) return;
    const value = control => control.disabled || control.value === "" ? null : control.valueAsNumber;
    const params = { kind: kind.value, account_mode: mode.value, side: side.value, volume: volume.valueAsNumber,
      validity: validity.disabled ? "gtc" : validity.value, level: level.valueAsNumber, limit_price: value(limit),
      stop: value(stop), target: value(target), method: method.value, parameter: value(parameter) ?? 1 };
    if (!legs.hidden) params.targets = parts.map(p => ({ price: Number(p.price), percent: Number(p.percent),
      ...(individual.checked ? { stop: Number(p.stop) } : {}) }));
    if (start.value !== end.value) {
      params.calendar = { ranges: [[start.valueAsNumber / 60000, end.valueAsNumber / 60000]],
        weekdays: [0, 1, 2, 3, 4, 5, 6], month_days: Array.from({ length: 31 }, (_, i) => i + 1) };
    }
    const uid = crypto.randomUUID();
    confirm(`${catalog.modes[params.account_mode]} · ${params.side} ${params.volume} · ${catalog.kinds[params.kind]} ${params.level}` +
      (params.limit_price == null ? "" : ` · limite ${params.limit_price}`) +
      ` · ${catalog.validity[params.validity]} · janela UTC ${start.value}–${end.value} · ${catalog.policies[params.method][0]} ${parameter.disabled ? "" : params.parameter}.`,
      "chart.place", uid, params);
  } }, h("strong", {}, "Nova ordem · SIM"), mode, h("div", { class: "toolbar" }, side, kind),
    h("label", {}, "Volume ", volume), h("label", {}, "Entrada ", level), h("label", {}, "Limite ", limit),
    validity, h("label", {}, "Stop ", stop), h("label", {}, "Alvo ", target), method, h("label", {}, "Valor ", parameter),
    h("label", {}, partials, " Planejar parciais com preços fixos"), legs,
    h("details", {}, h("summary", {}, "Janela de entrada UTC"), h("label", {}, "De ", start),
      h("label", {}, "Até ", end), h("p", {}, "Horários iguais permitem o dia inteiro. Fora da janela a pendente aguarda. As saídas seguem ativas.")),
    preview, submit);
  function propose(p, direction) {
    if (locked) return;
    side.value = direction;
    if (p === mark) {
      kind.value = "market";
      refresh();
      clear(hint, `Rascunho · ${direction} Mercado a ${p}. Confira a ordem para confirmar.`);
      return;
    }
    const beyond = (p - mark) * (side.value === "compra" ? 1 : -1) > 0;
    kind.value = beyond ? (kind.value === "stop_limit" ? "stop_limit" : "stop") : "limit";
    level.value = p;
    refresh();
    clear(hint, `Rascunho · ${side.value} ${catalog.kinds[kind.value]} a ${p}. Confira a ordem para confirmar.`);
  }
  plot.onclick = e => {
    if (!e.shiftKey || e.target.closest("button") || locked) return;
    const price = valueAt(e);
    if (price === mark) { clear(hint, "Escolha um tick acima ou abaixo da cotação."); return; }
    propose(price, side.value);
  };
  const ladder = h("details", { open: state.ladder, ontoggle: e => {
    if (e.target.isConnected) state.ladder = e.target.open;
  } }, h("summary", {}, "Escada de preços SIM"),
    h("p", { class: "hint" }, "Sem livro de ofertas. Cada lado prepara um rascunho. Na cotação atual, a proposta é a mercado."));
  const levels = h("div", { class: "sim-price-ladder" });
  for (let p = max; p >= min; p--) {
    const button = (direction, label) => h("button", { type: "button", disabled: locked,
      "aria-label": label + " no nível " + p, onclick: () => {
        propose(p, direction);
        if (submit.disabled) side.focus();
        else submit.focus();
      } }, label);
    const orders = rows.filter(i => (i.open ? i.entry_price : i.triggered ? i.chart.limit_price : i.chart.level) === p);
    levels.append(h("div", { class: "sim-ladder-row" + (p === mark ? " at-mark" : "") },
      button("compra", "Comprar"), h("strong", {}, String(p)), button("venda", "Vender"),
      h("div", {}, orders.map(i => h("button", { type: "button", onclick: () => {
        choose.value = i.intent_id;
        choose.dispatchEvent(new Event("change"));
        body.querySelector(".order-plot")?.scrollIntoView({ block: "center" });
      } }, `#${i.order} · ${i.side} · ${i.open ? "posição" : "pendente"} ${i.open || i.pending}`)))));
  }
  ladder.append(levels);
  const quoteBar = h("form", { class: "toolbar", onsubmit: e => {
    e.preventDefault();
    if (quote.value && data.reconciled) act("chart.quote", null, { price: quote.valueAsNumber });
  } }, h("label", {}, "Cotação sintética ", quote),
    h("button", { disabled: !data.reconciled, type: "submit" }, "Avançar um tick SIM"));
  const net = data.net_position;
  clear(body, net && h("p", {}, `${catalog.modes[net.account_mode]} · posição da conta · ${net.side} ${net.volume} · preço médio ${fmt.num(net.average)} · pernas ${net.positions.join(", ")}`),
    h("div", { class: "order-layout" }, h("div", {},
    h("div", { class: "toolbar" }, h("strong", {}, `SIM · ${mark} · carteira ${wallet}`), quoteBar),
    h("div", { class: "hint" }, "Cada tick pode executar entradas e saídas nas duas carteiras SIM. Shift + clique prepara uma pendente. Arraste a posição para definir stop ou alvo. Clique no nível para editar pelo teclado."),
    plot, controls, adjust, hint, ladder), form),
    h("details", {}, h("summary", {}, "Regras do ensaio e métodos do Pilar"),
      h("p", {}, "Últimos 100 eventos de preço. Cada cotação manual forma uma barra de um tick. Preço único, sem spread. A próxima abertura é a próxima cotação. Ordens vencem na primeira cotação a partir do prazo. Um salto executa ao preço observado. A stop-limit aguarda o retorno após o disparo."),
      h("p", {}, "Netting e exchange simulam pernas da mesma carteira e direção. Encerre antes de inverter. Stop e alvo de uma posição formam um par OCO. Sinal oposto é a variação contrária entre duas barras de SIM. Fim da sessão às 00h UTC."),
      h("p", {}, "Laboratório · somente pesquisa neste ensaio · " + Object.values(catalog.research).join(" · "))));
  refresh();
}
