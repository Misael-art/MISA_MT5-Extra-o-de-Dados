// Ensaio F0. Nenhuma entrada deste painel vem do terminal ou usa a seleção global.
import * as ws from "../ws.js";
import { api, clear, errorBox, fmt, h, metric, table } from "../core.js";

const endpoint = "/api/simulation";
const timestamp = ms => new Date(ms).toISOString().slice(0, 23).replace("T", " ");
const actions = { reserve: "Reserva", accept: "Aceite", amend: "Alteração", cancel: "Cancelamento",
  reject: "Recusa", lose_ack: "Confirmação perdida", reconcile: "Recibo verificado",
  fill: "Execução", exit: "Saída", halt: "Bloqueio", resume: "Retomada" };
const col = (label, value) => ({ label, value });
const number = (value, min, max) => h("input", { type: "number", step: 1, min, max, value, required: true, style: "width:6em" });

function trace(data, ids) {
  return table([col("Seq.", e => e.seq), col("UTC", e => timestamp(e.time_msc)),
    col("Comando", e => actions[e.command.action]), col("Estado", e => e.state),
    col("Intenção", e => e.command.intent_id), col("Ordem", e => e.deal?.order ?? e.intent?.order),
    col("Negócio", e => e.deal?.ticket), col("Posição", e => e.intent?.filled ? e.intent.position_id : null),
    col("Volume", e => e.deal?.volume ?? e.command.volume), col("Preço", e => e.deal?.price),
    col("Bruto", e => e.deal?.profit), col("Comissão", e => e.deal?.commission)],
    data.events.filter(e => !ids || ids.includes(e.intent?.position_id)).reverse(),
    { empty: "Nenhum evento simulado.", maxHeight: "340px" });
}

function report(data) {
  const summary = data.performance.summary;
  return [
    h("div", { class: "grid two" },
      metric("Saldo simulado", fmt.num(data.balance), `Capital inicial ${fmt.num(data.capital)} · inclui parciais e comissões`),
      metric("Líquido fechado", fmt.num(summary.net), `${summary.n} operações · bruto ${fmt.num(summary.gross)} · custos ${fmt.num(summary.costs)}`)),
    h("h3", {}, "Calendário simulado · dia da saída em UTC"),
    data.calendar.days.length ? data.calendar.days.map(day => {
      const ids = data.performance.operations.filter(o => o.status === "fechada" &&
        new Date(o.exit_time * 1000).toISOString().startsWith(day.date)).map(o => o.position_id);
      const rows = h("div");
      const detail = h("details", {}, h("summary", {},
        `${day.date} · ${day.n} operações · líquido ${fmt.num(day.net)} · ver negócios e decisões`), rows);
      detail.ontoggle = () => { if (detail.open) clear(rows, trace(data, ids)); };
      return detail;
    }) : h("p", {}, "Nenhuma posição simulada encerrada."),
    h("h3", {}, "Diário da simulação"), trace(data),
  ];
}

export function simulationPanel(root, interactive = false) {
  let busy = false;
  let connected = false;
  let disposed = false;
  let revision = -1;
  let generation = 0;
  let pending = false;
  const content = h("div");
  const status = h("p", { role: "status" });
  const reload = h("button", { onclick: () => load() }, "Reler diário");
  clear(root, h("div", { class: "toolbar" }, h("strong", {}, "SIMULAÇÃO · conta 11 · servidor QA · carteira 1 · SIM"), reload),
    h("p", { class: "hint" }, "Cenário sintético local, sem conexão com a conta da barra superior. Valores em unidades fictícias. Todo o histórico em UTC."),
    status, content);

  async function load(command) {
    if (disposed || !connected) return;
    if (busy) {
      if (!command) pending = true;
      return;
    }
    const current = generation;
    busy = true;
    reload.disabled = true;
    content.inert = true;
    clear(status, "Consultando diário…");
    try {
      const data = await api(endpoint, command ? { method: "POST", body: command } : {});
      if (disposed || current !== generation) return;
      revision = data.seq;
      draw(data);
      clear(status, `Revisão ${data.seq} · ${data.events.at(-1)?.state ?? "sem intenções"}`);
    } catch (error) {
      if (disposed || current !== generation) return;
      clear(content);
      clear(status, errorBox(error), "Releia o diário para verificar o resultado. Nenhuma ação será repetida automaticamente.");
    } finally {
      busy = false;
      reload.disabled = !connected;
      content.inert = !connected;
      if (pending && connected && !disposed) {
        pending = false;
        load();
      }
    }
  }

  function draw(data) {
    if (!interactive) {
      clear(content, h("a", { href: "#/operar" }, "Voltar a Operar"), report(data));
      return;
    }
    const uncertain = data.intents.some(i => i.state === "INCERTA");
    const locked = data.halted || uncertain;
    function act(action, intent, params = {}) {
      if (busy || !connected || data.seq !== revision) return;
      load({ scope: data.scope, expected_seq: data.seq, request_id: crypto.randomUUID(),
        action, ...(intent ? { intent_id: intent } : {}), ...params });
    }
    const side = h("select", {}, h("option", { value: "compra" }, "Compra"), h("option", { value: "venda" }, "Venda"));
    const quantity = number(1, 1, 5);
    const enter = h("form", { class: "toolbar", onsubmit: event => {
      event.preventDefault();
      act("reserve", crypto.randomUUID(), { side: side.value, volume: quantity.valueAsNumber });
    } }, h("label", {}, "Lado ", side), h("label", {}, "Volume ", quantity),
      h("button", { type: "submit", class: "primary", disabled: locked }, "Reservar na simulação"));
    const active = data.intents.filter(i => i.pending || i.open).reverse().map(i => {
      const qty = number(i.pending || i.open, 1, 5);
      const price = number(data.entry, data.min_price, data.max_price);
      const button = (action, label, disabled = false) => h("button", { type: "button", disabled, onclick: () => {
        const params = {};
        if (["fill", "lose_ack", "amend", "exit"].includes(action)) {
          if (!qty.reportValidity()) return;
          params.volume = qty.valueAsNumber;
        }
        if (action === "exit") {
          if (!price.reportValidity()) return;
          params.price = price.valueAsNumber;
        }
        act(action, i.intent_id, params);
      } }, label);
      const controls = [];
      if (i.state === "INCERTA") controls.push(button("reconcile", "Conferir recibo"));
      else if (!uncertain && i.pending) {
        if (i.state === "GRAVADA") controls.push(h("span", {}, `Aceite até ${timestamp(i.expires_at)} UTC`),
          button("accept", "Simular aceite", locked), button("reject", "Simular recusa"));
        else controls.push(h("label", {}, "Quantidade ", qty),
          i.state === "ACEITA" && button("amend", "Alterar volume", locked),
          button("fill", "Simular execução", locked), button("lose_ack", "Simular perda de confirmação", locked));
        controls.push(button("cancel", "Cancelar saldo pendente"));
      } else if (!uncertain && i.open) controls.push(h("label", {}, "Quantidade ", qty),
        h("label", {}, "Preço de saída ", price), button("exit", "Simular saída"));
      return h("section", {}, h("h3", {}, `${i.side} · ${i.state} · pendente ${i.pending} · posição aberta ${i.open}`),
        h("p", { class: "hint" }, `Intenção ${i.intent_id} · ordem ${i.order ?? "aguardando"}`),
        h("div", { class: "toolbar" }, controls));
    });
    clear(content, h("p", {}, `Entrada a ${data.entry} · tick e passo 1 · saída de ${data.min_price} a ${data.max_price} · comissão ${data.commission} por unidade a cada lado · reserva ${data.unit_risk} por unidade. Aceite em até 5 s. Sem proteção automática.`),
      h("p", {}, `Limite de risco ${data.risk_limit} · reservado ${data.reserved} · exposição ${data.exposure}`),
      uncertain && h("p", { class: "notice", role: "alert" }, "Execução incerta. As reservas continuam retidas até a conferência do recibo."),
      data.halted && h("p", { class: "notice" }, "Entradas bloqueadas. Pendências e posições exigem tratamento separado."),
      h("div", { class: "toolbar" }, enter, h("button", { disabled: data.halted && uncertain,
        onclick: () => act(data.halted ? "resume" : "halt") }, data.halted ? "Liberar entradas simuladas" : "Bloquear entradas simuladas")),
      active, h("p", {}, h("a", { href: "#/performance", onclick: () => sessionStorage.setItem("mt5p.performanceTab", "simulacao") }, "Abrir simulação em Performance")), report(data));
  }
  function suspend(message) {
    generation++;
    connected = false;
    reload.disabled = true;
    content.inert = true;
    clear(status, message);
  }
  let failed = false;
  const offStatus = ws.onStatus(state => {
    if (!state.connected) {
      failed = false;
      if (connected || revision < 0) suspend("Diário desconectado. Ações bloqueadas até a releitura.");
    } else if (!connected && !failed) {
      connected = true;
      load();
    }
  });
  const offEvents = ws.subscribe("intents:simulacao", message => {
    if (message.type === "error" || message.type === "unavailable") {
      failed = true;
      suspend("Diário indisponível. Reabra o painel para verificar a conexão.");
    } else if (message.gap || message.type === "gap" || message.seq > revision) {
      load();
    }
  });
  return () => { disposed = true; offEvents(); offStatus(); };
}

export function simulationDetails(interactive = false) {
  const panel = h("div");
  const details = h("details", { class: "card section" },
    h("summary", {}, interactive ? "Boleta de simulação · ambiente isolado" : "Calendário da simulação · ambiente isolado"), panel);
  let cleanup;
  details.ontoggle = () => {
    cleanup?.();
    cleanup = details.open ? simulationPanel(panel, interactive) : null;
  };
  return { element: details, dispose() { details.ontoggle = null; cleanup?.(); } };
}
