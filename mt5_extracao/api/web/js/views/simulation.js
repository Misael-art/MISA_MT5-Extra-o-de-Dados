// Ensaio F0. Nenhuma entrada deste painel vem do terminal ou usa a seleção global.
import { chartTrading } from "./chart_trading.js";
import { planChart } from "./plan_chart.js";
import { simulationPrice } from "./simulation_price.js";
import { equityChart } from "../result_charts.js";
import * as ws from "../ws.js";
import { api, card, clear, confirmDialog, errorBox, fmt, h, metric, table } from "../core.js";

const endpoint = "/api/simulation";
const pendingKey = "mt5p.sim.pending.v1";
const walletScope = id => "sim-v1/isolada/QA/11/carteira-" + id + "/SIM";
const walletId = item => item.scope === walletScope(2) ? 2 : 1;

const eventScope = e => ["chart.quote", "robot.restart", "robot.pause_batch", "halt", "resume", "mark", "block_delivery"].includes(e.command.action) ? "Conta" : "Carteira " + walletId(e.command);
const stateLabel = {
  PENDENTE_SIM: "Pendente no gráfico", LIMITE_ATIVO: "Stop disparado · aguardando limite", ALTERADA_SIM: "Nível alterado",
  RECONCILIANDO: "Posse em conferência", REINICIO_SIMULADO: "Reinício simulado · confira a posse de cada Expert",
  PAUSAS_SOLICITADAS: "Pausas solicitadas · confira os recibos individuais",
  AVALIADA: "Roteiro avaliado sem reserva",
  PRESET_SALVO: "Preset de saídas salvo",
  CARTEIRA_CRIADA: "Carteira criada", CARTEIRA_ARQUIVADA: "Carteira arquivada",
  GESTAO_ATIVA: "Gestão de stop ativa", STOP_AJUSTADO: "Stop ajustado",
  REGRAS_DEFINIDAS: "Regras atualizadas",
  LIMITE_DEFINIDO: "Limite atualizado",
  PENDENCIAS_CANCELADAS: "Pendências canceladas", POSICOES_ENCERRADAS: "Posições encerradas",
  BLOQUEADA: "Entradas bloqueadas", LIBERADA: "Entradas liberadas", COTACAO: "Cotação atualizada",
  ACEITA: "Intenção aceita", GRAVADA: "Intenção gravada", RECUSADA: "Intenção recusada",
  CANCELADA: "Saldo cancelado", EXPIRADA: "Prazo de aceite encerrado", INCERTA: "Execução incerta",
  EXECUTADA: "Entrada executada", PARCIAL: "Entrada parcial", PROTEGIDA: "Proteção registrada",
  ENCERRADA: "Posição encerrada", SAIDA_PARCIAL: "Saída parcial",
};

function profileLabel(p) {
  const { name, code, color, magic, capital } = p.profile;
  return h("div", {},
    h("span", { "aria-hidden": "true", style: `display:inline-block;width:.8em;height:.8em;border:1px solid currentColor;background-color:${color}` }), " ",
    h("strong", {}, `Carteira ${p.wallet} · ${code} · ${name} · magic ${magic}`),
    p.archived && h("span", {}, ` · ${code} · arquivada`),
    h("p", { class: "hint" }, capital == null ? "Capital inicial não informado. Resultados em moeda."
      : `Capital inicial ${fmt.num(capital)} · ` + (p.return_pct == null
        ? "Retorno suspenso até conciliar." : `Retorno realizado ${fmt.signed(p.return_pct)}%`)));
}

function walletSetup(data, allocation, wallet, own, act, uncertain) {
  if (allocation.profile) {
    if (allocation.archived) return profileLabel(allocation);
    const committed = Boolean(allocation.exposure || allocation.reserved);
    const running = data.deployments?.some(r => walletId(r) === wallet && r.state !== "PARADO");
    const archive = h("button", { disabled: committed || uncertain || Boolean(running), onclick: async () => {
      const note = `SIMULAÇÃO · QA · conta 11 · revisão ${data.seq}. Arquivar carteira ${wallet} · ${allocation.profile.name}. ` +
        `O histórico e o magic ${allocation.profile.magic} serão mantidos. Esta carteira não poderá receber novas entradas.`;
      if (await confirmDialog(note) && archive.isConnected) act("wallet_archive", null);
    } }, "Arquivar carteira simulada");
    return h("section", {}, profileLabel(allocation), archive,
      running && h("p", { class: "hint" }, "Confirme a parada dos Experts antes de arquivar."),
      committed && h("p", { class: "hint" }, "Para arquivar, encerre a posição e cancele as pendências desta carteira."));
  }
  if (own.length) {
    const origins = new Set(own.map(i => i.deployment_id ? "Expert " + i.magic : "manual " + (i.magic ?? 0)));
    return h("p", { class: "hint" }, "Origens registradas por magic · " + [...origins].join(" · ") +
      ". O histórico mantém a identidade original.");
  }
  const name = h("input", { required: true, maxlength: 48, "aria-label": "Nome da carteira" });
  const code = h("input", { required: true, pattern: "[A-Z][A-Z0-9]{0,7}", maxlength: 8,
    "aria-label": "Sigla da carteira", style: "width:8em" });
  const color = h("input", { type: "color", value: wallet === 1 ? "#3388cc" : "#228866", "aria-label": "Cor da carteira" });
  const used = new Set((data.portfolios || []).map(p => p.profile?.magic));
  for (const r of data.deployments ?? []) used.add(r.magic);
  let suggestion = 70 + wallet;
  while (used.has(suggestion)) suggestion++;
  const magic = number(suggestion, 1, 2147483647);
  magic.setAttribute("aria-label", "Magic da carteira");
  const capital = number("", 1, data.capital);
  capital.setAttribute("aria-label", "Capital inicial da carteira");
  capital.required = false;
  const form = h("form", { onsubmit: async event => {
    event.preventDefault();
    const values = { name: name.value.trim(), code: code.value, color: color.value, magic: magic.valueAsNumber,
      capital: capital.value === "" ? null : capital.valueAsNumber };
    const message = `SIMULAÇÃO · instância isolada · QA · conta 11 · carteira ${wallet} · revisão ${data.seq}. ` +
      `${values.code} · ${values.name} · magic ${values.magic} · capital inicial ${values.capital ?? "não informado"}. ` +
      "A identidade será preservada inclusive após arquivar. O capital informado não altera o saldo da conta.";
    if (await confirmDialog(message) && form.isConnected) act("wallet_create", null, values);
  } },
    h("p", { class: "hint" }, "Antes da primeira reserva, escolha uma identidade para este espaço de SIM. Sigla em maiúsculas, até 8 caracteres. Magic exclusivo da carteira simulada. Capital opcional em unidades inteiras para calcular o retorno realizado. Os limites de risco continuam independentes."),
    h("div", { class: "toolbar" }, h("label", {}, "Nome ", name), h("label", {}, "Sigla ", code),
      h("label", {}, "Cor ", color), h("label", {}, "Magic ", magic), h("label", {}, "Capital inicial ", capital)),
    h("button", { type: "submit", disabled: uncertain }, "Conferir nova carteira"));
  return h("details", {}, h("summary", {}, "Identificar carteira de simulação"), form);
}

function allocations(data) {
  if (!data.portfolios) return null;
  return [h("h3", {}, "Risco por carteira"), data.portfolios.filter(p => p.profile).map(profileLabel),
    table([col("Carteira", p => "Carteira " + p.wallet), col("Limite", p => fmt.num(p.limit ?? data.risk_limit)),
      ...(data.portfolios.some(p => p.max_volume != null) ? [
        col("Volume em uso", p => `${p.volume_used} de ${p.max_volume}`),
        col("Stop", p => p.require_stop ? "Obrigatório" : "Opcional")] : []),
      col("Disponível", p => fmt.num(p.available ?? data.remaining)), col("Reserva", p => fmt.num(p.reserved)),
      col("Exposição", p => fmt.num(p.exposure)), col("Perda do dia", p => fmt.num(p.daily_loss)),
      col("Realizado", p => fmt.signed(p.realized)), col("Flutuante", p => fmt.signed(p.floating))], data.portfolios)];
}
const timestamp = ms => new Date(ms).toISOString().slice(0, 23).replace("T", " ");
const actions = { "chart.place": "Ordem no gráfico", "chart.move": "Alteração no gráfico", "chart.quote": "Cotação de SIM",
  "chart.close": "Saída pelo gráfico", "chart.resize": "Volume da pendente", plan_stops: "Saídas com stops individuais", plan_exits: "Plano de saídas", block_delivery: "Bloqueio da entrega", wallet_limit: "Limite da carteira", protect: "Proteção", cancel_scope: "Cancelamento da carteira", exit_scope: "Saída da carteira",
  mark: "Marcação", reserve: "Reserva", accept: "Aceite", expire: "Vencimento confirmado", amend: "Alteração", cancel: "Cancelamento",
  reject: "Recusa", lose_exit_ack: "Saída sem confirmação", lose_ack: "Confirmação perdida", reconcile: "Recibo verificado",
  fill: "Execução", exit: "Saída", halt: "Bloqueio", resume: "Retomada" };
const col = (label, value) => ({ label, value });
const number = (value, min, max) => h("input", { type: "number", step: 1, min, max, value, required: true, style: "width:6em" });

const describeLeg = leg => `Alvo ${leg.number} · preço ${leg.price} · volume ${leg.volume} (${leg.percent}%)` +
  (leg.stop == null ? "" : ` · stop ${leg.stop}`);

function estimateText(estimate) {
  return `Líquido estimado para ${estimate.volume} · nos stops ${fmt.signed(estimate.at_stops)} · nos alvos ${fmt.signed(estimate.at_targets)}. ` +
    `Inclui comissão de ${fmt.num(estimate.fees)}. Risco mantido ${fmt.num(estimate.risk)}. A cotação pode ultrapassar os níveis.`;
}

function presetControls(data, item, wallet, act) {
  const scope = walletScope(wallet);
  const saves = data.events.filter(e => e.command.scope === scope && e.command.action === "save_exit_preset");
  const source = data.events.findLast(e => e.command.intent_id === item.intent_id &&
    ["plan_exits", "plan_stops", "apply_exit_preset"].includes(e.command.action));
  const canSave = source && source.command.action !== "apply_exit_preset";
  const versions = saves.filter(e => data.events[e.command.source_seq - 1].intent.side === item.side).reverse();
  if (!canSave && !versions.length) return null;
  const name = h("input", { required: true, maxlength: 48, "aria-label": "Nome do preset de saídas" });
  const save = h("form", { class: "toolbar", onsubmit: async event => {
    event.preventDefault();
    const value = name.value.trim();
    const prior = saves.findLast(e => e.command.name === value);
    const revision = (prior?.command.revision ?? 0) + 1;
    const plan = source.intent.protection;
    const message = `SIMULAÇÃO · conta 11 · QA · carteira ${wallet}. Salvar ${value} v${revision}. ` +
      `Posição ${item.position_id} · ${item.side} · plano original da revisão ${source.seq}. ` +
      (plan.legs[0].stop == null ? `Stop ${plan.stop}. ` : "") +
      plan.legs.map(describeLeg).join(". ") + ". Somente preços e percentuais. A posição não será alterada.";
    if (await confirmDialog(message) && name.isConnected && name.value.trim() === value) {
      act("save_exit_preset", item.intent_id, { name: value, revision, source_seq: source.seq });
    }
  } }, h("label", {}, "Nome do preset de saídas ", name), h("button", { type: "submit" }, "Salvar como revisão"));
  const output = h("div", { role: "status" });
  let generation = 0;
  const select = h("select", { "aria-label": "Revisão do preset de saídas", onchange: () => {
    ++generation;
    clear(output);
  } }, versions.map(e => h("option", { value: e.seq }, `${e.command.name} v${e.command.revision} · plano ${e.command.source_seq}`)));
  const preview = h("button", { type: "button", onclick: async () => {
    const current = ++generation;
    const { name, revision } = versions.find(e => e.seq === Number(select.value)).command;
    const action = "apply_exit_preset";
    const body = { scope, expected_seq: data.seq, request_id: crypto.randomUUID(),
      action, intent_id: item.intent_id, name, revision };
    clear(output, "Conferindo…");
    try {
      const plan = await api(endpoint + "/partials/preview", { method: "POST", body });
      if (generation !== current || !output.isConnected) return;
      const title = `${name} v${revision} · plano ${plan.preset.source_seq}`;
      const stop = plan.legs[0].stop == null ? `Stop ${plan.stop}` : "Stops individuais";
      const apply = h("button", { type: "button", onclick: async () => {
        apply.disabled = true;
        const ok = await confirmDialog(`SIMULAÇÃO · conta 11 · QA · carteira ${wallet} · revisão ${data.seq}. ` +
          `Aplicar ${title} à posição ${item.position_id} · ${item.side} · volume ${item.open}. ${stop}. ` +
          plan.legs.map(describeLeg).join(". ") + ". " + estimateText(plan.estimate) +
          (item.protection ? " Substitui a proteção atual." : ""));
        if (generation !== current || !apply.isConnected) return;
        if (ok) act(action, item.intent_id, { name, revision });
        else apply.disabled = false;
      } }, "Aplicar revisão simulada");
      clear(output, h("strong", {}, title), planChart("Prévia da revisão salva", data, item, plan),
        h("p", {}, stop + ". " + estimateText(plan.estimate)),
        h("ul", {}, plan.legs.map(leg => h("li", {}, describeLeg(leg)))), apply);
    } catch (error) {
      if (generation === current) clear(output, errorBox(error));
    }
  } }, "Conferir preset de saídas");
  return h("details", {}, h("summary", {}, "Presets de saídas da carteira"),
    canSave && h("p", { class: "hint" }, `Plano original da revisão ${source.seq}. Use o mesmo nome para criar outra revisão. Ajustes de stop, gestão móvel e volumes executados ficam fora do preset.`),
    canSave && save,
    versions.length > 0 && h("div", { class: "toolbar" }, select, preview), output);
}

function partialForm(data, item, wallet, act) {
  if (item.entry_price != null) data = { ...data, entry: item.entry_price };
  const buy = item.side === "compra";
  const floor = Math.min(data.entry, data.mark) - 1;
  const ceiling = Math.max(data.entry, data.mark) + 1;
  const stop = number(item.protection?.stop ?? (buy ? Math.min(floor, 95) : Math.max(ceiling, 105)),
    buy ? data.min_price : ceiling, buy ? floor : data.max_price);
  const single = h("label", {}, "Stop do plano ", stop);
  const individual = h("input", { type: "checkbox", checked: item.protection?.legs?.[0]?.stop != null });
  const count = h("select", {}, [1, 2, 3, 4, 5].map(n => h("option", { value: n }, n)));
  const fields = h("div");
  const result = h("div", { role: "status" });
  const submit = h("button", { type: "submit" }, "Prévia das saídas");
  const confirm = h("button", { type: "button", disabled: true }, "Ativar saídas simuladas");
  let rows, generation = 0;
  function invalidate() {
    ++generation;
    clear(result);
    submit.disabled = false;
    confirm.disabled = true;
  }
  const splits = [[100], [50, 50], [33, 33, 34], [25, 25, 25, 25], [20, 20, 20, 20, 20]];
  function toggleStops() {
    invalidate();
    single.hidden = stop.disabled = individual.checked;
    for (const row of rows) {
      row.stopField.hidden = row.limit.disabled = !individual.checked;
    }
  }
  individual.addEventListener("change", toggleStops);
  function reset() {
    invalidate();
    const n = Number(count.value);
    rows = splits[n - 1].map((part, index) => {
      const first = buy ? ceiling : floor;
      const room = buy ? data.max_price - first : first - data.min_price;
      const offset = n === 2 && room >= 7 ? 3 + index * 4 : index;
      const initial = Number(stop.value);
      const limit = number(initial >= Number(stop.min) && initial <= Number(stop.max) ? initial : (buy ? floor : ceiling), stop.min, stop.max);
      const stopField = h("label", {}, `Stop do alvo ${index + 1} `, limit);
      return { limit, stopField, price: number(first + (buy ? offset : -offset), buy ? ceiling : data.min_price,
        buy ? data.max_price : floor), percent: number(part, 1, 100) };
    });
    clear(fields, rows.map((row, index) => h("div", { class: "toolbar" },
      h("label", {}, `Preço do alvo ${index + 1} `, row.price),
      h("label", {}, `Percentual ${index + 1} `, row.percent), row.stopField)));
    toggleStops();
  }
  count.value = item.open === 1 ? "1" : "2";
  count.addEventListener("change", reset);
  reset();
  async function preview(event) {
    event.preventDefault();
    invalidate();
    const current = generation;
    const separate = individual.checked;
    const action = separate ? "plan_stops" : "plan_exits";
    const params = { ...(separate ? {} : { stop: stop.valueAsNumber }),
      targets: rows.map(({ price, percent, limit }) => ({ price: price.valueAsNumber,
        percent: percent.valueAsNumber, ...(separate ? { stop: limit.valueAsNumber } : {}) })) };
    const body = { ...params, request_id: crypto.randomUUID(), action, intent_id: item.intent_id,
      scope: walletScope(wallet), expected_seq: data.seq };
    submit.disabled = true;
    try {
      const plan = await api(endpoint + "/partials/preview", { method: "POST", body });
      if (!result.isConnected || current !== generation) return;
      const costs = estimateText(plan.estimate);
      clear(result, planChart("Prévia de preços do plano", data, item, plan), h("p", {}, costs), h("p", {}, separate ? "Um stop por alvo" : `Stop ${plan.stop} para todo o saldo`),
        h("ul", {}, plan.legs.map(leg => h("li", {}, describeLeg(leg)))));
      confirm.disabled = false;
      confirm.onclick = async () => {
        confirm.disabled = true;
        const message = `SIMULAÇÃO · conta 11 · QA · carteira ${wallet} · SIM · revisão ${data.seq}. ` +
          `${item.protection ? "Substituir a proteção" : "Proteger"} · ${item.side} · posição ${item.position_id} · volume ${item.open} · ${separate ? "stops individuais" : "stop " + plan.stop}. ` +
          plan.legs.map(describeLeg).join(". ") + ". " + costs;
        const ok = await confirmDialog(message);
        if (!confirm.isConnected || current !== generation) return;
        if (ok) act(action, item.intent_id, params);
        else confirm.disabled = false;
      };
    } catch (error) {
      if (current === generation) clear(result, errorBox(error));
    } finally {
      if (current === generation) submit.disabled = false;
    }
  }
  return h("details", { class: "sim-plan-controls" }, h("summary", {}, "Planejar saídas parciais"),
    h("p", { class: "hint" }, "Use percentuais inteiros somando 100. O volume de cada alvo é arredondado para baixo. A última saída recebe o restante. " +
      "A saída por quantidade reduz primeiro o alvo mais próximo. Para escolher, use Encerrar saída na lista de alvos. Ao cruzar vários alvos, vale a cotação informada. O stop único encerra todo o saldo. Um stop individual só encerra o volume restante do seu alvo."),
    h("form", { onsubmit: preview, oninput: invalidate },
      h("div", { class: "toolbar" }, h("label", {}, individual, " Usar um stop por alvo"), single, h("label", {}, "Total de alvos ", count)),
      fields, submit, result, confirm));
}

function rulesLabel(rules) {
  const { breakeven: be, trailing: trail } = rules;
  return [be && `Breakeven no avanço de ${be.trigger} · trava ${be.lock}`,
    trail && `Trailing no avanço de ${trail.trigger} · distância ${trail.distance} · passo ${trail.step}`]
    .filter(Boolean).join(". ");
}

function management(data, item, leg, wallet, act) {
  if (item.entry_price != null) data = { ...data, entry: item.entry_price };
  if (leg.management) return h("p", { class: "hint" }, rulesLabel(leg.management));
  if (leg.stop == null || !leg.remaining) return null;
  const direction = item.side === "compra" ? 1 : -1;
  const min = Math.max(1, direction * (data.mark - data.entry) + 1);
  const max = direction * (leg.price - data.entry) - 1;
  if (min > max) return h("span", { class: "hint" }, " Sem espaço para gatilho antes do alvo.");
  const trigger = points => number(Math.min(max, Math.max(min, points)), min, max);
  const enabledBE = h("input", { type: "checkbox" });
  const enabledTrail = h("input", { type: "checkbox" });
  const be = trigger(3), lock = number(0, 0, be.valueAsNumber - 1);
  const trail = trigger(4), distance = number(2, 1, 10), step = number(1, 1, 10);
  const fields = (enabled, pairs) => {
    const row = h("div", {}, h("div", { class: "toolbar" },
      pairs.map(([label, el]) => h("label", {}, label + " ", el))));
    const toggle = () => {
      row.hidden = !enabled.checked;
      for (const [, el] of pairs) el.disabled = row.hidden;
    };
    enabled.addEventListener("change", toggle);
    toggle();
    return row;
  };
  const submit = h("button", { type: "submit", disabled: true }, `Conferir gestão da saída ${leg.number}`);
  const form = h("form", {
    oninput: () => {
      lock.max = be.valueAsNumber - 1;
      submit.disabled = !(enabledBE.checked || enabledTrail.checked);
    },
    onsubmit: async event => {
      event.preventDefault();
      if (submit.disabled) return;
      const rules = {
        breakeven: enabledBE.checked ? { trigger: be.valueAsNumber, lock: lock.valueAsNumber } : null,
        trailing: enabledTrail.checked ? { trigger: trail.valueAsNumber, distance: distance.valueAsNumber, step: step.valueAsNumber } : null,
      };
      submit.disabled = true;
      const accepted = await confirmDialog(`SIMULAÇÃO · QA · conta 11 · carteira ${wallet} · SIM · revisão ${data.seq}. ` +
        `${item.side} · posição ${item.position_id} · saída ${leg.number} · volume ${leg.remaining} · stop ${leg.stop}. ` +
        `${rulesLabel(rules)}. A gestão continuará ativa até encerrar esta saída. O preço de execução pode ultrapassar o stop.`);
      if (!form.isConnected) return;
      submit.disabled = false;
      if (accepted) act("manage_leg", item.intent_id, { leg_number: leg.number, ...rules });
    } },
    h("p", { class: "hint" }, `Pontos de SIM a favor da posição desde a entrada a ${data.entry}. Gatilho entre ${min} e ${max}. ` +
      "Uma trava zero protege o preço de entrada antes das comissões. O trailing avança em passos desde o gatilho. Vale o stop mais protetor."),
    h("label", {}, enabledBE, " Ativar breakeven"),
    fields(enabledBE, [["Gatilho do breakeven", be], ["Trava sobre a entrada", lock]]),
    h("label", {}, enabledTrail, " Ativar trailing"),
    fields(enabledTrail, [["Gatilho do trailing", trail], ["Distância do trailing", distance], ["Passo do trailing", step]]),
    h("p", {}, submit));
  return h("details", {}, h("summary", {}, `Gerir stop da saída ${leg.number}`), form);
}

function trace(data, ids, chart = null) {
  return table([col("Seq.",e=>chart?h("button",{class:"link",onclick:()=>chart.select(e.seq),"aria-label":`Selecionar evento ${e.seq}`},String(e.seq)):e.seq), col("UTC", e => timestamp(e.time_msc)),
    col("Comando", e => e.trigger && e.command.action === "cancel" ? "Cancelamento do saldo por proteção" :
      e.command.action === "chart.place" ? `Gráfico · ${e.command.kind} · ${e.command.account_mode} · ${e.command.method} · ${e.command.level}` :
      e.command.action === "chart.resize" ? `Novo volume · ${e.command.volume}` :
      e.command.action === "chart.move" ? `Alteração · ${e.command.field} → ${e.command.price}` :
      e.command.action.startsWith("chart.") && e.trigger ? `${stateLabel[e.state] ?? e.state} · ${e.trigger}` :
      e.trigger ? `Saída por ${e.trigger}` :
      e.command.action === "wallet_create" ? `Identificação · ${e.command.code} · ${e.command.name} · magic ${e.command.magic}` :
      e.command.action === "save_exit_preset" ? `Salvar ${e.command.name} v${e.command.revision} · plano ${e.command.source_seq}` :
      e.command.action === "apply_exit_preset" ? `Aplicar ${e.command.name} v${e.command.revision} · plano ${e.intent.protection.preset.source_seq}` :
      e.decision ? e.decision.name + " · " + decisionSummary(e) :
      e.command.deployment_id ? `${e.deployment?.name ?? "Expert " + e.intent?.magic} · ${controlLabel[e.command.action] || "Controle"} (${e.command.action})` :
      e.command.action === "robot.restart" ? "Reinício do anfitrião simulado" :
      e.command.action === "robot.pause_batch" ? "Pedido de pausa em lote" :
      e.command.action === "wallet_archive" ? "Arquivamento da carteira" :
      e.command.action === "manage_leg" ? `Gestão ativada na saída ${e.leg_number}` :
      e.command.action === "tighten_stop" ? `Saída ${e.leg_number} · ${e.command.change.reason} · stop ${e.command.change.previous} → ${e.command.change.stop}` :
      e.command.action === "exit_leg" ? `Encerramento manual da saída ${e.leg_number}` :
      e.command.action === "wallet_rules" ? `Volume máximo ${e.command.max_volume} · stop ${e.command.require_stop ? "obrigatório" : "opcional"}` :
      e.command.action === "wallet_limit" ? `Limite da carteira · ${fmt.num(e.command.limit)}` : actions[e.command.action]), col("Estado", e => e.state),
    col("Stop / alvo", e => {
      if (e.command.action === "manage_leg") return rulesLabel(e.command);
      if (["plan_stops", "plan_exits", "apply_exit_preset"].includes(e.command.action) ||
          (e.command.action.startsWith("chart.") && e.intent?.protection?.legs)) {
        return h("div", {}, e.intent.protection.legs[0].stop == null && h("strong", {}, `Stop ${e.intent.protection.stop}`),
          e.intent.protection.legs.map(leg => h("div", {}, describeLeg(leg))));
      }
      const levels = e.intent?.chart ? e.intent.protection : e.command;
      return levels?.stop != null || levels?.target != null ? `${levels.stop ?? "—"} / ${levels.target ?? "—"}` : null;
    }),
    col("Escopo", eventScope), col("Magic", e => e.deal?.magic ?? e.intent?.magic ?? e.deployment?.magic ?? e.command.magic),
    col("Intenção", e => e.command.intent_id), col("Ordem", e => e.deal?.order ?? e.intent?.order),
    col("Negócio", e => e.deal?.ticket), col("Posição", e => e.intent?.filled ? e.intent.position_id : null),
    col("Volume", e => e.deal?.volume ?? e.command.volume), col("Preço", e => e.deal?.price ?? e.command.price),
    col("Bruto", e => e.deal?.profit), col("Comissão", e => e.deal?.commission),
    col("Pedido", e => e.command.request_id), col("Pedido de origem", e => e.parent_request ?? e.command.blocked_id)],
    data.events.filter(e => !ids || ids.includes(e.intent?.position_id)).reverse(),
    { empty: "Nenhum evento simulado.", maxHeight: "340px",rowAttrs:e=>({dataset:{simEvent:e.seq}}) });
}

function dossierLog(data,chart=null) {
  const select = h("select", { "aria-label": "Filtrar diário por intenção" },
    h("option", { value: "" }, "Todas as intenções"),
    data.intents.map(i => h("option", { value: i.intent_id },
      `${i.filled ? "Posição" : "Reserva"} ${i.position_id} · ${i.side} · ${i.intent_id}`)));
  const events = h("div", { role: "region", "aria-label": "Eventos da intenção" });
  const count = h("p", { role: "status", class: "hint" });
  const draw = () => {
    const chosen = select.value;
    let rows = data.events;
    if (chosen) {
      const parents = new Set(rows.filter(e => e.intent?.intent_id === chosen && e.parent_request)
        .map(e => e.parent_request));
      const decision = data.intents.find(i => i.intent_id === chosen)?.decision_id;
      if (decision) parents.add(decision);
      // O inventário liga o recibo à intenção exata, inclusive após várias retomadas do mesmo magic.
      for (const e of rows) {
        if (e.command.action === "robot.restore" && e.command.inventory.some(i => i.intent_id === chosen)) {
          parents.add(e.command.request_id);
          parents.add(e.command.control_id);
        }
      }
      for (const e of rows) {
        if (parents.has(e.command.request_id) && e.parent_request) parents.add(e.parent_request);
      }
      rows = rows.filter(e => e.intent?.intent_id === chosen || (!e.intent && parents.has(e.command.request_id)));
    }
    const plans = rows.filter(e => ["plan_exits", "plan_stops", "apply_exit_preset"].includes(e.command.action)
      && e.intent?.protection?.estimate);
    clear(events, plans.length ? h("section", { "aria-label": "Estimativas dos planos confirmados" },
      h("h3", {}, "Prévia ao confirmar cada plano"),
      h("p", { class: "hint" }, "Cada estimativa vale para o volume e a cotação daquela revisão. Confira os resultados realizados pelos negócios no diário."),
      plans.map(e => h("div", {}, h("strong", {},
        `Revisão ${e.seq} · ${eventScope(e)} · posição ${e.intent.position_id} · `),
        estimateText(e.intent.protection.estimate),
        h("details", { ontoggle: event => {
          const box = event.currentTarget;
          if (box.open && !box.querySelector("figure")) {
            box.append(planChart(`Preços confirmados na revisão ${e.seq}`, data, e.intent, e.intent.protection));
          }
        } }, h("summary", {}, `Ver níveis confirmados na revisão ${e.seq}`))))) : null,
      trace({ events: rows },undefined,chart));
    chart?.refreshHighlights();
    clear(count, `${rows.length} de ${data.events.length} eventos. O filtro inclui a avaliação vinculada e os comandos coletivos de origem e mantém os totais da revisão inteira.`);
  };
  select.addEventListener("change", draw);
  chart?.subscribe((event,explicit)=>{
    if(!explicit||!event||!select.value)return;
    const intent=event.intent?.intent_id??event.command.intent_id;
    if(intent&&Array.from(select.options).some(o=>o.value===intent)&&select.value!==intent){select.value=intent;draw();}
  });
  draw();
  return [h("label", {}, "Filtrar diário por intenção ", select), count, events];
}

function dossierDownload(data, params) {
  const status = h("span", { role: "status", class: "hint" });
  const button = h("button", { type: "button", onclick: async () => {
    button.disabled = true;
    clear(status, "Conferindo a revisão…");
    try {
      const response = await fetch(`${endpoint}/dossier?${params}`, { credentials: "same-origin", cache: "no-store" });
      if (!response.ok) throw new Error((await response.json()).error || "Não foi possível conferir o diário.");
      // Preservar a representação numérica original usada no hash do serviço.
      const blob = await response.blob();
      const receipt = JSON.parse(await blob.text());
      if (receipt.digest !== data.digest || receipt.seq !== data.seq || receipt.scope !== data.scope ||
          receipt.environment !== "SIMULACAO") throw new Error("Revisão divergente. Reabra o dossiê.");
      if (!button.isConnected) return;
      const url = URL.createObjectURL(blob);
      const link = h("a", { href: url, download: `mt5plus-sim-${data.seq}-${data.digest.slice(0, 12)}.json` });
      document.body.append(link);
      link.click();
      link.remove();
      setTimeout(() => URL.revokeObjectURL(url), 0);
      clear(status, `Revisão ${data.seq} conferida · ${data.events.length} eventos.`);
    } catch (error) {
      clear(status, errorBox(error));
    } finally {
      button.disabled = false;
    }
  } }, "Exportar revisão inteira em JSON");
  return h("div", { class: "toolbar" }, button, status);
}

function simulationCharts(data,title,selection={}){
  const events=new Map(data.events.map(e=>[e.seq,e]));
  const priced=data.events.filter(e=>e.deal||e.state==="COTACAO");
  const listeners=[];
  let selected=0,equity,price;
  const summary=h("section",{class:"notice","aria-label":"Evento correlacionado de SIM"});
  function refreshHighlights(){
    const root=summary.closest(".simulation-content")||summary.closest("#main");
    if(root)for(const item of root.querySelectorAll("[data-sim-event]")){
      const active=Number(item.dataset.simEvent)===selected;
      item.classList.toggle("sim-event-selected",active);
      if(active)item.setAttribute("aria-current","true");else item.removeAttribute("aria-current");
    }
  }
  function sync(seq,following=false,explicit=true){
    selected=seq;
    const event=events.get(seq);
    if(explicit){selection.initial=seq===0;selection.request=following?null:event?.command.request_id||null;}
    price?.setSelected(seq,following);
    equity?.setSelected(seq);
    if(event?.deal){
      const deal=event.deal;
      const op=data.performance.operations.find(o=>o.position_id===deal.position_id);
      clear(summary,h("strong",{},`Evento #${seq} · ${deal.entry?"Saída":"Entrada"} · ${deal.type?"venda ↓":"compra ↑"} · negócio ${deal.ticket} · posição ${deal.position_id}`),
        h("p",{class:"hint"},`Preço ${fmt.num(deal.price)} · quantidade ${deal.volume} · ${new Date(deal.time_msc).toISOString()} · ${op?.status??"operação não localizada"}`),
        op?.net!=null&&h("p",{},`Resultado líquido da operação: ${fmt.signed(op.net)} unidades SIM (independente da direção da ordem).`));
    }else clear(summary,h("strong",{},seq===0?"Capital inicial · sem negócio":`Evento #${seq} · ${event?.state==="COTACAO"?"Cotação":"Sem preço confirmado"}`),
      h("p",{class:"hint"},"O patrimônio e o preço usam a sequência real do diário. Este ponto não identifica um negócio de entrada ou saída."));
    for(const fn of listeners)fn(event,explicit);
    refreshHighlights();
  }
  equity=equityChart(data.equity_curve,title,{choose:seq=>sync(seq,false,true)});
  price=simulationPrice(data.events,selection,(seq,following)=>sync(seq,following,true));
  if(!price&&!equity)return null;
  const initial=selection.initial?0:(data.events.find(e=>e.command.request_id===selection.request)?.seq??priced.at(-1)?.seq??0);
  return {element:[equity?.element,price&&h("h3",{},"Preço de SIM · negócios e cotações"),price?.element,
      h("p",{class:"hint"},"Eixo horizontal: sequência do diário, não índice de posição; vertical: unidades fictícias. Setas para cima = compras, para baixo = vendas. O resultado financeiro é uma dimensão distinta."),summary],
    draw(){equity?.draw();price?.draw();sync(initial,!selection.request&&!selection.initial,false);},
    select:seq=>sync(seq,false,true),subscribe:fn=>listeners.push(fn),refreshHighlights,
    dispose(){equity?.dispose();price?.dispose();}
  };
}

function receiptIds(event) {
  const ids = [
    ["Intenção", event.command.intent_id ?? event.intent?.intent_id], ["Ordem", event.deal.order],
    ["Negócio", event.deal.ticket], ["Posição", event.deal.position_id], ["Pedido", event.command.request_id],
    ["Pedido de origem", event.parent_request ?? event.command.blocked_id],
  ].filter(([, value]) => value != null);
  const text = ids.map(([name, value]) => `${name} · ${value}`).join("\n");
  const status = h("span", { role: "status" });
  const content = h("div", { class: "receipt-keys" }, ids.map(([key, value]) =>
    h("span", {}, key, " ", h("code", {}, value))));
  const copy = async () => {
    try {
      await navigator.clipboard.writeText(text);
      status.textContent = "Identificadores copiados.";
    } catch {
      const range = document.createRange();
      range.selectNodeContents(content);
      const selection = window.getSelection();
      selection.removeAllRanges();
      selection.addRange(range);
      status.textContent = "Texto selecionado. Use Ctrl+C para copiar.";
    }
  };
  return h("div", { class: "receipt-id",dataset:{simEvent:event.seq} }, content,
    h("button", { class: "link", "aria-label": `Copiar identificadores do negócio ${event.deal.ticket}`, onclick: copy }, "Copiar identificadores"), status);
}

function cashDays(data,chart=null) {
  if (!data.cash_days?.length) return null;
  const receipts = h("div", { role: "region", "aria-label": "Recibos do dia", tabindex: "-1" });
  const closed = new Map(data.calendar.days.map(day => [day.date, day.n]));
  const balances = new Map(data.equity_curve.map(point => [point.seq, point.balance]));
  const show = (day, source, focus=true) => {
    const tickets = new Set(day.tickets);
    const events = data.events.filter(e => e.deal && tickets.has(e.deal.ticket));
    const count = closed.get(day.date) ?? 0;
    const number = (label, value) => ({ label, value, num: true });
    clear(receipts,
      h("div", { class: "toolbar" }, h("h4", {}, "Negócios confirmados em " + day.date),
        h("button", { class: "link", onclick: () => { clear(receipts); source?.focus(); } }, "Fechar recibos")),
      h("p", {}, `${events.length} negócio(s) · ${count} ${count === 1 ? "ciclo encerrado" : "ciclos encerrados"} · Líquido dos ciclos fechados `,
        h("strong", { class: fmt.signClass(day.closed) }, fmt.signed(day.closed)), " em unidades SIM"),
      table([
        col("Hora UTC", e => timestamp(e.deal.time_msc).slice(11)),
        col("Movimento", e => `${e.deal.entry === 0 ? "Entrada" : "Saída"}${e.command.action === "reconcile" ? " · Recibo verificado" : ""}`),
        number("Preço", e => fmt.num(e.deal.price)), number("Quantidade", e => fmt.int(e.deal.volume)),
        number("Bruto", e => fmt.signed(e.deal.profit)), number("Comissão", e => fmt.signed(e.deal.commission)),
        number("Saldo confirmado", e => fmt.num(balances.get(e.seq))),
        col("Negócio", e => chart?h("button",{class:"link",onclick:()=>chart.select(e.seq),"aria-label":`Selecionar recibo do evento ${e.seq}`},String(e.deal.ticket)):e.deal.ticket),
      ], events,{rowAttrs:e=>({dataset:{simEvent:e.seq}})}),
      h("div", { class: "receipt-stream" }, events.map(receiptIds)),
      h("details", {}, h("summary", {}, "Conferir escopo, decisão e proteção de cada negócio"), trace({events},undefined,chart)));
    chart?.refreshHighlights();
    if(focus){receipts.focus({preventScroll:true});receipts.scrollIntoView({block:"center"});}
  };
  const amount = (label, key) => ({ label, num: true, value: row => fmt.num(row[key]) });
  const section=h("section", { "aria-label": "Movimentos confirmados em SIM" },
    h("h3", {}, "Movimentos por data do negócio · UTC"),
    h("p", { class: "hint" }, "O saldo muda a cada negócio confirmado, incluindo a comissão de entrada e saídas parciais. A posição inteira entra no calendário no dia do encerramento. A perda diária inclui as duas comissões da quantidade encerrada, sem compensar ganhos."),
    table([col("Dia", row => row.date), amount("Bruto", "gross"), amount("Comissões", "commissions"),
      amount("Variação do saldo", "cash"), amount("Líquido dos ciclos fechados", "closed"), amount("Perda no limite", "loss"),
      amount("Saldo final", "balance"), { label: "Ciclos", value: day => fmt.int(closed.get(day.date) ?? 0), num: true },
      col("Recibos", day => h("button", { class: "link", onclick: event => show(day, event.currentTarget) }, "Ver negócios do dia " + day.date))],
    data.cash_days, { maxHeight: "280px" }), receipts);
  chart?.subscribe((event,explicit)=>{
    if(!explicit||!event?.deal)return;
    const day=data.cash_days.find(row=>row.tickets.includes(event.deal.ticket));
    if(day&&!receipts.querySelector('[data-sim-event="'+event.seq+'"]')){
      const source=Array.from(section.querySelectorAll("button")).find(b=>b.textContent==="Ver negócios do dia "+day.date);
      show(day,source,false);
    }
  });
  return section;
}

function dailyReport(data, frozen,chart=null) {
  return [
    cashDays(data,chart),
    h("h3", {}, "Calendário simulado · dia da saída em UTC"),
    data.calendar.days.length ? data.calendar.days.map(day => {
      const ids = data.performance.operations.filter(o => o.status === "fechada" &&
        new Date(o.exit_time * 1000).toISOString().startsWith(day.date)).map(o => o.position_id);
      const rows = h("div");
      const detail = h("details", {}, h("summary", {},
        `${day.date} · ${day.n} ${day.n === 1 ? "operação" : "operações"} · líquido ${fmt.num(day.net)} · ver negócios e decisões`), rows);
      detail.ontoggle = () => { if (detail.open) clear(rows, trace(data, ids)); };
      return detail;
    }) : h("p", {}, "Nenhuma posição simulada encerrada."),
    !frozen && data.seq > 0 && h("a", { href: `#/dossie?sim_seq=${data.seq}&digest=${data.digest}&day=${data.risk_day}` },
      "Abrir dossiê desta revisão"),
  ];
}

function intentGroups(data,chart=null) {
  const grouped = new Map();
  for (const event of data.events) {
    const id = event.intent?.intent_id ?? event.command.intent_id;
    if (!id) continue;
    if (!grouped.has(id)) grouped.set(id, []);
    grouped.get(id).push(event);
  }
  return h("section", {"aria-label":"Intenções e estados de SIM"},
    h("h3", {}, "Intenções e evolução do estado"),
    data.intents.length ? data.intents.map(i => {
      const detail = h("div");
      const rows = grouped.get(i.intent_id) ?? [];
      const box = h("details", {}, h("summary", {}, `Carteira ${walletId(i)} · ${i.side} · ${stateLabel[i.state] ?? i.state} · ${rows.length} eventos`), detail);
      box.ontoggle = () => {
        if (box.open && !detail.firstChild) clear(detail,
          h("p", {class:"hint", style:"overflow-wrap:anywhere"}, `Intenção ${i.intent_id} · origem ${i.deployment_id ? "Expert simulado" : "manual SIM"} · posição ${i.open} · pendente ${i.pending}`),
          trace({events: rows},undefined,chart));
      };
      return box;
    }) : h("p", {class:"hint"}, "Nenhuma intenção simulada."));
}

function report(data, chart, frozen = false) {
  const summary = data.performance.summary;
  const daily = dailyReport(data, frozen,chart);
  const lastExit = data.events.findLast(e => e.deal?.entry === 1);
  const lastDay = lastExit && data.cash_days?.find(day => day.tickets.includes(lastExit.deal.ticket));
  return [
    data.risk_day != null && h("p", { class: "hint" },
      `Perdas em ${timestamp(data.risk_day * 86400000).slice(0, 10)} UTC: ${fmt.num(data.daily_loss)} · disponível ${fmt.num(data.remaining)}. As saídas com prejuízo consomem o limite do dia, incluindo as duas comissões. Ganhos não repõem o limite.`),
    h("div", { class: "grid cards", "aria-label": "Valores confirmados da conta simulada" },
      metric("Capital inicial SIM", fmt.num(data.capital), "Referência inicial, não é resultado"),
      metric("Limite disponível", fmt.num(data.remaining), `Limite diário SIM ${fmt.num(data.risk_limit)}`),
      metric("Reserva vigente", fmt.num(data.reserved), "Só intenções confirmadas no diário"),
      metric("Exposição vigente", fmt.num(data.exposure), "Posições de SIM"),
      metric("Perda consumida", fmt.num(data.daily_loss), "Dia UTC · sem compensar ganhos"),
      metric("Resultado realizado", fmt.signed(data.realized), "Negócios confirmados e comissões", fmt.signClass(data.realized)),
      metric(data.reconciled ? "Saldo simulado" : "Último saldo confirmado", fmt.num(data.balance), `Capital inicial ${fmt.num(data.capital)} · inclui parciais e comissões`),
      metric("Patrimônio simulado", fmt.num(data.equity), data.reconciled
        ? `Realizado ${fmt.signed(data.realized)} · flutuante ${fmt.signed(data.floating)}`
        : "Pendente de conferência. A execução incerta não entrou nos totais."),
      metric("Último preço de SIM", fmt.num(data.mark), data.marked_at ? timestamp(data.marked_at) + " UTC" : "Sem execução"),
      metric("Líquido fechado", fmt.signed(summary.net), `${summary.n} ${summary.n === 1 ? "operação" : "operações"} · bruto ${fmt.num(summary.gross)} · custos ${fmt.num(summary.costs)}`)),
    lastDay && daily[0] && h("div", {class:"toolbar"}, h("span", {class:"hint"}, `Última saída · revisão ${lastExit.seq} · ${eventScope(lastExit)} · negócio ${lastExit.deal.ticket}`),
      h("button", {class:"link", onclick: () => [...daily[0].querySelectorAll("button")].find(b=>b.textContent==="Ver negócios do dia "+lastDay.date)?.click()}, "Conferir recibo da última saída")),
    chart && [h("h3", {}, "Patrimônio confirmado · SIM"), chart.element,
      h("p", { class: "hint" }, "Eixo vertical: patrimônio em unidades fictícias SIM. Capital inicial e cada execução ou cotação confirmada, na ordem do diário. Períodos de incerteza não produzem pontos.")],
    daily,
    allocations(data),
    data.deployments && h("details", {}, h("summary", {}, "Implantações no diário"),
      data.deployments.map(r => h("p", { style: "overflow-wrap:anywhere" },
        `${r.name} · carteira ${walletId(r)} · v${r.preset_revision} · último registro ${r.state} em ${timestamp(r.observed_at)} UTC · inputs ${r.inputs_sha}`))),
    !frozen && intentGroups(data,chart), h("h3", {}, "Diário da simulação"), frozen ? dossierLog(data,chart) : trace(data,undefined,chart),
  ];
}

function robotPanel(data, wallet, act, opened, timers) {
  const robots = (data.deployments || []).filter(r => walletId(r) === wallet);
  const allocation = data.portfolios?.find(p => p.wallet === wallet);
  const preview = (allocation?.previews ?? data.previews).find(row => row.volume === 1);
  const noCapacity = !data.halted && data.reconciled && !preview?.allowed;
  const locked = !data.reconciled;
  const used = new Set((data.portfolios || []).map(p => p.profile?.magic));
  for (const r of data.deployments ?? []) used.add(r.magic);
  let suggestion = 101;
  while (used.has(suggestion)) suggestion++;
  const magic = number(suggestion, 1, 2147483647);
  const preset = h("select", { "aria-label": "Roteiro do Expert simulado" },
    h("option", { value: 1 }, "v1 · compra · stop 95 · alvo 105"),
    h("option", { value: 2 }, "v2 · venda · stop 105 · alvo 95"),
    h("option", { value: 3 }, "v3 · compra · stop 95 · alvo 105 · sexta 22:00 até sábado 02:00 UTC"));
  const create = h("form", { class: "toolbar", onsubmit: e => {
    e.preventDefault();
    act("robot.register", null, { deployment_id: crypto.randomUUID(), magic: magic.valueAsNumber, preset_revision: Number(preset.value) });
  } }, h("label", {}, "Magic do Expert ", magic), preset, h("button", { disabled: locked }, "Registrar Expert fictício"));
  const panel = h("details", { open: opened.has(wallet), ontoggle: e => {
    if (e.target.isConnected) e.target.open ? opened.add(wallet) : opened.delete(wallet);
  } }, h("summary", {}, "Experts simulados da carteira"),
    h("p", { class: "hint" }, "SIM Controle é um roteiro fictício. Cada entrada de uma unidade exige um comando. Você simula os recibos e o sinal de vida. Validade de 30 segundos. Sem acesso ao terminal."),
    create);
  const activeRobots = (data.deployments || []).filter(r => r.state === "ATIVO" &&
    ["ATIVO", "FORA_DA_JANELA"].includes(data.deployment_status[r.deployment_id]));
  if (activeRobots.length > 1) {
    const cutoff = Math.min(...activeRobots.map(r => r.observed_at + r.pulse_ms));
    const batch = h("button", { disabled: locked || Date.now() >= cutoff, onclick: async () => {
      const roster = activeRobots.map(r => `Carteira ${walletId(r)} · ${r.name} · v${r.preset_revision}`).join(" / ");
      const note = `SIMULAÇÃO · QA · 11 · revisão ${data.seq}. Pedir pausa na instância isolada. ${roster}. ` +
        "As proteções permanecem. Confirme cada recibo em sua carteira.";
      if (!await confirmDialog(note) || !batch.isConnected || Date.now() >= cutoff) return;
      const targets = activeRobots.map(({ deployment_id, scope, inputs_sha }) => ({ deployment_id, scope, inputs_sha }));
      act("robot.pause_batch", null, { targets });
    } }, "Pedir pausa de todos os Experts ativos");
    timers.push(setTimeout(() => { batch.disabled = true; }, Math.max(0, cutoff - Date.now())));
    panel.append(batch);
  }
  const running = (data.deployments ?? []).filter(r => r.state !== "PARADO");
  if (running.length && running.every(r => ["ATIVO", "PAUSADO"].includes(r.state))) {
    const restart = h("button", { disabled: locked || data.halted, onclick: async () => {
      const names = running.map(r => `Carteira ${walletId(r)} · ${r.name} · ${r.state} · v${r.preset_revision}`).join(" / ");
      if (!await confirmDialog(`SIMULAÇÃO · QA · conta 11 · revisão ${data.seq}. ${names}. Simular interrupção na instância de ensaio. ` +
        "Reservas e exposição continuam. Cada Expert exigirá um novo recibo de posse. O terminal não será reiniciado.") ||
        !restart.isConnected) return;
      const targets = running.map(({ deployment_id, scope, inputs_sha, state }) => ({ deployment_id, scope, inputs_sha, state }));
      act("robot.restart", null, { targets });
    } }, "Simular reinício do anfitrião");
    panel.append(restart);
  }
  const slots = data.deployment_capacity;
  if (slots) panel.append(h("p", { class: slots.available ? "hint" : "warn" },
    `Implantações em SIM · ${slots.used} de ${slots.limit} · as duas carteiras compartilham as vagas. ` +
    (slots.available ? "A pausa mantém a vaga." : "Confirme a parada de um roteiro antes de iniciar outro.")));
  robots.forEach(r => {
    const { deployment_id, inputs_sha, fingerprint } = r;
    const item = h("section", { "aria-label": r.name }), actions = h("div", { class: "toolbar" });
    const status = h("p", { role: "status" });
    const held = data.intents.some(i => i.deployment_id === deployment_id && (i.pending || i.open));
    const missing = !held && noCapacity;
    const outside = r.entry_calendar && !data.entry_windows?.[deployment_id];
    const schedule = r.entry_calendar ? " · sexta 22:00 até sábado 02:00 UTC" : "";
    function paint(state) {
      const active = ["ATIVO", "FORA_DA_JANELA"].includes(state);
      status.textContent = `${r.name} · ${state} · v${r.preset_revision} · ${r.inputs.side} · stop ${r.inputs.stop} · alvo ${r.inputs.target}${schedule}`;
      status.className = ["DESCONHECIDO", "ERRO", "TRAVADO"].includes(state) ? "notice bad" : "";
      clear(actions);
      function command(action, label, disabled = false, extra = {}) {
        const receipt = ["ack", "heartbeat"].includes(action);
        const entry = ["start", "start_reserved", "resume", "reserve"].includes(action);
        const button = h("button", { disabled: locked || disabled || (entry && !!data.pending_ownership), onclick: async () => {
          if (["start", "start_reserved", "resume", "reserve", "revision"].includes(action)) {
            const text = `SIMULAÇÃO · QA · 11 · carteira ${wallet} · revisão ${data.seq}. ${label} · ${status.textContent}. ` +
              `Volume 1 · reserva por entrada ${data.unit_risk} · comissão total ${2 * data.commission}. Apenas SIM.` +
              (action === "start_reserved"
                ? " A reserva é imediata. Confirme o recibo do Expert. Aceite em até 5 segundos do pedido. A execução é separada."
                : action === "start" ? " Início sem reserva e sem entrada automática." : "");
            if (!await confirmDialog(text) || !button.isConnected) return;
          }
          act("robot." + action, ["reserve", "start_reserved"].includes(action) ? crypto.randomUUID() : null,
            { deployment_id, ...extra, ...(receipt ? { inputs_sha, fingerprint, control_id: r.control_id } : {}) });
        } }, label);
        actions.append(button);
      }
      if (state === "RECONCILIANDO") {
        const inventory = data.intents.filter(i => i.deployment_id === deployment_id && (i.pending || i.open))
          .map(({ intent_id, position_id, magic, open, pending, inputs_sha }) =>
            ({ intent_id, position_id, magic, open, pending, inputs_sha }));
        const proof = inventory.map(i => `Magic ${i.magic} · posição ${i.open} · pendente ${i.pending} · intenção ${i.intent_id}`);
        const control = h("button", { disabled: locked || data.halted, onclick: async () => {
          const question = `SIMULAÇÃO · QA · conta 11 · carteira ${wallet} · revisão ${data.seq}. ${r.name} · v${r.preset_revision}. ` +
            `Simular recibo de posse e restaurar estado ${r.restore_state}. Sem margem para retomar, o Expert ficará pausado. ` + (proof.join(" / ") || "Sem posição ou pendência.");
          if (await confirmDialog(question) && control.isConnected) act("robot.restore", null,
            { deployment_id, inventory, inputs_sha, fingerprint, control_id: r.control_id });
        } }, "Simular recibo de posse");
        actions.append(control);
        return;
      }
      command("decision", "Avaliar roteiro de SIM");
      if (state === "GERINDO") actions.append(h("p", { class: "hint" },
        "Gestão mantida até encerrar a posição. Novas entradas bloqueadas. Depois, confirme a parada."));
      if (held && (active || ["PAUSADO", "DESCONHECIDO", "TRAVADO", "ERRO"].includes(state))) {
        const targets = data.intents.filter(i => i.deployment_id === deployment_id && (i.pending || i.open));
        const target = targets[0];
        if (targets.length !== 1 || walletId(target) !== wallet || target.magic !== r.magic || target.inputs_sha !== inputs_sha) {
          actions.append(h("p", { role: "alert" }, "Confira a posse antes de encerrar."));
        } else {
          function policyButton(policy, label) {
            const button = h("button", { disabled: locked, onclick: async () => {
              const effect = policy === "manage" ? "A proteção continua até o encerramento." :
                "Cancelar pendências e fechar a posição apenas deste Expert na marca da simulação.";
              const note = `SIMULAÇÃO · QA · 11 · carteira ${wallet} · revisão ${data.seq}. ${label}. ` +
                `Magic ${r.magic} · pendente ${target.pending} · posição aberta ${target.open} · preço ${data.mark ?? "sem marca"}. ` +
                `Comissão de saída ${target.open * data.commission}. Intenção ${target.intent_id}. ${effect} A parada exige recibo.`;
              if (await confirmDialog(note) && button.isConnected)
                act("robot.stop_policy", target.intent_id, { deployment_id, inputs_sha, policy });
            } }, label);
            actions.append(button);
          }
          if (target.open && !target.pending && target.protection) policyButton("manage", "Manter gestão até zerar");
          policyButton("flatten", "Zerar e parar este Expert");
        }
      }
      if (state === "PARADO") {
        command("start", "Iniciar roteiro", data.halted || missing || !slots?.available);
        command("start_reserved", "Iniciar com reserva", data.halted || missing || held || Boolean(outside) || !slots?.available,
          { fingerprint, inputs_sha });
        for (const option of preset.options) {
          const next = Number(option.value);
          if (next !== r.preset_revision) command("revision",
            `Trocar para ${option.textContent} · exige novo início e recibo`, held, { preset_revision: next });
        }
      }
      if (["INICIANDO", "PAUSANDO", "RETOMANDO", "PARANDO"].includes(state)) {
        const activating = state === "INICIANDO" || state === "RETOMANDO";
        command("ack", "Simular recibo do Expert", activating && (data.halted || missing));
      }
      if (active || state === "DESCONHECIDO") command("heartbeat", "Simular sinal de vida", data.halted);
      if (active) command("reserve", "Reservar pelo Expert", data.halted || held || missing || Boolean(outside));
      if (active || ["DESCONHECIDO", "TRAVADO"].includes(state)) command("pause", "Pedir pausa");
      if (state === "PAUSADO") command("resume", "Pedir retomada", data.halted || missing);
      if (active || ["PAUSADO", "TRAVADO", "DESCONHECIDO", "ERRO"].includes(state)) command("stop", "Pedir parada", held);
    }
    const latest = data.events.findLast(e => e.command.deployment_id === deployment_id && e.decision);
    item.append(status, latest && h("p", { class: "hint" }, decisionSummary(latest)), h("details", {}, h("summary", {}, "Conferir identidade do roteiro"),
      h("p", { style: "overflow-wrap:anywhere" }, `Implantação ${deployment_id} · assinatura do roteiro ${fingerprint} · hash dos inputs ${inputs_sha} · pedido ${r.control_id || "ausente"} · último recibo ${r.receipt_id || "ausente"} · último sinal ${r.heartbeat ? timestamp(r.heartbeat) + " UTC" : "ausente"}`)),
      actions);
    if (r.entry_calendar) item.append(h("p", { class: "hint" }, outside
      ? "Fora da janela na última leitura. Gestão e cancelamento continuam disponíveis."
      : "Dentro da janela na última leitura. A entrada será conferida novamente no diário."));
    if (r.restore_reason) item.append(h("p", { role: "status" }, "Posse confirmada. Retomada suspensa. " + r.restore_reason));
    if (missing && !data.pending_ownership) item.append(h("p", { class: "hint" },
      "Sem margem para a entrada do Expert. " + (preview?.reason ??
        "Confira o limite diário da carteira e da conta. A entrada requer uma unidade.")));
    if (held) item.append(h("p", { class: "hint" }, "Para parar, cancele as pendências e encerre a posição do Expert. A pausa preserva a proteção."));
    const state = data.deployment_status[deployment_id];
    const expires = r.observed_at + r.pulse_ms - Date.now();
    if (["ATIVO", "FORA_DA_JANELA", "INICIANDO", "PAUSANDO", "RETOMANDO", "PARANDO"].includes(state)) {
      const stale = ["ATIVO", "FORA_DA_JANELA"].includes(state) ? "DESCONHECIDO" : "ERRO";
      paint(expires > 0 ? state : stale);
      if (expires > 0) timers.push(setTimeout(() => {
        if (item.isConnected) paint(stale);
      }, expires));
    } else paint(state);
    panel.append(item);
  });
  return panel;
}

export function openSimulationEmergency(event) {
  const previous = event.currentTarget;
  const panel = h("div");
  const dialog = h("dialog", { class: "emergency-sim", "aria-labelledby": "emergency-sim-title" },
    h("div", { class: "toolbar" }, h("h2", { id: "emergency-sim-title" }, "Somente simulação"),
      h("button", { autofocus: true, onclick: () => dialog.close() }, "Fechar emergência")),
    h("p", { class: "notice" }, "Alcance: somente o diário local SIM, conta de ensaio 11 · QA. Nenhuma ação aqui alcança o terminal MT5, DEMO ou REAL. " +
      "A parada do terminal não está disponível no Plus."),
    panel);
  document.body.append(dialog);
  dialog.showModal();
  const dispose = simulationPanel(panel, true, null, true);
  dialog.onclose = () => {
    dispose();
    dialog.remove();
    (previous.isConnected ? previous : document.querySelector(".topbar .emergency-sim"))?.focus();
  };
}

export function simulationPanel(root, interactive = false, monitor = null, emergencyOnly = false, closeCalendar = null) {
  let chart;
  let busy = false;
  let connected = false;
  let disposed = false;
  const priceSelection = {}, chartState = {};
  const robotTimers = [], robotPanels = new Set(), expirationAttempts = new Map();
  let deadlineEpoch = 0, focusAfterExpire = null;
  function dropRobotTimers() { ++deadlineEpoch; while (robotTimers.length) clearTimeout(robotTimers.pop()); }
  let selectedWallet = 1;
  let revision = -1;
  let generation = 0;
  let pending = false;
  // O socket pode anunciar a mesma revisão antes de o POST terminar.
  // Uma lacuna ou uma entrega incerta ainda exige releitura incondicional.
  let announced = 0;
  const proof = h("div", { role: "status", class: "hint", style: "overflow-wrap:anywhere" });
  const content = h("div", { class: "simulation-content" });
  const status = h("p", { role: "status" });
  const reload = h("button", { onclick: () => {
    expirationAttempts.clear();
    if (failed && !disposed) {
      offEvents();
      failed = false;
      connected = true;
      offEvents = ws.subscribe("intents:simulacao", onEvent);
    }
    load();
  } }, "Reler diário");
  clear(root, h("div", { class: "toolbar" }, h("strong", {}, "SIMULAÇÃO · conta 11 · servidor QA · capital compartilhado · SIM"), reload),
    h("p", { class: "hint" }, "Cenário sintético local, sem conexão com a conta da barra superior. Valores em unidades fictícias. Todo o histórico em UTC."),
    status, proof, content);

  // A aba guarda somente o identificador. Nunca serializa o comando para reenvio.
  function delivery(data, sent) {
    if (!interactive) return true;
    const id = sessionStorage.getItem(pendingKey);
    if (!id) return true;
    const receipt = data.events.find(e => e.command.request_id === id || e.command.blocked_id === id);
    if (receipt) {
      sessionStorage.removeItem(pendingKey);
      if (receipt.command.blocked_id === id) clear(proof, "Entrega bloqueada · pedido " + id);
      else if (sent?.request_id !== id) {
        clear(proof, `Pedido localizado no diário · ${id} · revisão ${receipt.seq} · ${stateLabel[receipt.state] ?? receipt.state}`);
      }
      return true;
    }
    const block = h("button", { onclick: async () => {
      const acknowledged = await confirmDialog(`Impedir a chegada tardia do pedido ${id} na conta simulada 11, QA, revisão ${data.seq}? Também bloqueia novas entradas nas duas carteiras. Não cancela ordens já registradas nem encerra posições.`);
      if (!acknowledged || disposed || !connected || busy || !block.isConnected ||
          revision !== data.seq || sessionStorage.getItem(pendingKey) !== id) return;
      load({ action: "block_delivery", scope: data.scope, expected_seq: revision,
        request_id: crypto.randomUUID(), blocked_id: id });
    } }, "Bloquear a entrega pendente");
    clear(proof, `Entrega sem confirmação · pedido ${id}. Releia o diário. A ausência de recibo não autoriza repetir a ação.`);
    clear(content, block, h("p", {}, `Última revisão confirmada ${data.seq} · reservado ${data.reserved} · exposição ${data.exposure}`));
    return false;
  }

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
    clear(status, command?.action === "expire" ? "Prazo encerrado na contagem · confirmação pendente pelo serviço."
      : ["protect", "plan_exits", "plan_stops", "apply_exit_preset"].includes(command?.action)
        ? "Proteção proposta · confirmação pendente pelo serviço." : "Consultando diário…");
    try {
      if (command && command.action !== "block_delivery") {
        if (sessionStorage.getItem(pendingKey)) throw new Error("Confira a entrega anterior.");
        sessionStorage.setItem(pendingKey, command.request_id);
        clear(proof);
      }
      const data = await api(endpoint, command ? { method: "POST", body: command } : {});
      if (disposed || current !== generation) return;
      revision = data.seq;
      chart?.dispose();
      chart = null;
      if (!delivery(data, command)) {
        clear(status, "Ações suspensas até a conferência da entrega.");
        return;
      }
      if (announced > revision) return;
      if (!monitor && !emergencyOnly && !closeCalendar) chart = simulationCharts(data, "Curva de patrimônio da simulação", priceSelection);
      draw(data);
      chart?.draw();
      const last = data.events.at(-1);
      const receipt = last ? `${eventScope(last)} · ${stateLabel[last.state] ?? last.state}` : "Sem intenções";
      clear(status, `Revisão ${data.seq} · ${receipt}`);
    } catch (error) {
      if (disposed || current !== generation) return;
      chart?.dispose();
      chart = null;
      clear(content);
      if (command) {
        if ([400, 409, 422].includes(error.status) && command.action !== "block_delivery") {
          // Recusa explícita do serviço para este comando. Não houve aceite.
          if (command.action.startsWith("chart.")) {
            clear(proof, errorBox(error), "Ordem recusada. Confira novamente os níveis do gráfico.");
            pending = true;
          } else if (command.action === "expire") {
            clear(proof, errorBox(error), "Vencimento ainda sem confirmação; conferindo o diário.");
            pending = true;
          } else if (["protect", "plan_exits", "plan_stops", "apply_exit_preset"].includes(command.action)) {
            clear(proof, errorBox(error), "Proteção recusada. Consulte a última situação confirmada; os níveis propostos não foram aplicados.");
            pending = true;
          }
          if (sessionStorage.getItem(pendingKey) === command.request_id) sessionStorage.removeItem(pendingKey);
        } else {
          // Uma resposta perdida permite apenas consultar a prova. Não repetir o POST.
          pending = true;
        }
      }
      clear(status, errorBox(error), "Releia o diário para verificar o resultado. Nenhuma ação será repetida automaticamente.");
    } finally {
      busy = false;
      reload.disabled = !connected && !failed;
      content.inert = !connected;
      const reloadNeeded = pending || announced > revision;
      announced = 0;
      if (reloadNeeded && connected && !disposed) {
        pending = false;
        load();
      }
    }
  }

  function draw(data) {
    dropRobotTimers();
    if (monitor) {
      drawMonitor(content, data, monitor, robotTimers);
      return;
    }
    if (closeCalendar) {
      clear(content,
        h("div", { class: "toolbar" }, h("strong", {}, "Diário SIM · conta 11 · QA · UTC · todas as revisões até a atual"),
          h("button", { onclick: closeCalendar }, "Voltar ao histórico da conta")),
        dailyReport(data, false),
        h("p", {}, `${data.reconciled ? "Saldo SIM" : "Último saldo confirmado"} ${fmt.num(data.balance)} · `,
          h("a", { href: "#/performance", onclick: () => sessionStorage.setItem("mt5p.performanceTab", "simulacao") },
            "Conferir saldo e curvas em Performance")),
        trace(data));
      return;
    }
    if (!interactive) {
      clear(content, h("a", { href: "#/operar" }, "Voltar a Operar"), report(data, chart));
      return;
    }
    const wallet = selectedWallet;
    const own = data.intents.filter(i => walletId(i) === wallet);
    const allocation = data.portfolios?.find(p => p.wallet === wallet) ??
      (wallet === 1 ? data : { reserved: 0, exposure: 0 });
    const select = h("select", { "aria-label": "Carteira simulada" },
      [1, 2].map(id => {
        const portfolio = data.portfolios?.find(p => p.wallet === id);
        const suffix = portfolio?.profile ? " · " + portfolio.profile.code + (portfolio.archived ? " · arquivada" : "") : "";
        return h("option", { value: String(id) }, "Carteira " + id + suffix);
      }));
    select.value = String(wallet);
    select.addEventListener("change", () => {
      if (busy || disposed || !connected || data.seq !== revision) return;
      selectedWallet = Number(select.value);
      draw(data);
      content.querySelector('[aria-label="Carteira simulada"]').focus();
    });
    const uncertain = data.intents.some(i => i.state === "INCERTA");
    const waiting = (data.deployments ?? []).filter(r => data.pending_ownership?.includes(r.deployment_id));
    const locked = data.halted || uncertain || waiting.length > 0;
    const exitPending = data.intents.some(i => i.state === "INCERTA" && i.exit_price != null);
    function act(action, intent, params = {}) {
      if (disposed || busy || !connected || data.seq !== revision || wallet !== selectedWallet) return;
      const scope = ["chart.quote", "robot.restart", "robot.pause_batch", "halt", "resume", "mark", "block_delivery"].includes(action) ? data.scope : walletScope(wallet);
      load({ scope, expected_seq: data.seq, request_id: crypto.randomUUID(),
        action, ...(intent ? { intent_id: intent } : {}), ...params });
    }
    function legControl(item, leg) {
      if (uncertain || !leg.remaining) return null;
      const close = h("button", { type: "button", onclick: async () => {
        close.disabled = true;
        const ok = await confirmDialog(`SIMULAÇÃO · conta 11 · QA · carteira ${wallet} · SIM · revisão ${data.seq}. ` +
          `Encerrar ${item.side} · posição ${item.position_id} · saída ${leg.number} · volume ${leg.remaining} · preço ${data.mark}. ` +
          `O stop ${leg.stop ?? item.protection.stop} e o alvo ${leg.price} deixam de valer para esse volume. ` +
          `Intenção ${item.intent_id}.`);
        if (!close.isConnected) return;
        close.disabled = false;
        if (ok) act("exit_leg", item.intent_id, { leg_number: leg.number });
      } }, `Encerrar saída ${leg.number}`);
      return close;
    }
    function emergency(action, label, targets) {
      const disabled = uncertain || targets.length === 0 || (action === "exit_scope" && allocation.reserved > 0);
      const trigger = h("button", { disabled, onclick: () => {
        const cancel = h("button", { autofocus: true, onclick: () => prompt.close() }, "Voltar");
        const prompt = h("dialog", { "aria-label": label, onclose: () => { prompt.remove(); if (trigger.isConnected) trigger.focus(); } },
          h("h2", {}, label),
          h("p", {}, `SIMULAÇÃO · conta 11 · QA · carteira ${wallet} · SIM · revisão ${data.seq}`),
          h("p", {}, action === "exit_scope" ? `Preço simulado de saída ${fmt.num(data.mark)}. As entradas continuarão bloqueadas.`
            : "Cancelar apenas o volume pendente. As posições abertas e suas proteções serão mantidas."),
          h("ul", {}, targets.map(i => h("li", {},
            `${i.side} · ${action === "exit_scope" ? "posição " + i.position_id + " · volume " + i.open : "pendente " + i.pending} · intenção ${i.intent_id}`))),
          h("div", { class: "toolbar" }, cancel, h("button", { onclick: () => {
            prompt.close();
            act(action);
          } }, "Confirmar na carteira simulada")));
        content.append(prompt);
        prompt.showModal();
      } }, label);
      return trigger;
    }
    if (emergencyOnly) {
      const totals = [1, 2].map(id => {
        const entries = data.intents.filter(i => walletId(i) === id);
        const sum = key => entries.reduce((n, i) => n + i[key], 0);
        return h(id === wallet ? "strong" : "span", {},
          `Carteira ${id} · pendente ${sum("pending")} · posição ${sum("open")}`);
      });
      const lastBlock = data.events.findLast(e => e.state === "BLOQUEADA");
      clear(content,
        h("p", { role: "status", class: "notice" }, data.halted
          ? `Bloqueio confirmado nas duas carteiras · revisão ${lastBlock.seq} · pedido ${lastBlock.command.request_id}`
          : "Sem bloqueio de emergência. Bloquear impede novas entradas e preserva pendências, posições abertas e proteções existentes."),
        h("p", { class: "hint" }, `Diário local SIM · conta 11 · QA · revisão ${data.seq} · 2 carteiras · não atua no MT5`),
        !data.halted && h("button", { onclick: () => act("halt") }, "Bloquear novas entradas nas duas carteiras de SIM"),
        h("p", {}, `Conta · reservado ${fmt.num(data.reserved)} · exposição ${fmt.num(data.exposure)}`),
        totals.map(line => h("p", {}, line)),
        uncertain && h("p", { class: "notice", role: "alert" },
          "Resultado incerto. Confira o recibo na boleta de simulação antes de cancelar ou encerrar."),
        waiting.length > 0 && h("p", { class: "notice" }, "Há Experts com posse em conferência."),
        data.halted && h("label", {}, "Escopo para cancelar e encerrar ", select),
        data.halted && h("div", { class: "toolbar" },
          emergency("cancel_scope", "Cancelar pendências da carteira", own.filter(i => i.pending)),
          emergency("exit_scope", "Encerrar posições da carteira", own.filter(i => i.open))),
        data.halted && h("p", { class: "hint" },
          "Cancele primeiro as pendências da carteira selecionada. O bloqueio continua até liberação na boleta de simulação."));
      return;
    }
    const limit = allocation.limit ?? data.risk_limit;
    const committed = data.wallet_commitments[walletScope(wallet)];
    const cap = number(limit, committed, data.risk_limit);
    const apply = h("button", { type: "submit", disabled: true }, "Revisar limite");
    const feedback = h("span", { class: "hint", role: "status" });
    cap.addEventListener("input", () => {
      apply.disabled = uncertain || !cap.validity.valid || cap.valueAsNumber === limit;
      cap.setAttribute("aria-invalid", String(!cap.validity.valid));
      feedback.textContent = cap.validity.valid ? "" : `Informe um inteiro de ${committed} a ${data.risk_limit}.`;
    });
    const budget = h("form", { class: "toolbar", onsubmit: async event => {
      event.preventDefault();
      if (apply.disabled) return;
      const next = cap.valueAsNumber, snapshot = generation;
      if (await confirmDialog(`SIMULAÇÃO · conta 11 · QA · carteira ${wallet} · revisão ${data.seq}. Alterar o limite diário da carteira de ${limit} para ${next}? Já comprometido ${committed}. O limite da conta permanece ${data.risk_limit}.`)) {
        if (snapshot === generation && cap.isConnected) act("wallet_limit", null, { limit: next });
        else if (!disposed && connected) clear(status, "A simulação mudou. Confira o saldo e revise o limite novamente.");
      }
    } }, h("label", {}, "Limite da carteira ", cap), apply,
    feedback, h("span", { class: "hint" }, `Vigente ${limit} · Comprometido ${committed} · disponível na carteira ${fmt.num(allocation.available ?? data.remaining)} · mínimo ${committed}, máximo ${data.risk_limit}`));
    const currentMax = allocation.max_volume ?? 5;
    const mandatory = allocation.require_stop ?? false;
    const maxVolume = number(currentMax, 1, 5);
    const requireStop = h("input", { type: "checkbox", checked: mandatory });
    const reviewRules = h("button", { type: "submit", disabled: true }, "Revisar regras");
    const rulesFeedback = h("span", { class: "hint", role: "status" });
    const rulesPanel = h("details", {},
      h("summary", {}, "Regras de volume e proteção"),
      h("p", {}, "Conta simulada 11 · QA. O máximo considera pendências e posições abertas desta carteira, inclusive em lados opostos."),
      h("form", { class: "toolbar", oninput: checkRules, onsubmit: async event => {
        event.preventDefault();
        if (reviewRules.disabled) return;
        const next = maxVolume.valueAsNumber, required = requireStop.checked, version = generation;
        const choice = value => value ? "obrigatório" : "opcional";
        const question = `SIMULAÇÃO · conta 11 · QA · carteira ${wallet} · revisão ${data.seq}. ` +
          `Volume máximo de ${currentMax} para ${next}. Stop de ${choice(mandatory)} para ${choice(required)}. ` +
          "As duas regras continuam em vigor após reiniciar a simulação.";
        if (!await confirmDialog(question)) return;
        if (version === generation && maxVolume.isConnected) {
          act("wallet_rules", null, { max_volume: next, require_stop: required });
        } else if (!disposed && connected) {
          clear(status, "A simulação mudou. Confira novamente as regras.");
        }
      } }, h("label", {}, "Volume máximo ", maxVolume),
      h("label", {}, requireStop, " Exigir stop desde a entrada"), reviewRules, rulesFeedback));
    function checkRules() {
      const invalid = !maxVolume.validity.valid;
      const message = invalid ? "Informe um volume inteiro de 1 a 5."
        : allocation.volume_used > maxVolume.valueAsNumber ? "A carteira já utiliza um volume maior."
        : requireStop.checked && allocation.unprotected ? "Há pendência ou posição sem proteção nesta carteira." : "";
      maxVolume.setAttribute("aria-invalid", String(invalid));
      clear(rulesFeedback, message);
      reviewRules.disabled = uncertain || !!message ||
        (maxVolume.valueAsNumber === currentMax && requireStop.checked === mandatory);
    }
    const side = h("select", {}, h("option", { value: "compra" }, "Compra"), h("option", { value: "venda" }, "Venda"));
    const quantity = number(1, 1, 5);
    const preview = h("p", { class: "hint", role: "status" });
    const previewContext = h("p", { class: "hint" });
    const riskPreview = h("section", { class: "sim-reservation-review", "aria-label": "Revisão antes da reserva" },
      h("h3", {}, "Revisão antes da reserva"), previewContext, preview);
    const reserve = h("button", { type: "submit", class: "primary" }, "Reservar na simulação");
    const planned = h("input", { type: "checkbox" });
    const initialStop = number(95, data.min_price, data.max_price);
    const initialTarget = number(105, data.min_price, data.max_price);
    const estimate = h("span", { role: "status", class: "hint" });
    const protectionPanel = h("fieldset", { hidden: true, disabled: true },
      h("legend", {}, "Proteção proposta de SIM"),
      h("p", {class:"hint"}, "Os níveis só se tornam vigentes para o volume efetivamente executado e confirmado."),
      h("div", { class: "toolbar" }, h("label", {}, "Stop inicial ", initialStop),
        h("label", {}, "Alvo inicial ", initialTarget), estimate),
      h("p", { class: "hint" }, "O primeiro nível atingido cancela o saldo de entrada e encerra o volume aberto ao preço informado. A saída pode ultrapassar o nível. A reserva considera o pior preço de SIM."));
    let levels = null, validLevels = false, fetching = false;
    function showLevels() {
      protectionPanel.hidden = protectionPanel.disabled = !planned.checked;
      validLevels = false;
      if (!planned.checked) return;
      if (!levels) {
        clear(estimate, "Consultando níveis da simulação…");
        return;
      }
      const find = (kind, input) => {
        const level = levels[side.value].find(l => l.kind === kind && l.price === input.valueAsNumber);
        const choice = level?.results.find(r => r.volume === quantity.valueAsNumber);
        return choice && { ...choice, distance: level.distance };
      };
      const stop = find("stop", initialStop), target = find("target", initialTarget);
      validLevels = !!stop && !!target;
      clear(estimate, validLevels
        ? `Líquido estimado nos níveis · stop ${fmt.signed(stop.net)} · alvo ${fmt.signed(target.net)}` +
          ` · distância em ticks de SIM até o stop ${stop.distance} e até o alvo ${target.distance}`
        : "Confira o volume e o lado dos níveis em relação à entrada.");
    }
    planned.addEventListener("change", async () => {
      showPreview();
      if (!planned.checked || levels || fetching) return;
      fetching = true;
      try {
        levels = await api(endpoint + "/levels");
        if (planned.isConnected) showPreview();
      } catch {
        if (planned.isConnected) clear(estimate, "Prévia indisponível. Desmarque e marque a proteção para consultar novamente.");
      } finally { fetching = false; }
    });
    side.addEventListener("change", () => {
      initialStop.value = side.value === "compra" ? 95 : 105;
      initialTarget.value = side.value === "compra" ? 105 : 95;
      showPreview();
    });
    for (const input of [initialStop, initialTarget]) input.addEventListener("input", () => showPreview());
    const showPreview = () => {
      showLevels();
      const row = (allocation.previews ?? data.previews).find(value => value.volume === quantity.valueAsNumber);
      reserve.disabled = locked || !row?.allowed || (planned.checked && !validLevels) || (mandatory && !planned.checked);
      previewContext.textContent = `SIM · conta 11 QA · carteira ${wallet} · revisão ${data.seq} · ${side.value} · ${quantity.valueAsNumber || "—"} unidade(s) · entrada fictícia ${fmt.num(data.entry)} · disponibilidade da conta compartilhada agora ${fmt.num(data.remaining)} · reserva vigente da conta ${fmt.num(data.reserved)} · prazo de aceite 5 s. A reserva não é execução.`;
      preview.textContent = !row ? "Informe uma quantidade inteira entre 1 e 5."
        : `Comissão de ida e volta ${fmt.num(row.fees)} · reserva ${fmt.num(row.reservation)} (${fmt.num(row.risk_pct)}% do capital inicial da conta) · apenas projetada · `
          + (row.wallet_risk_pct == null ? "" : `${fmt.num(row.wallet_risk_pct)}% do capital da carteira · `)
          + (row.reason ?? (row.remaining < 0 ? "volume acima do limite disponível" : `limite após esta reserva ${fmt.num(row.remaining)} (efetivo para a carteira)`))
          + (row.allowed ? ` · conta compartilhada após a reserva ${fmt.num(data.remaining - row.reservation)}` : "")
          + (mandatory && !planned.checked ? " · Stop obrigatório. Marque Proteger desde a primeira execução." : "");
    };
    quantity.addEventListener("input", showPreview);
    showPreview();
    const enter = h("form", { class: "toolbar", onsubmit: event => {
      event.preventDefault();
      showPreview();
      if (!reserve.disabled) act("reserve", crypto.randomUUID(), { side: side.value, volume: quantity.valueAsNumber,
        ...(planned.checked ? { stop: initialStop.valueAsNumber, target: initialTarget.valueAsNumber } : {}) });
    } }, h("label", {}, "Lado ", side), h("label", {}, "Volume ", quantity),
      h("label", {}, planned, " Proteger desde a primeira execução"), protectionPanel, riskPreview, reserve);
    const mark = number(data.mark ?? data.entry, data.min_price, data.max_price);
    mark.setAttribute("aria-label", "Cotação fictícia de SIM");
    const changeMark = h("form", { class: "toolbar", onsubmit: event => {
      event.preventDefault();
      act("mark", null, { price: mark.valueAsNumber });
    } }, h("label", {}, "Cotação fictícia de SIM ", mark),
      h("button", { type: "submit" }, "Marcar posições abertas"));
    const deadlineViews = new Map();
    const active = own.filter(i => i.pending || i.open).reverse().map(i => {
      const qty = number(i.pending || i.open, 1, 5);
      const price = number(i.entry_price ?? data.entry, data.min_price, data.max_price);
      const button = (action, label, disabled = false) => h("button", { type: "button", disabled, onclick: () => {
        const params = {};
        if (["fill", "lose_ack", "amend", "exit", "lose_exit_ack"].includes(action)) {
          if (!qty.reportValidity()) return;
          params.volume = qty.valueAsNumber;
        }
        if (action === "exit" || action === "lose_exit_ack") {
          if (!price.reportValidity()) return;
          params.price = price.valueAsNumber;
        }
        act(action, i.intent_id, params);
      } }, label);
      const controls = [];
      const entryControls = [];
      const robot = i.deployment_id && data.deployments?.find(r => r.deployment_id === i.deployment_id);
      const validUntil = robot && robot.observed_at + robot.pulse_ms;
      const outside = robot?.entry_calendar && !data.entry_windows?.[i.deployment_id];
      const blocked = () => locked || (i.deployment_id &&
        (!robot || outside || data.deployment_status[i.deployment_id] !== "ATIVO" || validUntil <= Date.now()));
      if (i.state === "INCERTA") controls.push(button("reconcile", "Conferir recibo"));
      else if (!uncertain && i.pending) {
        if (i.chart) {
          controls.push(h("span", {}, `Gráfico SIM · ${i.chart.kind} · entrada ${i.chart.level}` +
            (i.chart.limit_price == null ? "" : ` · limite ${i.chart.limit_price}`) +
            (i.expires_at == null ? " · até cancelar" : ` · vence ${timestamp(i.expires_at)} UTC`)));
        } else if (i.state === "GRAVADA") {
          const accept = button("accept", "Simular aceite", true);
          const reject = button("reject", "Simular recusa", true);
          const countdown = h("span", {class:"notice", "aria-label":"Prazo de aceite", tabindex:"0"}, "Conferindo o relógio do serviço…");
          entryControls.push(accept);
          deadlineViews.set(i.intent_id, {countdown, accept, reject, blocked});
          controls.push(h("span", {}, `Aceite até ${timestamp(i.expires_at)} UTC`), countdown, accept, reject);
        } else {
          const amend = !i.deployment_id && i.state === "ACEITA" && button("amend", "Alterar volume");
          const fill = button("fill", "Simular execução");
          const lost = button("lose_ack", "Simular perda de confirmação");
          entryControls.push(fill, lost);
          const note = h("span", { role: "status", class: "hint" });
          const previewChange = () => {
            const row = data.previews.find(value => value.volume === qty.valueAsNumber);
            fill.disabled = lost.disabled = blocked() || !row || row.volume > i.pending;
            if (amend) {
              const option = data.amendments?.[i.intent_id]?.find(value => value.volume === qty.valueAsNumber);
              amend.disabled = locked || !option?.allowed;
              note.textContent = !option ? "Informe uma quantidade inteira entre 1 e 5."
                : row.volume === i.pending ? "Quantidade igual ao saldo pendente."
                : option.reason ? option.reason
                : option.remaining < 0 ? "Alteração acima do limite disponível da carteira."
                : `Nova reserva ${fmt.num(option.reservation)} · disponível após alteração ${fmt.num(option.remaining)}` +
                  ` · comissão de ida e volta ${fmt.num(option.fees)} · ${fmt.num(option.risk_pct)}% da conta` +
                  (option.wallet_risk_pct == null ? " · percentual da carteira sem capital informado"
                    : ` · ${fmt.num(option.wallet_risk_pct)}% da carteira`) +
                  (option.protection ? ` · stop a ${option.protection.stop_distance} ticks, líquido ${fmt.signed(option.protection.stop_net)}` +
                    ` · alvo a ${option.protection.target_distance} ticks, líquido ${fmt.signed(option.protection.target_net)}` : " · sem proteção");
            } else {
              note.textContent = !row || row.volume > i.pending
                ? `Informe uma quantidade inteira de 1 a ${i.pending}.` : "";
            }
          };
          qty.addEventListener("input", previewChange);
          previewChange();
          controls.push(h("label", {}, "Quantidade ", qty), amend, fill, note,
            h("fieldset", {class:"sim-failure-lab"}, h("legend", {}, "Ensaios de falha (SIM)"), lost));
        }
        if (i.deployment_id) {
          const warning = h("span", { role: "status", class: "hint" });
          const guard = () => {
            for (const control of entryControls) control.disabled = true;
            warning.textContent = outside ? "Fora da janela de entrada. O cancelamento continua disponível."
              : "Entrada do Expert bloqueada. Confira o estado e o sinal de vida.";
          };
          controls.push(warning);
          if (blocked()) guard();
          else robotTimers.push(setTimeout(guard, Math.max(0, validUntil - Date.now())));
        }
        controls.push(button("cancel", "Cancelar saldo pendente"));
      } else if (!uncertain && i.open) {
        qty.max = i.open;
        controls.push(h("label", {}, "Quantidade ", qty),
          h("label", {}, "Preço de saída ", price), button("exit", "Simular saída"),
          h("fieldset", {class:"sim-failure-lab"}, h("legend", {}, "Ensaios de falha (SIM)"), button("lose_exit_ack", "Simular perda de confirmação da saída")));
        const buy = i.side === "compra";
        const low = Math.min(i.entry_price ?? data.entry, data.mark) - 1;
        const high = Math.max(i.entry_price ?? data.entry, data.mark) + 1;
        if (low >= data.min_price && high <= data.max_price) {
          if (i.protection?.legs?.some(leg => leg.management && leg.remaining)) {
            controls.push(h("p", { class: "hint" }, "Plano protegido até encerrar as saídas com gestão ativa."));
          } else controls.push(partialForm(data, i, wallet, act), presetControls(data, i, wallet, act));
          if (!i.chart && !i.protection?.legs) {
            const lower = number(Math.min(low, data.entry - 5), data.min_price, low);
            const upper = number(Math.max(high, data.entry + 5), high, data.max_price);
            const [stop, target] = buy ? [lower, upper] : [upper, lower];
            if (i.protection) {
              stop.value = i.protection.stop;
              target.value = i.protection.target;
            }
            controls.push(h("form", { class: "toolbar", onsubmit: event => {
              event.preventDefault();
              act("protect", i.intent_id, { stop: stop.valueAsNumber, target: target.valueAsNumber });
            } }, h("strong", {}, "Níveis propostos (não aplicados até a confirmação)"),
            h("label", {}, "Stop ", stop), h("label", {}, "Alvo ", target),
            h("button", { type: "submit" }, i.protection ? "Alterar proteção" : "Aplicar proteção")));
          }
        } else controls.push(h("span", {}, "Cotação no limite de SIM. Sem espaço para stop e alvo."));
      }
      const state = i.state === "CANCELADA" && i.open ? "Saldo cancelado" : stateLabel[i.state] ?? i.state;
      const covered = i.protection?.legs
        ? i.protection.legs.reduce((n, leg) => n + (leg.stop != null || i.protection.stop != null ? leg.remaining : 0), 0)
        : i.protection?.stop != null ? i.open : 0;
      const protectionReceipt = data.events.findLast(e => e.intent?.intent_id === i.intent_id &&
        e.intent.protection && e.intent.open > 0 && (e.state === "PROTEGIDA" || e.deal || e.command.action === "tighten_stop"));
      const protectionState = i.state === "INCERTA" ? "Proteção desconhecida · confirmação pendente"
        : !i.protection ? "Sem proteção vigente"
        : !i.open ? "Proteção proposta · aguarda execução confirmada"
        : covered < i.open || i.pending > 0 ? "Proteção parcialmente aplicada"
        : "Proteção vigente";
      const protectionNotice = h("section", {class:"notice", "aria-label":"Estado confirmado da proteção"},
        h("strong", {}, protectionState),
        h("p", {class:"hint"}, i.state === "INCERTA" ? "O último estado confirmado não comprova a execução incerta."
          : `Volume com stop confirmado ${covered} de ${i.open} aberto(s) · pendente ${i.pending} (não executado).`),
        protectionReceipt && h("p", {class:"hint", style:"overflow-wrap:anywhere"}, `Recibo da revisão ${protectionReceipt.seq} · ${timestamp(protectionReceipt.time_msc)} UTC · pedido ${protectionReceipt.command.request_id}`));
      return h("section", {dataset:{simIntent:i.intent_id}}, h("h3", {}, `${i.side} · ${state} · pendente ${i.pending} · posição aberta ${i.open}`),
        h("p", { class: "hint" }, `Intenção ${i.intent_id} · ordem ${i.order ?? "aguardando"} · flutuante ${fmt.signed(i.floating)}`),
        i.deployment_id && h("p", {}, `Expert simulado · magic ${i.magic} · implantação ${i.deployment_id}`),
        protectionNotice,
        !i.open && i.protection && h("p", {}, `Stop ${i.protection.stop ?? "—"} · alvo ${i.protection.target ?? "—"} · aguardando execução`),
        i.open > 0 && i.state !== "INCERTA" && h("p", {}, i.protection?.legs?.[0]?.stop != null
          ? `Stops individuais · volume protegido ${covered}`
          : i.protection
            ? `Stop ${i.protection.stop ?? "—"} · alvo ${i.protection.target ?? "—"} · ${i.protection.stop == null ? "volume sem stop" : "volume protegido"} ${i.open}`
          : i.pending ? "Cancele ou execute o saldo pendente para proteger a posição." : "Posição sem proteção."),
        i.open > 0 && i.protection?.preset && h("p", {}, `Preset aplicado · ${i.protection.preset.name} v${i.protection.preset.revision} · plano ${i.protection.preset.source_seq}`),
        !uncertain && i.open > 0 && i.protection?.legs && planChart(`Níveis da posição ${i.position_id}`, data, i, i.protection),
        i.open > 0 && i.protection?.legs && h("ul", {}, i.protection.legs.map(leg =>
          h("li", {}, `${describeLeg(leg)} · restante ${leg.remaining}`, " ", legControl(i, leg),
            !uncertain && management(data, i, leg, wallet, act)))),
        h("div", { class: "toolbar" }, controls));
    });
    const expiration = data.events.findLast(e => e.state === "EXPIRADA" && walletId(e.command) === wallet);
    const expiryReceipt = expiration && h("section", {class:"notice", tabindex:"-1", "aria-label":"Recibo de vencimento", dataset:{expiredIntent:expiration.intent?.intent_id}},
      h("strong", {}, "Prazo encerrado · Sem execução" + (expiration.released_reservation != null ? ` · ${fmt.num(expiration.released_reservation)} unidades liberadas` : " · reserva liberada")),
      h("p", {}, `Confirmado pelo serviço · revisão ${expiration.seq} · ${timestamp(expiration.time_msc)} UTC · reserva vigente da conta ${fmt.num(data.reserved)} · disponibilidade atual ${fmt.num(data.remaining)}`),
      h("p", {class:"hint",style:"overflow-wrap:anywhere"}, `Intenção ${expiration.intent.intent_id} · pedido ${expiration.command.request_id} · nenhuma posição criada por este vencimento.`),
      h("button", {onclick:()=>{reserve.focus({preventScroll:true});reserve.scrollIntoView({block:"center"});}}, "Preparar outra intenção"));
    clear(content, h("div", { class: "toolbar" }, h("label", {}, "Carteira da boleta ", select),
      h("strong", {}, `Carteira ${wallet} · reservado ${allocation.reserved} · exposição ${allocation.exposure}`)),
      h("p", { class: "hint" }, "As duas carteiras compartilham capital, limite diário, cotação, bloqueio de entradas e conciliação da conta. A boleta e as ações coletivas usam apenas a carteira selecionada. Abaixo, o relatório reúne a conta inteira."),
      !allocation.archived && chartTrading(data, wallet, own, act, chartState, locked),
      h("p", {}, `Boleta de ensaio manual · Entrada a ${data.entry} · tick e passo 1 · saída de ${data.min_price} a ${data.max_price} · comissão ${data.commission} por unidade a cada lado · reserva ${data.unit_risk} por unidade. Aceite em até 5 s.`),
      data.exposure > 0 && h("p", { class: "hint" }, "A proteção configurada cobre o volume ainda aberto. Cada cotação ou saída em SIM pode acionar o stop ou o alvo de outras posições. Cada alvo atingido encerra só o volume restante daquela saída. O stop único encerra todo o saldo. Vale o preço informado. Sem feed externo."),
      uncertain && !own.some(i => i.state === "INCERTA") &&
        h("p", { class: "notice" }, "Selecione a carteira " + walletId(data.intents.find(i => i.state === "INCERTA")) + " para conferir o recibo pendente."),
      h("p", {}, `Limite de risco ${data.risk_limit} · Conta simulada · reservado ${data.reserved} · exposição ${data.exposure}`),
      h("p", { class: "hint" }, `Perdas realizadas no dia UTC ${fmt.num(data.daily_loss)} · disponível ${fmt.num(data.remaining)}`),
      waiting.length > 0 && h("p", { class: "notice", role: "alert" },
        "Entradas suspensas na conta. Confira o recibo de posse em Experts simulados da carteira. " +
        waiting.map(r => `Carteira ${walletId(r)} · ${r.name}`).join(" / ")),
      allocation.max_volume != null && h("p", { class: "hint" },
        `Volume comprometido ${allocation.volume_used} de ${currentMax} · stop ${mandatory ? "obrigatório" : "opcional"}`),
      uncertain && h("p", { class: "notice", role: "alert" }, exitPending
        ? "Saída incerta. A posição e a exposição continuam no último valor confirmado. Confira o recibo antes de agir."
        : "Execução incerta. As reservas continuam retidas até a conferência do recibo."),
      data.halted && h("p", { class: "notice" }, "Entradas bloqueadas. Pendências e posições exigem tratamento separado."),
      h("div", { class: "toolbar" }, !allocation.archived && enter, h("button", { disabled: data.halted && uncertain,
        onclick: () => act(data.halted ? "resume" : "halt") }, data.halted ? "Liberar entradas simuladas" : "Bloquear entradas simuladas")),
      data.halted && h("div", { class: "toolbar" },
        emergency("cancel_scope", "Cancelar pendências da carteira", own.filter(i => i.pending)),
        emergency("exit_scope", "Encerrar posições da carteira", own.filter(i => i.open))),
      expiryReceipt, active,
      h("h3", {}, "Configuração da carteira · independente da intenção"),
      walletSetup(data, allocation, wallet, own, act, uncertain),
      !allocation.archived && [budget, rulesPanel, robotPanel(data, wallet, act, robotPanels, robotTimers)],
      data.exposure > 0 && !uncertain && changeMark, h("p", {}, h("a", { href: "#/performance", onclick: () => sessionStorage.setItem("mt5p.performanceTab", "simulacao") }, "Abrir simulação em Performance")), report(data, chart));
    if (focusAfterExpire && expiration?.intent.intent_id === focusAfterExpire) {
      expiryReceipt?.focus({preventScroll:true});
      focusAfterExpire = null;
    }
    if (!uncertain) followDeadlines(data, deadlineViews);
  }
  function followDeadlines(data, views) {
    const deadlines = data.intents.filter(i=>i.state==="GRAVADA" && !i.chart);
    if (!deadlines.length) return;
    const epoch = deadlineEpoch;
    let observed = null, at = 0;
    const valid = () => !disposed && connected && epoch === deadlineEpoch && data.seq === revision && content.isConnected;
    const schedule = (fn, delay) => robotTimers.push(setTimeout(fn,delay));
    const paint = (now, unknown = false) => {
      for (const i of deadlines) {
        const view = views.get(i.intent_id);
        if (!view) continue;
        const left = unknown ? 0 : Math.max(0, i.expires_at-now);
        view.countdown.textContent = unknown ? "Confirmação do relógio pendente · releia o diário."
          : left ? `Restam aproximadamente ${Math.ceil(left/1000)} s · reserva vigente`
          : "Prazo encerrado na contagem · confirmação do serviço pendente.";
        view.accept.disabled = unknown || !left || view.blocked();
        view.reject.disabled = unknown || !left;
      }
    };
    function tick() {
      if (!valid()) return;
      const eligible = deadlines.filter(i => expirationAttempts.get(i.intent_id) !== data.seq);
      const now = observed + performance.now() - at;
      paint(now);
      const due = eligible.find(i => observed >= i.expires_at);
      if (due && !busy && !sessionStorage.getItem(pendingKey)) {
        // Só uma observação do relógio do serviço pode solicitar o vencimento.
        // O próprio POST verifica o prazo, escopo, revisão e idempotência.
        expirationAttempts.set(due.intent_id,data.seq);
        if (document.activeElement === document.body || document.activeElement?.closest("[data-sim-intent]")?.dataset.simIntent === due.intent_id)
          focusAfterExpire = due.intent_id;
        load({action:"expire", scope:due.scope ?? walletScope(walletId(due)), intent_id:due.intent_id,
          expected_seq:data.seq, request_id:crypto.randomUUID()});
        return;
      }
      if (!eligible.length) return;
      if (eligible.some(i => now >= i.expires_at)) schedule(readClock, 160);
      else schedule(tick, 200);
    }
    async function readClock() {
      if (!valid()) return;
      try {
        const clock = await api(endpoint + "/clock");
        if (!valid()) return;
        if (!Number.isFinite(clock.now_msc)) throw new Error("Relógio indisponível");
        observed = clock.now_msc;
        at = performance.now();
        tick();
      } catch {
        if (valid()) paint(0,true);
      }
    }
    readClock();
  }
  function suspend(message) {
    if (monitor || emergencyOnly) { dropRobotTimers(); clear(content); }
    generation++;
    connected = false;
    reload.disabled = true;
    content.inert = true;
    clear(status, message);
  }
  let failed = false;
  const offStatus = ws.onStatus(state => {
    if (!state.connected) {
      if (failed) reload.disabled = true;
      if (connected || failed || revision < 0) suspend("Diário desconectado. Ações bloqueadas até a releitura.");
      failed = false;
    } else if (!connected && !failed) {
      connected = true;
      load();
    }
  });
  function onEvent(message) {
    if (message.type === "error" || message.type === "unavailable") {
      failed = true;
      suspend("Diário indisponível. Confira a integridade da cópia e use Reler diário para reconectar.");
      clear(content);
      reload.disabled = false;
    } else if (message.gap || message.type === "gap") {
      load();
    } else if (message.seq > revision) {
      if (busy) announced = Math.max(announced, message.seq);
      else load();
    }
  }
  let offEvents = ws.subscribe("intents:simulacao", onEvent);
  return () => { disposed = true; dropRobotTimers(); chart?.dispose(); offEvents(); offStatus(); };
}

export function simulationDetails(interactive = false) {
  const panel = h("div");
  const details = h("details", { class: "card section" },
    h("summary", {}, interactive ? "Boleta de simulação · ambiente isolado · Negociar no gráfico SIM" : "Calendário da simulação · UTC · diário independente do período da conta"), panel);
  let cleanup;
  details.ontoggle = () => {
    cleanup?.();
    const back = () => {
      details.open = false;
      details.querySelector("summary").focus();
    };
    cleanup = details.open ? simulationPanel(panel, interactive, null, false, interactive ? null : back) : null;
  };
  return { element: details, dispose() { details.ontoggle = null; cleanup?.(); } };
}

export function simulationDossier(root, query) {
  const seq = query.get("sim_seq");
  const digest = query.get("digest");
  const body = h("div", {}, "Conferindo a revisão…");
  const back = h("a", { href: "#/performance", onclick: () => sessionStorage.setItem("mt5p.performanceTab", "simulacao") },
    "Voltar à simulação atual em Performance");
  clear(root, h("h1", {}, "Dossiê da simulação"), h("div", { class: "toolbar" }, back,
    h("a", { href: "#/dossie" }, "Novo dossiê")),
    h("p", { class: "hint" }, "Revisão congelada do diário local. O período global de Histórico não altera esta fotografia."), body);
  let disposed = false;
  let chart;
  const params = new URLSearchParams({ seq, digest });
  if (query.has("day")) params.set("day", query.get("day"));
  api(`${endpoint}/dossier?${params}`).then(data => {
    if (disposed) return;
    chart = simulationCharts(data, "Patrimônio no corte simulado");
    const signature = h("code", {"aria-label":"SHA-256 da revisão",style:"overflow-wrap:anywhere;user-select:all"}, data.digest);
    const copyStatus = h("span", {role:"status",class:"hint"});
    const copyDigest = h("button", {class:"link",onclick:async ()=>{
      try {
        await navigator.clipboard.writeText(data.digest);
        copyStatus.textContent="Identificador copiado.";
      } catch {
        const range=document.createRange();
        range.selectNodeContents(signature);
        const selection=window.getSelection();
        selection.removeAllRanges();
        selection.addRange(range);
        copyStatus.textContent="Identificador selecionado. Use Ctrl+C.";
      }
    }}, "Copiar SHA-256");
    clear(body, h("p", {}, `Revisão congelada ${data.seq} · ${timestamp(data.events.at(-1).time_msc)} UTC · SIM · conta 11 · QA · ${data.scope !== walletScope(1) ? "carteiras 1 e 2" : "carteira 1"}`),
      h("div", { class: "grid two" }, card("Resultado líquido no corte", h("strong", {class: fmt.signClass(data.performance?.summary?.net)}, fmt.signed(data.performance?.summary?.net))),
        card("Patrimônio no corte", h("strong", {}, fmt.num(data.equity)), h("p", {class:"hint"}, "Saldo confirmado " + fmt.num(data.balance)))),
      !data.reconciled && h("p", { class: "notice" }, "Execução incerta nesta revisão. Somente os negócios confirmados estão no saldo."),
      h("p", {}, `Reserva ${fmt.num(data.reserved)} · exposição ${fmt.num(data.exposure)} · entradas ${data.halted ? "bloqueadas" : "sujeitas à conferência do risco"}`),
      h("details", { open: true, class: "card" }, h("summary", {}, "Comprovação técnica da revisão"),
        h("p", { class: "hint" }, `Cenário sintético · ${data.events.length} eventos · diário local UTC`),
        h("p", {class:"hint"}, "SHA-256 · ", signature),
        h("div", {class:"toolbar"}, copyDigest, copyStatus), dossierDownload(data, params)),
      report(data, chart, true));
    chart?.draw();
  }).catch(error => { if (!disposed) clear(body, errorBox(error)); });
  return () => { disposed = true; chart?.dispose(); };
}


// Painel passivo. O histórico de SIM não representa implantações do terminal.
export function deploymentMonitor(compact = false) {
  const node = h("div");
  const selection = { compact, wallet: "", opened: new Set() };
  const element = h("details", { class: "card section" },
    h("summary", {}, compact ? "Resumo dos Experts simulados" : "Implantações simuladas · situação e histórico"), node);
  let cleanup;
  element.ontoggle = () => {
    cleanup?.();
    cleanup = element.open ? simulationPanel(node, false, selection) : null;
    if (!element.open) clear(node);
  };
  return { element, dispose() { element.ontoggle = null; cleanup?.(); } };
}

function decisionSummary(e) {
  const d = e.decision;
  return `Avaliação ${d.eligible ? "elegível" : "bloqueada"} · ${d.state} · v${d.preset_revision} · ${d.side} · ${timestamp(e.time_msc)} UTC · revisão ${e.seq}. ` +
    d.reasons.join(" ") + " Roteiro fictício sem sinal de mercado. A avaliação não reserva saldo.";
}

const controlLabel = {
  "robot.restore": "Recibo de posse", "robot.disconnected": "Interrupção simulada",
  "robot.start_reserved": "Início com reserva",
  "robot.stop_policy": "Política de parada",
  "robot.decision": "Avaliação",
  "robot.register": "Cadastro", "robot.start": "Pedido de início", "robot.pause": "Pedido de pausa",
  "robot.resume": "Pedido de retomada", "robot.stop": "Pedido de parada", "robot.ack": "Recibo simulado",
  "robot.reserve": "Reserva de entrada", "robot.heartbeat": "Sinal de vida", "robot.revision": "Revisão do preset",
  halt: "Bloqueio da conta", resume: "Liberação da conta"
};

function drawMonitor(content, data, selection, timers) {
  const { compact, opened } = selection;
  const rows = data.deployments || [];
  if (!rows.length) {
    clear(content, h("p", {}, "Nenhum Expert registrado na simulação."),
      h("a", { href: "#/operar" }, "Abrir Operar para registrar o roteiro"));
    return;
  }
  const grid = h("div", { class: compact ? "section" : "grid two section" });
  const select = h("select", { "aria-label": "Filtrar carteira dos Experts simulados" },
    h("option", { value: "" }, "Todas as carteiras"), [1, 2].map(n => h("option", { value: String(n) }, "Carteira " + n)));
  select.value = selection.wallet;
  const draw = () => {
    while (timers.length) clearTimeout(timers.pop());
    const cards = rows.filter(r => !selection.wallet || String(walletId(r)) === selection.wallet);
    const clocks = [];
    clear(grid, !cards.length && h("p", {}, "Sem implantação nessa carteira."), cards.map(r => {
      const uid = r.deployment_id;
      const row = data.deployment_summary[uid];
      const status = h("strong");
      const pulse = h("div", { class: "hint" });
      const card = h("section", { class: "card", "aria-label": "Painel de " + r.name, style: "overflow-wrap:anywhere" },
        status, pulse, h("p", {}, "Carteira " + walletId(r) + " · SIM · v" + r.preset_revision + " · " + r.fingerprint.slice(0, 10)),
        h("p", {}, `Posição ${row.open} · pendente ${row.pending} · exposição ${row.exposure} · reserva ${row.reserved}`),
        h("p", {}, "Caixa do dia UTC " + (row.cash == null ? "em conferência" : fmt.num(row.cash)) +
          " · " + timestamp(data.risk_day * 86400000).slice(0, 10)));
      clocks.push(now => {
        let state = data.deployment_status[uid];
        if (now < r.observed_at) state = "DESCONHECIDO";
        else if (now >= r.observed_at + r.pulse_ms) {
          if (["ATIVO", "FORA_DA_JANELA"].includes(state)) state = "DESCONHECIDO";
          if (["INICIANDO", "PAUSANDO", "RETOMANDO", "PARANDO"].includes(state)) state = "ERRO";
        }
        const bad = ["DESCONHECIDO", "TRAVADO", "ERRO"].includes(state);
        status.className = bad ? "bad" : "";
        status.textContent = (bad ? "⚠ " : "● ") + r.name + " · " + state;
        pulse.textContent = "Último sinal " + (r.heartbeat && now >= r.heartbeat
          ? Math.floor((now - r.heartbeat) / 1000) + " s atrás" : "indisponível");
      });
      if (!compact) {
        const history = h("details", { open: opened.has(uid) }, h("summary", {}, "Histórico de " + r.name),
          h("p", {}, "Implantação " + uid + " · inputs da revisão " + r.inputs_sha),
          h("p", {}, "Último recibo " + (r.receipt_id || "ausente") + " · pedido " + (r.control_id || "ausente")));
        history.ontoggle = () => {
          if (!history.isConnected) return;
          if (history.open) opened.add(uid); else opened.delete(uid);
          if (history.open && !history.querySelector("ol")) {
            const list = h("ol");
            let registered = false;
            for (const e of data.events) {
              if (e.deployment?.deployment_id === uid) registered = true;
              if (e.command.deployment_id !== uid && e.intent?.deployment_id !== uid &&
                  !(registered && ["halt", "resume"].includes(e.command.action))) continue;
              list.append(h("li", {}, timestamp(e.time_msc) + " UTC · " +
                (controlLabel[e.command.action] || stateLabel[e.state] || e.command.action) + " · " + e.state,
                e.decision && h("p", {}, decisionSummary(e)),
                e.command.action === "robot.reserve" && h("div", {}, e.intent.decision_id
                  ? "Pedido vinculado à avaliação " + e.intent.decision_id : "Pedido sem avaliação da mesma revisão"),
                e.deal && h("div", {}, `Negócio ${e.deal.ticket} · ordem ${e.deal.order} · posição ${e.deal.position_id}`),
                h("div", { class: "hint" }, "Pedido " + e.command.request_id)));
            }
            history.append(list);
          }
        };
        card.append(history);
      }
      return card;
    }));
    function tick() {
      const now = Date.now();
      clocks.forEach(update => update(now));
      timers[0] = setTimeout(tick, 1000);
    }
    tick();
  };
  select.onchange = () => { selection.wallet = select.value; draw(); };
  clear(content, compact ? h("a", { href: "#/robos" }, "Ver implantações em Robôs") : select,
    h("p", {}, "Risco máximo compartilhado " + data.risk_limit + " · disponível " + data.remaining +
      " · cenário fictício sem bateria, Tester ou DEMO. Caixa por data de negócio, com comissões."),
    grid, !compact && h("a", { href: `#/dossie?sim_seq=${data.seq}&digest=${data.digest}&day=${data.risk_day}` },
      "Abrir dossiê desta revisão"));
  draw();
}
