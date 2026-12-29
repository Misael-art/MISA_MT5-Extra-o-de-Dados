import { gradientInputs } from "../gradient_inputs.js";
import { comparisonNotice } from "../entry_modes.js";
import { connectionPath, selectTab, tabChoice } from "../destination.js";
import { detachableCurve } from "../reading_layout.js";
import { dailyExplorer, eventCursor, resultFormat } from "../observations.js";
import { equityTab } from "./equity.js";
import { simulationPanel } from "./simulation.js";
import { chartOptions, primaryChartButton, resultChartFrame, themeChart } from "../chart_frame.js";
import { comparisonChart } from "../result_charts.js";
import { orderColumns } from "./overview.js";
// Performance (§11.5, §14, §18.1.7). Cinco abas, incluindo o diário isolado da simulação:
// · Conta: fatos nativos da conta projetados em operações (collector.projection) com métricas de trade_analytics.stats
//   e METRIC_VERSION; filtros de origem (manual × automático), magics e ativos; curvas por magic que somam a consolidada.
// · Livro dos robôs: o livro de operações dos backtests (mt5x trades import|runs|trajectory|report|insights|simulate|
//   compare e trades calendar status|import), pelos mesmos serviços da CLI.
// · Ordens históricas: ordens finalizadas que o MT5 devolve em history_orders_get, gravadas com recibo próprio.
// A tela só formata e desenha; nenhum número é recalculado aqui (INV-9). Nada aqui envia, altera ou cancela ordens.
import { api, card, clear, cssVar, downloadCsv, errorBox, fmt, h, metric, table, toast, viewHeader } from "../core.js";

const PF_STATUS = { ok: "", defined: "", no_losses: "sem perdas", no_trades: "sem operações", invalid_pnl: "PnL inválido", legacy: "legado sem denominador" };
const COLORS = ["series0", "series1", "series2", "accent", "warn", "good", "bad", "ink2"];
const TABS = [["conta", "Conta"], ["patrimonio", "Patrimônio"], ["ordens", "Ordens históricas"], ["livro", "Livro dos robôs"], ["simulacao", "Simulação"]];
// ENUM_ORDER_STATE do MT5.
const ORDER_STATES = { 0: "iniciada", 1: "colocada", 2: "cancelada", 3: "parcial", 4: "executada", 5: "rejeitada", 6: "expirada",
  7: "pedido de inclusão", 8: "pedido de alteração", 9: "pedido de cancelamento" };

export function accountPicker(onChange, initial = "") {
  const select = h("select", { "aria-label": "Conta", onchange: () => { initial = select.value; onChange(initial); } });
  select.pin = value => {
    initial = value;
    if (value && !Array.from(select.options).some(option => option.value === value)) {
      const [login, server] = JSON.parse(value);
      select.append(h("option", { value }, `${login} · ${server}`));
    }
    select.value = value;
  };
  const automatic = h("option", { value: "" }, "Conta conectada ou única conta gravada");
  select.append(automatic);
  select.pin(initial);
  api("/api/facts/accounts").then(data => {
    clear(select, automatic, (data.accounts || []).map(a =>
      h("option", { value: JSON.stringify([a.login_text ?? a.login, a.server]) }, `${a.login_text ?? a.login} · ${a.server} (${a.deals} negócios gravados)`)));
    select.pin(initial);
  }).catch(() => { select.title = "Não foi possível reler a lista de contas."; });
  return select;
}

export function syncEvidence(sync) {
  if (!sync) return h("p", { class: "hint" }, "Esta base ainda não tem recibo de sincronização para a conta.");
  const receipt = `Última leitura registrada em ${fmt.dateTime(sync.observed_at_utc)} UTC`;
  const state = sync.state === "parcial" ? ` · ${fmt.int(sync.incomplete_count)} posição(ões) incompleta(s)` : "";
  const window = `Janela solicitada de ${fmt.dateTime(sync.window.from)} a ${fmt.dateTime(sync.window.to)}`;
  return h("p", { class: sync.state === "parcial" ? "hint warn" : "hint" },
    `${receipt} · ${fmt.int(sync.read)} deals recebidos${state}. ${window}.`);
}

// Correções de deals já gravados (account_facts): retransmissão idêntica não aparece; metadado fica no histórico;
// correção financeira pendente tira a operação dos totais até uma decisão com motivo (aplicar, rejeitar, reabrir).
const REVISION_STATES = { pendente: "pendente", aplicada: "aplicada", rejeitada: "rejeitada", substituida: "substituída", registrada: "metadado registrado" };
const DECISION_LABELS = { aplicar: "Aplicar correção", rejeitar: "Manter vigente", reabrir: "Reabrir" };
const FIELD_LABELS = { profit: "Lucro bruto", commission: "Comissão", fee: "Taxa", swap: "Swap", price: "Preço",
  time: "Horário", time_msc: "Horário (ms)", volume: "Volume", position_id: "Posição", magic: "Magic",
  order_ticket: "Ordem", symbol: "Ativo", type: "Tipo", entry: "Entrada/saída" };
const fieldNumber = new Intl.NumberFormat("pt-BR", { maximumFractionDigits: 20, useGrouping: false });
const fieldValue = (v) => v == null ? "ausente" : typeof v === "number" ? fieldNumber.format(v)
  : typeof v === "object" ? JSON.stringify(v) : String(v);
const fieldsText = (fields) => fields.map((f) => `${FIELD_LABELS[f.field] || f.field}: ${fieldValue(f.current_text ?? f.current)} → ${fieldValue(f.observed_text ?? f.observed)}`).join(" · ");

function impactText(label, { current, proposed }) {
  const value = (part, key) => part?.[key] == null ? "indisponível" : fmt.num(part[key]);
  return h("p", {}, `${label} · ${[["Lucro bruto", "gross"], ["Custos", "costs"], ["Líquido", "net"]]
    .map(([name, key]) => `${name} ${value(current, key)} → ${value(proposed, key)}`).join(" · ")}`);
}

export function revisionNotice(revs) {
  if (!revs || !revs.pending) return null;
  return h("div", { class: "notice bad", role: "status" },
    `${fmt.int(revs.pending)} correção(ões) financeira(s) de deals já gravados aguardam decisão. As operações afetadas estão fora dos totais, do ranking e do Calendário: o total não está conciliado.`);
}

function decisionDialog(revision, decision) {
  return new Promise((resolve) => {
    const reason = h("textarea", { rows: 3, maxlength: 500, "aria-label": "Motivo da decisão", placeholder: "Ex.: conferido no relatório do MT5 de 14/12" });
    const alreadyCurrent = decision === "aplicar" && !revision.fields.length;
    const ok = h("button", { class: "primary", value: "ok", disabled: true, onclick: () => dialog.close("ok") }, DECISION_LABELS[decision]);
    reason.addEventListener("input", () => { ok.disabled = alreadyCurrent || reason.value.trim().length < 3; });
    const dialog = h("dialog", { "aria-label": `${DECISION_LABELS[decision]} na revisão ${revision.id_text ?? revision.id}` },
      h("p", {}, `Conta ${revision.login_text ?? revision.login} · ${revision.server} · deal ${revision.ticket_text ?? revision.ticket}`),
      h("p", {}, `Origem ${revision.source} · recebida ${fmt.dateTime(revision.received_at)} UTC`),
      revision.sync_observed_at ? h("p", {}, `Leitura do terminal em ${fmt.dateTime(revision.sync_observed_at)} UTC`) : null,
      revision.fields.length ? h("ul", {}, revision.fields.map((field) => h("li", {}, fieldsText([field]))))
        : h("p", {}, alreadyCurrent ? "A observação coincide com o valor vigente. Use Manter vigente."
          : "A observação coincide com o valor vigente."),
      h("p", { class: "hint" }, "Estimativa do vigente para a proposta aplicada. Os totais afetados por pendências continuam suspensos."),
      impactText("Deal", revision.deal_impact),
      revision.impact.map((impact) => impactText(`Posição ${impact.position_id_text ?? impact.position_id}`, impact)),
      h("p", { class: "hint" }, decision === "aplicar" ? "O valor observado passa a valer em todas as projeções; o fato original continua guardado."
        : decision === "rejeitar" ? "O valor vigente continua valendo; a observação fica no histórico." : "A revisão volta a pendente e a operação sai dos totais até nova decisão."),
      h("label", { class: "revision-reason" }, "Motivo (obrigatório)", reason),
      h("div", { class: "toolbar" }, ok, h("button", { value: "cancel", onclick: () => dialog.close("cancel") }, "Cancelar")));
    dialog.addEventListener("close", () => { dialog.remove(); resolve(dialog.returnValue === "ok" ? reason.value.trim() : null); });
    document.body.append(dialog);
    dialog.showModal();
    reason.focus();
  });
}

export function revisionsSection(revs, account, after) {
  if (!revs || !(revs.pending || revs.applied || revs.rejected || revs.superseded || revs.metadata)) return null;
  const historyBox = h("div");
  let deciding = false;
  async function decide(revision, decision, button) {
    if (deciding) return;
    deciding = true;
    button.disabled = true;
    const path = `/api/facts/revisions/${revision.id_text ?? revision.id}`;
    try {
      const params = new URLSearchParams({ login: account.login_text ?? account.login, server: account.server, decision });
      const preview = await api(`${path}?${params}`);
      if (!section.isConnected) return;
      const reason = await decisionDialog(preview, decision);
      if (reason === null || !section.isConnected) return;
      const result = await api(`${path}/resolve`, { method: "POST", body: {
        login: account.login_text ?? account.login, server: account.server, decision, reason, expected_version: preview.version,
      } });
      toast(result.message);
      if (section.isConnected) after?.();
    } catch (error) {
      toast(error.message, "bad");
      if (section.isConnected && [409, 428].includes(error.status)) after?.();
    } finally {
      deciding = false;
      button.disabled = false;
    }
  }
  const actions = (r) => h("span", { class: "toolbar" }, (r.state === "pendente" ? ["aplicar", "rejeitar"] : ["aplicada", "rejeitada", "substituida"].includes(r.state) ? ["reabrir"] : [])
    .map((d) => h("button", { onclick: (event) => decide(r, d, event.currentTarget) }, DECISION_LABELS[d])));
  const columns = (withActions) => [
    { label: "Deal", value: (r) => String(r.ticket_text ?? r.ticket) }, { label: "Posição", value: (r) => String(r.position_id_text ?? r.position_id ?? "—") },
    { label: "Tipo", value: (r) => r.kind }, { label: "Estado", value: (r) => REVISION_STATES[r.state] || r.state },
    { label: "Comparação da proposta", wrap: true, value: (r) => {
      const decided = r.state !== "pendente" && r.history.findLast((entry) => entry.fields);
      return fieldsText(decided ? decided.fields : r.fields) || "Coincide com o vigente";
    } },
    { label: "Origem", value: (r) => r.source }, { label: "Recebida (UTC)", value: (r) => fmt.dateTime(r.received_at) },
    { label: "Vista", num: true, value: (r) => `${fmt.int(r.seen_count)}×` },
    { label: "Decisões", wrap: true, value: (r) => r.history.map((x) => `${fmt.dateTime(x.at)} ${x.decision} (${x.actor}): ${x.reason}`).join(" · ") || "—" },
    ...(withActions ? [{ label: "Decidir", value: actions }] : [])];
  async function loadHistory() {
    const params = new URLSearchParams({ login: account.login_text ?? account.login, server: account.server });
    try {
      const data = await api(`/api/facts/revisions?${params}`);
      clear(historyBox, table(columns(true), data.revisions, { maxHeight: "22rem" }));
    } catch (error) { clear(historyBox, errorBox(error)); }
  }
  const counts = [revs.pending ? `${revs.pending} pendente(s)` : null, revs.applied ? `${revs.applied} aplicada(s)` : null, revs.rejected ? `${revs.rejected} rejeitada(s)` : null,
    revs.superseded ? `${revs.superseded} substituída(s)` : null, revs.metadata ? `${revs.metadata} de metadado` : null].filter(Boolean).join(" · ");
  const section = h("section", { class: "card section", "aria-label": "Correções de deals" },
    h("h2", {}, "Correções de deals já gravados"),
    h("p", { class: "hint" }, `${counts}. A última chegada nunca substitui o fato sozinha: o original fica guardado e cada decisão exige motivo.`),
    revs.pending ? table(columns(true), revs.pending_items) : null,
    h("div", { class: "toolbar" }, h("button", { onclick: loadHistory }, "Ver histórico de revisões")), historyBox);
  return section;
}

export function syncButton(after, selection) {
  const recent = h("button", {
    title: "Relê os últimos sete dias se a conta já tiver um recibo integral desta semana.",
    onclick: () => sync("recente"),
  }, "Sincronizar histórico da conta");
  const full = h("button", {
    title: "Relê até 3.650 dias de negócios e ordens para localizar ajustes antigos.",
    onclick: () => sync("integral"),
  }, "Reconciliação integral");
  async function sync(mode) {
    recent.disabled = full.disabled = true;
    try {
      const value = selection();
      const body = { days: 3650, include_orders: true, mode };
      if (value) [body.login, body.server] = JSON.parse(value);
      const result = await api("/api/facts/sync", { method: "POST", body });
      if (value !== selection()) return;
      const warn = result.state === "parcial" || result.revisions?.financial || result.orders?.error || result.orders?.divergent;
      toast(result.message, !result.ok ? "bad" : warn ? "warn" : "");
      after?.();
    } catch (error) {
      toast(error.message, "bad");
    } finally {
      recent.disabled = full.disabled = false;
    }
  }
  return h("span", { class: "toolbar" }, recent, full);
}

const pfText = (r) => (r.profit_factor === null || r.profit_factor === undefined ? PF_STATUS[r.profit_factor_status] || "—" : fmt.num(r.profit_factor));
export const duration = (s) => {
  if (s === null || s === undefined) return "—";
  const d = Math.floor(s / 86400), hh = Math.floor((s % 86400) / 3600), mm = Math.floor((s % 3600) / 60), ss = s % 60;
  return d ? `${d}d ${hh}h${String(mm).padStart(2, "0")}` : hh ? `${hh}h${String(mm).padStart(2, "0")}` : mm ? `${mm}min${ss ? ` ${ss}s` : ""}` : `${ss}s`;
};
export function magicLabel(m, tags = {}) {
  const label = tags[m]?.label;
  if (String(m) === "0") return label ? `${label} (manual, magic 0)` : "Manual (magic 0)";
  return label ? `${label} (${m})` : `Magic ${m}`;
}

function magicEditor(data, reload) {
  const ids = data.magics_text ?? data.magics;
  if (!ids.length) return null;
  const tags = data.magic_tags || {};
  const login = data.account.login_text ?? data.account.login;
  const server = data.account.server;
  const select = h("select", { "aria-label": "Magic do rótulo", onchange: reset },
    ids.map(id => h("option", { value: id }, magicLabel(id, tags))));
  const label = h("input", { "aria-label": "Nome do robô", maxlength: 64, required: true });
  const color = h("input", { "aria-label": "Cor do rótulo", type: "color" });
  const notes = h("textarea", { "aria-label": "Notas do robô", maxlength: 1000, rows: 2 });
  const status = h("div", { role: "status" });
  const save = h("button", { type: "submit" }, "Salvar rótulo");
  const remove = h("button", { type: "button", onclick: () => submit(true) }, "Remover rótulo");
  const form = h("form", { onsubmit: e => { e.preventDefault(); submit(false); } },
    h("p", { class: "hint" }, `Conta ${login} · ${server}. O nome identifica o magic nesta conta. A origem dos negócios permanece a mesma.`),
    h("div", { class: "toolbar" }, select, h("label", {}, "Nome ", label), h("label", {}, "Cor ", color),
      h("label", {}, "Notas ", notes), save, remove), status);
  function reset() {
    const tag = tags[select.value] || {};
    label.value = tag.label || "";
    color.value = tag.color || "#4488cc";
    notes.value = tag.notes || "";
    remove.disabled = !tag.label;
    clear(status, `Revisão do rótulo ${tag.version || 0}`);
  }
  async function submit(erase) {
    if (save.disabled || !form.isConnected) return;
    const magic = select.value;
    const body = { magic, login, server, expected_version: tags[magic]?.version || 0,
      label: erase ? "" : label.value.trim(), notes: erase ? "" : notes.value, color: erase ? "" : color.value };
    const fields = [select, label, color, notes, save, remove];
    fields.forEach(field => { field.disabled = true; });
    try {
      await api("/api/facts/magics", { method: "POST", body });
      if (!form.isConnected) return;
      toast(erase ? "Rótulo removido." : "Rótulo salvo.");
      reload();
    } catch (error) {
      if (!form.isConnected) return;
      clear(status, errorBox(error));
      if (error.status === 409) {
        status.append(h("button", { type: "button", onclick: reload }, "Recarregar rótulos"));
      } else {
        fields.forEach(field => { field.disabled = false; });
        remove.disabled = !tags[magic]?.label;
      }
    }
  }
  reset();
  return h("details", {}, h("summary", {}, "Editar rótulos por magic"), form);
}

// Multisseleção num menu: marcar, "Todos" (= sem filtro) e "Limpar".
export function multiPicker(label, onChange, initial = []) {
  let items = [];
  const chosen = new Set(initial);
  const summary = h("summary", { class: "btn" });
  const list = h("div", { class: "multi-list" });
  const search = h("input", { type: "search", placeholder: "Buscar…", "aria-label": `Buscar em ${label}`, oninput: paint });
  const box = h("details", { class: "multi" }, summary, h("div", { class: "multi-panel" },
    h("div", { class: "toolbar" }, h("button", { onclick: () => { chosen.clear(); paint(); onChange(); } }, "Todos"),
      h("button", { onclick: () => { chosen.clear(); paint(); box.open = false; onChange(); } }, "Limpar")), search, list));
  function paint() {
    summary.textContent = `${label}: ${chosen.size ? `${chosen.size} de ${items.length}` : "todos"}`;
    const query = search.value.trim().toLowerCase();
    const matches = items.filter(([, text]) => String(text).toLowerCase().includes(query));
    clear(list, matches.length ? matches.map(([value, text, color]) => h("label", { class: "check" },
      h("input", { type: "checkbox", checked: chosen.has(value), onchange: (e) => { if (e.target.checked) chosen.add(value); else chosen.delete(value); paint(); onChange(); } }),
      /^#[0-9a-f]{6}$/i.test(color || "") && h("span", { "aria-hidden": true, style: `background:${color};width:1em;height:1em;display:inline-block;border:1px solid currentColor` }), text)) : h("p", { class: "hint" }, "Sem correspondência."));
  }
  paint();
  return { el: box, values: () => [...chosen],
    select(values){chosen.clear();for(const value of values)chosen.add(String(value));paint();},
    reset() { items = []; chosen.clear(); search.value = ""; paint(); },
    set(next) {
      items = next;
      for (const v of chosen) if (!items.some(([x]) => x === v)) items.push([v, `${v} · fora da base`]);
      paint();
    } };
}

export function render(main, ctx) {
  const tabs = h("div", { class: "tabs", role: "tablist" });
  const panel = h("div"), subtitle = h("p", {class:"view-sub"});
  let cleanup = null;
  const show = (id, focus = true) => {
    subtitle.textContent = id === "simulacao" ? "Diário local de SIM · conta fictícia 11 QA · duas carteiras separadas, capital compartilhado. O período de Histórico da conta não filtra o cenário." : "Histórico da conta selecionada; independente da simulação local.";
    clear(tabs, TABS.map(([key, label]) => h("button", { role: "tab", "aria-selected": key === id ? "true" : "false", onclick: () => show(key) }, label)));
    selectTab(tabs, "mt5p.performanceTab", id, focus);
    if (cleanup) cleanup();
    clear(panel);
    cleanup = ({ patrimonio: equityTab, simulacao: root => simulationPanel(root), livro: ledgerTab, ordens: orderHistoryTab }[id] || accountTab)(panel, ctx, show);
  };
  clear(main, viewHeader("Performance"), subtitle, tabs, panel);
  const choice = tabChoice(TABS, "mt5p.performanceTab");
  show(choice.id, choice.explicit);
  return () => { if (cleanup) cleanup(); };
}

// ---------------------------------------------------------------------------------------------------- Ordens históricas
function orderHistoryTab(root, { store }, show) {
  let account = savedContext().account;
  let seq = 0;
  let items = [];
  const body = h("div");
  const summary = h("div", { role: "status", class: "notice info" });
  const picker = accountPicker((value) => { account = value; load(); }, account);
  const actions = syncButton(() => load(), () => account);
  const related = h("div", { class: "toolbar" });
  const reload = h("button", { onclick: () => load() }, "Reler base local");
  let resolved = false;
  function targets() {
    const live = store.terminal?.account;
    const [login, server] = account ? JSON.parse(account) : [];
    const same = !!login && String(login) === live?.login_text && server === live?.server;
    clear(related,
      h("a", { href: "#/visao-geral?abrir=pendentes" },
        same ? "Ordens pendentes desta conta" : "Ordens pendentes da instância principal"),
      resolved && h("button", { class: "link", onclick: () => {
        const state = savedContext();
        if (state.account !== account) sessionStorage.setItem(CONTEXT_KEY,
          JSON.stringify({ account, origin: "", magic: [], symbol: [] }));
        show("conta");
      } }, "Negócios executados nesta conta"),
      !same && h("a", { href: connectionPath }, "Conferir conexão"));
  }
  const off = store.on((_, keys) => { if (keys.includes("terminal")) targets(); });
  clear(root, h("p", { class: "hint" }, "Ordens finalizadas no MT5 · executadas, canceladas, rejeitadas ou expiradas."),
    h("div", { class: "toolbar" }, picker, reload, actions), summary, related,
    h("p", { class: "hint" }, "Reler consulta só a base local. Sincronizar usa a conta conectada e consulta os últimos sete dias quando há recibo integral recente. A reconciliação relê até 3.650 dias para conferir ajustes antigos. Ambas consultam negócios e ordens."),
    body);

  async function load(cursor = "") {
    const mine = ++seq;
    const params = new URLSearchParams({ limit: 250 });
    if (account) { const [login, server] = JSON.parse(account); params.set("login", login); params.set("server", server); }
    if (cursor) params.set("cursor", cursor);
    if (!cursor) {
      items = []; resolved = false; clear(body); clear(summary, "Conferindo conta e recibo…"); targets();
      actions.inert = true;
    }
    let data;
    try { data = await api(`/api/facts/orders?${params}`); }
    catch (error) {
      if (mine === seq) {
        clear(summary, "Falha na leitura da base. ",
          error instanceof TypeError ? "O serviço local não respondeu." : error.message,
          " Use Reler base local para consultar a primeira página.");
        actions.inert = false;
      }
      return;
    }
    if (mine !== seq) return;
    actions.inert = false;
    const a = data.account;
    const name = a ? `Conta ${a.login_text ?? a.login} · ${a.server}` : "Conta sem confirmação";
    if (a) {
      account = JSON.stringify([a.login_text ?? a.login, a.server]);
      picker.pin(account);
      resolved = true;
    }
    targets();
    if (data.error) {
      clear(summary, h("strong", {}, name), h("p", {}, data.state === "historico_ausente" ?
        "Sem sincronização registrada. Esta conta ainda não tem uma leitura confirmada de ordens históricas." : data.error),
        a ? "Confira o login e o servidor antes de sincronizar. A quantidade de ordens é desconhecida." : "Confira a seleção da conta e releia a base.");
      return;
    }
    items = items.concat(data.items);
    const sync = data.last_sync;
    const attempt = data.last_attempt;
    const elapsed = sync ? Date.parse(data.checked_at) - Date.parse(sync.observed_at_utc) : NaN;
    const state = { parcial: "Sincronização incompleta", divergente: "Dados divergentes",
      indisponivel: "Terminal sem resposta", falha: "Falha de leitura", vazio: "Janela sincronizada sem ordens",
      ok: "Sincronizada com ordens" }[data.state] || "Cobertura sem confirmação";
    clear(summary, h("strong", {}, name), h("p", {}, state),
      elapsed >= 86400000 ? h("span", { class: "warn" }, "Dados antigos · o recibo tem pelo menos 24 h. Confira o período e sincronize a conta.") :
      elapsed < 0 ? h("span", { class: "warn" }, "O recibo está no futuro. Confira os relógios da coleta e da sessão.") :
      !["ok", "vazio"].includes(data.state) ? "Confira a conexão antes de repetir a leitura. O histórico gravado continua disponível." : null);
    const notices = {
      parcial: "Leitura parcial de ordens históricas. A cobertura anterior foi preservada.",
      indisponivel: "Leitura de ordens históricas indisponível. A cobertura anterior foi preservada.",
      falha: "Falha na leitura de ordens históricas. A cobertura anterior foi preservada.",
      divergente: `Leitura divergente de ordens históricas. Tickets ${(attempt.divergent_tickets_text ?? attempt.divergent_tickets).join(", ")}. Os registros anteriores foram preservados.`,
    };
    const formatInitial = new Intl.NumberFormat("pt-BR", { minimumFractionDigits: 2, maximumFractionDigits: 12 });
    clear(body,
      h("p", { class: "hint" }, `Mostrando ${fmt.int(items.length)} de ${fmt.int(data.total)} gravada(s).`),
      notices[data.state] ? h("p", { class: "notice warn", role: "status" },
        `${notices[data.state]} Tentativa de ${fmt.dateTime(attempt.observed_at_utc)} UTC.`) : null,
      data.recovered ? h("p", { class: "notice", role: "status" }, "Leitura de ordens históricas recuperada.") : null,
      sync ? h("p", { class: "hint", dataset: { confirmedOrderRead: sync.observed_at_utc } },
        `Última consulta confirmada em ${fmt.dateTime(sync.observed_at_utc)} UTC · ${sync.instance} · `
        + `Moeda da conta no recibo ${sync.account_currency || "indisponível"} · `
        + `${fmt.dateTime(sync.window.from)} a ${fmt.dateTime(sync.window.to)} · ${fmt.int(sync.read)} ordem(ns) recebida(s).`)
        : h("p", { class: "hint" }, "Sem recibo confirmado de ordens para esta conta."),
      table([{ label: "Ticket", value: (r) => r.ticket_text || String(r.ticket) },
        ...orderColumns().map((column) => ({
          Volume: { label: "Volume inicial", num: true, value: (r) => r.volume_initial == null ? "—" : formatInitial.format(r.volume_initial) },
          Preço: { ...column, value: (r) => r.price_open == null ? "—" : fieldNumber.format(r.price_open) },
          SL: { ...column, value: (r) => r.sl ? fieldNumber.format(r.sl) : "—" },
          TP: { ...column, value: (r) => r.tp ? fieldNumber.format(r.tp) : "—" },
        }[column.label] || column)),
        { label: "Estado no MT5", value: (r) => ORDER_STATES[r.state] ?? String(r.state ?? "—") },
        { label: "Conclusão (servidor)", value: (r) => (r.time_done ? fmt.serverTime(r.time_done) : "—") },
        { label: "Posição", value: (r) => r.position_text || "—" }],
      items, { empty: sync?.state === "vazio" ? "A última consulta confirmada não trouxe ordens nesta janela."
        : "Nenhuma ordem histórica gravada.", maxHeight: "560px" }),
      data.next ? h("div", { class: "toolbar" }, h("button", { onclick: (event) => {
        event.currentTarget.disabled = true;
        load(data.next);
      } }, "Carregar ordens mais antigas")) : items.length ? h("p", { class: "hint" }, "Fim da lista.") : null);
  }

  load();
  return () => { seq++; off(); };
}

// ---------------------------------------------------------------------------------------------------- Conta
// O recorte acompanha a conta no histórico e no Calendário desta aba. Sem filtros implícitos na carteira SIM.
const CONTEXT_KEY = "mt5p.history";
function savedContext() {
  try {
    const state = JSON.parse(sessionStorage.getItem(CONTEXT_KEY));
    const identity = JSON.parse(state.account);
    if (identity.length === 2 && /^\d+$/.test(identity[0]) && typeof identity[1] === "string" && identity[1]
        && ["", "manual", "automático"].includes(state.origin)
        && Array.isArray(state.magic) && state.magic.every(m => typeof m === "string" && /^-?\d+$/.test(m))
        && Array.isArray(state.symbol) && state.symbol.every(s => typeof s === "string" && s)) return state;
  } catch { /* sem conta selecionada nesta sessão */ }
  return { account: "", origin: "", magic: [], symbol: [] };
}

export function factFilters(store, reload, reset) {
  const state = savedContext();
  const save = () => sessionStorage.setItem(CONTEXT_KEY, JSON.stringify(state));
  const update = () => {
    state.magic = magics.values();
    state.symbol = symbols.values();
    state.origin = origin.value;
    save();
    reload();
  };
  const picker = accountPicker(value => {
    state.account = value;
    magics.reset();
    symbols.reset();
    origin.value = "";
    reset?.();
    update();
  }, state.account);
  const origin = h("select", { "aria-label": "Origem", onchange: update },
    h("option", { value: "" }, "Manual e automático"),
    h("option", { value: "manual" }, "Só manual (magic 0)"), h("option", { value: "automático" }, "Só automático"));
  origin.value = state.origin;
  const magics = multiPicker("Robôs/magics", update, state.magic);
  const symbols = multiPicker("Ativos", update, state.symbol);
  return {
    elements: [picker, origin, magics.el, symbols.el],
    sync: syncButton(reload, () => state.account),
    switchMagics(values){const prior=magics.values();magics.select(values);update();return prior;},
    params() {
      const params = new URLSearchParams({ period: store.period });
      if (state.account) {
        const [login, server] = JSON.parse(state.account);
        params.set("login", login);
        params.set("server", server);
      }
      if (state.origin) params.set("origin", state.origin);
      if (state.magic.length) params.set("magic", state.magic.join(","));
      if (state.symbol.length) params.set("symbol", state.symbol.join(","));
      return params;
    },
    apply(data) {
      // Fixar a identidade resolvida pelo serviço impede trocar a conta silenciosamente na navegação.
      state.account = JSON.stringify([data.account.login_text ?? data.account.login, data.account.server]);
      picker.pin(state.account);
      magics.set((data.magics_text ?? data.magics).map(m => [String(m), magicLabel(m, data.magic_tags), data.magic_tags?.[m]?.color]));
      symbols.set(data.symbols.map(s => [s, s]));
      save();
    },
  };
}

export function scopeHeader(data, summary, breakdown = null) {
  const w = data.window, f = data.filters;
  const filters = [f.origin ? `origem ${f.origin}` : "", f.magic.length ? `magics ${(f.magic_text ?? f.magic).join(", ")}` : "",
    f.symbol.length ? `ativos ${f.symbol.join(", ")}` : ""].filter(Boolean);
  const minutes = Math.round(Math.abs(w.offset || 0) * 60);
  const zone = String(Math.floor(minutes / 60)).padStart(2, "0") + ":" + String(minutes % 60).padStart(2, "0");
  const clock = w.offset == null ? "UTC provisório · fuso do servidor não declarado"
    : `servidor UTC${w.offset >= 0 ? "+" : "−"}${zone}`;
  const interval = w.start == null && w.first == null ? "sem datas gravadas" :
    `${fmt.serverTime(w.start ?? w.first, true)} a ${fmt.serverTime(w.end ?? w.last, true)}`;
  const identity = `Conta ${data.account.login_text ?? data.account.login} · ${data.account.server}`;
  return h("section", { class: "scope-header section", "aria-label": "Recorte da conta" },
    h("div", { class: "scope-info" },
      h("strong", {}, identity),
      h("span", {}, `${data.last_sync?.instance || "Base local"} · ${fmt.int(data.deals)} negócios gravados · ${clock}`),
      h("span", {}, `${w.label} · ${interval} · por saída`),
      h("span", { class: "hint" }, `${filters.join(" · ") || "Todas as origens e ativos"} · revisão ${(data.operations_digest || data.revision).slice(0, 10)}`)),
    breakdown ?? h("div", { class: "scope-result", role: "status" },
      h("span", {}, "Líquido do recorte"), h("strong", { class: fmt.signClass(summary.net) }, fmt.signed(summary.net)),
      h("span", {}, summary.n ? `${fmt.int(summary.n)} ${summary.n === 1 ? "operação fechada" : "operações fechadas"}` : "Sem amostra elegível")));
}


function accountTab(root, { store }, show) {
  let curveMode = sessionStorage.getItem("mt5p.curveMode") === "origem" ? "origem" : "consolidada";
  let primaryChart = sessionStorage.getItem("mt5p.primaryResult") === "diario" ? "diario" : "acumulado";
  const body = h("div");
  let rankReturn=null;
  const filters = factFilters(store, () => load(),()=>{rankReturn=null;});
  clear(root, h("div", { class: "toolbar history-controls" }, filters.elements, filters.sync), body);

  const charts = [];
  const dropCharts = () => { while (charts.length) charts.pop()(); };
  const summaryKeys=new Set(["label","n","net","costs","dd","win","pf","sample"]);
  const allRankKeys=["label","origin","symbols","net","gross","costs","dd","n","win","winDecided","pf","payoff","exp","last","sample"];
  let rankSaved;try{rankSaved=JSON.parse(localStorage.getItem("mt5p.rankingHidden")||"null");}catch{}
  const hidden=new Set(Array.isArray(rankSaved)?rankSaved:allRankKeys.filter(k=>!summaryKeys.has(k)));
  let rankSort={key:"net",direction:-1};
  let operationGroup="resumo";try{operationGroup=localStorage.getItem("mt5p.operationColumns")||"resumo";}catch{}
  let seq = 0;

  async function load() {
    const mine = ++seq;
    const params = filters.params();
    params.set("chart_points", 4000);
    dropCharts();
    clear(body, h("p", { role: "status" }, "Consultando o recorte…"));
    let data;
    try { data = await api(`/api/performance?${params}`); } catch (error) { if (mine === seq) { dropCharts(); clear(body, errorBox(error)); } return; }
    if (mine !== seq) return;
    if (data.error) {
      dropCharts();
      clear(body, h("div", { class: "notice" }, data.error, " ", store.terminal && store.terminal.state === "conectado" ? "Use “Sincronizar histórico da conta”." : ""));
      return;
    }
    filters.apply(data);
    draw(data);
  }

  function draw(data) {
    dropCharts();
    const s = data.summary;
    const c = data.cards;
    const pfStatus = PF_STATUS[s.profit_factor_status] ?? s.profit_factor_status;
    const unit = data.account_currency || "Moeda não informada";
    const component = (label, amount, help, cls) => h("div", { class: cls },
      h("span", {}, label), h("strong", { class: fmt.signClass(amount) }, fmt.signed(amount)), h("span", {}, help));
    const totals = h("div", { class: "result-bridge", role: "status", "aria-label": "Decomposição do resultado" },
      component("Bruto", s.n ? s.gross : null, "Antes dos custos"),
      component("Custos", s.n ? s.costs : null, "Taxa, swap e comissão"),
      component("Líquido do recorte", s.net, s.n ? `${s.n} ${s.n === 1 ? "operação fechada" : "operações fechadas"}` : "Sem amostra elegível", "scope-result"));
    const seal = h("div", { class: "seal" },
      h("span", {}, "Custos incluídos (comissão, taxa e swap)"), h("span", {}, `métricas v${s.metric_version ?? "?"}`),
      data.reversals ? h("span", { class: "warn" }, `${data.reversals} reversão(ões) completa(s) em netting: uma operação com duas pernas`) : null,
      data.incomplete_count ? h("span", { class: "bad" }, `${data.incomplete_count} operação(ões) incompleta(s) fora dos totais, do ranking, das sequências e do Calendário`) : null,
      data.fact_revisions?.pending ? h("span", { class: "bad" }, `${data.fact_revisions.pending} correção(ões) de deal pendente(s): total não conciliado`) : null);
    const reasonCounts = Object.entries(data.incomplete_reasons || {}).map(([code, n]) => `${code}: ${n}`).join(" · ");
    const resultCard = (label, row) => metric(label, row ? fmt.signed(row.net) : "—",
      row ? `${row.label} · ${row.n} ${row.n === 1 ? "operação" : "operações"}` : "Sem fechamentos", fmt.signClass(row?.net));
    const assurance = h("div", { class: "result-quality" },
      h("strong", { class: s.small_sample ? "warn" : "" }, !s.n ? "Sem amostra elegível" : s.small_sample ?
        `Amostra insuficiente · ${s.n} de ${s.min_trades} operações` : `Amostra · ${s.n} operações`),
      h("span", { class: !data.last_sync || data.last_sync.state === "parcial" ? "warn" : "" },
        !data.last_sync ? "Sem recibo de sincronização" : data.last_sync.state === "parcial" ? "Cobertura incompleta" :
          `Última leitura · ${fmt.dateTime(data.last_sync.observed_at_utc)} UTC`),
      h("span", {}, data.account_currency ? `${unit} · recibo de ordens da conta` : unit),
      h("span", {}, `${c.open} abertas · ${data.incomplete_count} incompletas fora dos totais`),
      data.costs_reversed_gain && h("strong", { class: "bad" }, "Os custos superaram o ganho bruto e inverteram o resultado."));
    const dailyTools = dailyExplorer(data, filters.params, load);
    const curveBox = h("div", { class: "chart-box small", role: "img", "aria-label": "Resultado acumulado por operação fechada" });
    const curveSwitch = h("div", { class: "toolbar" }, [["consolidada", "Consolidada"], ["origem", "Por origem"]].map(([mode, label]) =>
      h("button", { "aria-pressed": String(curveMode === mode), "data-curve-mode": mode, onclick: () => {
        if (curveMode === mode) return;
        curveMode = mode;
        sessionStorage.setItem("mt5p.curveMode", mode);
        draw(data);
        body.querySelector(`[data-curve-mode="${mode}"]`)?.focus({ preventScroll: true });
      } }, label)));
    const dailyBox = h("div", { class: "chart-box small", role: "img", "aria-label": "Resultado por dia (data da saída no relógio do servidor)" });
    // Saídas no mesmo segundo: conserva a última na ordem saída → ticket.
    const dedupe = (items) => {
      const out = [];
      for (const { time, value } of items) {
        if (out.at(-1)?.time === time) out.pop();
        out.push({ time, value });
      }
      return out;
    };
    const byMagic = curveMode === "origem" && data.curves_by_magic.length > 0;
    const curves = byMagic ? data.curves_by_magic.map((group, i) => ({
      label: magicLabel(group.magic_text ?? group.magic, data.magic_tags),
      color: COLORS[i % COLORS.length], points: dedupe(group.points),
    })) : [{ label: "Acumulado", points: dedupe(data.curve) }];
    const cursor = eventCursor(curves, unit, data.chart_reduced);
    const primaryCurve = primaryChartButton("Resultado acumulado", () => markPrimary("acumulado", true));
    const primaryDaily = primaryChartButton("Resultado diário", () => markPrimary("diario", true));
    const curveFrame = byMagic ? comparisonChart(curveBox, curves, [primaryCurve, curveSwitch],
      { reference: 0, priceFormat: resultFormat, cursor }) : resultChartFrame(curveBox, [primaryCurve, curveSwitch]);
    if (!byMagic) curveFrame.element.append(cursor.element);
    const dailyFrame = resultChartFrame(dailyBox, [primaryDaily]);
    charts.push(curveFrame.dispose, dailyFrame.dispose);
    const curveCard = card("Resultado acumulado por operação fechada", h("p",{class:"hint"},"Eixo horizontal: saída no relógio do servidor. Eixo vertical: "+unit+" acumulada. ↑ Promover gráfico · ◆ gráfico principal."),curveFrame.element,
      data.chart_reduced && h("p", { class: "hint" }, `Gráfico reduzido a até ${fmt.int(data.chart_points)} pontos por curva. Último valor por segundo e extremos por intervalo. Métricas e CSV usam o recorte integral.`),
      h("p", { class: "hint" }, byMagic ? "Um degrau por fechamento em cada origem. Ocultar uma curva preserva os totais." : "Cada ponto marca a última saída do segundo. Os degraus mantêm o acumulado até a próxima saída."));
    const dailyCard = card("Resultado diário", dailyTools.description, dailyFrame.element, dailyTools.toolbar,
      dailyTools.target, dailyTools.detail, distribution(data));
    function markPrimary(key, scroll = false) {
      primaryChart = key;
      sessionStorage.setItem("mt5p.primaryResult", key);
      const curveIsPrimary = key === "acumulado";
      curveCard.dataset.primary = String(curveIsPrimary);
      dailyCard.dataset.primary = String(!curveIsPrimary);
      primaryCurve.setAttribute("aria-pressed", String(curveIsPrimary));
      primaryDaily.setAttribute("aria-pressed", String(!curveIsPrimary));
      if (scroll && !document.fullscreenElement) (curveIsPrimary ? curveCard : dailyCard).scrollIntoView({ block: "start" });
    }
    markPrimary(primaryChart);

    clear(body,
      scopeHeader(data, s, totals), rankReturn&&h("button",{onclick:()=>{const prior=rankReturn;rankReturn=null;filters.switchMagics(prior);}},"Voltar ao recorte anterior"), assurance,
      revisionNotice(data.fact_revisions),
      s.n ? h("div", { class: "result-highlights" },
        h("span", {}, "Drawdown máximo ", h("strong", { class: s.drawdown_trade_money ? "bad" : "" }, fmt.num(s.drawdown_trade_money))),
        h("span", {}, "Queda atual ", h("strong", {}, fmt.num(c.drawdown_current_money))),
        h("span", {}, `${s.wins} ganhos · ${s.losses} perdas · ${s.zeros} zeradas`),
        h("span", {}, `Acerto total ${fmt.pct(s.win_rate)} (${s.wins}/${s.n})`),
        h("span", {}, `Decididas ${fmt.pct(s.win_rate_decided)} (${s.wins}/${data.decided})`))
        : h("p", { class: "notice" }, "Sem operações fechadas elegíveis. Quedas e taxas sem estimativa. Verifique a janela e os filtros."),
      h("div", { class: "performance-charts section", hidden: !s.n }, curveCard, dailyCard),
      !s.n && data.observations.length > 0 && h("section", { class: "card section" }, h("h2", {}, "Cobertura diária"), dailyTools.detail),
      h("div", { class: "grid cards section" },
        resultCard(data.ranking.length > 1 ? "Maior resultado por origem" : "Resultado da origem", c.best),
        c.worst && resultCard("Menor resultado por origem", c.worst),
        metric(`Resultado do dia (${fmt.isoDate(c.today.date)})`, fmt.signed(c.today.n ? c.today.net : null), `${c.today.n} operação(ões) fechada(s) no dia do servidor${c.broker_utc_offset === null ? " · relógio não declarado: dia em UTC" : ""}`, fmt.signClass(c.today.net)),
        metric("Resultado bruto", fmt.signed(s.n ? s.gross : null), "sem comissão, taxa e swap"),
        metric("Custos", fmt.num(s.n ? s.costs : null), s.n
          ? `comissão ${fmt.num(s.commission)} · taxa ${fmt.num(s.fee)} · swap ${fmt.num(s.swap)}`
          : "Sem operações fechadas elegíveis"),
        metric("Taxa de acerto (sobre o total)", fmt.pct(s.win_rate), `${s.wins ?? 0} ganhos · ${s.losses ?? 0} perdas · ${s.zeros ?? 0} zeradas`),
        metric("Taxa de acerto (sobre decididas)", fmt.pct(s.win_rate_decided),
          s.win_rate_decided == null ? "Sem operações decididas" : "Ganhadoras ÷ (ganhadoras + perdedoras)"),
        metric("Fator de lucro", s.profit_factor === null || s.profit_factor === undefined ? (pfStatus || "—") : fmt.num(s.profit_factor), pfStatus ? `status: ${pfStatus}` : ""),
        metric("Payoff · expectativa", `${fmt.num(s.payoff)} · ${fmt.signed(s.expectancy)}`, "por operação"),
        metric("Drawdown máximo", fmt.num(s.drawdown_trade_money), s.n ? "em moeda, curva de operações fechadas" : "Sem amostra", s.drawdown_trade_money ? "bad" : ""),
        metric("Drawdown atual", fmt.num(c.drawdown_current_money), s.n ? "do pico da curva até a última operação fechada" : "Sem amostra", c.drawdown_current_money ? "bad" : ""),
        metric("Maiores sequências", `${s.streaks ? s.streaks.wins : 0} ganhos · ${s.streaks ? s.streaks.losses : 0} perdas`, "ordem: saída, depois ticket"),
        metric("Abertas", fmt.int(c.open), "saldo restante; saídas parciais fora dos totais"),
        metric("Incompletas", fmt.int(data.incomplete_count), reasonCounts || "sem casos", data.incomplete_count ? "bad" : "")),
      seal, syncEvidence(data.last_sync),
      h("details", { class: "section" }, h("summary", {}, "Como os resultados são apurados"), h("p", { class: "hint muted" }, data.scope)),
      magicEditor(data, () => load()),
      contribution(data.ranking),
      rankingSection(data.ranking),
      data.incomplete_count ? h("section", { class: "card section" }, h("h2", {}, "Incompletas (fora das métricas)"), table([
        { label: "Posição", value: (r) => String(r.position_id_text ?? r.position_id) }, { label: "Ativo", value: (r) => r.symbol },
        { label: "Magics", value: (r) => (r.magics_text ?? r.magics).join(", ") },
        { label: "Motivo", wrap: true, value: (r) => r.reasons.map((x) => x.message).join("; ") },
        { label: "Deals", value: (r) => (r.deals_text ?? r.deals).join(", ") }], data.incomplete)) : null,
      revisionsSection(data.fact_revisions, data.account, () => load()),
      operationsSection(data),
      comparisonSection(data),
      h("p", { class: "hint" }, "Para consultar o patrimônio intradiário, confira as amostras e as lacunas de cada instância. ",
        h("button", { onclick: () => show("patrimonio") }, "Consultar patrimônio")));

    if (!s.n) return;
    const L = window.LightweightCharts;
    const base = (box) => L.createChart(box, { autoSize: true, ...chartOptions() });
    if (byMagic) curveFrame.draw();
    else {
      const curve = base(curveBox);
      const colors = () => ({ topLineColor: cssVar("good"), bottomLineColor: cssVar("bad") });
      const series = curve.addSeries(L.BaselineSeries, { baseValue: { type: "price", price: 0 }, ...colors(),
        topFillColor1: "transparent", topFillColor2: "transparent", bottomFillColor1: "transparent", bottomFillColor2: "transparent" });
      series.applyOptions({ lineType: L.LineType.WithSteps, pointMarkersVisible: true, pointMarkersRadius: 3,
        priceFormat: resultFormat, priceLineVisible: false });
      series.setData(curves[0].points);
      curve.subscribeCrosshairMove(({ time }) => { if (time != null) cursor.update(time); });
      curve.timeScale().fitContent();
      charts.push(themeChart(curve, () => series.applyOptions(colors())));
    }
    const daily = base(dailyBox);
    charts.push(themeChart(daily, dailyTools.plot(daily)));
    charts.push(detachableCurve(curveFrame.element, byMagic ? "Resultado por origem" : "Resultado acumulado",
      `Conta ${data.account.login_text ?? data.account.login} · ${data.account.server} · ${data.window.label} · ${s.n} operações · ${unit} · revisão ${data.operations_digest.slice(0, 8)}`));
  }

  // Ganho × perda × zero como rosca (SVG) com os números ao lado: a cor nunca é a única informação.
  function distribution(data) {
    const s = data.summary;
    const labels = { wins: ["Ganhos", "good"], losses: ["Perdas", "bad"], zeros: ["Zeradas", "muted"] };
    const parts = data.distribution.map(({ key, count, share }) => [labels[key][0], count, labels[key][1], share]);
    const total = s.n;
    const NS = "http://www.w3.org/2000/svg";
    const svg = document.createElementNS(NS, "svg");
    svg.setAttribute("viewBox", "0 0 42 42"); svg.setAttribute("width", "96"); svg.setAttribute("height", "96");
    svg.setAttribute("role", "img"); svg.setAttribute("aria-label", parts.map(([l, n]) => `${l} ${n}`).join(", "));
    let offset = 25;
    for (const [, , color, fraction] of total ? parts : [["", 1, "grid", 1]]) {
      const share = fraction * 100;
      if (!share) continue;
      const arc = document.createElementNS(NS, "circle");
      Object.entries({ cx: 21, cy: 21, r: 15.915, fill: "transparent", stroke: cssVar(color), "stroke-width": 6, "stroke-dasharray": `${share} ${100 - share}`, "stroke-dashoffset": offset })
        .forEach(([k, v]) => arc.setAttribute(k, v));
      svg.append(arc);
      offset -= share;
    }
    return h("div", { class: "toolbar section" }, svg, h("div", {},
      h("div", { class: "label" }, "Distribuição das operações fechadas"),
      parts.map(([label, n, color, share]) => h("div", { class: color }, `${label} · ${fmt.int(n)}${total ? ` (${fmt.pct(share)})` : ""}`)),
      h("div", { class: "hint" }, `Sequências: ${s.streaks ? s.streaks.wins : 0} ganhos · ${s.streaks ? s.streaks.losses : 0} perdas seguidas`)));
  }

  // Resultado por origem: barras do líquido de cada magic do ranking (a largura é só escala de desenho).
  function contribution(ranking) {
    if (!ranking.length) return null;
    const top = Math.max(...ranking.map((r) => Math.abs(r.net || 0)), 1e-9);
    return h("section", { class: "card section" }, h("h2", {}, "Resultado por origem"),
      h("div", { class: "contrib" }, ranking.map((r) => h("div", { class: "contrib-row" },
        h("span", { class: "contrib-label" }, r.label),
        h("span", { class: "contrib-track" }, h("span", { class: `contrib-bar ${r.net >= 0 ? "pos" : "neg"}`, style: `width:${(Math.abs(r.net || 0) / top) * 50}%` })),
        h("span", { class: `num ${fmt.signClass(r.net)}` }, fmt.signed(r.net))))));
  }

  function rankingSection(ranking) {
    const detail=h("div",{tabindex:"-1","aria-label":"Detalhe da origem"});
    const showRank=r=>{
      clear(detail,h("div",{class:"toolbar"},h("strong",{},r.label),h("span",{},`${fmt.int(r.n)} operações · ${fmt.signed(r.net)} líquido · ${fmt.signed(r.costs)} custos`),
        h("button",{onclick:()=>{if(!rankReturn)rankReturn=filters.switchMagics([String(r.magic_text??r.magic)]);else filters.switchMagics([String(r.magic_text??r.magic)]);}},"Ver operações desta origem"),
        h("button",{onclick:()=>{clear(detail);holder.querySelector('[data-rank-id="'+CSS.escape(String(r.magic_text??r.magic))+'"]')?.focus();}},"Fechar detalhe")));
      detail.focus({preventScroll:true});detail.scrollIntoView({block:"nearest"});
    };
    const columns=[
      {key:"label",label:"Origem / magic",value:r=>h("button",{class:"link",dataset:{rankId:String(r.magic_text??r.magic)},onclick:()=>showRank(r)},r.label),csv:r=>r.label,sticky:"table-fixed-id",fixed:true,sort:r=>r.label},
      {key:"n",label:"Nº",num:true,value:r=>fmt.int(r.n),csv:r=>r.n,sort:r=>r.n},
      {key:"net",label:"Líquido",num:true,value:r=>fmt.signed(r.net),cls:r=>fmt.signClass(r.net),csv:r=>r.net,sticky:"table-fixed-net",fixed:true,sort:r=>r.net},
      {key:"costs",label:"Custos",num:true,value:r=>fmt.num(r.costs),csv:r=>r.costs,sort:r=>r.costs},
      {key:"dd",label:"DD por operação",num:true,value:r=>fmt.num(r.drawdown_trade_money),csv:r=>r.drawdown_trade_money,sort:r=>r.drawdown_trade_money},
      {key:"win",label:"Acerto (sobre o total)",num:true,value:r=>fmt.pct(r.win_rate),csv:r=>r.win_rate,sort:r=>r.win_rate},
      {key:"pf",label:"Fator de lucro",num:true,value:pfText,csv:r=>r.profit_factor??r.profit_factor_status,sort:r=>r.profit_factor},
      {key:"sample",label:"Amostra",value:r=>r.small_sample?"insuficiente":"ok",cls:r=>r.small_sample?"warn":"",sort:r=>r.small_sample?0:1},
      {key:"origin",label:"Tipo",value:r=>r.origin,sort:r=>r.origin},
      {key:"symbols",label:"Ativos",value:r=>r.symbols.join(", "),sort:r=>r.symbols.join(", ")},
      {key:"gross",label:"Bruto",num:true,value:r=>fmt.signed(r.gross),csv:r=>r.gross,sort:r=>r.gross},
      {key:"winDecided",label:"Acerto (sobre decididas)",num:true,value:r=>fmt.pct(r.win_rate_decided),csv:r=>r.win_rate_decided,sort:r=>r.win_rate_decided},
      {key:"payoff",label:"Payoff",num:true,value:r=>fmt.num(r.payoff),csv:r=>r.payoff,sort:r=>r.payoff},
      {key:"exp",label:"Expectativa",num:true,value:r=>fmt.signed(r.expectancy),csv:r=>r.expectancy,sort:r=>r.expectancy},
      {key:"last",label:"Última saída (servidor)",value:r=>fmt.serverTime(r.last_exit),csv:r=>fmt.serverTime(r.last_exit),sort:r=>r.last_exit}
    ];
    const groups={"Resumo":[...summaryKeys],"Resultado":["label","n","net","gross","win","pf","payoff","exp"],"Custos":["label","n","net","gross","costs"],"Risco":["label","n","net","dd","pf","sample"],"Auditoria":["label","n","net","origin","symbols","last","sample"],"Todas":columns.map(c=>c.key)};
    const holder=h("div"),note=h("p",{class:"hint",role:"status"});
    const section=h("section",{class:"card section ranking"});
    const visible=()=>columns.filter(c=>c.fixed||!hidden.has(c.key));
    const ordered=()=>{
      const column=columns.find(c=>c.key===rankSort.key)||columns[2];
      return [...ranking].sort((a,b)=>{
        const x=column.sort(a),y=column.sort(b);
        if(x==null)return y==null?0:1;if(y==null)return -1;
        return (typeof x==="number"&&typeof y==="number"?x-y:String(x).localeCompare(String(y),"pt-BR"))*rankSort.direction;
      });
    };
    const choiceBox=h("div",{class:"multi-list"});
    const save=()=>localStorage.setItem("mt5p.rankingHidden",JSON.stringify([...hidden]));
    function drawChooser(){clear(choiceBox,columns.filter(c=>!c.fixed).map(c=>h("label",{class:"check"},
      h("input",{type:"checkbox",checked:!hidden.has(c.key),onchange:e=>{e.target.checked?hidden.delete(c.key):hidden.add(c.key);save();paint();}}),c.label)));}
    const chooser=h("details",{class:"multi"},h("summary",{class:"btn"},"Colunas"),h("div",{class:"multi-panel"},choiceBox));
    function paint(){
      const cols=visible();
      clear(holder,table(cols.map(c=>({...c,ariaSort:c.key===rankSort.key?(rankSort.direction===1?"ascending":"descending"):"none",
        header:h("button",{class:"table-sort",onclick:()=>{rankSort={key:c.key,direction:rankSort.key===c.key?-rankSort.direction:(c.num?-1:1)};paint();
          holder.querySelector('[aria-label="'+CSS.escape("Ordenar "+c.label)+'"]')?.focus({preventScroll:true});},"aria-label":"Ordenar "+c.label},c.label,c.key===rankSort.key?(rankSort.direction===1?" ↑":" ↓"):"")})),ordered()));
      note.textContent=`${cols.length} de ${columns.length} colunas · identificação e líquido fixos ao rolar horizontalmente · ${ranking.length} origens neste recorte.`;
    }
    clear(section,h("h2",{},"Ranking por origem",h("span",{class:"right"},chooser,
      h("button",{onclick:()=> (document.fullscreenElement?document.exitFullscreen():section.requestFullscreen()).catch(()=>{})},"Tela cheia"),
      h("button",{onclick:()=>downloadCsv("mt5plus-ranking.csv",visible(),ordered())},"Exportar CSV"))),
      h("div",{class:"toolbar","aria-label":"Grupos de colunas do ranking"},Object.entries(groups).map(([label,keys])=>h("button",{onclick:()=>{hidden.clear();for(const c of columns)if(!c.fixed&&!keys.includes(c.key))hidden.add(c.key);save();drawChooser();paint();}},label))),
      note,holder,detail,h("p",{class:"hint"},"Valores na moeda da conta; acerto em fração no CSV e em % na tela. Queda por operação fechada: maior distância entre um pico do resultado acumulado e um valor posterior, não perda da pior operação isolada. O CSV leva as colunas visíveis e o mesmo recorte, na ordem exibida."));
    drawChooser();paint();return section;
  }

  function comparisonSection({ account, summary: s, by_symbol, account_currency }) {
    const rows = [["Resultado líquido", fmt.signed(s.net)], ["Fator de lucro", pfText(s)],
      ["Operações fechadas", fmt.int(s.n)], ["Ganhos", fmt.int(s.wins)], ["Perdas", fmt.int(s.losses)],
      ["Zeradas", fmt.int(s.zeros)], ["Resultado médio", fmt.signed(s.expectancy)],
      ["Maior sequência de ganhos", fmt.int(s.streaks.wins)], ["Maior sequência de perdas", fmt.int(s.streaks.losses)]];
    return h("details", { class: "card section" }, h("summary", {}, "Conferir por conta, ativo e origem"),
      h("p", {}, `${account.login_text ?? account.login} @ ${account.server} · ${account_currency || "Moeda não informada"} · ${s.n} operações fechadas`),
      h("p", { class: "hint" }, "Use os filtros de ativo e origem para comparar a mesma amostra. A tabela por origem usa o mesmo período."),
      table([{ label: "Ativo", value: r => r.label }, { label: "Operações", value: r => fmt.int(r.n), num: true },
        ...[["Bruto", "gross"], ["Custos", "costs"], ["Líquido", "net"]].map(([label, key]) =>
          ({ label, value: r => fmt.signed(r[key]), num: true, cls: r => fmt.signClass(r[key]) }))], by_symbol,
      { empty: "Sem fechamentos no recorte." }),
      h("h3", {}, "Conferência com o relatório do MT5"),
      h("p", { class: "notice" }, "O relatório nativo desta conta ainda não foi integrado. Diferenças e causas ficam sem apuração até a comparação de fontes no mesmo período, moeda e critério de encerramento."),
      table([{ label: "Medida", value: r => r[0] }, { label: "MT5 Plus", num: true, value: r => r[1] },
        { label: "Relatório MT5", value: () => "Indisponível" }, { label: "Diferença", value: () => "Sem confronto" }], rows));
  }

  function operationsSection(data) {
    const request = () => {
      const f = data.filters;
      return new URLSearchParams({ login: data.account.login_text ?? data.account.login,
        server: data.account.server, period: data.window.period, origin: f.origin || "", digest: data.operations_digest,
        magic: (f.magic_text ?? f.magic).join(","), symbol: f.symbol.join(",") });
    };
    const idOf = row => String(row.position_id_text ?? row.position_id);
    async function inspect(row) {
      const params = request();
      params.set("position_id", idOf(row));
      const target = h("div", { role: "status" }, "Consultando origem, resolução e cobertura…");
      const close = h("button", { autofocus: true, onclick: () => dialog.close() }, "Fechar trajetória");
      const dialog = h("dialog", { "aria-labelledby": "path-title", onclose: () => dialog.remove() },
        h("div", { class: "toolbar" }, h("h2", { id: "path-title" }, `Posição ${idOf(row)} · ${row.symbol}`), close),
        h("p", {}, `${row.side} · ${row.status} · duração ${duration(row.duration_s)} · líquido ${fmt.signed(row.net)}`),
        h("p", { class: "hint" }, `Negócios no servidor · ${(row.deals_text ?? row.deals).join(", ")}`), target);
      body.append(dialog);
      dialog.showModal();
      try {
        const p = await api(`/api/performance/position?${params}`);
        if (snapshot !== seq || !dialog.isConnected || !dialog.open) return;
        const moment = t => !t ? "Referência da entrada" :
          t.basis === "ledger_execution_endpoint" ? "Preço executado na saída" :
            `${fmt.dateTime(t.start_utc)} – ${fmt.dateTime(t.end_utc)} UTC`;
        const precise = amount => new Intl.NumberFormat("pt-BR", { maximumSignificantDigits: 10 }).format(amount);
        clear(target,
          h("p", {}, "Motivo da última saída · ", h("strong", {}, p.reason_label),
            p.exit_reason != null && ` · código ${p.exit_reason} do negócio`),
          p.status === "observed" ? [
            h("div", { class: "grid two" },
              metric("Variação favorável máxima · MFE", precise(p.mfe_observed), moment(p.mfe_time)),
              metric("Variação adversa máxima · MAE", precise(p.mae_observed), moment(p.mae_time))),
            h("p", {}, `Variações em unidades de preço a partir da entrada. MT5 · Bid M1 · ${p.complete_bars} barras completas e preço de saída.`),
            h("p", { class: "hint" }, "Apenas os pontos observados. Pode haver lacunas. A ordem dos extremos dentro do minuto é desconhecida.")
          ] : h("p", { class: "notice" }, "MFE e MAE indisponíveis. ", p.message));
      } catch (error) {
        if (snapshot === seq && dialog.open) clear(target, errorBox(error));
      }
    }
    const columns = [
      { label: "Posição", sticky:"table-fixed-id", value: r => h("button", { onclick: () => inspect(r),
        "aria-label": `Ver trajetória da posição ${idOf(r)}` }, idOf(r), " ↗") },
      { label: "Ativo", value: (r) => r.symbol }, { label: "Lado", value: (r) => r.side },
      { label: "Magic", num: true, value: (r) => (r.magics_text ?? r.magics).join(", ") },
      { label: "Volume", num: true, value: (r) => fmt.num(r.volume), csv: (r) => r.volume },
      { label: "Entrada (servidor)", value: (r) => fmt.serverTime(r.entry_time, true) },
      { label: "Saída (servidor)", value: (r) => (r.exit_time ? fmt.serverTime(r.exit_time, true) : "aberta") },
      { label: "Duração", value: (r) => duration(r.duration_s), csv: (r) => r.duration_s ?? "" },
      { label: "Bruto", num: true, value: (r) => fmt.signed(r.gross), csv: (r) => r.gross },
      { label: "Custos", num: true, value: (r) => fmt.num(r.costs), csv: (r) => r.costs },
      { label:"Líquido",sticky:"table-fixed-net",num:true,value:(r)=>fmt.signed(r.net),cls:r=>fmt.signClass(r.net),csv:r=>r.net??"" },
      { label: "Deals", value: (r) => (r.deals_text ?? r.deals).join(", ") },
      { label: "Estado", value: (r) => r.status + (r.partial ? " (saída parcial)" : ""), cls: (r) => (r.status === "incompleta" ? "bad" : r.status === "aberta" ? "warn" : "") },
      { label: "Obs.", wrap: true, value: (r) => [r.reversal ? `reversão (${r.legs} pernas)` : "", ...r.reasons.map((x) => x.message)].filter(Boolean).join("; ") },
    ];
    const shown = data.operations.length < data.operations_total ? `${data.operations.length} mais recentes de ${data.operations_total}` : `${data.operations.length}`;
    const notice = h("span", { role: "status", class: "hint" });
    const snapshot = seq;
    const download = h("button", { onclick: async () => {
      if (snapshot !== seq) return;
      const params = request();
      download.disabled = true;
      clear(notice, "Conferindo o resultado…");
      try {
        const response = await fetch(`/api/performance/operations.csv?${params}`, { credentials: "same-origin", cache: "no-store" });
        if (!response.ok) throw new Error((await response.json()).error || "Falha ao conferir a exportação.");
        if (!response.headers.get("Content-Type")?.startsWith("text/csv")) throw new Error("Arquivo CSV indisponível.");
        const blob = await response.blob();
        if (!download.isConnected || snapshot !== seq) return;
        const url = URL.createObjectURL(blob);
        const link = h("a", { href: url, download: "mt5plus-operacoes.csv" });
        document.body.append(link);
        link.click();
        link.remove();
        setTimeout(() => URL.revokeObjectURL(url), 0);
        clear(notice, `CSV gerado com ${data.operations_total} operações.`);
      } catch (error) {
        if (snapshot === seq) clear(notice, errorBox(error));
      } finally { download.disabled = false; }
    } }, "Exportar CSV");
    const groups={resumo:["Posição","Ativo","Lado","Magic","Entrada (servidor)","Saída (servidor)","Custos","Líquido","Estado"],resultado:["Posição","Ativo","Volume","Bruto","Custos","Líquido"],auditoria:["Posição","Ativo","Magic","Duração","Líquido","Deals","Estado","Obs."],todas:columns.map(c=>c.label)};
    const operations=h("div"),opsNote=h("p",{class:"hint"});
    let opsSort=null;
    const valueFor=(r,label)=>({"Posição":String(idOf(r)),"Ativo":r.symbol,"Lado":r.side,"Volume":r.volume,"Duração":r.duration_s,"Entrada (servidor)":r.entry_time,"Saída (servidor)":r.exit_time,"Bruto":r.gross,"Custos":r.costs,"Líquido":r.net,"Estado":r.status,"Magic":(r.magics_text??r.magics).join(", "),"Deals":(r.deals_text??r.deals).join(", ")}[label]??"");
    function paint(){
      const cols=columns.filter(c=>(groups[operationGroup]||groups.resumo).includes(c.label));
      const rows=opsSort?[...data.operations].sort((a,b)=>{const x=valueFor(a,opsSort.label),y=valueFor(b,opsSort.label);return (typeof x==="number"&&typeof y==="number"?x-y:String(x).localeCompare(String(y),"pt-BR"))*opsSort.dir;}):data.operations;
      clear(operations,table(cols.map(c=>({...c,ariaSort:opsSort?.label===c.label?(opsSort.dir===1?"ascending":"descending"):"none",
        header:h("button",{class:"table-sort","aria-label":"Ordenar operação por "+c.label,onclick:()=>{opsSort={label:c.label,dir:opsSort?.label===c.label?-opsSort.dir:(c.num?-1:1)};paint();}},c.label)})),rows,{maxHeight:"520px"}));
      opsNote.textContent=`${cols.length} de ${columns.length} colunas · ordenação somente das ${data.operations.length} linhas visíveis · CSV integral do filtro, não da tabela resumida.`;
    }
    paint();
    return h("section", { class: "card section operations-table" }, h("h2", {}, "Operações", h("span", { class: "right" }, h("span", { class: "muted" }, shown),
      download)), notice,
      h("div",{class:"toolbar","aria-label":"Grupos de colunas das operações"},Object.entries({resumo:"Resumo",resultado:"Resultado e custos",auditoria:"Auditoria",todas:"Todas"}).map(([k,label])=>h("button",{onclick:()=>{operationGroup=k;localStorage.setItem("mt5p.operationColumns",k);paint();}},label))),opsNote,operations,
      h("p", { class: "hint" }, "Abra uma posição para consultar o motivo de saída e a trajetória observada. O CSV inclui todas as operações do filtro e a duração em segundos."));
  }

  clear(body, h("p", { class: "muted" }, "Carregando…"));
  load();
  const off = store.on((_, keys) => { if (keys.includes("period")) load(); });
  return () => { seq++; off(); dropCharts(); };
}

// ---------------------------------------------------------------------------------------------- Livro dos robôs
const DIMENSIONS = [["day_of_week", "Dia da semana"], ["time_bucket", "Faixa de horário"], ["hour", "Hora"], ["event_impact", "Impacto de notícia"],
  ["volatility_bucket", "Volatilidade"], ["month", "Mês"], ["week_of_month", "Semana do mês"]];
const DEFAULT_DIMS = ["day_of_week", "time_bucket", "event_impact", "volatility_bucket"];
const WEEKDAYS = ["Seg", "Ter", "Qua", "Qui", "Sex"];

const metricsColumns = (first) => [first,
  { label: "Nº", num: true, value: (r) => fmt.int(r.n) },
  { label: "Acerto", num: true, value: (r) => fmt.pct(r.win_rate) },
  { label: "Fator de lucro", num: true, value: pfText },
  { label: "Expectativa", num: true, value: (r) => fmt.signed(r.expectancy), cls: (r) => fmt.signClass(r.expectancy) },
  { label: "Líquido", num: true, value: (r) => fmt.signed(r.net), cls: (r) => fmt.signClass(r.net) },
  { label: "Queda máx.", num: true, value: (r) => fmt.pct(r.max_drawdown_pct) },
  { label: "Amostra", value: (r) => (r.small ? "pequena" : "ok"), cls: (r) => (r.small ? "warn" : "") }];

function ledgerTab(root) {
  const runsBox = h("div");
  const lensBox = h("div");
  const runBox = h("div");
  const calendarBox = h("div");
  const includeHidden = h("input", { type: "checkbox", "aria-label": "Incluir execuções auxiliares" });
  const importButton = h("button", { class: "primary", onclick: () => importRuns() }, "Importar backtests gravados");
  const importStatus=h("p",{role:"status",class:"hint"});
  const emptyHelp=()=>h("section",{class:"card"},h("h2",{},"Análises ainda indisponíveis"),
    h("p",{},"Importe um backtest gravado com operações ou execute um teste em Backtests. Relatórios, regras e trajetórias precisam de uma execução no livro; resultados sem operações não habilitam essas análises."),
    h("a",{class:"btn",href:"#/backtests"},"Abrir Backtests"));
  clear(root,
    h("p", { class: "hint muted" }, "O livro de operações dos backtests (mt5x trades). Cada número é o da CLI; nada aqui roda backtest novo, só lê o que está gravado (a comparação de modos re-simula um run já gravado, sem gravar)."),
    h("section", { class: "card" }, h("h2", {}, "Livro de operações"),
      h("div", { class: "toolbar" }, importButton, h("label", { class: "check" }, includeHidden, "incluir execuções auxiliares (bateria, paridade)"),
        h("span", { class: "hint" }, "Aditivo: run já no livro fica como está (mt5x trades import).")), importStatus, runsBox),
    h("div", { class: "section" }, lensBox),
    h("div", { class: "section" }, runBox),
    h("div", { class: "section" }, calendarBox));

  let runs = { runs: [], robots: [], symbols: [] };
  let modes = [], loaded = false;
  async function loadRuns() {
    try { runs = await api("/api/trades/runs"); loaded=true; } catch (error) {
      clear(runsBox, errorBox(error),h("button",{onclick:loadRuns},"Tentar listar novamente"));
      if(!loaded){clear(lensBox);clear(runBox);}
      return;
    }
    clear(runsBox, table([
      { label: "Run", value: (r) => h("details",{},h("summary",{},r.run_id.slice(0,12)),h("code",{style:"overflow-wrap:anywhere"},r.run_id)) }, { label: "Robô", value: (r) => r.robot_key }, { label: "Ativo", value: (r) => r.symbol },
      { label: "TF", value: (r) => r.timeframe }, { label: "Fonte", value: (r) => r.source }, { label: "Operações", num: true, value: (r) => fmt.int(r.trades) },
      { label: "Completude", value: (r) => r.completeness, cls: (r) => (r.completeness !== "completo" ? "warn" : "") }], runs.runs,
      { empty: "Livro vazio. Importe os backtests gravados ou rode um backtest em Backtests.", maxHeight: "260px" }),
      h("p", { class: "hint" }, `${runs.runs.length} run(s) no livro.`));
    if (runs.runs.length) {drawLens();drawRun();}
    else {clear(lensBox,emptyHelp());clear(runBox);}
  }

  async function importRuns() {
    importButton.disabled = true;
    importStatus.className="hint";importStatus.textContent="Importando resultados gravados…";
    try {
      const done = await api("/api/trades/import", { method: "POST", body: { include_hidden: includeHidden.checked } });
      importStatus.textContent=`Importação: ${done.runs} run(s) lido(s), ${done.trades} operação(ões); ${done.skipped} já estavam no livro ou são auxiliares.`;
      await loadRuns();
    } catch (error) {
      importStatus.className="notice bad";importStatus.textContent="Falha na importação: "+error.message+". Confira a origem e tente novamente. A importação é aditiva; consulte o livro para confirmar o que foi gravado.";
      await loadRuns();
    } finally {importButton.disabled = false;}
  }

  // Relatório, insights e simulação de regras por lente (robô ou ativo).
  function drawLens() {
    const kind = h("select", { "aria-label": "Lente" }, h("option", { value: "robot" }, "Robô"), h("option", { value: "symbol" }, "Ativo"));
    const target = h("select", { "aria-label": "Robô ou ativo da lente" });
    const fill = () => clear(target, (kind.value === "robot" ? runs.robots : runs.symbols).map((x) => h("option", { value: x }, x)));
    fill();
    const dims = DIMENSIONS.map(([key, label]) => [key, h("input", { type: "checkbox", checked: DEFAULT_DIMS.includes(key) }), label]);
    const save = h("input", { type: "checkbox" });
    const days = WEEKDAYS.map((label, i) => [i, h("input", { type: "checkbox" }), label]);
    const hours = h("input", { type: "text", placeholder: "HH:MM-HH:MM", size: 12, "aria-label": "Janela de horário" });
    const noNews = h("input", { type: "checkbox" });
    const noVol = h("input", { type: "checkbox" });
    const exportProposal = h("input", { type: "checkbox" });
    const out = h("div");
    const status = h("p", { class: "hint muted", role: "status" });
    const buttons = [];
    const lens = () => ({ [kind.value]: target.value });
    let busy=false;
    const selectedRuns=()=>runs.runs.filter(r=>(kind.value==="robot"?r.robot_key:r.symbol)===target.value);
    const update = () => {
      const eligible=selectedRuns();
      buttons.forEach((b,i)=>{b.disabled=busy||!eligible.length||(i===2&&!days.some(([,x])=>x.checked)&&!hours.value.trim()&&!noNews.checked&&!noVol.checked);});
      if(!busy)status.textContent=eligible.length?`${eligible.length} execução(ões) · ${eligible.reduce((n,r)=>n+r.trades,0)} operações. ${eligible.some(r=>r.completeness!=="completo")?"Há registros parciais; análises dependentes da entrada têm limitações. ":""}Simular regras requer ao menos uma regra.`:"Nenhuma execução para esta lente.";
    };
    const run = async (path, body, drawResult) => {
      if (!target.value) { toast("Escolha um robô ou ativo do livro.", "warn"); return; }
      busy=true;update();
      status.textContent = "Calculando sobre o livro…";
      clear(out);
      try { drawResult(await api(path, { method: "POST", body })); status.textContent = ""; } catch (error) { status.textContent = ""; clear(out, errorBox(error)); }
      busy=false;update();
    };
    buttons.push(
      h("button", { class: "primary", onclick: () => run("/api/trades/report", { ...lens(), by: dims.filter(([, box]) => box.checked).map(([k]) => k).join(",") || DEFAULT_DIMS.join(",") }, drawReport) }, "Relatório"),
      h("button", { onclick: () => run("/api/trades/insights", { ...lens(), save: save.checked }, drawInsights) }, "Procurar insights"),
      h("button", { onclick: () => run("/api/trades/simulate", { ...lens(), exclude_days: days.filter(([, box]) => box.checked).map(([i]) => i),
        window: hours.value.trim() || null, no_news: noNews.checked, no_high_vol: noVol.checked, export: exportProposal.checked }, drawSimulation) }, "Simular regras"));
    kind.addEventListener("change",()=>{fill();clear(out);update();});
    target.addEventListener("change",()=>{clear(out);update();});
    for(const el of [...days.map(([,x])=>x),hours,noNews,noVol])el.addEventListener("input",update);
    update();
    clear(lensBox, h("section", { class: "card" }, h("h2", {}, "Relatório, insights e regras por lente"),
      h("p", { class: "hint" }, "O mesmo de mt5x trades report | insights | simulate --robot | --symbol."),
      h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Lente", kind, target), ...buttons),
      h("div", { class: "toolbar" }, h("span", { class: "label" }, "Dimensões do relatório:"), dims.map(([, box, label]) => h("label", { class: "check" }, box, label))),
      h("div", { class: "toolbar" }, h("label", { class: "check" }, save, "gravar os insights (--save)")),
      h("div", { class: "toolbar" }, h("span", { class: "label" }, "Regras da simulação:"), h("span", {}, "não operar"), days.map(([, box, label]) => h("label", { class: "check" }, box, label)),
        h("label", { class: "chip" }, "só entre", hours), h("label", { class: "check" }, noNews, "sem notícia de impacto alto"), h("label", { class: "check" }, noVol, "sem volatilidade alta"),
        h("label", { class: "check" }, exportProposal, "gravar a proposta em exports/propostas (--export)")),
      status, out));

    function drawReport(r) {
      const t = r.total;
      const byRobot = r.scope.startsWith("robot:");
      clear(out, h("div", { class: "grid cards section" },
        metric("Operações", fmt.int(t.n), r.scope), metric("Acerto", fmt.pct(t.win_rate)), metric("Fator de lucro", pfText(t)),
        metric("Expectativa", fmt.signed(t.expectancy), `intervalo de 90%: ${fmt.signed(t.ci_low)} a ${fmt.signed(t.ci_high)}`, fmt.signClass(t.expectancy)),
        metric("Líquido", fmt.signed(t.net), "", fmt.signClass(t.net)), metric("Queda máxima", fmt.pct(t.max_drawdown_pct), "sobre o capital inicial de referência", t.max_drawdown_pct ? "bad" : "")),
      h("div", { class: "notice" }, r.context_text.map((line) => h("p", {}, line))),
      h("h3", {}, byRobot ? "Por ativo" : "Por robô"),
      table(metricsColumns(byRobot ? { label: "Ativo · TF", value: (x) => `${x.symbol} ${x.timeframe}` } : { label: "Robô", value: (x) => x.robot_key }), r.lens),
      Object.entries(r.by).map(([dim, rows]) => [h("h3", {}, (DIMENSIONS.find(([k]) => k === dim) || [dim, dim])[1]),
        table(metricsColumns({ label: "Grupo", value: (x) => String(x[dim]) }), rows, { maxHeight: "320px" })]));
    }
    function drawInsights(r) {
      clear(out, h("p", { class: "hint" }, `${r.scope}: só valem os confirmados na reserva final; o resto é hipótese.`),
        table([{ label: "Estado", value: (x) => x.state, cls: (x) => (x.state === "validado" ? "good" : "muted") }, { label: "Insight", wrap: true, value: (x) => x.text }],
          r.insights, { empty: "Nenhum grupo com operações suficientes para testar." }));
    }
    function drawSimulation(r) {
      const e = r.evaluation;
      const cols = [{ label: "Parte", value: (x) => x.label },
        { label: "Nº antes → depois", num: true, value: (x) => `${fmt.int(x.before.n)} → ${fmt.int(x.after.n)}` },
        { label: "Expectativa", num: true, value: (x) => `${fmt.signed(x.before.expectancy)} → ${fmt.signed(x.after.expectancy)}` },
        { label: "Fator de lucro", num: true, value: (x) => `${pfText(x.before)} → ${pfText(x.after)}` },
        { label: "Queda", num: true, value: (x) => `${fmt.pct(x.before.max_drawdown_pct)} → ${fmt.pct(x.after.max_drawdown_pct)}` }];
      clear(out, h("p", {}, `${r.scope}: ${(e.rules || []).join("; ")}`),
        table(cols, [{ label: "Procura", ...e.search }, { label: "Reserva final", ...e.holdout }]),
        h("p", { class: e.weak ? "warn" : "" }, `Provas do walk-forward: melhorou em ${e.folds_improved} de ${e.folds.length}. ${e.note}`),
        r.proposal ? h("p", { class: "notice" }, `Proposta gravada em ${r.proposal} (para virar preset passa por validate, bateria e paridade).`) : null);
    }
  }

  // Um run: trajetória (trades trajectory) e modos de execução (trades compare).
  function drawRun() {
    if(!loaded||!runs.runs.length){clear(runBox);return;}
    const pick = h("select", { "aria-label": "Run do livro" }, runs.runs.map((r) => h("option", { value: r.run_id }, `${r.run_id.slice(0, 12)} · ${r.robot_key} · ${r.symbol} ${r.timeframe} (${r.trades})`)));
    const unit = h("select", { "aria-label": "Unidade" }, [["money", "moeda"], ["price", "preço"], ["points", "pontos"], ["R", "R"]].map(([v, l]) => h("option", { value: v }, l)));
    const thresholds = h("input", { type: "text", placeholder: "limiares: 100,-50", size: 16, "aria-label": "Limiares" });
    const asOf = h("input", { type: "text", placeholder: "corte (abertas)", size: 18, "aria-label": "Corte" });
    const preset = h("input", { type: "text", placeholder: "preset (martingale)", size: 18, "aria-label": "Preset" });
    const modeBoxes = modes.map((m) => [m.key, h("input", { type: "checkbox", checked: m.exit }), `${m.name}${m.sequence ? " (estudo)" : ""}`]);
    const out = h("div");
    const status = h("p", { class: "hint muted", role: "status" });
    const numbers = (text) => text.split(",").map((x) => x.trim()).filter(Boolean).map(Number);
    const go = async (path, body, drawResult) => {
      if (!pick.value) { toast("O livro não tem runs.", "warn"); return; }
      if(calculating)return;
      const id=pick.value;
      calculating=true;refreshAvailability();
      status.textContent = "Lendo o run…";
      clear(out);
      try {const result=await api(path,{method:"POST",body});if(id===pick.value)drawResult(result);}
      catch(error){if(id===pick.value)clear(out,errorBox(error));}
      finally{calculating=false;status.textContent="";refreshAvailability();}
    };
    const trajectory=h("button",{onclick:()=>go("/api/trades/trajectory",{run:pick.value,unit:unit.value,thresholds:numbers(thresholds.value),as_of:asOf.value.trim()||null},drawTrajectory)},"Trajetória");
    const gradients = gradientInputs(modes, () => clear(out));
    const compare=h("button",{onclick:()=>{
      const selected=modeBoxes.filter(([k,box])=>box.checked&&allowed.has(k)).map(([k])=>k);
      go("/api/trades/compare",{run:pick.value,modes:selected,parameters:gradients.read(selected),
          preset:preset.value.trim()||null},drawCompare);
    }},"Comparar modos");
    function choose(flag) {
      for(const [key,box] of modeBoxes)box.checked=flag&&allowed.has(key);
      clear(out);refreshAvailability();
    }
    const allModes=h("button",{onclick:()=>choose(true)},"Marcar todos os modos compatíveis");
    const clearModes=h("button",{onclick:()=>choose(false)},"Limpar modos");
    const availability=h("p",{class:"hint",role:"status"});
    let reviewGeneration=0, allowed=new Set(), pending=false, reviewMessage="", calculating=false;
    const refreshAvailability=()=>{
      const r=runs.runs.find(x=>x.run_id===pick.value);
      gradients.lock(calculating);
      pick.disabled=preset.disabled=calculating;
      trajectory.disabled=!r||calculating;
      allModes.disabled=clearModes.disabled=pending||calculating||!allowed.size;
      for(const [key,box] of modeBoxes){box.disabled=pending||calculating||!allowed.has(key);if(!pending&&!allowed.has(key))box.checked=false;}
      compare.disabled=calculating||pending||!allowed.size||!modeBoxes.some(([key,box])=>box.checked&&allowed.has(key));
      availability.textContent=!r?"Selecione uma execução.":`Origem: ${r.source} · ${r.completeness}. ${pending?"Conferindo pré-requisitos…":reviewMessage}`;
    };
    const qualify=async()=>{
      const generation=++reviewGeneration, id=pick.value;
      pending=true;allowed=new Set();refreshAvailability();
      try{
        const q=await api("/api/trades/qualification?"+new URLSearchParams({run:id,preset:preset.value.trim()}));
        if(generation!==reviewGeneration||q.run!==pick.value)return;
        allowed=new Set(q.allowed_modes);reviewMessage=q.reason;
        for(const [key,box] of modeBoxes)if(allowed.has(key)&&modes.find(m=>m.key===key)?.exit)box.checked=true;
      }catch(error){if(generation!==reviewGeneration)return;reviewMessage="Não foi possível conferir os pré-requisitos: "+error.message;}
      pending=false;refreshAvailability();
    };
    pick.addEventListener("change",()=>{clear(out);qualify();});
    preset.addEventListener("change",()=>{clear(out);qualify();});
    for(const [,box] of modeBoxes)box.addEventListener("change",()=>{clear(out);refreshAvailability();});
    qualify();
    clear(runBox, h("section", { class: "card" }, h("h2", {}, "Run: trajetória e modos de execução"),
      h("p", { class: "hint" }, "O mesmo de mt5x trades trajectory --run e mt5x trades compare --run. A comparação re-simula o run gravado sobre as mesmas entradas, sem gravar."),
      h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Run", pick)),
      h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Unidade", unit), thresholds, asOf,
        trajectory),
      h("div", { class: "toolbar" }, modeBoxes.map(([key, box, label]) =>
        h("label", { class: "check", title: modes.find(m=>m.key===key)?.help }, box, label)), preset),
      gradients.widget, h("div", { class: "toolbar" }, allModes, clearModes, compare),
      availability,status,out));

    function drawTrajectory(t) {
      const reason = { no_trades: "Nenhuma operação no ledger para esse run.", missing_producer_observations: "Run sem observações do produtor: refaça a execução para consultar caixa por ciclo; preço pode ser consultado separadamente." }[t.reason];
      const blob = new Blob([JSON.stringify(t, null, 1)], { type: "application/json" });
      clear(out, h("div", { class: "seal" }, h("span", {}, `estado ${t.status}`), h("span", {}, `${t.units.length} unidade(s) de ${t.n_ledger} no livro`),
        h("span", {}, `base ${t.data_basis}`), h("span", {}, `unidade ${t.unit}`), h("a", { class: "btn", href: URL.createObjectURL(blob), download: `trajetoria_${t.run_id.slice(0, 12)}.json` }, "Baixar JSON")),
        reason ? h("p", { class: "notice" }, reason) : null,
        table([{ label: "Seq", num: true, value: (u) => String(u.identity ? u.identity.seq : "—") }, { label: "Estado", value: (u) => u.status },
          { label: "Idade (min)", num: true, value: (u) => fmt.num(u.age_min, 0) }, { label: "Resultado final", num: true, value: (u) => fmt.signed(u.final_net_pnl), cls: (u) => fmt.signClass(u.final_net_pnl) },
          { label: "MFE", num: true, value: (u) => fmt.num(u.mfe_observed) }, { label: "MAE", num: true, value: (u) => fmt.num(u.mae_observed) },
          { label: "Censurada", value: (u) => (u.right_censored ? "sim" : "não") },
          { label: "Limitações", wrap: true, value: (u) => (u.limitations || []).join(", ") }], t.units, { maxHeight: "360px", empty: "Sem unidades." }),
        h("p", { class: "hint" }, `Relógio: ${t.clock_qualification}; cruzamento absoluto ${t.absolute_crossing.state} (${t.absolute_crossing.reason}).`));
    }
    function drawCompare(c) {
      const items = Object.values(c.modes);
      clear(out, comparisonNotice(c), table([...metricsColumns({ label: "Modo", value: (x) => x.name + (x.study_only ? " (só estudo)" : "") }),
          {label:"Adições", num:true, value:x=>fmt.int(x.gradient?.additions)},
          {label:"Parciais", num:true, value:x=>fmt.int(x.gradient?.partials)},
          {label:"Pico por ciclo", num:true, value:x=>fmt.int(x.gradient?.peak_positions)},
          {label:"Pico em lotes", num:true, value:x=>fmt.num(x.gradient?.peak_lots,3)}],
        items.map((m) => ({ name: m.name, study_only: m.study_only, ...m.metrics }))),
        items.some((m) => (m.safety_notes || []).length)
          ? h("ul", { class: "notice warn" }, items.flatMap((m) => (m.safety_notes || []).map((n) => h("li", {}, `${m.name}: ${n}`)))) : null);
    }
  }

  async function loadCalendar() {
    let s;
    try { s = await api("/api/trades/calendar"); } catch (error) { clear(calendarBox, errorBox(error)); return; }
    const rows = Object.entries(s.sources).map(([source, x]) => ({ source, ...x }));
    const importFrom = async (source, button) => {
      button.disabled = true;
      try { const r = await api("/api/trades/calendar/import", { method: "POST", body: { source } }); toast(`${r.events} evento(s) importado(s) da fonte ${r.source}.`); loadCalendar(); }
      catch (error) { toast(error.message, "bad"); button.disabled = false; }
    };
    const csv = h("button", { onclick: () => importFrom("csv", csv) }, "Importar CSV de eventos");
    const mt5 = h("button", { onclick: () => importFrom("mt5", mt5) }, "Importar exportação do MT5");
    clear(calendarBox, h("section", { class: "card" }, h("h2", {}, "Calendário econômico do livro"),
      h("p", { class: "hint" }, "O de mt5x trades calendar status | import: as notícias que o relatório usa em “Impacto de notícia”. A importação lê o arquivo padrão ([SCREENER] events_file, ou a exportação mais recente do MT5 em Common\\Files). Instalar o script e pedir a exportação ao terminal seguem na CLI (trades calendar install | export)."),
      h("div", { class: "toolbar" }, csv, mt5),
      table([{ label: "Fonte", value: (x) => x.source }, { label: "Eventos", num: true, value: (x) => fmt.int(x.events) },
        { label: "De", value: (x) => fmt.isoDate(x.first) }, { label: "Até", value: (x) => fmt.isoDate(x.last) },
        { label: "Impacto alto", num: true, value: (x) => fmt.int(x.high_impact) }], rows, { empty: "Calendário vazio." }),
      h("p", { class: "hint" }, `Unido: ${s.merged_events} evento(s) depois de juntar as fontes.`)));
  }

  api("/api/trades/modes").then((m) => { modes = m.modes; drawRun(); }).catch(() => {});
  loadRuns();
  loadCalendar();
  return null;
}
