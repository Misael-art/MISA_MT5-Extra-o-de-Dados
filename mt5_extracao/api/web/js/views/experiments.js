// Laboratório › Validar e comparar › Experimentos: journal canônico (mt5_extracao.experiments). Consulta igual ao
// "Registro de estudos" do Tk; registrar protocolo, pedido, avaliação e acesso à reserva pelos mesmos serviços de
// mt5x experiments. O journal não aprova estatística nem qualifica reserva final; nada aqui envia ordem.
import { api, clear, confirmDialog, h, table } from "../core.js";

// Rótulos do diálogo do Tk (ui/experiments.py).
const STATES = { requested: "Registrado", running: "Em execução", run_recorded: "Execução gravada", reused: "Resultado reutilizado",
  cached: "Resultado já existente", rejected: "Recusado", refused: "Recusado", discarded: "Descartado", failed: "Falhou",
  cancelled: "Cancelado", interrupted: "Interrompido" };
const ROLES = { train: "Treino", validation: "Validação", holdout: "Reserva" };
const PURPOSES = { evaluation: "Avaliação", tuning: "Ajuste", proposal_after_access: "Proposta após acesso" };
const EXPOSURE = { used_for_tuning: "Usada para ajuste", access_recorded: "Acesso registrado", no_recorded_access: "Sem acesso registrado" };
const pretty = (value) => JSON.stringify(value, null, 2);
const ORDER = ["train", "validation", "holdout"];
const ordered = (obj) => ORDER.filter((k) => k in obj);
// Vírgula decimal como a CLI; ausência fica "—", nunca zero.
const num = (v, d = 2) => (v === null || v === undefined || Number.isNaN(Number(v)) ? "—" : Number(v).toFixed(d).replace(".", ","));
const pct = (v) => (v === null || v === undefined ? "—" : `${num(Number(v) * 100, 1)}%`);
const select = (label, entries, value) => h("select", { "aria-label": label }, entries.map(([k, v]) => h("option", { value: k, selected: k === value }, v)));

export function renderExperiments(container, inventoryRequest) {
  const status = h("p", { class: "hint muted", role: "status" });
  const listBox = h("div");
  const detailBox = h("div");
  const draftBox = h("div");
  clear(container, h("section", { class: "card", "aria-label": "Experimentos" },
    h("h2", {}, "Validar e comparar · Experimentos", h("span", { class: "right" }, "experiments · mesmos serviços de mt5x experiments e do Registro de estudos")),
    h("p", { class: "hint muted" }, "Protocolo imutável com papéis treino, validação e reserva sobre snapshots congelados; cada pedido e cada acesso entram no journal antes do resultado. Execução gravada indica persistência do resultado; aprovação estatística, livro e reserva final exigem validação própria."),
    h("div", { class: "toolbar" }, h("button", { onclick: () => reload() }, "Atualizar")), status, listBox, detailBox,
    h("details", { class: "section" }, h("summary", {}, "Novo protocolo"), draftBox)));

  let alive = true, chosen = null, strategies = [], series = [], shownResult = null;

  async function reload() {
    status.textContent = "Consultando protocolos registrados…";
    try {
      const data = await api("/api/experiments");
      if (!alive) return;
      clear(listBox, table([
        { label: "Protocolo", value: (p) => h("button", { class: "link", dataset: { protocol: p.protocol_id }, "aria-pressed": String(p.protocol_id === chosen), onclick: () => open(p.protocol_id) }, p.name) },
        { label: "Revisão", num: true, value: (p) => p.revision },
        { label: "Registro", value: (p) => p.created_at },
        { label: "ID", value: (p) => p.protocol_id.slice(0, 12) },
      ], data.items, { empty: "Nenhum protocolo registrado. Monte um em Novo protocolo; a consulta não cria avaliações." }));
      status.textContent = `${data.items.length} protocolo(s) registrado(s).`;
      if (data.items.length && !data.items.some((p) => p.protocol_id === chosen)) chosen = data.items[0].protocol_id;
      if (chosen) open(chosen);
    } catch (error) { status.textContent = `Registro indisponível: ${error.message}`; }
  }

  async function open(protocolId) {
    chosen = protocolId;
    listBox.querySelectorAll("button[data-protocol]").forEach((b) => b.setAttribute("aria-pressed", String(b.dataset.protocol === protocolId)));
    try {
      const data = await api(`/api/experiments/${encodeURIComponent(protocolId)}`);
      if (!alive || chosen !== protocolId) return;
      show(data);
    } catch (error) { clear(detailBox, h("p", { class: "muted" }, `Protocolo indisponível: ${error.message}`)); }
  }

  function show(data) {
    const s = data.status, p = s.protocol, def = p.definition;
    const requestDetail = h("div");
    const requests = table([
      { label: "Estado", value: (r) => STATES[r.state] || r.state, cls: (r) => (["rejected", "refused", "failed"].includes(r.state) ? "bad" : "") },
      { label: "Dados", value: (r) => ROLES[r.payload.role] || r.payload.role },
      { label: "Origem", value: (r) => (r.payload.origin === "manual" ? "Manual" : "Automática") },
      { label: "Finalidade", value: (r) => PURPOSES[r.payload.purpose] || r.payload.purpose },
      { label: "Estratégia", value: (r) => (r.payload.composition && r.payload.composition.strategy ? r.payload.composition.strategy.key : "—") },
      { label: "", value: (r) => h("span", {}, h("button", { class: "link", onclick: () => showRequest(r, requestDetail) }, "Detalhe"), " ",
        ["requested", "failed", "interrupted", "run_recorded", "reused"].includes(r.state) ? h("button", { class: "link", onclick: () => evaluate(r, requestDetail) }, r.run_id ? "Entregar resultado" : "Avaliar") : null) },
    ], s.requests, { empty: "Nenhum pedido registrado neste protocolo." });
    const exposure = ordered(s.exposure).map((role) => [role, s.exposure[role]]).map(([role, v]) => h("li", {}, `${ROLES[role] || role}: ${EXPOSURE[v.status] || v.status}; ${v.recorded_accesses} acesso(s) registrado(s).`));
    const patterns = table([
      { label: "Família", value: (i) => i.receipt.family }, { label: "Ativo / TF", value: (i) => `${i.receipt.symbol} / ${i.receipt.timeframe}` },
      { label: "Papel", value: (i) => ROLES[i.receipt.role] || i.receipt.role }, { label: "Eventos", num: true, value: (i) => i.receipt.event_count },
      { label: "Estado", value: () => "Exploratória" },
    ], data.patterns, { empty: "Nenhuma avaliação de padrões persistida. A consulta não executa pesquisa." });
    if (shownResult && shownResult.request.protocol_id === p.protocol_id) {
      showRequest(shownResult.request, requestDetail, shownResult);
      shownResult = null;
    }
    const events = s.events.slice(-100).reverse();
    clear(detailBox,
      h("h3", { class: "section" }, `${def.name} · revisão ${def.revision} · ${p.protocol_id.slice(0, 12)}`),
      h("p", { class: "hint muted" }, `${p.context.identity ? `${p.context.identity.symbol} ${p.context.identity.timeframe} · ` : ""}critério ${def.criteria.id} v${def.criteria.version} · objetivo ${def.objective.id} v${def.objective.version} · semente ${def.seed} · papéis ${ordered(def.roles).map((r) => ROLES[r] || r).join(", ")}`),
      h("h4", {}, "Pedidos"), requests, requestDetail, requestForm(p),
      h("h4", {}, "Dados e reserva"),
      h("ul", { class: "hint" }, h("li", {}, "Exposição externa anterior: desconhecida. Ausência de acesso registrado não certifica reserva intocada."),
        h("li", {}, "A contagem inclui intervalos sobrepostos da mesma origem em outros protocolos."),
        h("li", {}, "Reserva final qualificada: não. Aprovação estatística: não. Livro qualificado: não."), exposure),
      accessForm(p),
      h("h4", {}, "Padrões"), patterns,
      h("details", {}, h("summary", {}, "Protocolo congelado e intervalos efetivos"), h("pre", { class: "mono" }, pretty(def)), h("pre", { class: "mono" }, pretty(p.context))),
      h("details", {}, h("summary", {}, `Eventos (${s.events.length}; últimos 100, mais recentes primeiro)`),
        table([{ label: "#", num: true, value: (e) => e.event_seq }, { label: "Quando", value: (e) => e.created_at }, { label: "Tipo", value: (e) => e.kind },
          { label: "Pedido", value: (e) => (e.request_id ? e.request_id.slice(0, 12) : "—") }, { label: "Dados", wrap: true, value: (e) => JSON.stringify(e.payload) }], events, { maxHeight: "320px" })));
  }

  function showRequest(r, box, result) {
    const metrics = result && result.run ? result.run.metrics : null;
    clear(box, h("h4", {}, `Pedido ${r.request_id.slice(0, 12)} · ${STATES[r.state] || r.state}`),
      h("dl", { class: "kv" }, h("dt", {}, "Alternativa"), h("dd", { class: "mono" }, r.alternative_id.slice(0, 16)),
        h("dt", {}, "Execução vinculada"), h("dd", { class: "mono" }, r.run_id || "—"),
        h("dt", {}, "Motivo"), h("dd", {}, r.error || "Sem erro registrado")),
      result && result.evaluation_error ? h("p", { class: "notice bad" }, result.evaluation_error) : null,
      metrics ? h("p", { class: "hint" }, `Execução gravada · ${metrics.trades ?? "—"} operações · PF ${num(metrics.profit_factor)} · resultado ${num(metrics.net_profit)} · DD ${pct(metrics.max_drawdown_pct)} (sem qualificação estatística).`) : null,
      h("details", {}, h("summary", {}, "Configuração efetiva congelada"), h("pre", { class: "mono" }, pretty(r.payload))));
  }

  async function evaluate(r, box) {
    clear(box, h("p", { class: "hint muted" }, "Avaliando: o journal registra o acesso antes do cálculo…"));
    try {
      const result = await api(`/api/experiments/requests/${encodeURIComponent(r.request_id)}/evaluate`, { method: "POST" });
      if (!alive) return;
      shownResult = result;          // o detalhe redesenhado mostra o resultado entregue
      await open(chosen);
    } catch (error) { clear(box, h("p", { class: "notice bad" }, `Avaliação recusada: ${error.message}`)); }
  }

  function requestForm(p) {
    const identity = p.context.identity || {};
    const key = h("input", { type: "text", placeholder: "chave do pedido (ex.: manual-1)", "aria-label": "Chave do pedido", style: "width:180px" });
    const strategy = select("Estratégia", strategies.map((s) => [s.key, s.name]), "ema_atr");
    const risk = h("input", { type: "number", min: "0.0001", max: "0.2", step: "0.001", value: "0.01", "aria-label": "Fração de risco", style: "width:90px" });
    const role = select("Papel", ordered(p.definition.roles).map((k) => [k, ROLES[k] || k]), "train");
    const purpose = select("Finalidade", [["evaluation", "Avaliação"], ["tuning", "Ajuste"]], "evaluation");
    const discard = h("input", { type: "text", placeholder: "motivo do descarte (opcional)", "aria-label": "Motivo do descarte", style: "width:220px" });
    const text = h("textarea", { rows: "10", class: "mono", "aria-label": "Composição (JSON)", style: "width:100%" });
    const note = h("p", { class: "hint muted", role: "status" });
    async function fill() {
      try { text.value = pretty(await api(`/api/experiments/composition?${new URLSearchParams({ strategy: strategy.value, symbol: identity.symbol || "", timeframe: identity.timeframe || "", risk_fraction: risk.value })}`)); }
      catch (error) { note.textContent = `Composição indisponível: ${error.message}`; }
    }
    async function submit() {
      let composition;
      try { composition = JSON.parse(text.value); } catch (error) { note.textContent = `Composição não é JSON válido: ${error.message}`; return; }
      try {
        const made = await api(`/api/experiments/${encodeURIComponent(p.protocol_id)}/requests`, { method: "POST",
          body: { key: key.value.trim(), composition, role: role.value, purpose: purpose.value, origin: "manual", discard_reason: discard.value.trim() } });
        note.textContent = `Pedido ${made.request_id.slice(0, 12)}: ${STATES[made.state] || made.state}${made.error ? ` — ${made.error}` : ""}.`;
        open(p.protocol_id);
      } catch (error) { note.textContent = `Pedido recusado: ${error.message}`; }
    }
    strategy.addEventListener("change", fill); risk.addEventListener("change", fill);
    fill();
    return h("details", {}, h("summary", {}, "Novo pedido (alternativa manual; composição BASE)"),
      h("div", { class: "toolbar" }, key, h("label", { class: "chip" }, "Estratégia", strategy), h("label", { class: "chip" }, "Risco", risk),
        h("label", { class: "chip" }, "Dados", role), h("label", { class: "chip" }, "Finalidade", purpose), discard,
        h("button", { class: "primary", onclick: submit }, "Registrar pedido")),
      text, note);
  }

  function accessForm(p) {
    const key = h("input", { type: "text", placeholder: "chave do acesso (ex.: consulta-1)", "aria-label": "Chave do acesso", style: "width:200px" });
    const role = select("Papel do acesso", ordered(p.context.roles).map((k) => [k, ROLES[k] || k]), "holdout" in p.context.roles ? "holdout" : ordered(p.context.roles)[0]);
    const purpose = select("Finalidade do acesso", [["evaluation", "Avaliação"], ["tuning", "Ajuste"]], "evaluation");
    const note = h("p", { class: "hint muted", role: "status" });
    async function submit() {
      const ok = await confirmDialog(`Registrar acesso a ${ROLES[role.value] || role.value} (${PURPOSES[purpose.value]})? O registro é permanente e conta na exposição deste intervalo em todos os protocolos.`);
      if (!ok) return;
      try {
        await api(`/api/experiments/${encodeURIComponent(p.protocol_id)}/access`, { method: "POST", body: { key: key.value.trim(), role: role.value, purpose: purpose.value } });
        note.textContent = "Acesso registrado.";
        open(p.protocol_id);
      } catch (error) { note.textContent = `Acesso recusado: ${error.message}`; }
    }
    return h("details", {}, h("summary", {}, "Registrar acesso antes de consumir o resultado reservado"),
      h("div", { class: "toolbar" }, key, h("label", { class: "chip" }, "Papel", role), h("label", { class: "chip" }, "Finalidade", purpose),
        h("button", { onclick: submit }, "Registrar acesso")), note);
  }

  function renderDraft() {
    const seriesSel = h("select", { "aria-label": "Ativo / TF do protocolo", style: "min-width:220px" },
      series.length ? series.map((r) => h("option", { value: `${r.symbol}|${r.timeframe_name}` }, `${r.symbol} · ${r.timeframe_name}`)) : h("option", { value: "" }, "Nenhuma série gravada"));
    const name = h("input", { type: "text", placeholder: "nome do protocolo", "aria-label": "Nome do protocolo", style: "width:200px" });
    const start = h("input", { type: "text", placeholder: "início comum (ISO, opcional)", "aria-label": "Início comum dos snapshots", style: "width:220px" });
    const rolesBox = h("div");
    const text = h("textarea", { rows: "14", class: "mono", "aria-label": "Definição do protocolo (JSON)", style: "width:100%", hidden: true });
    const createButton = h("button", { class: "primary", hidden: true, onclick: () => create() }, "Registrar protocolo");
    const note = h("p", { class: "hint muted", role: "status" });
    let rows = [];
    function drawRoles() {
      clear(rolesBox, table([
        { label: "Papel", value: (r) => ROLES[r.role] },
        { label: "Início da avaliação", value: (r) => { const el = h("input", { type: "text", value: r.evaluation_start, "aria-label": `Início da avaliação de ${ROLES[r.role]}`, style: "width:220px" }); el.addEventListener("change", () => { r.evaluation_start = el.value; }); return el; } },
        { label: "Fim do snapshot", value: (r) => { const el = h("input", { type: "text", value: r.end, "aria-label": `Fim do snapshot de ${ROLES[r.role]}`, style: "width:220px" }); el.addEventListener("change", () => { r.end = el.value; }); return el; } },
        { label: "", value: (r) => h("button", { class: "link", onclick: () => { rows = rows.filter((x) => x !== r); drawRoles(); } }, "Retirar") },
      ], rows, { empty: "Sugira as janelas ou retire papéis que não quer usar." }));
    }
    async function suggest() {
      const [s, tf] = (seriesSel.value || "|").split("|");
      try {
        const sp = await api(`/api/experiments/split-suggestion?${new URLSearchParams({ symbol: s, timeframe: tf })}`);
        rows = sp.roles; start.value = sp.start; drawRoles();
        note.textContent = `${sp.bars} barras: treino, validação e reserva em 60/20/20, intervalos de avaliação ordenados e sem sobreposição. Ajuste se quiser.`;
      } catch (error) { note.textContent = `Sugestão indisponível: ${error.message}`; }
    }
    async function freeze() {
      const [s, tf] = (seriesSel.value || "|").split("|");
      note.textContent = "Congelando um snapshot por papel (laboratory freeze)…";
      try {
        const d = await api("/api/experiments/protocol-draft", { method: "POST", body: { symbol: s, timeframe: tf, start: start.value.trim() || null, name: name.value.trim(), roles: rows } });
        text.value = pretty(d.definition); text.hidden = false; createButton.hidden = false;
        note.textContent = d.note;
      } catch (error) { note.textContent = `Rascunho recusado: ${error.message}`; }
    }
    async function create() {
      let definition;
      try { definition = JSON.parse(text.value); } catch (error) { note.textContent = `Definição não é JSON válido: ${error.message}`; return; }
      try {
        const made = await api("/api/experiments", { method: "POST", body: definition });
        note.textContent = `Protocolo ${made.definition.name} r${made.definition.revision} registrado (${made.protocol_id.slice(0, 12)}).`;
        chosen = made.protocol_id; reload();
      } catch (error) { note.textContent = `Protocolo recusado: ${error.message}`; }
    }
    clear(draftBox, h("p", { class: "hint muted" }, "Cada papel aponta para o próprio snapshot congelado (início comum, fim do papel) e começa a avaliar em evaluation_start; o aquecimento pode sobrepor, a avaliação não. Revise a definição antes de registrar: a revisão fica imutável."),
      h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Ativo / TF", seriesSel), name, start, h("button", { onclick: suggest }, "Sugerir janelas"),
        h("button", { onclick: freeze }, "Congelar snapshots e montar rascunho")), rolesBox, text, createButton, note);
    drawRoles();
  }

  Promise.all([api("/api/validation/options"), inventoryRequest]).then(([o, inv]) => {
    if (!alive) return;
    strategies = o.strategies;
    series = (inv.items || []).filter((r) => r.timeframe_name);
    renderDraft();
    reload();
  }).catch((error) => { status.textContent = `Experimentos indisponíveis: ${error.message}`; });
  return () => { alive = false; };
}
