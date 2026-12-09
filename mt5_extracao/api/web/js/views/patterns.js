// Laboratório › Validar e comparar › Padrões T13.4: campanhas de pesquisa de padrões no journal canônico, pelos mesmos
// serviços de mt5x laboratory pattern-* e experiments pattern-*. Recibos são exploratórios: sem aprovação estatística,
// econômica ou reserva final qualificada. Nada aqui executa o MT5 ou envia ordem.
import { api, clear, h, table } from "../core.js";

const FAMILIES = {
  reversal: { label: "Reversão (queda)", params: [["drop_fraction", "Queda (fração, ex.: 0.01)", "text"]] },
  continuation_time: { label: "Continuação por horário", params: [["rise_fraction", "Alta (fração)", "text"], ["session_start_minute", "Início (min. da sessão)", "int"], ["session_end_minute", "Fim (min. da sessão)", "int"]] },
  gap: { label: "Gap de abertura", params: [["gap_fraction", "Gap (fração)", "text"]] },
  breakout_failure: { label: "Falha de rompimento", params: [["breakout_fraction", "Rompimento (fração)", "text"], ["lookback_bars", "Barras de referência (2–500)", "int"]] },
};
const ROLES = { train: "Treino", validation: "Validação", holdout: "Reserva" };
const STATES = { requested: "Reservada", rejected: "Recusada", discarded: "Descartada" };
const pretty = (v) => JSON.stringify(v, null, 2);
const sel = (label, entries, value) => h("select", { "aria-label": label }, entries.map(([k, v]) => h("option", { value: k, selected: k === value }, v)));

export function renderPatterns(container) {
  const status = h("p", { class: "hint muted", role: "status" });
  const sourceBox = h("div"), frozenBox = h("div"), draftBox = h("div"), listBox = h("div"), detailBox = h("div");
  clear(container, h("section", { class: "card", "aria-label": "Padrões" },
    h("h2", {}, "Validar e comparar · Padrões T13.4", h("span", { class: "right" }, "mesmos serviços de laboratory pattern-* e experiments pattern-*")),
    h("p", { class: "hint muted" }, "Qualifique e congele um recorte, registre a campanha com roster, janelas globais, orçamento de tentativas e critérios imutáveis, reserve tentativas tipadas e avalie contra o snapshot congelado. Toda tentativa nova conta no orçamento; o acesso ao papel é registrado antes de abrir o snapshot. Recibos são pesquisa exploratória."),
    status, h("h3", { class: "section" }, "1 · Recorte"), sourceBox, frozenBox,
    h("details", { class: "section" }, h("summary", {}, "2 · Nova campanha com os recortes congelados"), draftBox),
    h("h3", { class: "section" }, "3 · Campanhas"), listBox, detailBox));

  let alive = true, series = [], frozen = [], chosen = null;

  function renderSource() {
    const serie = sel("Série", series.map((s) => [`${s.symbol}|${s.timeframe}`, `${s.symbol} · ${s.timeframe} · ${s.rows} barras`]), series[0] ? `${series[0].symbol}|${series[0].timeframe}` : "");
    const family = sel("Família", Object.entries(FAMILIES).map(([k, v]) => [k, v.label]), "reversal");
    const start = h("input", { type: "text", placeholder: "início (relógio da base, opcional)", "aria-label": "Início do recorte", style: "width:220px" });
    const end = h("input", { type: "text", placeholder: "fim (opcional)", "aria-label": "Fim do recorte", style: "width:200px" });
    const out = h("div");
    const read = () => { const [symbol, timeframe] = serie.value.split("|"); return { symbol, timeframe, family: family.value, start: start.value.trim(), end: end.value.trim() }; };
    async function qualify() {
      try {
        const q = await api(`/api/patterns/qualify?${new URLSearchParams(read())}`);
        clear(out, h("p", { class: q.eligible ? "hint" : "notice" }, `${q.eligible ? "Elegível" : "Bloqueado"} · ${q.rows} barras · ${q.first_broker || "—"} a ${q.last_broker || "—"} · relógio ${q.clock.offset_state} · execução econômica ${q.economic_execution}`),
          q.reasons.length ? h("ul", { class: "hint" }, q.reasons.map((r) => h("li", {}, r))) : null,
          h("details", {}, h("summary", {}, "Limitações e qualidade"), h("ul", { class: "hint" }, q.limitations.map((l) => h("li", {}, l))), h("pre", { class: "mono" }, pretty(q.quality))),
          q.eligible ? h("button", { class: "primary", onclick: freeze }, "Congelar recorte") : null);
      } catch (error) { clear(out, h("p", { class: "notice bad" }, `Recorte recusado: ${error.message}`)); }
    }
    async function freeze() {
      try {
        const f = await api("/api/patterns/freeze", { method: "POST", body: read() });
        frozen = frozen.filter((x) => x.manifest_id !== f.manifest_id).concat([{ ...f, label: `${read().symbol} · ${read().timeframe} · ${FAMILIES[f.family].label}` }]);
        drawFrozen(); status.textContent = `Recorte congelado: ${f.manifest_id.slice(0, 12)} (${f.rows} barras).`;
      } catch (error) { status.textContent = `Congelamento recusado: ${error.message}`; }
    }
    clear(sourceBox, h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Série", serie), h("label", { class: "chip" }, "Família", family), start, end,
      h("button", { onclick: qualify }, "Qualificar")), out);
  }

  function drawFrozen() {
    clear(frozenBox, frozen.length ? h("p", { class: "hint" }, "Recortes congelados nesta sessão: ", frozen.map((f) => h("span", { class: "chip mono" }, `${f.label} · ${f.manifest_id.slice(0, 12)}`))) : null);
    const text = h("textarea", { rows: "14", class: "mono", "aria-label": "Definição da campanha (JSON)", style: "width:100%", hidden: true });
    const register = h("button", { class: "primary", hidden: true, onclick: create }, "Registrar campanha");
    const note = h("p", { class: "hint muted", role: "status" });
    async function draft() {
      try {
        const q = new URLSearchParams(); frozen.forEach((f) => q.append("manifest", f.manifest_id));
        const d = await api(`/api/patterns/campaign-template?${q}`);
        text.value = pretty(d.definition); text.hidden = false; register.hidden = false; note.textContent = d.note;
      } catch (error) { note.textContent = `Rascunho indisponível: ${error.message}`; }
    }
    async function create() {
      let body; try { body = JSON.parse(text.value); } catch (error) { note.textContent = `Definição não é JSON válido: ${error.message}`; return; }
      try {
        const made = await api("/api/patterns/campaigns", { method: "POST", body });
        note.textContent = `Campanha ${made.definition.name} r${made.definition.revision} registrada (${made.protocol_id.slice(0, 12)}).`;
        chosen = made.protocol_id; loadCampaigns();
      } catch (error) { note.textContent = `Campanha recusada: ${error.message}`; }
    }
    clear(draftBox, frozen.length ? h("button", { onclick: draft }, "Montar rascunho") : h("p", { class: "hint muted" }, "Congele ao menos um recorte."), text, register, note);
  }

  async function loadCampaigns() {
    try {
      const d = await api("/api/patterns/campaigns");
      if (!alive) return;
      clear(listBox, table([
        { label: "Campanha", value: (c) => h("button", { class: "link", onclick: () => open(c.protocol_id) }, c.name) },
        { label: "Revisão", num: true, value: (c) => c.revision }, { label: "Roster", value: (c) => c.roster.map((r) => `${r.symbol} · ${r.timeframe}`).join(", ") },
        { label: "Orçamento", num: true, value: (c) => c.max_attempts }, { label: "Registro", value: (c) => c.created_at },
      ], d.items, { empty: "Nenhuma campanha de padrões registrada nesta base." }));
      if (!chosen && d.items.length) chosen = d.items[0].protocol_id;
      if (chosen) open(chosen);
    } catch (error) { clear(listBox, h("p", { class: "muted" }, `Campanhas indisponíveis: ${error.message}`)); }
  }

  async function open(protocolId) {
    chosen = protocolId;
    try {
      const [s, ev] = await Promise.all([api(`/api/patterns/campaigns/${encodeURIComponent(protocolId)}`), api(`/api/patterns/evaluations?${new URLSearchParams({ protocol: protocolId })}`)]);
      if (!alive || chosen !== protocolId) return;
      const def = s.protocol.definition;
      const used = s.requests.filter((r) => !["rejected", "discarded"].includes(r.state)).length;
      const receiptBox = h("div");
      clear(detailBox, h("h3", { class: "section" }, `${def.name} · revisão ${def.revision} · ${protocolId.slice(0, 12)}`),
        h("p", { class: "hint muted" }, `${used} de ${def.budget.max_attempts} tentativa(s) usada(s) · endpoints ${def.endpoints.map((e) => `${e.id} (${e.kind})`).join(", ")} · α ${def.criteria.alpha} · semente ${def.seed}`),
        table([{ label: "Papel", value: (r) => ROLES[r] }, { label: "Janela UTC", value: (r) => `${def.roles[r].start_utc} → ${def.roles[r].end_utc}` },
          { label: "Cobertura", value: (r) => s.protocol.context.coverage[r].map((c) => `${c.symbol} ${c.timeframe}: ${c.rows}`).join(" · ") },
          { label: "Exposição", value: (r) => (s.exposure[r] ? `${s.exposure[r].status} · ${s.exposure[r].recorded_accesses} acesso(s)` : "—") }], ["train", "validation", "holdout"]),
        h("h4", {}, "Tentativas"),
        table([
          { label: "Estado", value: (r) => STATES[r.state] || r.state, cls: (r) => (r.state === "rejected" ? "bad" : "") },
          { label: "Família", value: (r) => r.payload.definition.pattern_id }, { label: "Papel", value: (r) => ROLES[r.payload.role] || r.payload.role },
          { label: "Planejada", value: (r) => (r.payload.planned ? "na grade" : "fora da grade") }, { label: "Definição", value: (r) => r.payload.definition_hash.slice(0, 12) },
          { label: "Motivo", wrap: true, value: (r) => r.error || r.payload.discard_reason || "—" },
          { label: "", value: (r) => (r.state === "requested" ? evaluateControl(r, def, receiptBox) : "") },
        ], s.requests, { empty: "Nenhuma tentativa reservada." }),
        attemptForm(protocolId, def),
        h("h4", {}, "Recibos persistidos"),
        table([
          { label: "Ativo · TF", value: (e) => `${e.receipt.symbol} · ${e.receipt.timeframe}` }, { label: "Família", value: (e) => e.receipt.family },
          { label: "Papel", value: (e) => ROLES[e.receipt.role] || e.receipt.role }, { label: "Eventos", num: true, value: (e) => e.receipt.event_count },
          { label: "Negativos", num: true, value: (e) => e.receipt.negative_count }, { label: "Censurados", num: true, value: (e) => e.receipt.censored_count },
          { label: "Disponível desde", value: (e) => e.available_at_utc },
          { label: "", value: (e) => h("button", { class: "link", onclick: () => showReceipt(protocolId, e.receipt, receiptBox) }, "Recibo") },
        ], ev.evaluations, { empty: "Nenhum recibo persistido; avalie uma tentativa." }),
        ev.evaluations.length ? h("a", { class: "btn", download: "", href: `/api/patterns/evaluations.html?${new URLSearchParams({ protocol: protocolId })}` }, "Baixar recibos HTML") : null,
        receiptBox);
    } catch (error) { clear(detailBox, h("p", { class: "muted" }, `Campanha indisponível: ${error.message}`)); }
  }

  function evaluateControl(r, def, box) {
    const manifest = sel("Snapshot do roster", def.roster.map((x) => [x.data_manifest_id, `${x.symbol} · ${x.timeframe} · ${x.data_manifest_id.slice(0, 8)}`]), def.roster[0].data_manifest_id);
    const mode = sel("Sessões", [["observed", "sessões observadas"], ["synthetic_utc_day", "dia UTC sintético (só QA)"]], "observed");
    const go = h("button", { class: "link", onclick: async () => {
      go.disabled = true; clear(box, h("p", { class: "hint muted" }, "Avaliando: o acesso ao papel é registrado antes de abrir o snapshot…"));
      try {
        const res = await api(`/api/patterns/attempts/${encodeURIComponent(r.request_id)}/evaluate`, { method: "POST", body: { manifest: manifest.value, session_mode: mode.value } });
        await open(chosen);
        showReceipt(chosen, res.receipt, detailBox.lastElementChild);
      } catch (error) { clear(box, h("p", { class: "notice bad" }, `Avaliação recusada: ${error.message}`)); go.disabled = false; }
    } }, "Avaliar");
    return h("span", {}, manifest, " ", mode, " ", go);
  }

  async function showReceipt(protocolId, receipt, box) {
    const q = new URLSearchParams({ protocol: protocolId, request_id: receipt.request_id, manifest: receipt.data_manifest_id, facts: "true" });
    try {
      const d = await api(`/api/patterns/evaluation?${q}`);
      clear(box, h("h4", {}, `Recibo ${receipt.symbol} · ${receipt.timeframe} · ${receipt.family} · ${ROLES[receipt.role] || receipt.role}`),
        h("p", { class: "notice" }, "Exploratória · sem aprovação estatística, econômica ou reserva final qualificada."),
        h("dl", { class: "kv" }, h("dt", {}, "Eventos"), h("dd", {}, `${d.receipt.event_count} · negativos ${d.receipt.negative_count} · censurados ${d.receipt.censored_count}`),
          h("dt", {}, "Disponível desde"), h("dd", {}, d.available_at_utc), h("dt", {}, "Fonte"), h("dd", { class: "mono" }, d.source_namespace),
          h("dt", {}, "Sinais / desfechos"), h("dd", { class: "mono" }, `${d.signal_feature_id} · ${d.outcome_feature_id}`)),
        h("details", {}, h("summary", {}, "Recibo completo"), h("pre", { class: "mono" }, pretty(d.receipt))),
        d.facts ? h("details", {}, h("summary", {}, "Fatos de sinal e desfecho"), h("pre", { class: "mono" }, pretty(d.facts).slice(0, 20000))) : null,
        h("a", { class: "btn", download: "", href: `/api/patterns/evaluation.html?${q}` }, "Baixar recibo HTML"));
    } catch (error) { clear(box, h("p", { class: "muted" }, `Recibo indisponível: ${error.message}`)); }
  }

  function attemptForm(protocolId, def) {
    const first = def.roster[0];
    const family = sel("Família da tentativa", Object.entries(FAMILIES).map(([k, v]) => [k, v.label]), "reversal");
    const paramsBox = h("span");
    const horizon = h("input", { type: "number", min: "1", value: "1", "aria-label": "Horizonte (barras)", style: "width:80px" });
    const clock = h("input", { type: "text", placeholder: "versão do relógio", "aria-label": "Versão do relógio", style: "width:160px" });
    const calendar = h("input", { type: "text", placeholder: "versão do calendário", "aria-label": "Versão do calendário", style: "width:170px" });
    const cost = h("input", { type: "text", placeholder: "modelo de custo", "aria-label": "Modelo de custo", style: "width:150px" });
    const key = h("input", { type: "text", placeholder: "chave da tentativa", "aria-label": "Chave da tentativa", style: "width:150px" });
    const role = sel("Papel da tentativa", Object.entries(ROLES), "train");
    const purpose = sel("Finalidade da tentativa", [["evaluation", "Avaliação"], ["tuning", "Ajuste"]], "evaluation");
    const discard = h("input", { type: "text", placeholder: "motivo do descarte (opcional)", "aria-label": "Motivo do descarte da tentativa", style: "width:200px" });
    const note = h("p", { class: "hint muted", role: "status" });
    let inputs = {};
    function drawParams() {
      inputs = Object.fromEntries(FAMILIES[family.value].params.map(([k, label, kind]) => [k, h("input", { type: kind === "int" ? "number" : "text", placeholder: label, "aria-label": label, "data-kind": kind, style: "width:150px" })]));
      clear(paramsBox, Object.values(inputs));
    }
    async function reserve() {
      const parameters = Object.fromEntries(Object.entries(inputs).map(([k, el]) => [k, el.dataset.kind === "int" ? Number.parseInt(el.value, 10) : el.value.trim()]));
      try {
        const definition = await api(`/api/patterns/compile?${new URLSearchParams({ family: family.value, symbol: first.symbol, timeframe: first.timeframe,
          clock_version: clock.value.trim(), calendar_version: calendar.value.trim(), cost_model_id: cost.value.trim(), horizon_bars: horizon.value, parameters: JSON.stringify(parameters) })}`);
        const made = await api(`/api/patterns/campaigns/${encodeURIComponent(protocolId)}/attempts`, { method: "POST",
          body: { key: key.value.trim(), definition, role: role.value, purpose: purpose.value, origin: "manual", discard_reason: discard.value.trim() } });
        note.textContent = `Tentativa ${made.request_id.slice(0, 12)}: ${STATES[made.state] || made.state}${made.error ? ` — ${made.error}` : ""} · definição ${definition.definition_hash.slice(0, 12)}.`;
        open(protocolId);
      } catch (error) { note.textContent = `Tentativa recusada: ${error.message}`; }
    }
    family.addEventListener("change", drawParams); drawParams();
    return h("details", {}, h("summary", {}, `Nova tentativa em ${first.symbol} · ${first.timeframe} (conta no orçamento)`),
      h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Família", family), paramsBox, h("label", { class: "chip" }, "Horizonte", horizon)),
      h("div", { class: "toolbar" }, clock, calendar, cost, key, h("label", { class: "chip" }, "Papel", role), h("label", { class: "chip" }, "Finalidade", purpose), discard,
        h("button", { class: "primary", onclick: reserve }, "Reservar tentativa")), note);
  }

  api("/api/patterns/sources").then((s) => {
    if (!alive) return;
    series = s.series;
    status.textContent = `Base ${s.source.namespace.slice(0, 16)} · relógio ${s.clock.offset_state} · ${series.length} série(s) local(is).`;
    renderSource(); drawFrozen(); loadCampaigns();
  }).catch((error) => { status.textContent = `Padrões indisponíveis: ${error.message}`; });
  return () => { alive = false; };
}
