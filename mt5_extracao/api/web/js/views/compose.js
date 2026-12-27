// Laboratório › Compor: presets Default/Manual por Expert × ativo × TF, pelos serviços do percurso de presets do Tk.
// Abrir cria o Default imutável do perfil efetivo (como o Tk). Manual: editar por grupos, conferir (Composition + adaptador
// nativo, como a prévia do Tk), Salvar revisão, Salvar como Manual, Renomear e Importar Manual. Nada aqui executa o MT5,
// aplica preset em conta ou envia ordem; Backtest e Replay nativos seguem no MT5 Extração.
import { periods } from "../periods.js";
import { parameter } from "./method_fields.js";
import { api, clear, confirmDialog, h, table } from "../core.js";

const GROUPS = [["orientation", "Orientação"], ["protection", "Proteção"], ["profit_exit", "Saída de lucro"], ["partial_exit_plan", "Parciais"],
  ["conditional_policy", "Política condicional (temporal)"], ["filters", "Filtros (sessão, cooldown)"]];
const copy = (value) => JSON.parse(JSON.stringify(value));

export function renderCompose(container, inventoryRequest, manifestRequest) {
  const robotSel = h("select", { "aria-label": "Expert", style: "max-width:100%;min-width:0" }, h("option", { value: "" }, "Carregando catálogo…"));
  const seriesSel = h("select", { "aria-label": "Ativo / TF do preset", style: "max-width:100%;min-width:0" }, h("option", { value: "" }, "Carregando inventário…"));
  const openButton = h("button", { class: "primary", onclick: () => openPresets(false) }, "Abrir presets");
  const createButton=h("button",{hidden:true,onclick:async()=>{
    const ticket=selection, key=robotSel.value, value=seriesSel.value;
    createButton.disabled=true;
    const ok=await confirmDialog(`Criar somente o Default local de ${key} · ${value.replace("|"," ")}? Nenhum teste, conta ou ordem será alterado.`);
    if(!alive||ticket!==selection||robotSel.value!==key||seriesSel.value!==value)return;
    createButton.disabled=false;
    if(ok)openPresets(true);
  }},"Criar Default");
  const transfer=h("div",{class:"notice",role:"status"});
  const useContext=h("button",{disabled:true,onclick:()=>{
    const key=context?.symbol+"|"+context?.timeframe;
    if(!key||![...seriesSel.options].some(o=>o.value===key))return;
    if(seriesSel.value!==key){seriesSel.value=key;invalidate();syncPeriod();}
    renderContext();
  }},"Usar contexto do estudo");
  let context=null;
  const status = h("p", { class: "hint muted", role: "status" });
  const eligibility = h("div");
  const listBox = h("div");
  const detailBox = h("div");
  const compareBox = h("div");
  const start = h("input", { type: "date", "aria-label": "Início do teste" });
  const end = h("input", { type: "date", "aria-label": "Fim do teste" });
  const deposit = h("input", { type: "number", min: "1", step: "100", placeholder: "Depósito", "aria-label": "Depósito simulado", style: "width:120px" });
  const model = h("select", { "aria-label": "Modelo do Tester", onchange: updatePackageLink });
  let rows = [];
  const dates = periods(start, end, "Período do pacote", updatePackageLink);
  const draft = h("input", { type: "checkbox", "aria-label": "Exportar sem alterar contexto" });
  const hint = h("p", { class: "hint muted", role: "status" });
  const restore = h("button", { hidden: true, onclick: () => {
    if (!shown?.test_context) return;
    dates.select.value = "custom";
    start.value = shown.test_context.start;
    end.value = shiftDay(shown.test_context.end, -1);
    model.value = shown.test_context.model;
    deposit.value = String(shown.test_context.deposit);
    draft.checked = false;
    syncPeriod();
  }}, "Usar contexto gravado");
  function syncPeriod() {
    dates.sync(rows.filter(r => r.symbol + "|" + r.timeframe_name === seriesSel.value));
    updatePackageLink();
  }
  const packageLink = h("a", { class: "btn", hidden: true, download: "" }, "Baixar pacote (.set + manifesto)");
  const importInput = h("input", { type: "file", accept: ".zip", "aria-label": "Pacote Manual (.zip)", hidden: true });
  const importButton = h("button", { disabled: true, onclick: () => importInput.click() }, "Importar Manual…");
  const evidenceButton = h("button", { hidden: true, onclick: () => consult() }, "Consultar resultados salvos");
  const evidenceBox = h("div");
  clear(container, h("section", { class: "card", "aria-label": "Compor" },
    h("h2", {}, "Compor · presets Default e Manual", h("span", { class: "right" }, "presets.defaults/manual · mesmos serviços do MT5 Extração")),
    h("p", { class: "hint muted" }, "Default é o padrão do código para o perfil aprovado do Expert, imutável; Manual é uma cópia nomeada com revisões. Abrir consulta somente os presets já gravados. Se faltar o Default efetivo, Criar Default exige uma confirmação separada. Compare antes de aplicar; o pacote é o mesmo de Exportar pacote do MT5 Extração. Backtest e replay nativos seguem no MT5 Extração (exigem o terminal)."),
    h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Expert", robotSel), h("label", { class: "chip" }, "Ativo / TF", seriesSel), openButton, importButton, importInput),
    h("div",{class:"toolbar"},transfer,useContext),eligibility, status, createButton, listBox, compareBox, detailBox,
    h("div", { class: "toolbar section" }, h("strong", {}, "Pacote do preset em detalhe"), dates.controls, h("label", { class: "chip" }, "Início", start),
      h("label", { class: "chip" }, "Até (inclusive)", end), h("label", { class: "chip" }, "Depósito", deposit),
      h("label", { class: "chip" }, "Modelo", model), restore),
    dates.hint,
    h("div", { class: "toolbar" }, h("label", { class: "chip" }, draft, " Exportar sem novo contexto"), packageLink, evidenceButton),
    hint,
    h("p", { class: "hint muted" }, "O depósito inicial vem da configuração de pesquisa. A exportação não altera a revisão nem a conta. Consultar resultados salvos lê a prova desta revisão e contexto, sem executar."),
    evidenceBox));

  let robots = [], items = [], opened = null, shown = null, compareA = null, compareB = null, alive = true;

  let selection = 0, detailRead = 0, comparison = 0, evidenceRead = 0;

  function clearDetail() {
    ++detailRead;
    shown = null;
    clear(detailBox);
    updatePackageLink();
  }

  function invalidate() {
    ++selection;
    ++comparison;
    opened = compareA = compareB = null;
    items = [];
    importButton.disabled = true;createButton.hidden=true;createButton.disabled=false;
    clear(listBox);
    clear(compareBox);
    clearDetail();
    clear(status);
  }

  function robotRow() { return robots.find((r) => r.key === robotSel.value) || null; }
  function renderEligibility() {
    const r = robotRow();
    clear(eligibility, !r ? null : h("p", { class: r.eligible ? "hint muted" : "notice" }, r.eligible
      ? `Perfil nativo aprovado · versão ${r.version} · nível ${r.profile_level} · revisão HADOUKEN ${r.hadouken_revision ? r.hadouken_revision.slice(0, 12) : "não publicada"}`
      : `Expert fora do perfil aprovado: ${r.reason}`));
    if(!r)clear(eligibility,h("p",{class:"notice"},"Nenhum Expert MQL5 disponível. Confira a biblioteca [ROBOTS] library_dirs; estudo e triagem continuam acessíveis sem Expert."));
    openButton.disabled = !r || !r.eligible;
  }
  function renderContext(){
    const key=context?`${context.symbol}|${context.timeframe}`:null;
    const available=!!key&&[...seriesSel.options].some(o=>o.value===key);
    clear(transfer,context?`Estudo: ${context.symbol} ${context.timeframe} · ${context.state}. Preset: ${seriesSel.value.replace("|"," ")||"sem série"}. `+
      (available?(seriesSel.value===key?"Série correspondente.":"A seleção difere; escolha Usar contexto para igualar."):"Série do estudo indisponível para este preset.")+
      " A janela de teste e depósito do pacote são escolhas próprias, não herdadas automaticamente.":
      "Selecione uma série em Analisar para comparar com a composição.");
    useContext.disabled=!available||seriesSel.value===key;
  }

  async function openPresets(create = false) {
    const r = robotRow();
    const [symbol, timeframe] = (seriesSel.value || "|").split("|");
    if (!r || !symbol) { status.textContent = "Escolha Expert e Ativo / TF."; return; }
    invalidate();
    const ticket = selection;
    status.textContent = create?"Criando o Default confirmado…":"Consultando presets já gravados…";
    try {
      const data = create ? await api("/api/presets/open", { method: "POST", body: { robot: r.key, symbol, timeframe } })
        : await api("/api/presets/list?"+new URLSearchParams({robot:r.key,symbol,timeframe}));
      if (!alive || ticket !== selection) return;
      if (data.robot !== r.key || data.symbol !== symbol || data.timeframe !== timeframe)
        throw new Error("A resposta não corresponde à seleção. Confira a série e o Expert.");
      opened = data; items = data.items; compareA = compareB = null; clear(compareBox); importButton.disabled = false;
      createButton.hidden=!data.default_missing;
      renderList();
      const selected=items.find(i=>i.preset_id===data.selected)||items[0];
      status.textContent = `${items.length} preset(s) de ${r.name} em ${symbol} ${timeframe}.`+
        (data.default_missing?" Default ainda não criado neste contexto; nenhuma gravação efetuada.":"")+
        (selected?` Selecionado: ${selected.label}.`:"");
      if(selected)showDetail(selected);
    } catch (error) { if (alive && ticket === selection) status.textContent = `Presets indisponíveis: ${error.message}`; }
  }

  function renderList() {
    clear(listBox, table([
      { label: "Categoria", value: (i) => i.category }, { label: "Nome", value: (i) => i.label },
      { label: "Revisão", num: true, value: (i) => `v${i.revision}` }, { label: "Configuração", value: (i) => i.config_hash.slice(0, 12) },
      { label: "Arquivo", value: (i) => i.filename },
      { label: "Fonte", value: (i) => (i.source_compatible ? "compatível" : `outra fonte (${i.source_version}) · só consulta`) },
      { label: "", value: (i) => h("span", {},
        h("button", { class: "link", onclick: () => showDetail(i) }, "Detalhe"), " ",
        h("button", { class: "link", "aria-pressed": String(compareA === i), onclick: () => { compareA = i; renderList(); runCompare(); } }, "Comparar A"), " ",
        h("button", { class: "link", "aria-pressed": String(compareB === i), onclick: () => { compareB = i; renderList(); runCompare(); } }, "B")) },
    ], items, { empty: "Nenhum preset neste contexto." }));
  }

  async function showDetail(item) {
    if (!opened) return;
    clearDetail();
    const ticket = detailRead;
    try {
      const d = await api(`/api/presets/${encodeURIComponent(item.preset_id)}?${new URLSearchParams({ robot: opened.robot, revision: String(item.revision) })}`);
      const catalog = await manifestRequest;
      if (!alive || ticket !== detailRead) return;
      if (d.preset_id !== item.preset_id || d.revision !== item.revision)
        throw new Error("A revisão recebida diverge da solicitada.");
      shown = d;
      const comp = d.composition;
      const section = (name, value) => [h("dt", {}, name), h("dd", { class: "mono" }, typeof value === "string" ? value : JSON.stringify(value))];
      clear(detailBox, h("h3", { class: "section" }, `${d.category} · ${d.label} · v${d.revision}`),
        h("dl", { class: "kv" },
          section("Contexto", comp.context), section("Estratégia", comp.strategy), section("Orientação", comp.orientation),
          section("Dimensionamento", comp.sizing), section("Proteção", comp.protection), section("Saída de lucro", comp.profit_exit),
          section("Parciais", comp.partial_exit_plan), section("Filtros", comp.filters), section("Política condicional", comp.conditional_policy),
          section("Configuração (hash)", d.config_hash), section("Contexto de teste gravado", d.test_context || "nenhum (rascunho)"),
          section("Arquivo .set", `${d.filename} · sha256 ${String(d.parameters_sha256).slice(0, 16)}`)),
        h("details", {}, h("summary", {}, "Parâmetros nativos do .set"), h("pre", { class: "mono" }, d.set_text)),
        actions(d), editor(d, catalog));
      updatePackageLink(); clear(evidenceBox);
    } catch (error) { if (alive && ticket === detailRead) clear(detailBox, h("p", { class: "muted" }, `Detalhe indisponível: ${error.message}`)); }
  }

  function reloadFrom(data, note) {
    invalidate();
    if (data.robot !== robotSel.value || `${data.symbol}|${data.timeframe}` !== seriesSel.value) {
      status.textContent = `Gravado em ${data.symbol} ${data.timeframe}. Abra os presets desse contexto para conferir.`;
      return;
    }
    opened = data; items = data.items; importButton.disabled = false; renderList();
    status.textContent = note;
    showDetail(items.find((i) => i.preset_id === data.item.preset_id && i.revision === data.item.revision) || data.item);
  }

  function actions(d) {
    const name = h("input", { type: "text", placeholder: "nome do Manual", "aria-label": "Nome do Manual", style: "width:220px", value: d.category === "Manual" ? d.label : "" });
    const preview = h("span", { class: "hint muted mono" });
    const note = h("p", { class: "hint muted", role: "status" });
    let asked = 0;           // só a resposta do último pedido aparece (digitação rápida)
    async function previewName() {
      const mine = ++asked;
      let text;
      try { text = (await api(`/api/presets/name-preview?${new URLSearchParams({ robot: opened.robot, preset: d.preset_id, revision: String(d.revision), name: name.value })}`)).filename; }
      catch (error) { text = error.message; }
      if (mine === asked) preview.textContent = text;
    }
    async function run(path, body, done) {
      const ticket = detailRead;
      if (shown !== d) return;
      try {
        const data = await api(path, { method: "POST", body: { robot: opened.robot, ...body } });
        if (alive && ticket === detailRead) reloadFrom(data, done);
      }
      catch (error) { note.textContent = error.message; }
    }
    name.addEventListener("input", previewName); previewName();
    return h("div", { class: "toolbar section" }, h("strong", {}, d.category === "Manual" ? "Manual:" : "Default preservado:"), name, preview,
      h("button", { disabled: !d.source_compatible, onclick: () => run(`/api/presets/${encodeURIComponent(d.preset_id)}/manual`, { revision: d.revision, name: name.value }, `Manual "${name.value.trim()}" criado a partir de ${d.label} v${d.revision} e selecionado.`) }, "Salvar como Manual"),
      d.category === "Manual" ? h("button", { onclick: () => run(`/api/presets/${encodeURIComponent(d.preset_id)}/rename`, { name: name.value }, `Renomeado para "${name.value.trim()}"; revisão, parâmetros e provas preservados.`) }, "Renomear") : null,
      note);
  }

  function editor(d, catalog) {
    const editable = d.category === "Manual" && d.source_compatible;
    const comp = d.composition;
    const method = catalog?.entries.find(entry => entry.key === `strategy.${comp.strategy.key}`);
    const params = Object.entries(comp.strategy.params).map(([name, original]) => {
      const spec = method?.params.find(p => p.name === name);
      return parameter(spec ?? { name, kind: typeof original === "boolean" ? "bool" : "number" }, original, editable);
    });
    const sizingMode = h("select", { "aria-label": "Modo de lote", disabled: !editable }, h("option", { value: "risk_fraction", selected: comp.sizing.mode === "risk_fraction" }, "Risco por saldo"), h("option", { value: "fixed_volume", selected: comp.sizing.mode === "fixed_volume" }, "Volume fixo"));
    const risk = h("input", { type: "number", step: "0.01", min: "0", value: String(((comp.sizing.params || {}).risk_fraction ?? 0) * 100), "aria-label": "Risco por operação (%)", disabled: !editable, style: "width:90px" });
    const volume = h("input", { type: "number", step: "any", min: "0", value: String((comp.sizing.params || {}).volume ?? ""), "aria-label": "Volume fixo (lotes)", disabled: !editable, style: "width:90px" });
    const initial = { risk: risk.value, volume: volume.value };
    const groups = GROUPS.filter(([key]) => key in comp).map(([key, label]) => [key, label, h("textarea", { rows: "4", class: "mono", "aria-label": label, disabled: !editable, style: "width:100%" }, JSON.stringify(comp[key], null, 1))]);
    const changesBox = h("div");
    const note = h("p", { class: "hint muted", role: "status" });
    function build() {
      const data = copy(comp);
      for (const param of params) {
        const value = param.read();
        if (value !== param.initial) data.strategy.params[param.name] = value;
      }
      // Lote só é remontado se o usuário mexeu nele (risco % / 100 pode trazer ruído binário).
      const touched = sizingMode.value !== comp.sizing.mode || risk.value !== initial.risk || volume.value !== initial.volume;
      if (touched && (comp.sizing.mode === "risk_fraction" || comp.sizing.mode === "fixed_volume")) {
        const p = { risk_fraction: Number(risk.value.replace(",", ".")) / 100, compound: true };
        if (sizingMode.value === "fixed_volume") p.volume = Number(volume.value.replace(",", "."));
        data.sizing = { mode: sizingMode.value, params: p };
      }
      for (const [key, label, area] of groups) {
        try { data[key] = JSON.parse(area.value); } catch (error) { throw new Error(`${label}: JSON inválido (${error.message}).`); }
      }
      return data;
    }
    let edit = 0, checking = 0;
    function changed() {
      ++edit;
      clear(changesBox);
      clear(note);
    }
    async function check() {
      const request = ++checking, stamp = edit;
      if (shown !== d) return null;
      try {
        const r = await api("/api/presets/check", { method: "POST", body: { robot: opened.robot, preset_id: d.preset_id, revision: d.revision, composition: build() } });
        if (!alive || shown !== d || request !== checking) return null;
        if (stamp !== edit) {
          note.textContent = "Valores alterados durante a conferência. Confira novamente antes de salvar.";
          return null;
        }
        clear(changesBox, r.changes.length ? table([{ label: "Campo", value: (c) => c.path }, { label: "Antes", value: (c) => JSON.stringify(c.before) }, { label: "Depois", value: (c) => JSON.stringify(c.after) }], r.changes) : null);
        note.textContent = r.same_configuration ? "Mesma configuração: nada a salvar." : `${r.changes.length} alteração(ões) aceitas pelo adaptador nativo · configuração ${r.config_hash.slice(0, 12)}. Salve a revisão para exportar.`;
        return r;
      } catch (error) {
        if (alive && shown === d && request === checking && stamp === edit) {
          clear(changesBox);
          note.textContent = `Edição recusada. ${error.message}`;
        }
        return null;
      }
    }
    async function save() {
      const r = await check();
      if (!r || r.same_configuration || !alive || shown !== d || !panel.isConnected) return;
      panel.inert = true;
      try {
        const saved = await api(`/api/presets/${encodeURIComponent(d.preset_id)}/revision`, { method: "POST", body: { robot: opened.robot, composition: r.composition, expected_revision: d.revision } });
        if (alive && shown === d) reloadFrom(saved, `Revisão v${saved.item.revision} de ${saved.item.label} salva e selecionada.`);
      } catch (error) { note.textContent = `Revisão recusada: ${error.message}`; }
      finally { panel.inert = false; }
    }
    const panel = h("details", { open: editable, oninput: changed, onchange: changed }, h("summary", {}, editable ? "Editar este Manual" : (d.category === "Default" ? "Parâmetros (Default preservado · use Salvar como Manual para editar)" : "Parâmetros (revisão de outra fonte · só consulta)")),
      h("p", { class: "hint" }, method
        ? `Estratégia · ${method.key} · manifesto atual v${method.method_version} · ${method.stage}. Valores da revisão ${d.revision}.`
        : "Sem esquema de estratégia disponível. A conferência usa o adaptador do Expert."),
      h("div", { class: "toolbar" }, params.map(p => p.field)),
      h("div", { class: "toolbar" }, h("strong", {}, "Lotes"), h("label", { class: "chip" }, "Modo", sizingMode), h("label", { class: "chip" }, "Risco %", risk), h("label", { class: "chip" }, "Volume", volume)),
      groups.map(([, label, area]) => h("label", { class: "block" }, h("span", { class: "hint" }, label), area)),
      editable ? h("div", { class: "toolbar" }, h("button", { onclick: check }, "Conferir alterações"), h("button", { class: "primary", onclick: save }, "Salvar revisão")) : null,
      note, changesBox);
    return panel;
  }

  // Dias do servidor, sem aplicar o fuso do navegador. No Tester, o fim é exclusivo.
  function shiftDay(day, offset) {
    const d = new Date(day + "T00:00:00Z");
    if (!Number.isFinite(d.getTime())) return "";
    d.setUTCDate(d.getUTCDate() + offset);
    return d.getUTCFullYear() > 0 && d.getUTCFullYear() <= 9999 ? d.toISOString().slice(0, 10) : "";
  }

  function packageParams() {
    const params = { robot: opened.robot, revision: String(shown.revision) };
    if (draft.checked) return params;
    const until = shiftDay(end.value, 1);
    if (!model.value || !start.value || !until || start.value >= until || !(deposit.valueAsNumber > 0)) return null;
    return { ...params, start: start.value, end: until, deposit: deposit.value, model: model.value };
  }

  async function consult() {
    if (!shown || !opened) return;
    const ticket = ++evidenceRead;
    const params = packageParams();
    if (!params || evidenceButton.disabled) return;
    try {
      const r = await api(`/api/presets/${encodeURIComponent(shown.preset_id)}/evidence?${new URLSearchParams(params)}`);
      if (!alive || ticket !== evidenceRead) return;
      if (!r.found) { clear(evidenceBox, h("p", { class: "hint muted" }, `${r.message} (${r.basis})`)); return; }
      const p = r.proof;
      const text = p.functional_cycle ? "Replay nativo conferido com o backtest" : p.status === "contract_only" ? "Somente contratos: nenhum negócio; aceite pendente"
        : p.status === "native_divergence" ? "Divergência nativa; aceite pendente" : p.mode === "backtest" ? "Backtest nativo conferido" : "Replay executado; falta referência do backtest";
      clear(evidenceBox, h("h3", { class: "section" }, `Resultado salvo · ${text}`),
        h("p", { class: "hint" }, `${p.trades} operações encerradas · resultado ${p.net_profit} ${p.currency || ""} · ${r.basis}. Simulação Python é outro motor; execução ao vivo DEMO não foi feita por este percurso.`),
        table([{ label: "Entrada", value: (x) => x.entry_time }, { label: "Saída", value: (x) => x.exit_time }, { label: "Lado", value: (x) => (x.direction > 0 ? "Compra" : "Venda") },
          { label: "Volume", num: true, value: (x) => x.volume }, { label: "Resultado", num: true, value: (x) => x.pnl }], p.ledger || [], { maxHeight: "260px" }),
        h("details", {}, h("summary", {}, "Prova e métricas completas"), h("pre", { class: "mono" }, JSON.stringify({ proof: p, metrics: r.metrics }, null, 1))));
    } catch (error) { if (alive && ticket === evidenceRead) clear(evidenceBox, h("p", { class: "notice" }, `Consulta recusada: ${error.message}`)); }
  }

  importInput.addEventListener("change", async () => {
    const file = importInput.files && importInput.files[0];
    if (!file || !opened) return;
    const context = opened, ticket = detailRead;
    try {
      const bytes = new Uint8Array(await file.arrayBuffer());
      if (!alive || opened !== context || ticket !== detailRead) return;
      let binary = ""; for (let i = 0; i < bytes.length; i += 0x8000) binary += String.fromCharCode(...bytes.subarray(i, i + 0x8000));
      const data = await api("/api/presets/import", { method: "POST", body: { robot: opened.robot, package: btoa(binary) } });
      if (alive && ticket === detailRead) reloadFrom(data, `Manual ${data.item.label} v${data.item.revision} importado e selecionado.`);
    } catch (error) { if (alive && ticket === detailRead) status.textContent = `Importação recusada. ${error.message}`; }
    finally { importInput.value = ""; }
  });

  async function runCompare() {
    const ticket = ++comparison;
    clear(compareBox);
    if (!opened || !compareA || !compareB) { clear(compareBox, compareA ? h("p", { class: "hint muted" }, `A = ${compareA.label} v${compareA.revision}; escolha B.`) : null); return; }
    try {
      const params = new URLSearchParams({ robot: opened.robot, a: compareA.preset_id, ra: String(compareA.revision), b: compareB.preset_id, rb: String(compareB.revision) });
      const c = await api(`/api/presets/compare?${params}`);
      if (!alive || ticket !== comparison) return;
      clear(compareBox, h("h3", { class: "section" }, `Comparação antes de aplicar · A ${c.left.label} v${c.left.revision} × B ${c.right.label} v${c.right.revision}`),
        h("p", { class: "hint muted" }, c.same_configuration ? "Mesma configuração (hash igual)." : `${c.differences.length} diferença(s); "ausente" não é zero.`),
        c.differences.length ? table([
          { label: "Seção", value: (r) => r.section }, { label: "Campo", value: (r) => r.path },
          { label: "A", value: (r) => JSON.stringify(r.left) }, { label: "B", value: (r) => JSON.stringify(r.right) },
        ], c.differences) : null);
    } catch (error) { if (alive && ticket === comparison) clear(compareBox, h("p", { class: "muted" }, `Comparação indisponível: ${error.message}`)); }
  }

  function updatePackageLink() {
    ++evidenceRead;
    clear(evidenceBox);
    packageLink.removeAttribute("href");
    const params = shown && opened ? packageParams() : null;
    packageLink.hidden = !params;
    evidenceButton.hidden = !shown;
    evidenceButton.disabled = !!shown?.source_compatible && (!params || draft.checked);
    restore.hidden = !shown?.test_context;
    for (const field of [start, end, deposit, model, dates.select]) field.disabled = draft.checked;
    hint.textContent = draft.checked ? "A exportação mantém o contexto já gravado, se houver. Sem contexto, o pacote sai como rascunho." :
      !shown ? "Abra uma revisão para exportar." :
      !params ? "Informe início, último dia inclusive e depósito positivo para consultar ou exportar." :
      "No Tester, o fim exclusivo é " + params.end + " para incluir o último dia escolhido.";
    if (!params) return;
    packageLink.href = `/api/presets/${encodeURIComponent(shown.preset_id)}/package.zip?${new URLSearchParams(params)}`;
  }
  deposit.addEventListener("input", updatePackageLink);
  draft.addEventListener("change", updatePackageLink);
  seriesSel.addEventListener("change", syncPeriod);
  [robotSel, seriesSel].forEach(el => el.addEventListener("change",()=>{invalidate();renderContext();}));
  robotSel.addEventListener("change", renderEligibility);

  Promise.all([api("/api/presets/robots"), inventoryRequest]).then(([cat, inv]) => {
    if (!alive) return;
    robots = cat.items || [];
    clear(model, Object.entries(cat.tester_models).map(([value, label]) => h("option", { value }, label)));
    model.value = cat.default_model;
    clear(robotSel, robots.length ? robots.map((r) => h("option", { value: r.key }, `${r.name} (${r.key})${r.eligible ? "" : " · fora do perfil"}`))
      : h("option", { value: "" }, "Nenhum Expert MQL5 na biblioteca ([ROBOTS] library_dirs)"));
    if (!deposit.value && cat.initial_equity > 0) deposit.value = String(cat.initial_equity);
    rows = (inv.items || []).filter((r) => r.timeframe_name);
    clear(seriesSel, rows.length ? rows.map((r) => h("option", { value: `${r.symbol}|${r.timeframe_name}` }, `${r.symbol} · ${r.timeframe_name}`)) : h("option", { value: "" }, "Nenhuma série gravada"));
    syncPeriod();renderEligibility();renderContext();
  }).catch((error) => { status.textContent = `Catálogo indisponível: ${error.message}`; });
  const cleanup=()=>{alive=false;};
  cleanup.context=value=>{context=value;renderContext();};
  return cleanup;
}
