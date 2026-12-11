// Laboratório › Características (mt5x analytics features): catálogo e definições, materializar o registry sobre barras
// derivadas (em segundo plano, cancelável, na Atividade), valores no corte, série paginada, contexto por decisão,
// exportação CSV, dependentes de uma fonte, as fontes gravadas e econômicas e as séries congeladas no corte
// (stored-observations). Mesmos serviços e o mesmo `data` da CLI; a tela só formata. Nada aqui envia ordem.
import { api, clear, errorBox, fmt, h, table, toast } from "../core.js";

const STATE_CLS = { AVAILABLE: "good", UNAVAILABLE: "warn", STALE: "warn", MISSING: "muted", NOT_AVAILABLE_AT_CUT: "warn", INVALIDATED: "warn", VALID: "good" };
const OBS_KEY = "mt5p.storedObservations";
const OBS_PAGE = 100;
const nowUtc = () => new Date().toISOString().slice(0, 19) + "Z";
const AXIS = "O eixo são janelas de publicação vistas retrospectivamente no corte escolhido. Isso não declara que os valores eram conhecidos naquela janela.";

function rememberedObservations() {
  try { return JSON.parse(sessionStorage.getItem(OBS_KEY) || "{}"); } catch { return {}; }
}

function zoned(text) {
  if (!text) return "—";
  const match = String(text).match(/^(\d{4}-\d{2}-\d{2})T(\d{2}:\d{2}:\d{2}(?:\.\d+)?)(Z|[+-]\d{2}:\d{2})$/);
  if (!match) return String(text);
  const zone = match[3] === "Z" || match[3] === "+00:00" ? " UTC" : ` ${match[3]}`;
  const [year, month, day] = match[1].split("-");
  return `${day}/${month}/${year} ${match[2]}${zone}`;
}

function observationText(value, quality) {
  if (quality === "NOT_AVAILABLE_AT_CUT") return "lacuna · ausente no corte";
  if (quality === "UNAVAILABLE") return "indisponível";
  if (quality === "INVALIDATED") return "invalidado";
  if (typeof value === "number" && Number.isFinite(value)) {
    if (value === 0) return "0 · zero observado";
    return fmt.num(value, 4);
  }
  return typeof value === "string" ? value : "—";
}

function meanText(value) {
  if (typeof value === "number" && Number.isFinite(value)) return value === 0 ? "0" : fmt.num(value, 4);
  return "—";
}

function observationTable(report) {
  if (!report.channels.length || !report.times.length) return h("p", { class: "hint" }, "Nenhuma janela neste snapshot.");
  const series = h("select", { "aria-label": "Série congelada" }, report.channels.map((channel, index) =>
    h("option", { value: index }, `${channel.name || channel.feature_id} · ${channel.algorithm_version}`)));
  const pageStatus = h("span", { role: "status", class: "hint" });
  const result = h("div");
  const previous = h("button", { type: "button", onclick: () => draw(page - 1) }, "Anterior");
  const next = h("button", { type: "button", onclick: () => draw(page + 1) }, "Próxima");
  let page = 0;
  const draw = (target) => {
    page = target;
    const item = report.channels[Number(series.value)];
    const start = page * OBS_PAGE;
    const end = Math.min(start + OBS_PAGE, report.times.length);
    const rows = report.times.slice(start, end).map((time, offset) => {
      const index = start + offset;
      return { time, value: item.display_values[index], quality: item.qualities[index], revision: item.revisions[index],
        available: item.available_at[index], mean: item.mean[index], meanAt: item.mean_available_at[index] };
    });
    previous.disabled = start === 0;
    next.disabled = end === report.times.length;
    pageStatus.textContent = `Janelas ${fmt.int(start + 1)} a ${fmt.int(end)} de ${fmt.int(report.times.length)}`;
    clear(result,
      h("p", { class: "hint" }, `${item.feature_id} · versão ${item.algorithm_version} · unidade ${item.unit || "não declarada"} · ${fmt.int(item.available)} valor(es) numérico(s) no corte.`),
      table([
        { label: "Janela", value: (row) => zoned(row.time) },
        { label: "Valor", value: (row) => observationText(row.value, row.quality) },
        { label: "Qualidade", value: (row) => row.quality || "—", cls: (row) => STATE_CLS[row.quality] || "" },
        { label: "Revisão", num: true, value: (row) => row.revision ?? "—" },
        { label: "Disponível em", value: (row) => zoned(row.available) },
        { label: "SMA", num: true, value: (row) => meanText(row.mean) },
        { label: "SMA disponível em", value: (row) => zoned(row.meanAt) },
      ], rows, { maxHeight: "360px" }));
  };
  series.addEventListener("change", () => draw(0));
  draw(0);
  return h("div", { class: "section", "aria-label": "Janelas da série" },
    h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Série", series), previous, next, pageStatus), result);
}

function renderSuperAtr(root) {
  const status = h("p", { class: "hint", role: "status" });
  const out = h("div");
  let request;
  const inspect = async () => {
    request?.abort();
    const controller = new AbortController();
    request = controller;
    button.disabled = true;
    status.textContent = "Conferindo a revisão fixada no Git local…";
    clear(out);
    try {
      const { capabilities: info } = await api("/api/features/super-atr-capabilities", { signal: controller.signal });
      if (controller.signal.aborted) return;
      status.textContent = info.available ? "Revisão conferida · compilador C++ disponível." : "Revisão conferida · compilador C++ indisponível.";
      clear(out, h("dl", { class: "kv" },
        h("dt", {}, "Revisão do HADOUKEN"), h("dd", {}, info.framework_commit),
        h("dt", {}, "SHA-256 do header"), h("dd", {}, info.header_sha256),
        h("dt", {}, "SHA-256 do adaptador"), h("dd", {}, info.adapter_sha256),
        h("dt", {}, "Compilador"), h("dd", {}, info.compiler || "Indisponível"),
        h("dt", {}, "Limite do produtor"), h("dd", {}, `${fmt.int(info.max_bars)} barras`),
        h("dt", {}, "Qualificação nativa MT5"), h("dd", {}, info.native_mt5_qualified ? "Qualificada" : "Pendente")),
        table([
          { label: "Saída", value: (item) => item.name },
          { label: "Identificador", value: (item) => item.feature_id },
          { label: "Tipo", value: (item) => item.value_type },
          { label: "Unidade", value: (item) => item.unit },
        ], info.outputs),
        h("p", { class: "hint muted" }, "A inspeção confere os objetos locais da revisão e a versão da ferramenta instalada. A compilação e a materialização são etapas separadas."));
    } catch (error) {
      if (controller.signal.aborted) return;
      status.textContent = "Capacidades indisponíveis.";
      clear(out, errorBox(error));
    } finally {
      if (!controller.signal.aborted) button.disabled = false;
    }
  };
  const button = h("button", { type: "button", onclick: inspect }, "Inspecionar Super ATR");
  clear(root, h("section", { class: "section", "aria-label": "Capacidades do Super ATR" },
    h("h3", {}, "Capacidades do Super ATR"), button, status, out));
  return () => request?.abort();
}

export function renderFeatures(root) {
  const sourcesBox = h("div");
  const observationsBox = h("div");
  const superAtrBox = h("div");
  const materializeBox = h("div");
  const catalogBox = h("div");
  const queryBox = h("div");
  const detail = h("div");
  clear(root, h("section", { class: "card", "aria-label": "Características" }, h("h2", {}, "Características", h("span", { class: "right" }, "mt5x analytics features")),
    h("p", { class: "hint muted" }, "O store de características do Laboratório: o que está registrado, materializado e disponível em cada corte, com versão do algoritmo, qualidade e revisão. Materializar lê barras derivadas fechadas (mt5x resample --session-aware, que precisa do terminal) e grava com a guarda de espaço de Recursos. Consultas nunca recalculam."),
    sourcesBox, observationsBox, superAtrBox, materializeBox, catalogBox, detail, queryBox));
  const stopSuperAtr = renderSuperAtr(superAtrBox);

  let sources = [];
  let listed = [];
  let polling = null;
  let observationRequest;

  function drawObservations() {
    const remembered = rememberedObservations();
    const manifest = h("input", { type: "text", placeholder: "identificador do snapshot", size: 28, spellcheck: "false", "aria-label": "Snapshot", value: remembered.manifest || "" });
    const asOf = h("input", { type: "text", value: remembered.asOf || nowUtc(), size: 24, "aria-label": "Corte com fuso" });
    const period = h("input", { type: "text", value: remembered.period || "3", size: 4, inputmode: "numeric", "aria-label": "Período da SMA" });
    const status = h("p", { class: "hint", role: "status" }, "Informe o snapshot já gravado e o corte com fuso.");
    const out = h("div");
    const go = h("button", { class: "primary", type: "button" }, "Consultar séries");
    clear(observationsBox, h("div", { class: "section", "aria-label": "Séries congeladas no corte" },
      h("h3", {}, "Séries congeladas no corte"),
      h("p", { class: "hint muted" }, `${AXIS} A SMA é a devolvida pelo serviço. Zero observado permanece 0. Lacuna e ausência no corte não viram zero e interrompem a média. Indisponibilidade gravada também não é preenchida.`),
      h("div", { class: "toolbar" },
        h("label", { class: "chip" }, "Snapshot", manifest),
        h("label", { class: "chip" }, "Corte", asOf),
        h("label", { class: "chip" }, "Período da SMA", period),
        go),
      status, out));
    const consult = async () => {
      observationRequest?.abort();
      const controller = new AbortController();
      observationRequest = controller;
      const chosen = { manifest: manifest.value.trim(), asOf: asOf.value.trim(), period: period.value.trim() || "3" };
      sessionStorage.setItem(OBS_KEY, JSON.stringify(chosen));
      status.textContent = "Lendo as séries congeladas…";
      clear(out);
      go.disabled = true;
      try {
        const params = new URLSearchParams({ manifest: chosen.manifest, as_of: chosen.asOf, mean_period: chosen.period });
        const report = (await api(`/api/features/stored-observations?${params}`, { signal: controller.signal })).observations;
        if (controller.signal.aborted) return;
        status.textContent = `${report.symbol} ${report.timeframe} · ${fmt.int(report.times.length)} janelas · ${fmt.int(report.channels.length)} séries.`;
        clear(out,
          h("div", { class: "seal" },
            h("span", {}, `snapshot ${report.manifest_id}`),
            h("span", {}, `corte ${zoned(report.as_of)}`),
            h("span", {}, `SMA ${report.channels[0] ? report.channels[0].mean_period : chosen.period}`),
            h("span", {}, report.symbol),
            h("span", {}, report.timeframe)),
          report.limitations?.length ? h("ul", { class: "hint muted" }, report.limitations.map((item) => h("li", {}, item))) : null,
          observationTable(report));
      } catch (error) {
        if (controller.signal.aborted) return;
        status.textContent = `Consulta indisponível: ${error.message}`;
        clear(out, errorBox(error));
      } finally {
        if (!controller.signal.aborted) go.disabled = false;
      }
    };
    go.addEventListener("click", consult);
    for (const field of [manifest, asOf, period]) {
      field.addEventListener("keydown", (event) => { if (event.key === "Enter") consult(); });
    }
    if (/^[0-9a-f]{64}$/.test(remembered.manifest || "")) consult();
  }

  async function loadSources() {
    let stored, macro;
    try { [stored, macro] = await Promise.all([api("/api/features/stored-sources"), api("/api/features/macro-sources")]); }
    catch (error) { clear(sourcesBox, errorBox(error)); return; }
    sources = stored.sources;
    clear(sourcesBox, h("div", { class: "grid two section" },
      h("div", {}, h("h3", {}, "Séries com fatos gravados"), table([{ label: "Ativo", value: (x) => x.symbol }, { label: "TF", value: (x) => x.timeframe },
        { label: "Janelas", num: true, value: (x) => fmt.int(x.rows) }, { label: "De", value: (x) => fmt.dateTime(x.start) }, { label: "Até", value: (x) => fmt.dateTime(x.end) }],
        sources, { empty: "Nenhuma série com fatos. Materialize uma série derivada abaixo.", maxHeight: "220px" })),
      h("div", {}, h("h3", {}, "Fontes econômicas (sem rede)"), table([{ label: "Fonte", value: (x) => x.id }, { label: "Nome", wrap: true, value: (x) => x.name },
        { label: "Período", value: (x) => x.period_convention }], macro.sources, { maxHeight: "220px" }))));
    drawMaterialize();
    drawQuery();
  }

  function drawMaterialize() {
    const symbol = h("input", { type: "text", placeholder: "ativo", size: 12, "aria-label": "Ativo da série derivada", value: sources[0] ? sources[0].symbol : "" });
    const tf = h("input", { type: "text", placeholder: "M5", size: 6, "aria-label": "TF da série derivada", value: sources[0] ? sources[0].timeframe : "" });
    const ids = h("input", { type: "text", placeholder: "IDs separados por vírgula (vazio = registry inteiro)", size: 48, "aria-label": "Características a materializar" });
    const go = h("button", { class: "primary", onclick: () => submit() }, "Materializar");
    const out = h("div");
    clear(materializeBox, h("div", { class: "section" }, h("h3", {}, "Materializar o registry"),
      h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Ativo", symbol), h("label", { class: "chip" }, "TF", tf), ids, go),
      h("p", { class: "hint muted" }, "O mesmo de mt5x analytics features materialize --symbol --tf [--features]. Uma materialização por vez; aparece em Atividade e pode ser cancelada entre lotes."), out));
    async function submit() {
      go.disabled = true;
      try {
        const job = await api("/api/features/materialize", { method: "POST", body: { symbol: symbol.value.trim(), timeframe: tf.value.trim(), features: ids.value.trim() || null } });
        follow(job.job_id, out, go);
      } catch (error) { clear(out, errorBox(error)); go.disabled = false; }
    }
  }

  function follow(id, out, go) {
    const status = h("p", { class: "hint", role: "status" }, "Materializando…");
    const cancel = h("button", { onclick: async () => { cancel.disabled = true; try { await api(`/api/features/materialize/${id}`, { method: "DELETE" }); status.textContent = "Cancelando entre lotes…"; } catch (error) { toast(error.message, "bad"); } } }, "Cancelar");
    clear(out, h("div", { class: "toolbar" }, status, cancel));
    const tick = async () => {
      let job;
      try { job = await api(`/api/features/materialize/${id}`); } catch (error) { status.textContent = error.message; return; }
      if (job.state === "executando") { polling = setTimeout(tick, 800); return; }
      polling = null; go.disabled = false; cancel.remove();
      if (job.state !== "concluido") { clear(out, h("div", { class: `notice ${job.state === "cancelado" ? "warn" : "bad"}` }, `${job.state}: ${job.error ? job.error.message : ""}`)); return; }
      const m = job.result.materialization;
      clear(out, h("div", { class: "seal" }, h("span", {}, `${m.symbol} ${m.timeframe}`), h("span", {}, `${m.features} característica(s)`), h("span", {}, `${fmt.int(m.bars)} barras`),
        h("span", {}, `${fmt.int(m.inserted)} novos · ${fmt.int(m.revised)} revisados · ${fmt.int(m.unchanged)} inalterados`), h("span", {}, `avaliação ${m.evaluation}`),
        h("span", {}, `job ${m.job.status} em ${fmt.num(m.job.duration_ms / 1000, 1)} s`), h("span", {}, `pico ${fmt.num(m.job.peak_rss_bytes / 1048576, 0)} MiB · base +${fmt.num(m.job.database_growth_bytes / 1048576, 1)} MiB`)));
      loadSources(); loadCatalog();
    };
    tick();
  }

  async function loadCatalog(allVersions = false) {
    let catalog, list;
    try { [catalog, list] = await Promise.all([api("/api/features/catalog"), api(`/api/features/list?all_versions=${allVersions}`)]); }
    catch (error) { clear(catalogBox, errorBox(error)); return; }
    listed = list.features;
    const env = catalog.envelope;
    const all = h("input", { type: "checkbox", checked: allVersions, onchange: () => loadCatalog(all.checked) });
    const changed = h("input", { type: "text", placeholder: "bars:M1, feature:<id>", size: 28, "aria-label": "Fontes alteradas" });
    const affectedOut = h("div");
    const affected = async () => {
      try { const r = await api(`/api/features/affected?${new URLSearchParams({ changed: changed.value })}`);
        clear(affectedOut, r.affected.length ? table([{ label: "Característica", value: (x) => `${x.feature_id}@${x.algorithm_version}` }, { label: "Nome", value: (x) => x.name }], r.affected, { maxHeight: "200px" }) : h("p", { class: "muted" }, "Nenhuma característica depende das fontes informadas."));
      } catch (error) { clear(affectedOut, errorBox(error)); }
    };
    clear(catalogBox, h("div", { class: "section" }, h("h3", {}, "Catálogo e definições"),
      env.status !== "ok" ? h("ul", { class: "notice bad" }, env.errors.map((e) => h("li", {}, `[${e.code}] ${e.message}`))) : null,
      h("p", { class: "hint muted" }, `${env.definitions.length} definição(ões) no catálogo canônico (fórmulas e versões registradas) · ${listed.length} registrada(s) na base${allVersions ? " (todas as versões)" : " (versão mais recente de cada)"}. ${env.reasons.join(" ")}`),
      h("div", { class: "toolbar" }, h("label", { class: "check" }, all, "todas as versões do algoritmo")),
      table([{ label: "Característica", value: (x) => h("button", { class: "link", onclick: () => show(x) }, `${x.feature_id}`) }, { label: "Versão", value: (x) => x.algorithm_version },
        { label: "Nome", wrap: true, value: (x) => x.name + (x.name_status === "UNVERIFIED_LEGACY_NAME" ? " [nome legado não verificável]" : "") },
        { label: "Dependências", value: (x) => (x.dependencies || []).join(", ") || "nenhuma" }], listed, { empty: "Nenhuma característica registrada na base.", maxHeight: "320px" }),
      h("div", { class: "toolbar section" }, h("span", { class: "label" }, "Dependentes de uma fonte alterada:"), changed, h("button", { onclick: affected }, "Listar")), affectedOut));
    drawQuery();
  }

  async function show(item) {
    try {
      const r = await api(`/api/features/show?${new URLSearchParams({ feature_id: item.feature_id, version: item.algorithm_version })}`);
      clear(detail, h("div", { class: "section" }, h("h3", { class: "ident" }, `${r.feature.feature_id}@${r.feature.algorithm_version}`, " ", h("button", { onclick: () => clear(detail) }, "Fechar")),
        h("pre", { class: "code" }, JSON.stringify(r.feature, null, 2))));
    } catch (error) { clear(detail, errorBox(error)); }
  }

  function drawQuery() {
    const known = [...new Set([...sources.map((s) => `${s.symbol}|${s.timeframe}`)])];
    const series = h("select", { "aria-label": "Série para consulta" }, known.map((k) => h("option", { value: k }, k.replace("|", " "))));
    const feature = h("select", { "aria-label": "Característica" }, listed.map((x) => h("option", { value: x.feature_id }, x.feature_id)));
    const asOf = h("input", { type: "text", value: nowUtc(), size: 22, "aria-label": "Corte (com fuso)" });
    const out = h("div");
    const pick = () => { const [symbol, tf] = series.value.split("|"); return { symbol, tf }; };
    const run = async (label, fn) => { clear(out, h("p", { class: "muted" }, `${label}…`)); try { await fn(); } catch (error) { clear(out, errorBox(error)); } };
    const valuesBtn = h("button", { onclick: () => run("Lendo valores", async () => {
      const r = await api(`/api/features/values?${new URLSearchParams({ as_of: asOf.value, ...pick(), feature: feature.value })}`);
      clear(out, h("p", { class: "hint" }, `${fmt.int(r.total)} valor(es) disponíveis no corte${r.truncated ? `; mostrando os primeiros ${r.values.length}` : ""}.`),
        table([{ label: "Observação", value: (x) => fmt.dateTime(x.observation_time) }, { label: "Disponível em", value: (x) => fmt.dateTime(x.available_at_utc) },
          { label: "Valor", num: true, value: (x) => (x.numeric_value === null ? (x.categorical_value ?? "—") : fmt.num(x.numeric_value, 6)) },
          { label: "Qualidade", value: (x) => x.quality, cls: (x) => STATE_CLS[x.quality] || "" }, { label: "Revisão", num: true, value: (x) => String(x.revision) },
          { label: "Versão", value: (x) => x.algorithm_version }], [...r.values].reverse(), { maxHeight: "360px", empty: "Nenhum valor disponível para os filtros e o corte." }));
    }) }, "Valores no corte");
    let cursor = null;
    const seriesBtn = h("button", { onclick: () => { cursor = null; pageOf(); } }, "Série");
    async function pageOf() {
      await run("Lendo a série", async () => {
        const q = new URLSearchParams({ ...pick(), feature: feature.value, as_of: asOf.value, page_size: "200" });
        if (cursor) q.set("cursor", cursor);
        const env = (await api(`/api/features/series?${q}`)).envelope;
        if (env.status !== "ok") { clear(out, h("ul", { class: "notice bad" }, env.errors.map((e) => h("li", {}, `[${e.code}] ${e.message}`)))); return; }
        const next = env.page.next_cursor;
        clear(out, h("div", { class: "seal" }, h("span", {}, `base ${env.base.namespace.slice(0, 8)}`), h("span", {}, `fuso: ${env.time_context.offset_state}`), h("span", {}, `${env.page.returned} nesta página`)),
          table([{ label: "Observação", value: (x) => fmt.dateTime(x.observation_time) }, { label: "Disponível em", value: (x) => fmt.dateTime(x.available_at) },
            { label: "Valor", num: true, value: (x) => (x.value === null ? (x.category ?? "—") : fmt.num(x.value, 6)) }, { label: "Qualidade", value: (x) => x.quality, cls: (x) => STATE_CLS[x.quality] || "" },
            { label: "Revisão", num: true, value: (x) => String(x.revision) }], env.values, { maxHeight: "360px" }),
          env.reasons.length ? h("p", { class: "hint" }, env.reasons.join(" ")) : null,
          next ? h("button", { onclick: () => { cursor = next; pageOf(); } }, "Próxima página") : h("p", { class: "hint muted" }, "Fim da série no corte."));
      });
    }
    const contextBtn = h("button", { onclick: () => run("Montando o contexto", async () => {
      const r = await api(`/api/features/context?${new URLSearchParams({ ...pick(), as_of: asOf.value })}`);
      const row = r.context[0] || {};
      const ids = [...new Set(Object.keys(row).filter((k) => k.includes("::")).map((k) => k.split("::")[0]))];
      clear(out, h("p", { class: "hint" }, `Decisão ${row.decision_time || asOf.value}: valor, estado e motivo de cada característica no registry local.`),
        table([{ label: "Característica", value: (id) => id }, { label: "Valor", num: true, value: (id) => (typeof row[`${id}::value`] === "number" ? fmt.num(row[`${id}::value`], 6) : (row[`${id}::value`] ?? "—")) },
          { label: "Estado", value: (id) => row[`${id}::state`] || "—", cls: (id) => STATE_CLS[row[`${id}::state`]] || "" }, { label: "Motivo", wrap: true, value: (id) => row[`${id}::reason`] || "—" }], ids, { maxHeight: "420px", empty: "Sem características no contexto." }));
    }) }, "Contexto da decisão");
    const exportLink = h("a", { class: "btn", download: "" }, "Exportar CSV");
    const updateLink = () => { exportLink.href = `/api/features/export?${new URLSearchParams({ ...pick(), as_of: asOf.value, features: feature.value })}`; };
    [series, feature, asOf].forEach((el) => el.addEventListener("change", updateLink)); updateLink();
    clear(queryBox, h("div", { class: "section" }, h("h3", {}, "Consultar no corte"),
      known.length && listed.length ? [h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Série", series), h("label", { class: "chip" }, "Característica", feature), h("label", { class: "chip" }, "Corte", asOf)),
        h("div", { class: "toolbar" }, valuesBtn, seriesBtn, contextBtn, exportLink),
        h("p", { class: "hint muted" }, "values, series (paginada), context e export de mt5x analytics features. O corte leva fuso (Z = UTC); só entra o que já estava disponível nele."), out]
        : h("p", { class: "muted" }, "Sem série com fatos ou sem características registradas: materialize uma série derivada primeiro.")));
  }

  loadSources();
  loadCatalog();
  drawObservations();
  return () => { observationRequest?.abort(); stopSuperAtr(); if (polling) clearTimeout(polling); };
}
