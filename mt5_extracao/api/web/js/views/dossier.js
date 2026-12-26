import { simulationDossier } from "./simulation.js";
// Dossiê (§11.8, plano DASH): a fotografia do Dashboard Contínuo de um ativo (mt5x dashboard --symbol --tf --as-of)
// ou de um robô (mt5x dashboard --robot --as-of [--run]), com o mesmo documento HTML de --html, aberto numa aba ou
// baixado. Nada aqui coleta dados, roda backtest ou envia ordem.
import { api, card, clear, errorBox, fmt, h, soonCard, table, viewHeader } from "../core.js";

const pad = (n) => String(Math.abs(n)).padStart(2, "0");
const offsetText = (minutes) => `${minutes >= 0 ? "+" : "-"}${pad(Math.trunc(minutes / 60))}:${pad(minutes % 60)}`;
const STATE_CLS = { AVAILABLE: "good", NO_DATA: "warn", DEPENDENCY_PENDING: "muted", NOT_INTEGRATED: "muted", UNAVAILABLE: "warn", STALE: "warn", INVALIDATED: "bad" };
const STATE_LABEL = { AVAILABLE: "Disponível", NO_DATA: "Sem dados elegíveis", DEPENDENCY_PENDING: "Dependência pendente", NOT_INTEGRATED: "Não integrada", UNAVAILABLE: "Indisponível", STALE: "Vencida", INVALIDATED: "Invalidada", INSUFFICIENT: "Evidência insuficiente", VALIDATING: "Em validação" };
const stateText = code => code ? h("span", {}, STATE_LABEL[code] || "Estado não traduzido", h("small", { class: "muted" }, ` · ${code}`)) : "—";
const utc = stamp => stamp ? `${stamp.replace("T", " ").slice(0, 19)} UTC` : "não informado";

export function render(main) {
  const cut = new URLSearchParams(location.hash.split("?")[1] || "");
  if (cut.has("sim_seq")) return simulationDossier(main, cut);
  const form = h("div");
  const result = h("div");
  let disposed = false;
  clear(main, viewHeader("Dossiê", "Fotografia de um ativo ou robô num corte (surpresa, contexto, evidência, validação e validade), pelo Dashboard Contínuo (plano DASH) sem alterar o contrato. O documento é autossuficiente: abre sem rede e pode ser guardado."),
    h("section", { class: "card" }, h("h2", {}, "Gerar dossiê"), h("p", { class: "hint" }, "Escolha o objeto e o corte. A fotografia consulta somente registros já gravados, não inicia coleta ou backtest."), form),
    h("div", { class: "section" }, result),
    h("div", { class: "grid two section" },
      soonCard("Surpresa", "O produtor de surpresa do plano DASH ainda não existe; a seção aparece como pendente no documento.", "F9"),
      soonCard("Consolidação de servidores", "O Dashboard Flask e o painel vivo passam a ser rotas desta API, com o mesmo catálogo fechado de ações (§17.3).", "F9")));

  api("/api/dossier/options").then((o) => { if (!disposed) drawForm(o); }).catch((e) => { if (!disposed) clear(form, errorBox(e)); });

  function drawForm(o) {
    const now = new Date();
    const browserOffset = -now.getTimezoneOffset();
    const bySymbol = {};
    for (const s of o.series) (bySymbol[s.symbol] = bySymbol[s.symbol] || []).push(s.timeframe);
    const mode = h("select", { "aria-label": "Modo do dossiê" }, h("option", { value: "asset" }, "Ativo"), h("option", { value: "robot" }, "Robô"));
    const symbol = h("select", { "aria-label": "Ativo" }, Object.keys(bySymbol).sort().map((s) => h("option", { value: s }, s)));
    const tf = h("select", { "aria-label": "Timeframe" });
    const robot = h("select", { "aria-label": "Robô" }, o.robots.map((r) => h("option", { value: r.key }, `${r.name} (${r.key})`)));
    const run = h("input", { type: "text", placeholder: "Última no corte (automática)", "aria-label": "Execução do robô", list: "dossier-runs", size: 28 });
    const runs = h("datalist", {id: "dossier-runs"});
    const runStatus = h("p", {class: "hint", role: "status"});
    let runKey = "", runRevision = 0, searchTimer;
    const asOf = h("input", { type: "datetime-local", value: new Date(now.getTime() + browserOffset * 60000).toISOString().slice(0, 16), "aria-label": "Corte" });
    const from = h("input", { type: "datetime-local", "aria-label": "Início da janela" });
    const to = h("input", { type: "datetime-local", "aria-label": "Fim da janela" });
    const offsets = [];
    for (let m = -12 * 60; m <= 14 * 60; m += 30) offsets.push(m);
    const tz = h("select", { "aria-label": "Fuso do corte" }, offsets.map((m) => h("option", { value: offsetText(m), selected: m === browserOffset }, `UTC${offsetText(m)}`)));
    const go = h("button", { class: "primary", onclick: () => generate() }, "Gerar dossiê");
    const status = h("p", { class: "hint muted", role: "status" });
    const help = h("p", { class: "hint" });
    const coverage = h("div", { class: "notice", role: "status" });
    let generated = null, generatedKey = null, revision = 0, requestActive = false;
    const assetRow = h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Ativo", symbol), h("label", { class: "chip" }, "TF", tf),
      h("label", { class: "chip" }, "De", from), h("label", { class: "chip" }, "Até", to));
    const robotRow = h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Robô", robot), h("label", {class: "chip"}, "Execução", run), runs);
    const fillTf = () => clear(tf, (bySymbol[symbol.value] || []).map((t) => h("option", { value: t }, t)));
    // style.display (não o atributo hidden): .toolbar define display:flex, que venceria o hidden.
    const switchMode = () => {
      assetRow.style.display = mode.value === "asset" ? "" : "none"; robotRow.style.display = mode.value === "robot" ? "" : "none";
      help.textContent = mode.value === "asset" ? "Janela: 30 dias até o corte se De/Até ficarem vazios (máximo 31). Corte e janela usam o fuso escolhido." : "Sem execução informada, o serviço escolhe a última execução conhecida no corte. O corte usa o fuso escolhido; não executa o robô.";
    };
    symbol.addEventListener("change", fillTf);
    mode.addEventListener("change", switchMode);
    fillTf(); switchMode();
    // Vindo de Dados › Minha base ("Dossiê"): #/dossie?symbol=X&tf=M5 já escolhe o ativo e o TF.
    const query = new URLSearchParams(location.hash.split("?")[1] || "");
    // Vindo de Robôs ("Dossiê do robô"): #/dossie?robot=chave já escolhe o modo robô e o robô.
    if (query.get("robot") && o.robots.some((r) => r.key === query.get("robot"))) {
      mode.value = "robot"; robot.value = query.get("robot"); switchMode();
    }
    if (bySymbol[query.get("symbol")]) {
      symbol.value = query.get("symbol"); fillTf();
      if ((bySymbol[symbol.value] || []).includes(query.get("tf"))) tf.value = query.get("tf");
    }
    if (["asset", "robot"].includes(query.get("mode"))) mode.value = query.get("mode");
    for (const [name, field] of [["corte", asOf], ["de", from], ["ate", to], ["execucao", run]]) {
      if (query.has(name)) field.value = query.get(name);
    }
    if ([...tz.options].some(o => o.value === query.get("fuso"))) tz.value = query.get("fuso");
    switchMode();
    clear(form, h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Modo", mode), h("label", { class: "chip" }, "Corte", asOf, tz), go),
      assetRow, robotRow, runStatus, help, coverage, status);

    function bodyForForm() {
      const stamp = (input) => (input.value ? `${input.value}:00${tz.value}` : null);
      return mode.value === "asset"
        ? { mode: "asset", symbol: symbol.value, timeframe: tf.value, as_of: stamp(asOf), date_from: stamp(from), date_to: stamp(to) }
        : { mode: "robot", robot: robot.value, as_of: stamp(asOf), run_id: run.value.trim() || null };
    }
    const key = () => JSON.stringify(bodyForForm());
    function loadRuns() {
      const body = bodyForForm();
      runStatus.hidden = body.mode !== "robot";
      if (body.mode !== "robot") { ++runRevision; runKey = ""; clearTimeout(searchTimer); return; }
      const next = JSON.stringify([body.robot, body.as_of]);
      if (next === runKey) return;
      runKey = next;
      const mine = ++runRevision;
      clearTimeout(searchTimer);
      clear(runs);
      runStatus.textContent = "Consultando execuções já gravadas neste corte…";
      if (!body.robot || !body.as_of) { runStatus.textContent = "Informe robô e corte."; return; }
      searchTimer = setTimeout(async () => {
        try {
          const data = await api("/api/dossier/runs?" + new URLSearchParams({robot: body.robot, as_of: body.as_of}));
          if (disposed || mine !== runRevision) return;
          clear(runs, data.runs.map(r => h("option", {value:r.run_id, label:`${r.symbol} ${r.timeframe} · ${r.created_at} · ${r.source ?? ""}`})));
          runStatus.textContent = data.runs.length ? `${data.runs.length} execução(ões) elegível(is). Escolha pelo identificador ou deixe vazio para a mais recente.` : "Nenhuma execução até este corte.";
        } catch (e) {
          if (!disposed && mine === runRevision) runStatus.textContent = "Não foi possível listar execuções: " + e.message;
        }
      }, 250);
    }
    function reflectFormInRoute() {
      const q = new URLSearchParams({ mode: mode.value, corte: asOf.value, fuso: tz.value });
      if (mode.value === "asset") {
        q.set("symbol", symbol.value); q.set("tf", tf.value);
        if (from.value) q.set("de", from.value);
        if (to.value) q.set("ate", to.value);
      } else {
        q.set("robot", robot.value);
        if (run.value.trim()) q.set("execucao", run.value.trim());
      }
      history.replaceState(history.state, "", "#/dossie?" + q.toString());
    }
    function syncEditing(reflect = false) {
      if (reflect) reflectFormInRoute();
      loadRuns();
      const row = (o.coverage || []).find(r => r.symbol === symbol.value && r.timeframe === tf.value);
      clear(coverage, mode.value === "robot" ? "Origem: catálogo local e execuções gravadas até o corte."
        : row ? [h("strong", {}, `Base local atual · ${row.symbol} ${row.timeframe} · ${fmt.int(row.rows)} barras`),
          h("p", { class: "hint" }, `Última barra disponível: ${row.end ? fmt.dateTime(row.end) : "—"} · horário da corretora (armazenamento ${o.time_basis === "utc" ? "UTC" : "na base do servidor"}). A cobertura atual não prova análise elegível no corte.`),
          h("a", { href: "#/dados?" + new URLSearchParams({ abrir: "qualidade", symbol: row.symbol, tf: row.timeframe }) }, "Consultar origem e qualidade em Dados")]
          : "Base local: cobertura não localizada para a série selecionada.");
      if (generated) drawSummary(generated, generatedKey !== key(), JSON.parse(generatedKey).as_of);
      if (requestActive) status.textContent = "Gerando fotografia do contexto solicitado… alterações posteriores não mudam esse pedido.";
      else status.textContent = generated && generatedKey !== key() ? "Configuração alterada. Gere nova fotografia para os campos atuais." : "";
    }
    for (const field of [mode, symbol, tf, robot, run, asOf, from, to, tz]) {
      field.addEventListener("input", () => syncEditing(true));
      field.addEventListener("change", () => syncEditing(true));
    }
    syncEditing();
    async function generate() {
      const body = bodyForForm(), requested = JSON.stringify(body), mine = ++revision;
      go.disabled = true; requestActive = true;
      status.textContent = "Gerando a fotografia do contexto solicitado…";
      try {
        const s = await api("/api/dossier", { method: "POST", body });
        if (disposed || mine !== revision) return;
        generated = s; generatedKey = requested; requestActive = false;
        syncEditing();
      } catch (e) {
        if (disposed || mine !== revision) return;
        requestActive = false;
        status.textContent = "Falha ao gerar nova fotografia. O documento anterior não foi alterado.";
        if (generated) { drawSummary(generated, true, JSON.parse(generatedKey).as_of); result.prepend(errorBox(e)); }
        else clear(result, errorBox(e));
      } finally { if (!disposed && mine === revision) go.disabled = false; }
    }
  }

  function drawSummary(s, stale = false, requestedCut) {
    const subject = s.subject;
    const who = subject.mode === "robot"
      ? `${subject.robot_name || subject.robot_key} (${subject.robot_key})${subject.run_id ? ` · execução ${subject.run_id} em ${subject.symbol} ${subject.timeframe}` : " · sem execução até o corte"}`
      : `${subject.symbol} ${subject.timeframe}`;
    const href = `/api/dossier/${s.snapshot_id}.html`;
    clear(result, card(`${who} · ${stale ? "fotografia anterior" : "fotografia gerada"}`,
      stale && h("p", { class: "notice", role: "status" }, "Esta fotografia não corresponde aos campos em edição. Gere novamente para o contexto atual."),
      h("p", {}, `Fotografia ${s.snapshot_id.slice(0, 12)} · corte ${utc(s.as_of_utc)}${requestedCut ? " · corte escolhido " + requestedCut.replace("T", " ") : ""} · janela ${utc(s.selection?.start_utc)} → ${utc(s.selection?.end_utc)}`),
      h("p", { class: "hint" }, `Última observação persistida até o corte: ${utc(s.data_cutoff_utc)} · última observação elegível: ${utc(s.latest_valid_observation_utc)} · ${s.fact_count ?? "—"} fatos consultados.`),
      !s.fact_count && h("p", { class: "notice" }, subject.mode === "robot" && !subject.run_id
        ? ["Não há execução até este corte. As fontes não integradas e os fatos ausentes estão discriminados abaixo. ", h("a", {href:"#/robos"}, "Consultar histórico de robôs")]
        : "Barras disponíveis não equivalem a estudos persistidos. Nenhum fato de análise foi encontrado no recorte; confira os produtores, a janela e a qualidade, sem recalcular esta fotografia."),
      h("div", { class: "toolbar" }, h("a", { class: "btn", href: `${href}?plus_layout=true`, target: "_blank", rel: "noopener" }, stale ? "Abrir fotografia anterior" : "Abrir o dossiê"),
        h("a", { class: "btn", href: `${href}?download=true`, download: "" }, stale ? "Baixar HTML anterior" : "Baixar HTML"),
        h("span", { class: "hint" }, "O HTML para baixar usa o formato portátil de mt5x dashboard --html.")),
      s.errors.length ? h("ul", { class: "notice bad" }, s.errors.map((e) => h("li", {}, `${e.code}: ${e.message}`))) : null,
      h("h3", {}, "Seções"),
      table([{ label: "Seção", value: (x) => x.title || x.id }, { label: "Tipo", value: (x) => x.kind }, { label: "Estado", value: (x) => stateText(x.state) },
        { label: "No documento", wrap: true, value: (x) => (x.visible === false ? `oculta por padrão${x.hidden_reason ? `: ${x.hidden_reason}` : ""}` : "visível") }], s.sections, { empty: "Sem seções." }),
      h("h3", {}, "Capacidades"),
      table([{ label: "Capacidade", value: (x) => x.name }, { label: "Estado", value: (x) => stateText(x.state), cls: (x) => STATE_CLS[x.state] || "" },
        { label: "Motivo", wrap: true, value: (x) => [x.reason || "—", x.reason_code && h("small", {class: "muted"}, ` · ${x.reason_code}`)] }], Object.entries(s.capabilities).map(([name, c]) => ({ name, ...c })), { maxHeight: "360px" })));
  }
  return () => { disposed = true; };
}
