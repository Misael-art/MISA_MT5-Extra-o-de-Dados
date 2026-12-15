import { simulationDossier } from "./simulation.js";
// Dossiê (§11.8, plano DASH): a fotografia do Dashboard Contínuo de um ativo (mt5x dashboard --symbol --tf --as-of)
// ou de um robô (mt5x dashboard --robot --as-of [--run]), com o mesmo documento HTML de --html, aberto numa aba ou
// baixado. Nada aqui coleta dados, roda backtest ou envia ordem.
import { api, card, clear, errorBox, h, soonCard, table, viewHeader } from "../core.js";

const pad = (n) => String(Math.abs(n)).padStart(2, "0");
const offsetText = (minutes) => `${minutes >= 0 ? "+" : "-"}${pad(Math.trunc(minutes / 60))}:${pad(minutes % 60)}`;
const STATE_CLS = { AVAILABLE: "good", NO_DATA: "warn", DEPENDENCY_PENDING: "muted", NOT_INTEGRATED: "muted" };

export function render(main) {
  const cut = new URLSearchParams(location.hash.split("?")[1] || "");
  if (cut.has("sim_seq")) return simulationDossier(main, cut);
  const form = h("div");
  const result = h("div");
  clear(main, viewHeader("Dossiê", "Fotografia de um ativo ou robô num corte (surpresa, contexto, evidência, validação e validade), pelo Dashboard Contínuo (plano DASH) sem alterar o contrato. O documento é autossuficiente: abre sem rede e pode ser guardado."),
    h("section", { class: "card" }, h("h2", {}, "Gerar dossiê"), h("p", { class: "hint" }, "O mesmo de mt5x dashboard: modo ativo (--symbol --tf --as-of [--from] [--to]) ou modo robô (--robot --as-of [--run]). Só lê o que está gravado; nada é calculado ou coletado."), form),
    h("div", { class: "section" }, result),
    h("div", { class: "grid two section" },
      soonCard("Surpresa", "O produtor de surpresa do plano DASH ainda não existe; a seção aparece como pendente no documento.", "F9"),
      soonCard("Consolidação de servidores", "O Dashboard Flask e o painel vivo passam a ser rotas desta API, com o mesmo catálogo fechado de ações (§17.3).", "F9")));

  api("/api/dossier/options").then((o) => drawForm(o)).catch((e) => clear(form, errorBox(e)));

  function drawForm(o) {
    const now = new Date();
    const browserOffset = -now.getTimezoneOffset();
    const bySymbol = {};
    for (const s of o.series) (bySymbol[s.symbol] = bySymbol[s.symbol] || []).push(s.timeframe);
    const mode = h("select", { "aria-label": "Modo do dossiê" }, h("option", { value: "asset" }, "Ativo"), h("option", { value: "robot" }, "Robô"));
    const symbol = h("select", { "aria-label": "Ativo" }, Object.keys(bySymbol).sort().map((s) => h("option", { value: s }, s)));
    const tf = h("select", { "aria-label": "Timeframe" });
    const robot = h("select", { "aria-label": "Robô" }, o.robots.map((r) => h("option", { value: r.key }, `${r.name} (${r.key})`)));
    const run = h("input", { type: "text", placeholder: "execução (opcional: a mais recente no corte)", "aria-label": "Execução do robô", size: 28 });
    const asOf = h("input", { type: "datetime-local", value: new Date(now.getTime() + browserOffset * 60000).toISOString().slice(0, 16), "aria-label": "Corte" });
    const from = h("input", { type: "datetime-local", "aria-label": "Início da janela" });
    const to = h("input", { type: "datetime-local", "aria-label": "Fim da janela" });
    const offsets = [];
    for (let m = -12 * 60; m <= 14 * 60; m += 30) offsets.push(m);
    const tz = h("select", { "aria-label": "Fuso do corte" }, offsets.map((m) => h("option", { value: offsetText(m), selected: m === browserOffset }, `UTC${offsetText(m)}`)));
    const go = h("button", { class: "primary", onclick: () => generate() }, "Gerar dossiê");
    const status = h("p", { class: "hint muted", role: "status" });
    const assetRow = h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Ativo", symbol), h("label", { class: "chip" }, "TF", tf),
      h("label", { class: "chip" }, "De", from), h("label", { class: "chip" }, "Até", to));
    const robotRow = h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Robô", robot), run);
    const fillTf = () => clear(tf, (bySymbol[symbol.value] || []).map((t) => h("option", { value: t }, t)));
    // style.display (não o atributo hidden): .toolbar define display:flex, que venceria o hidden.
    const switchMode = () => { assetRow.style.display = mode.value === "asset" ? "" : "none"; robotRow.style.display = mode.value === "robot" ? "" : "none"; };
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
    clear(form, h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Modo", mode), h("label", { class: "chip" }, "Corte", asOf, tz), go),
      assetRow, robotRow,
      h("p", { class: "hint" }, "O corte e a janela levam o fuso escolhido; sem De/Até a janela é de 30 dias até o corte (máximo 31)."), status);

    async function generate() {
      const stamp = (input) => (input.value ? `${input.value}:00${tz.value}` : null);
      const body = mode.value === "asset"
        ? { mode: "asset", symbol: symbol.value, timeframe: tf.value, as_of: stamp(asOf), date_from: stamp(from), date_to: stamp(to) }
        : { mode: "robot", robot: robot.value, as_of: stamp(asOf), run_id: run.value.trim() || null };
      go.disabled = true;
      status.textContent = "Gerando a fotografia…";
      clear(result);
      try {
        const s = await api("/api/dossier", { method: "POST", body });
        status.textContent = "";
        drawSummary(s);
      } catch (e) { status.textContent = ""; clear(result, errorBox(e)); }
      finally { go.disabled = false; }
    }
  }

  function drawSummary(s) {
    const subject = s.subject;
    const who = subject.mode === "robot"
      ? `${subject.robot_name || subject.robot_key} (${subject.robot_key})${subject.run_id ? ` · execução ${subject.run_id} em ${subject.symbol} ${subject.timeframe}` : " · sem execução até o corte"}`
      : `${subject.symbol} ${subject.timeframe}`;
    const href = `/api/dossier/${s.snapshot_id}.html`;
    clear(result, card(`Fotografia ${s.snapshot_id.slice(0, 12)}`,
      h("p", {}, `${who} · corte ${s.as_of_utc.replace("T", " ").slice(0, 19)} UTC · dados até ${s.data_cutoff_utc ? s.data_cutoff_utc.replace("T", " ").slice(0, 19) + " UTC" : "—"}`),
      h("div", { class: "toolbar" }, h("a", { class: "btn", href: `${href}?plus_layout=true`, target: "_blank", rel: "noopener" }, "Abrir o dossiê"),
        h("a", { class: "btn", href: `${href}?download=true`, download: "" }, "Baixar HTML"),
        h("span", { class: "hint" }, "O HTML para baixar usa o formato portátil de mt5x dashboard --html.")),
      s.errors.length ? h("ul", { class: "notice bad" }, s.errors.map((e) => h("li", {}, `${e.code}: ${e.message}`))) : null,
      h("h3", {}, "Seções"),
      table([{ label: "Seção", value: (x) => x.title || x.id }, { label: "Tipo", value: (x) => x.kind }, { label: "Estado", value: (x) => x.state || "—" },
        { label: "No documento", wrap: true, value: (x) => (x.visible === false ? `oculta por padrão${x.hidden_reason ? `: ${x.hidden_reason}` : ""}` : "visível") }], s.sections, { empty: "Sem seções." }),
      h("h3", {}, "Capacidades"),
      table([{ label: "Capacidade", value: (x) => x.name }, { label: "Estado", value: (x) => x.state, cls: (x) => STATE_CLS[x.state] || "" },
        { label: "Motivo", wrap: true, value: (x) => x.reason || "—" }], Object.entries(s.capabilities).map(([name, c]) => ({ name, ...c })), { maxHeight: "360px" })));
  }
}
