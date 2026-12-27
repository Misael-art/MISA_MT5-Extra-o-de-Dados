import { bookButton } from "../run_book.js";
import { runIndividual } from "../individual.js";
import { reveal } from "../destination.js";
// Robôs (§8, §11.7): catálogo, detalhe como o painel do robô do Tk, backtest Python, reler e importar, pelos serviços de
// mt5x robots. Iniciar, pausar, zerar e parar ficam para a F8 (executor e travas); nada aqui opera robôs ou envia ordem.
import { deploymentMonitor } from "./simulation.js";
import { superAtrSignals } from "./super_atr_signals.js";
import { equityChart } from "../result_charts.js";
import { platformFlags, api, clear, errorBox, fmt, h, soonCard, table, viewHeader } from "../core.js";

const num = (v, d = 2) => (v === null || v === undefined || Number.isNaN(Number(v)) ? "—" : Number(v).toFixed(d).replace(".", ","));
const pct = (v) => (v === null || v === undefined ? "—" : `${num(Number(v) * 100, 1)}%`);



function launchPolicy() {
  const box = h("div", { role: "status" });
  const check = h("button", { onclick: read }, "Conferir política");
  async function read() {
    check.disabled = true;
    clear(box, "Conferindo a configuração carregada pela API…");
    try {
      const p = await api("/api/robots/policy/launch");
      const flag = p.allow_real ? "ativado na configuração" : "desligado";
      const days = p.min_demo_days == null ? "prazo inválido" : `${p.min_demo_days} dias`;
      const risk = p.max_real_risk_pct == null ? "inválido" : `${String(p.max_real_risk_pct).replace(".", ",")}%`;
      clear(box, h("p", {}, `Configuração da sessão · allow_real ${flag} · mínimo em DEMO ${days} · risco máximo por operação ${risk}`),
        p.defaults.length > 0 && h("p", { class: "warn" }, "Política ausente ou incompleta. Valores padrão para " + p.defaults.join(", ") + "."),
        p.issues.map(message => h("p", { class: "warn" }, message)),
        h("p", { class: "hint" }, "Confirmação manual pendente. Esta tela não libera operações. A conta, a bateria do preset e o tempo comprovado em DEMO exigem validações próprias."));
    } catch (e) {
      clear(box, "Política indisponível. Operação bloqueada.", errorBox(e));
    } finally { check.disabled = false; }
  }
  read();
  return h("section", { class: "card section" }, h("div", { class: "toolbar" },
    h("h2", {}, "Operação REAL bloqueada no Plus"), check), box);
}

export function render(main, { store }) {
  const platform = h("div", { role: "status" }, platformFlags(store.terminal));
  const offPlatform = store.on((state, keys) => {
    if (keys.includes("terminal")) clear(platform, platformFlags(state.terminal));
  });
  const monitor = deploymentMonitor();
  const body = h("div", {class:"robot-catalog"});
  const detail = h("div");
  const search = h("input", {type:"search", "aria-label":"Buscar robôs", placeholder:"Nome, chave ou tipo", value:sessionStorage.getItem("mt5p.robotFilter") || ""});
  const type=h("select",{"aria-label":"Tipo de robô"},h("option",{value:""},"Todos os tipos"));
  const stage=h("select",{"aria-label":"Estágio do robô"},h("option",{value:""},"Todos os estágios"));
  const compatible=h("select",{"aria-label":"Compatibilidade do teste"},
    h("option",{value:""},"Todos os contextos"),h("option",{value:"local"},"Teste Python com base"),
    h("option",{value:"missing"},"Sem série local"),h("option",{value:"native"},"Tester nativo"),h("option",{value:"no-source"},"Sem código-fonte"));
  compatible.value=sessionStorage.getItem("mt5p.robotCompatibility")||"";
  for(const [key,select] of [["Type",type],["Stage",stage],["Compatibility",compatible]])select.addEventListener("change",()=>{
    sessionStorage.setItem("mt5p.robot"+key,select.value);drawCatalog();
  });
  let catalog = null, selected = null, returnView = null, catalogGeneration = 0;
  const normal = value=>String(value ?? "").normalize("NFD").replace(/\p{M}/gu,"").toLowerCase();
  search.addEventListener("input",()=>{sessionStorage.setItem("mt5p.robotFilter",search.value);drawCatalog();});
  const importPath = h("input", { type: "text", placeholder: "caminho de um .mq5/.ex5 ou de uma pasta de robôs neste computador", "aria-label": "Caminho para importar", style: "width:min(100%, 420px);min-width:0" });
  const status = h("p", { class: "hint muted", role: "status" });
  clear(main, viewHeader("Robôs", "Catálogo dos robôs do projeto, o detalhe de cada um e o backtest das estratégias Python com a sua base. Nada nesta tela inicia, pausa ou para robôs."),
    h("div", { class: "toolbar" }, h("button", { onclick: () => load(true) }, "Reler o catálogo"), importPath, h("button", { onclick: () => importNow() }, "Importar fonte (cadastro)")), status,
    h("p",{class:"hint"},"Importar registra a fonte; Analisar abre o detalhe; Testar simula com histórico. Qualificar depende de validação. Implantar e executar no terminal não estão disponíveis nesta prévia."),
    launchPolicy(), platform, monitor.element, h("div", { class: "section" },
      h("div", {class:"toolbar"}, h("label", {}, "Buscar no catálogo ", search), h("label",{},"Tipo ",type),h("label",{},"Estágio ",stage),h("label",{},"Compatibilidade ",compatible)), body), detail,
    h("div", { class: "grid two section" },
      soonCard("Robôs em operação no terminal", "Cartões por implantação com estado, sinal de vida, posição, resultado do dia e só as ações válidas para o estado (MP-ROB-13).", "F8"),
      soonCard("Bateria completa e PLAY DEMO", "A bateria de segurança está no detalhe do robô. Para conferir uma revisão no Tester DEMO, abra o livro do ensaio Python em Backtests.", "F8/F9")));
  let inventory = [];
  let equityView = null;
  let openRequest = 0;
  let liveView = null;

  async function importNow() {
    try {
      const r = await api("/api/robots/import", { method: "POST", body: { path: importPath.value } });
      status.textContent = `${r.folder ? "Pasta adicionada" : "Robô importado"}: ${r.robots.map((x) => `${x.name} (${x.key})`).join(", ")}.`;
      load(true);
    } catch (error) { status.textContent = `Importação recusada: ${error.message}`; }
  }

  function testContext(r){
    if(!r.has_source)return {key:"no-source",label:"Sem código-fonte · verificar requisitos"};
    if(!r.key.startsWith("python:"))return {key:"native",label:"MQL5 · conferir perfil em Compor"};
    if(!inventory.some(x=>x.rows>0&&(!r.backtest_source_timeframe||x.timeframe_name===r.backtest_source_timeframe)))
      return {key:"missing",label:`Sem série local${r.backtest_source_timeframe?" "+r.backtest_source_timeframe:""}`};
    return {key:"local",label:"Python · base local disponível; teste exploratório"};
  }
  function drawCatalog() {
    if (!catalog) return;
    const q=normal(search.value.trim());
    const matching=catalog.items.filter(r=>(!q||normal([r.name,r.key,r.kind,r.stage].join(" ")).includes(q))&&
      (!type.value||r.kind===type.value)&&(!stage.value||r.stage===stage.value)&&(!compatible.value||testContext(r).key===compatible.value));
    clear(body,h("p",{class:"muted"},`${matching.length} de ${catalog.items.length} robô(s). ${catalog.live}`),table([
      {label:"Robô",sticky:"table-fixed-id",value:r=>h("button",{class:"link",dataset:{robotKey:r.key},
        "aria-pressed":String(selected===r.key),onclick:()=>open(r.key,"",true)},r.name)},
      {label:"Tipo",value:r=>r.kind},{label:"Etapa",value:r=>r.stage},
      {label:"Compatibilidade para teste",wrap:true,value:r=>testContext(r).label},
      {label:"Risco configurado",value:r=>r.risk},
      {label:"Backtests",num:true,value:r=>fmt.int(r.runs)},{label:"Baterias",num:true,value:r=>fmt.int(r.checks)},
      {label:"Requisitos e detalhes",value:r=>h("details",{},h("summary",{},"Consultar"),
        h("div",{style:"white-space:normal;overflow-wrap:anywhere;max-width:22rem"},
          h("p",{},`Chave ${r.key} · versão ${r.version||"—"}`),h("p",{},`TFs de referência ${r.timeframes.join(", ")||"—"} · mercados ${r.markets||"—"}`),
          h("p",{},`Presets ${r.presets} · ${r.notes.join(" · ")||"sem avisos registrados"}`),
          h("button",{onclick:()=>open(r.key,"",true)},"Analisar parâmetros")))}
    ],matching,{maxHeight:"520px",empty:"Nenhum robô corresponde aos filtros."}));
  }

  function load(fresh) {
    const mine=++catalogGeneration;
    clear(body, h("p", {class:"muted"}, "Carregando catálogo…"));
    api(`/api/robots${fresh ? "?fresh=true" : ""}`).then(data=>{
      if (mine!==catalogGeneration || !body.isConnected) return;
      if (!data.available) { catalog=null; clear(body,h("div",{class:"notice"},`Catálogo indisponível: ${data.message}`));return; }
      catalog=data;
      for(const [key,select,values,label] of [["Type",type,[...new Set(data.items.map(r=>r.kind))],"Todos os tipos"],
        ["Stage",stage,[...new Set(data.items.map(r=>r.stage))],"Todos os estágios"]]){
        const current=sessionStorage.getItem("mt5p.robot"+key)||"";
        clear(select,h("option",{value:""},label),values.sort().map(v=>h("option",{value:v},v)));
        select.value=values.includes(current)?current:"";
      }
      drawCatalog();
    }).catch(e=>{if(mine===catalogGeneration)clear(body,errorBox(e));});
  }
  function returnCatalog() {
    ++openRequest;
    liveView?.dispose();liveView=null;equityView?.dispose();equityView=null;
    clear(detail);
    const view=returnView;
    if (!view) {search.focus();return;}
    const wrap=body.querySelector(".table-wrap");
    if (wrap) {wrap.scrollTop=view.tableTop;wrap.scrollLeft=view.tableLeft;}
    main.scrollTop=view.mainTop;window.scrollTo(0,view.windowTop);
    const button=[...body.querySelectorAll("[data-robot-key]")].find(b=>b.dataset.robotKey===selected);
    if (button) button.focus({preventScroll:true});else search.focus({preventScroll:true});
  }

  function runView(run, box) {
    equityView?.dispose(); equityView = null;
    if (!run) { clear(box, h("p", { class: "hint muted" }, "Escolha o ativo e o período e clique em \"Rodar backtest\".")); return; }
    equityView = equityChart(run.equity);
    const m = run.metrics;
    const compare = h("div");
    clear(box, h("div", { class: "toolbar" },
      [["Operações", fmt.int(m.trades)], ["Acerto", pct(m.win_rate)], ["Profit factor", num(m.profit_factor)], ["Expectativa (R)", num(m.expectancy_r)],
        ["Resultado", pct(m.return_pct)], ["Queda máxima", pct(m.max_drawdown_pct)]].map(([k, v]) => h("span", { class: "chip" }, `${k} ${v}`))),
      equityView?.element,
      h("p", { class: "hint" }, `${run.symbol} ${run.timeframe} · ${fmt.int(run.bars)} barras · ${run.data_start.slice(0, 10)} a ${run.data_end.slice(0, 10)} · rodado em ${run.created_at.slice(0, 16)}`),
      h("ul", { class: "hint muted" }, run.notes.map((n) => h("li", {}, n))),
      bookButton(run), run.batch_id ? h("button", { onclick: () => showCompare(run.batch_id, compare) }, "Comparar lote desta revisão") : null, compare);
    equityView?.draw();
  }

  async function showCompare(batch, box) {
    try {
      const c = (await api(`/api/campaigns/${encodeURIComponent(batch)}/comparison`)).comparison;
      clear(box, h("p", { class: c.compatible ? "hint" : "notice" }, `Lote ${batch.slice(0, 12)} · ${Object.entries(c.counts).map(([k, v]) => `${k} ${v}`).join(" · ")}${c.compatible ? "" : ` · não comparável: ${c.reasons.join("; ")}`}`),
        h("a", { class: "btn", download: "", href: `/api/campaigns/${encodeURIComponent(batch)}/comparison.html` }, "Baixar comparação HTML"));
    } catch (error) { clear(box, errorBox(error)); }
  }

  async function open(key, preset = "", fromCatalog = false) {
    if (fromCatalog) {
      const wrap=body.querySelector(".table-wrap");
      returnView={tableTop:wrap?.scrollTop ?? 0,tableLeft:wrap?.scrollLeft ?? 0,mainTop:main.scrollTop,windowTop:window.scrollY};
      selected=key;
      for (const button of body.querySelectorAll("[data-robot-key]")) button.setAttribute("aria-pressed",String(button.dataset.robotKey===key));
    }
    const mine = ++openRequest;
    liveView?.dispose(); liveView = null;
    equityView?.dispose(); equityView = null;
    clear(detail, h("p", { class: "muted" }, "Carregando robô…"));
    try {
      const r = await api(`/api/robots/${encodeURIComponent(key)}?${new URLSearchParams(preset ? { preset } : {})}`);
      if (mine !== openRequest) return;
      const source = h("select", { "aria-label": "Valores de" }, h("option", { value: "" }, "Padrões do código"), r.presets.map((p) => h("option", { value: p, selected: p === r.preset }, `Preset ${p}`)));
      source.addEventListener("change", () => open(key, source.value));
      const runBox = h("div");
      if (r.key === "python:super_atr_cross") liveView = superAtrSignals(inventory);
      const facts = [r.kind_label, r.version ? `versão ${r.version}` : "", r.regime, r.timeframes.join(", "), r.markets, `estágio: ${r.stage}`].filter(Boolean).join(" · ");
      const heading=h("h2",{class:"robot-detail-title",tabindex:"-1"},r.name,h("span",{class:"right"},r.key));
      clear(detail, h("section", { class: "card section", "aria-label": "Detalhe do robô" },
        heading,h("div",{class:"toolbar"},h("button",{onclick:returnCatalog},"Voltar ao catálogo")),h("p",{class:"hint"},facts),
        h("p", {}, r.description || "Sem descrição."), r.notes.length ? h("ul", { class: "notice" }, r.notes.map((n) => h("li", {}, `⚠ ${n}`))) : null,
        h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Valores", source), h("strong", {}, `Risco configurado: ${r.risk.level}`)),
        h("p", { class: "hint muted" }, `${r.risk.summary} A classe vem dos parâmetros; risco medido exige resultados e validação. Não é garantia.`),
        table([{ label: "Grupo", value: (i) => i.group || "—" }, { label: "Parâmetro", value: (i) => i.name }, { label: "Valor", value: (i) => i.value + (i.changed ? " *" : "") },
          ...(r.inputs.some(i=>i.comment)?[{ label:"Comentário",wrap:true,value:i=>i.comment||"" }]:[])], r.inputs, { empty: "Sem parâmetros legíveis (robô sem código-fonte).", maxHeight: "300px" }),
        r.path ? h("p", { class: "hint muted mono" }, `${r.path}${r.files > 1 ? ` · ${r.files} arquivo(s): fonte, includes e presets` : ""}`) : null,
        liveView?.panel,
        h("h3", { class: "section" }, "Testes"),
        r.can_backtest_here ? backtestForm(r, runBox) : h("p", { class: "hint" }, "Robô MQL5. Para conferir teste e replay de uma revisão compatível no Tester DEMO, use o livro em ", h("a", {href:"#/backtests"}, "Backtests"), "."),
        runBox,
        r.results.length ? table([{ label: "Ativo", value: (v) => v.symbol }, { label: "TF", value: (v) => v.timeframe }, { label: "Validação", value: (v) => (v.approved ? "✓ aprovada" : "✕ reprovada") },
          { label: "PF", num: true, value: (v) => num(v.profit_factor) }, { label: "Operações", num: true, value: (v) => fmt.int(v.trades) }, { label: "DD", num: true, value: (v) => pct(v.max_drawdown) }], r.results) : null,
        h("div", { class: "toolbar section" }, h("a", { class: "btn", href: "#/laboratorio" }, "Validar estratégias… (Laboratório › Validar e comparar)"),
          h("a", { class: "btn", href: `#/dossie?${new URLSearchParams({ robot: r.key })}` }, "Dossiê do robô")),
        safety(r),
        r.kind === "mql5" ? contractBox(r) : null,
        filesBox(r),
        r.runs.length ? h("details", {}, h("summary", {}, r.run_count > r.runs.length ?
          `Backtests gravados (${r.runs.length} mais recentes de ${r.run_count})` : `Backtests gravados (${r.runs.length})`), table([
          { label: "Quando", value: (x) => x.created_at.slice(0, 16) }, { label: "Ativo · TF", value: (x) => `${x.symbol} · ${x.timeframe}` },
          { label: "Operações", num: true, value: (x) => fmt.int(x.metrics.trades) }, { label: "PF", num: true, value: (x) => num(x.metrics.profit_factor) },
          { label: "Resultado", num: true, value: (x) => pct(x.metrics.return_pct) }, { label: "", value: (x) => h("button", { class: "link", onclick: () => runView(x, runBox) }, "Ver") }], r.runs)) : null,
        null));
      runView(r.runs[0] || null, runBox);
      if (fromCatalog) reveal(heading,"start");
      else source.focus({preventScroll:true});
    } catch (error) {
      if (mine===openRequest) {
        const message=h("section",{class:"card",tabindex:"-1"},errorBox(error),h("button",{onclick:returnCatalog},"Voltar ao catálogo"));
        clear(detail,message);reveal(message,"start");
      }
    }
  }

  // Bateria de segurança (mt5x robots battery, sem --deep): itens estáticos e estatísticos sobre o backtest gravado.
  function safety(r) {
    const out = h("div");
    const symbols = [...new Set(r.runs.map((x) => x.symbol))];
    const symbol = h("select", { "aria-label": "Backtest avaliado" }, h("option", { value: "" }, "o mais recente"), symbols.map((s) => h("option", { value: s }, s)));
    const preset = h("select", { "aria-label": "Preset da bateria" }, h("option", { value: "" }, "sem preset"), r.presets.map((p) => h("option", { value: p, selected: p === r.preset }, p)));
    const forget = () => clear(out);
    symbol.addEventListener("change", forget);
    preset.addEventListener("change", forget);
    const go = h("button", { class: "primary", onclick: async () => {
      const query = { symbol: symbol.value || null, preset: preset.value || null };
      go.disabled = symbol.disabled = preset.disabled = true;
      clear(out, h("p", { class: "hint muted" }, "Rodando a bateria…"));
      try {
        const { battery } = await api(`/api/robots/${encodeURIComponent(r.key)}/battery`, { method: "POST", body: query });
        if (!out.isConnected) return;
        if (battery.robot_key !== r.key || (battery.preset || null) !== query.preset ||
            (query.symbol && battery.symbol?.toLowerCase() !== query.symbol.toLowerCase()) ||
            symbol.value !== (query.symbol ?? "") || preset.value !== (query.preset ?? "")) {
          clear(out, h("p", { class: "bad", role: "alert" }, "O relatório diverge da seleção. Reabra o robô e confira o histórico."));
          return;
        }
        report(battery, out);
      } catch (error) { clear(out, errorBox(error)); }
      finally { go.disabled = symbol.disabled = preset.disabled = false; }
    } }, "Rodar bateria");
    const history = r.checks.length ? h("details", {}, h("summary", {}, `Baterias gravadas (${r.checks.length})`), table([
      { label: "Quando", value: (c) => String(c.created_at).slice(0, 16) }, { label: "Backtest", value: (c) => `${c.symbol || "—"} ${c.timeframe || ""}` },
      { label: "Preset", value: (c) => c.preset || "—" }, { label: "Estática", value: (c) => c.static_status || "—" }, { label: "Estatística", value: (c) => c.statistical_status || "—" },
      { label: "Resultado", value: (c) => (c.approved ? "✓ aprovada" : "✕ reprovada"), cls: (c) => (c.approved ? "good" : "bad") }], r.checks)) : null;
    return h("div", { class: "section" }, h("h3", {}, "Bateria de segurança"),
      h("p", { class: "hint muted" }, "O mesmo de mt5x robots battery sem --deep: itens estáticos (código, risco, stop) e estatísticos sobre o backtest gravado, guardados no histórico do robô. A bateria completa repete o Strategy Tester e segue no MT5 Extração. Aprovação não é garantia de resultado."),
      h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Backtest", symbol), h("label", { class: "chip" }, "Preset", preset), go), out, history);
  }

  function report(b, out) {
    const group = (name, status) => [h("h4", {}, `${name[0].toUpperCase()}${name.slice(1)}: ${status}`),
      table([{ label: "", value: (i) => i.icon }, { label: "Item", value: (i) => i.name }, { label: "Detalhe", wrap: true, value: (i) => i.detail || "—" },
        { label: "O que fazer", value: (i) => i.fix || "—" }], b.items.filter((i) => i.group === name))];
    clear(out, h("div", { class: `notice ${b.approved ? "" : "bad"}`, role: "status" },
        h("strong", {}, b.approved ? "Bateria aprovada. Confira os avisos." : "Bateria reprovada. Confira os itens com falha."),
        " Esta avaliação não autoriza operação em DEMO ou REAL."),
      h("p", { class: "hint" }, `Bateria ${b.check_id || "sem identificador"} · backtest ${b.run_id || "ausente"} · código ${b.fingerprint || "sem identificação"}`),
      h("p", { class: "hint" }, `Sobre o backtest de ${b.symbol || "—"} ${b.timeframe || ""}${b.preset ? ` · preset ${b.preset}` : ""} · ${String(b.created_at).slice(0, 19)}`),
      group("estática", b.static_status), group("estatística", b.statistical_status));
  }

  // Contrato do SDK (mt5x robots validate), só para robôs MQL5.
  function contractBox(r) {
    const out = h("div");
    return h("div", { class: "section" }, h("h3", {}, "Contrato do SDK"), h("div", { class: "toolbar" }, h("button", { onclick: async () => {
      try { const c = await api(`/api/robots/${encodeURIComponent(r.key)}/contract`);
        clear(out, c.valid ? h("p", { class: "good" }, `Contrato ${c.contract} válido.`) : [h("p", { class: "bad" }, `${c.problems.length} problema(s) no contrato ${c.contract} (docs/sdk/contrato.md):`),
          h("ul", {}, c.problems.map((p) => h("li", {}, Object.values(p).filter(Boolean).join(" · "))))]);
      } catch (error) { clear(out, errorBox(error)); } } }, "Validar contrato"), h("span", { class: "hint" }, "O mesmo de mt5x robots validate.")), out);
  }

  // Arquivos que o catálogo conhece do robô (o "Abrir a pasta do robô" do Tk, aqui como lista).
  function filesBox(r) {
    const out = h("div");
    const box = h("details", { class: "section" }, h("summary", {}, "Arquivos do robô"), out);
    box.addEventListener("toggle", async () => {
      if (!box.open || out.childElementCount) return;
      try { const f = await api(`/api/robots/${encodeURIComponent(r.key)}/files`);
        clear(out, f.folder ? h("p", { class: "hint muted mono" }, f.folder) : null, table([{ label: "Arquivo", value: (x) => x.name }, { label: "Tipo", value: (x) => x.kind },
          { label: "Tamanho", num: true, value: (x) => (x.size === null ? "ausente" : fmt.int(x.size)), cls: (x) => (x.exists ? "" : "bad") },
          { label: "Modificado", value: (x) => fmt.dateTime(x.modified) }, { label: "Caminho", wrap: true, value: (x) => x.path }], f.files, { empty: "Robô Python: o código está no registro de estratégias do MT5 Extração." }));
      } catch (error) { clear(out, errorBox(error)); }
    });
    return box;
  }

  function backtestForm(r, box) {
    const sourceTf = r.backtest_source_timeframe;
    const symbols = [...new Set(inventory.filter((x) => sourceTf ? x.timeframe_name === sourceTf : x.timeframe_name)
      .map((x) => x.symbol))].sort();
    const symbol = h("select", { "aria-label": "Ativo do backtest" }, symbols.map((s) => h("option", { value: s }, s)));
    const tf = h("select", { "aria-label": "Timeframe do backtest" });
    const period = h("select", { "aria-label": "Período do backtest" }, r.periods.map((p) => h("option", { value: p, selected: p === "Tudo" }, p === "Tudo" ? "Base completa" : p)),
      h("option", { value: "custom" }, "Personalizado"));
    const from = h("input", { type: "date", "aria-label": "Data inicial do robô" });
    const to = h("input", { type: "date", "aria-label": "Data final do robô" });
    for (const input of [from, to]) {
      for (const name of ["change", "input"]) input.addEventListener(name, () => { period.value = "custom"; });
    }
    const comparison=h("p",{class:"hint",role:"status"});
    const describe=()=>{
      const available=inventory.filter(x=>x.symbol===symbol.value&&x.timeframe_name).map(x=>x.timeframe_name);
      const chosen=tf.value;
      const source = inventory.find(x => x.symbol === symbol.value && x.timeframe_name === (sourceTf || chosen));
      if (period.value !== "custom") {
        const days = { "1 mês": 30, "3 meses": 90, "6 meses": 180, "1 ano": 365 }[period.value];
        const finish = source?.end?.slice(0, 10) || "";
        from.value = days && finish ? new Date(Date.parse(finish) - days * 86400000).toISOString().slice(0, 10) :
          source?.start?.slice(0, 10) || "";
        to.value = finish;
      }
      comparison.textContent=`Referência do método: ${r.timeframes.join(", ")||"não informada"} · disponível na base para ${symbol.value||"—"}: ${available.join(", ")||"nenhuma"} · escolhido ${chosen||"—"}`+
        (sourceTf?` (fonte efetiva ${sourceTf}).`:r.timeframes.includes(chosen)?" · corresponde a uma referência.":" · seleção fora das referências: teste exploratório, não valida adequação.");
    };
    const fill = () => {
      const available = inventory.filter((x) => x.symbol === symbol.value && x.timeframe_name).map((x) => x.timeframe_name);
      const choices = sourceTf ? (available.includes(sourceTf) ? r.timeframes : []) : available;
      clear(tf, choices.map((t) => h("option", { value: t }, t)));
      if (sourceTf && choices.includes("M15")) tf.value = "M15";
    };
    period.addEventListener("change", describe);
    symbol.addEventListener("change",()=>{fill();describe();});tf.addEventListener("change",describe);fill();describe();
    const go = h("button", { class: "primary", disabled: !symbols.length, onclick: async () => {
      const mine = openRequest;
      go.disabled = true; equityView?.dispose(); equityView = null;
      clear(box, h("p", { class: "hint muted" }, `Rodando ${r.name} em ${symbol.value} (${tf.value})…`));
      try { const res = await runIndividual(`/api/robots/${encodeURIComponent(r.key)}/backtest`, { symbol: symbol.value, timeframe: tf.value, ...(period.value === "custom" ? { date_from: from.value, date_to: to.value } : { period: period.value }) }); if (mine === openRequest) { runView(res.run, box); load(false); } }
      catch (error) { clear(box, h("p", { class: "notice bad" }, `Não foi possível rodar: ${error.message}. O resultado exibido não foi atualizado.`)); }
      finally { go.disabled = false; }
    } }, "Rodar backtest");
    return h("div", {}, h("p", { class: "hint muted" }, sourceTf ? `Simulação com lote fixo. Usa a série ${sourceTf} da base para montar os dois tempos selecionados.`
        : "Backtest com as barras da sua base, custos e lote pelo risco. Não garante resultado futuro."),
      h("div", { class: "toolbar" }, h("label", { class: "chip" }, "Ativo", symbol), h("label", { class: "chip" }, "TF", tf), h("label", { class: "chip" }, "Período", period),
        h("label", { class: "chip" }, "De", from), h("label", { class: "chip" }, "Até", to), go),comparison);
  }

  api("/api/data/inventory").then((inv) => { inventory = inv.items || []; }).catch(() => {}).finally(() => load(false));
  return () => { monitor.dispose(); offPlatform(); openRequest++; catalogGeneration++; equityView?.dispose(); liveView?.dispose(); };
}
