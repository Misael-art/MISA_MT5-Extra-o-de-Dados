// Arquivo local, lido pela API autenticada. Não usar as rotas do Tester ou do diário SIM.
import { api, clear, fmt, h, table } from "../core.js";
import { differences } from "../portfolio_difference.js";

function stamp(ms) {
  const d = new Date(ms).toISOString();
  return d.slice(8, 10) + "/" + d.slice(5, 7) + "/" + d.slice(0, 4) + "  " + d.slice(11, 19);
}

export function ultraReplay(archivedId = "") {
  const file = h("input", { type: "file", accept: ".json", "aria-label": "Recibo Ultra" });
  const message = h("p", { role: "status", class: "hint" }, "Abra o receipt.json de uma carteira de campeões conciliada. O Plus confere os dados localmente.");
  const body = h("div");
  const panel = h("details", { class: "card ultra-history" },
    h("summary", {}, "Ultra · Reproduzir carteira do Tester"),
    h("div", { class: "toolbar" }, archivedId ? null : file, message), body);
  let timer, generation = 0;
  const pause = () => { clearInterval(timer); timer = null; };
  panel.ontoggle = () => { if (!panel.open) pause(); };
  file.onchange = async () => {
    pause();
    const id = ++generation;
    clear(body);
    const source = file.files[0];
    if (!source) { clear(message, "Escolha um recibo."); return; }
    try {
      if (source.size > 4 * 1024 * 1024) throw new Error("O recibo excede 4 MiB.");
      clear(message, "Conferindo o preset e os negócios…");
      // Preservar o JSON original inclusive a distinção de inteiros e decimais no hash.
      const response = await fetch("/api/simulation/ultra-replay", { method: "POST", credentials: "same-origin",
        cache: "no-store", headers: { "Content-Type": "application/json" }, body: source });
      const data = await response.json();
      if (id !== generation || !panel.isConnected) return;
      if (!response.ok) throw new Error(data.error || "Falha na leitura do recibo.");
      draw(data);
    } catch (error) { if (id === generation) clear(message, error.message); }
  };

  function draw(data) {
    clear(message, "Preset reconstituído · SHA-256 " + data.sha.slice(0, 12) + " · " + data.symbol);
    const frames = data.frames, last = frames.length - 1;
    const metrics = h("div", { class: "ultra-metrics" }), lanes = h("div", { class: "ultra-lanes" });
    const graph = h("canvas", { width: 1500, height: 210, "aria-label": "Resultado acumulado por negócio, com custos" });
    const cursor = h("input", { type: "range", min: 0, max: last, value: 0, "aria-label": "Negócio do recibo" });
    const label = h("div", { class: "ultra-stamp" });
    const save = h("button", { onclick() {
      const a = h("a", { href: URL.createObjectURL(new Blob([data.preset], { type: "application/json" })),
        download: "Ultra-" + data.sha.slice(0, 12) + ".json" });
      a.click(); setTimeout(() => URL.revokeObjectURL(a.href), 1000);
    } }, "Salvar preset reconstituído");
    if (!data.attribution.every(x => x.inputs_checked)) {
      save.disabled = true;
      save.textContent = "Exportação indisponível · parâmetros sem prova";
    }
    const play = h("button", { class: "primary", onclick() {
      if (timer) { stop(); return; }
      if (+cursor.value === last) show(0);
      play.textContent = "Pausar";
      timer = setInterval(() => {
        if (!panel.isConnected || !panel.open) { stop(); return; }
        show(Math.min(last, +cursor.value + 1));
        if (+cursor.value === last) stop();
      }, 65);
    } }, "Reproduzir");
    function stop() { pause(); play.textContent = "Reproduzir"; }
    panel.ontoggle = () => { if (!panel.open) stop(); };
    const seek = i => { stop(); show(i); };
    cursor.oninput = () => seek(+cursor.value);
    const money = new Intl.NumberFormat("pt-BR", { style: "currency", currency: data.currency });
    const values = frames.map(f => f.net);
    const low = Math.min(...values), high = Math.max(...values);
    const x = i => 8 + i / last * (graph.width - 16);
    const y = n => 14 + (high - n) / Math.max(1, high - low) * (graph.height - 28);
    function show(i) {
      const f = frames[i];
      cursor.value = i;
      const metric = (name, number) => h("div", {}, h("span", {}, name), h("strong", {}, number));
      clear(metrics, metric("Estratégias no passe", data.routes.length), metric("Posições abertas", f.open),
        metric("Pico do passe", data.peak), metric("Recusas no passe", data.blocked),
        metric("Líquido realizado", money.format(f.net / 100)));
      clear(lanes, data.routes.map((route, k) => h("div", { class: f.balances[k] ? "holding" : "" },
        h("strong", {}, route.replace(":", " · ").replaceAll("_", " ").toUpperCase()),
        h("span", {}, f.balances[k] ? "Em posição" : "Sem posição"),
        h("small", {}, f.entries[k] + " entradas · " + f.balances[k] + " passos em aberto"))));
      clear(label, stamp(f.time) + "  ·  " + i + " / " + last + (i ? "  ·  #" + f.ticket + "  ·  " +
        data.routes[f.route] + (f.entering ? "  ·  Entrada" : "  ·  Saída") : "  ·  Início do passe"));
      const ctx = graph.getContext("2d");
      const css = getComputedStyle(panel);
      const color = k => css.getPropertyValue("--" + k).trim();
      ctx.clearRect(0, 0, graph.width, graph.height);
      ctx.beginPath(); ctx.moveTo(0, y(0)); ctx.lineTo(graph.width, y(0));
      ctx.strokeStyle = color("border"); ctx.lineWidth = 2; ctx.stroke();
      ctx.beginPath(); ctx.moveTo(x(0), y(0));
      for (let j = 1; j <= i; j++) ctx.lineTo(x(j), y(values[j]));
      ctx.lineWidth = 3; ctx.strokeStyle = color("accent"); ctx.stroke();
      ctx.beginPath(); ctx.arc(x(i), y(f.net), 7, 0, 2 * Math.PI); ctx.fillStyle = color("accent"); ctx.fill();
    }
    clear(body,
      h("div", { class: "toolbar" }, h("strong", {}, stamp(data.start).slice(0, 10) + " a " + stamp(data.end - 1).slice(0, 10)),
        "Relógio do Tester · histórico experimental", h("span", { class: "spacer" }), save),
      differences(data, money), metrics, lanes, graph, label, cursor,
      h("details", {}, h("summary", {}, "Conferir módulos e resultado final por estratégia"),
        h("p", { class:"hint" }, "Queda máxima do saldo realizado · " + money.format(data.cash_dd/100) +
          " · Passos indicam volume da posição. O risco em aberto e o drawdown flutuante exigem a série patrimonial."),
        table([{label:"Rota",value:r=>r.key},{label:"Inputs",value:r=>r.inputs_checked?"Conferidos":"Sem prova completa"},
          {label:"Amostra",value:r=>r.undersampled?"Abaixo do mínimo":"Ver estudo",cls:r=>r.undersampled?"warn":""},
          {label:"Ciclos",value:r=>r.cycles},{label:"Ganhos",value:r=>r.wins},{label:"Pico em passos",value:r=>r.peak_steps},
          {label:"PF",value:r=>r.profit_factor_status==="no_losses"?"Sem perdas":fmt.num(r.profit_factor)},
          {label:"Líquido",value:r=>money.format(r.net/100),cls:r=>fmt.signClass(r.net)}], data.attribution)),

      h("div", { class: "toolbar" }, play,
        h("button", { onclick: () => seek(0) }, "Início"),
        h("button", { onclick: () => seek(data.peak_at) }, "Ver simultaneidade máxima"),
        h("button", { onclick: () => seek(last) }, "Conferir encerramento")),
      h("p", { class: "hint" }, "Reprodução por negócio. O saldo inclui custos do recibo. A conferência interna não atesta a origem do arquivo nem aprova a estratégia. Sem envio ao MT5."));
    show(0);
  }
  if (archivedId) {
    panel.open = true;
    clear(message, "Conferindo programa, recibo, diário, relatório, custos e livros na base…");
    api("/api/campaigns/archive/passes/" + encodeURIComponent(archivedId))
      .then(data => { if (panel.isConnected) draw(data); })
      .catch(error => clear(message, error.message));
  }
  return panel;
}
