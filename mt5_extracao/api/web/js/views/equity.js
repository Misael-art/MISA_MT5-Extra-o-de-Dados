// Patrimônio observado pelo adaptador oficial. O gráfico não interpola lacunas.
import { api, clear, confirmDialog, cssVar, fmt, h, table } from "../core.js";
import { chartOptions, resultChartFrame, themeChart } from "../chart_frame.js";
import * as ws from "../ws.js";

const stamp = ms => new Date(ms).toISOString().replace("T", " ").slice(0, 23);
const identity = s => s ? JSON.stringify([s.login, s.server, s.currency, s.instance]) : "";
const description = s => `Instância ${s.instance} · conta ${s.login} · ${s.server} · ${s.currency}`;

function equityPlot(root, items) {
  const L = window.LightweightCharts;
  if (!L || items.length < 2) return null;
  const groups = [];
  for (const row of items.slice(-120)) {
    if (!groups.length || row.gap_before) groups.push([]);
    groups.at(-1).push({ time: row.slot, value: row.equity });
  }
  const box = h("div", { class: "chart-box small", role: "region", "aria-label": "Patrimônio observado em UTC" });
  const frame = resultChartFrame(box, [h("span", { class: "hint" },
    `Até 120 amostras recentes · ${groups.length} trecho(s) · cada ponto representa um segundo observado em UTC. Intervalos sem dados não têm linha.`)]);
  root.append(frame.element);
  const chart = L.createChart(box, { autoSize: true, ...chartOptions(),
    timeScale: { ...chartOptions().timeScale, timeVisible: true, secondsVisible: true } });
  const series = groups.map(points => {
    const line = chart.addSeries(L.LineSeries, { color: cssVar("series0"), lineVisible: points.length > 1, pointMarkersVisible: true,
      lastValueVisible: false, priceLineVisible: false });
    line.setData(points);
    return line;
  });
  chart.timeScale().fitContent();
  const cleanup = themeChart(chart, () => series.forEach(line => line.applyOptions({ color: cssVar("series0") })));
  return () => { frame.dispose(); cleanup(); };
}

const phase = { starting: "Iniciando", running: "Coletando", waiting: "Aguardando", offline: "Sem conexão com o terminal",
    retry: "Recuperando", failed: "Interrompido", stopping: "Parada solicitada", off: "Desligado" };

export function collectorLabel(c) {
  if (!c) return "Coletor sem confirmação";
  const sample = c.age_ms == null ? "" : c.age_ms < 0 ? " · confira o relógio" : ` · amostra há ${fmt.num(c.age_ms / 1000, 1)} s`;
  const ram = c.rss_mib == null ? "" : ` · ${fmt.num(c.rss_mib, 1)} MiB`;
  const cpu = c.cpu_pct == null ? "" : ` · CPU ${fmt.num(c.cpu_pct, 2)}%`;
  return `Coletor · ${phase[c.phase] || "Desconhecido"}` + (c.active ? sample + ram + cpu : "");
}

export function equityTab(root, { store }) {
  function accountKey() {
    const a = store.terminal?.account;
    return a ? identity({ login: a.login_text, server: a.server, currency: a.currency, instance: "principal" }) : "";
  }
  let previous = accountKey();
  let disposed = false, revision = 0, current = null, online = null;
  let writing = false, disposePlot = null;
  const body = h("div");
  const status = h("p", { role: "status", class: "hint" });
  const refresh = h("button", { onclick: () => load() }, "Reler patrimônio");
  const save = h("button", { class: "primary", disabled: true, onclick: async () => {
    const scope = current?.scope, original = revision;
    if (!scope || !online || writing || save.disabled) return;
    const ok = await confirmDialog(`${description(scope)}. Gravar uma amostra de patrimônio na base local? Apenas leitura do terminal.`);
    if (!ok || disposed) return;
    if (revision !== original || !online || writing || save.disabled) {
      clear(status, "A leitura mudou. Confira a conta antes de confirmar novamente.");
      return;
    }
    await load(scope);
  } }, "Gravar amostra");
  let collector = null, busy = false;
  const seconds = h("input", { type: "number", min: 1, max: 60, step: 1, value: 1, "aria-label": "Intervalo em segundos" });
  const control = h("button", { disabled: true, onclick: changeCollector }, "Iniciar coleta");
  const progress = h("p", { class: "hint" });
  const notice = h("p", { role: "status", class: "warn" });
  function controls() {
    const active = !!collector?.active;
    save.disabled = !online || writing || busy || !current || active || identity(current.scope) !== accountKey();
    seconds.disabled = active || busy;
    control.disabled = busy || !online || !collector || (active ? collector.phase === "stopping" : save.disabled);
    control.textContent = active ? "Parar coleta" : "Iniciar coleta";
    if (!collector || !online) {
      clear(progress, "Coletor sem confirmação. Confira a conexão antes de agir.");
      return;
    }
    const c = collector;
    if (active) seconds.value = c.interval;
    const measured = c.effective_ms == null ? "Intervalo efetivo pendente" : `Intervalo efetivo (mediana) ${c.effective_ms} ms`;
    clear(progress, collectorLabel(c),
      c.scope ? ` · ${description(c.scope)} · a cada ${c.interval} s · ${measured} · ${c.count} gravações · ${c.restarts} reinícios` : "",
      c.last_ms ? ` · Última gravação ${stamp(c.last_ms)} UTC` : "", c.error ? " · " + c.error : "");
  }

  async function changeCollector() {
    if (control.disabled) return;
    const active = collector.active, generation = collector.generation;
    const scope = active ? collector.scope : current.scope;
    const interval = seconds.valueAsNumber;
    clear(notice);
    if (!active && (!Number.isInteger(interval) || interval < 1 || interval > 60)) {
      clear(notice, "Escolha um intervalo inteiro de 1 a 60 segundos.");
      return;
    }
    const action = active ? "Parar a coleta desta conta?" :
      `Gravar patrimônio a cada ${interval} s? A coleta continua com a janela fechada enquanto a API estiver ativa. Para encerrar, use Parar coleta. Apenas leitura do terminal.`;
    if (!await confirmDialog(`${description(scope)}. ${action}`) || disposed) return;
    if (control.disabled || active !== collector.active || generation !== collector.generation ||
        (!active && identity(scope) !== accountKey())) {
      clear(notice, "A conta ou a coleta mudou. Confira o estado antes de confirmar novamente.");
      return;
    }
    busy = true;
    controls();
    try {
      const next = await api("/api/equity/collector" + (active ? "/stop" : ""),
        { method: "POST", body: active ? { generation } : { scope, interval } });
      if (!disposed && online && collector?.generation === generation) collector = next;
    } catch (error) {
      if (disposed) return;
      clear(notice, error.message + " Confira o estado da coleta.");
      collector = null;
      try { collector = await api("/api/equity/collector"); } catch { /* a assinatura reconfirma o estado */ }
    } finally {
      busy = false;
      if (!disposed) { controls(); load(); }
    }
  }

  clear(root, h("div", { class: "toolbar" }, save, refresh,
      h("label", {}, "Intervalo (s) ", seconds), control), status, progress, notice,
    h("p", { class: "hint" }, "Uma amostra por conta, servidor e segundo de recepção. Hora do servidor indisponível em account_info. A leitura da aba não grava dados."),
    body);

  function reset() {
    current = null;
    controls();
    disposePlot?.();
    disposePlot = null;
    clear(body);
  }

  function display(data) {
    reset();
    if (!data.available) { clear(status, data.reason || "Conta indisponível."); return; }
    if (identity(data.scope) !== accountKey()) {
      clear(status, "Aguardando a confirmação da conta na barra superior.");
      return;
    }
    current = data;
    controls();
    clear(status, description(data.scope), data.inserted == null ? "" :
      data.inserted ? " · Amostra gravada." : " · Amostra já registrada.");
    if (!data.latest) { clear(body, h("p", {}, "Nenhuma amostra de patrimônio nesta conta.")); return; }
    const { latest, items } = data;
    const chart = h("div");
    const amount = (label, key) => ({ label, num: true, value: p => fmt.num(p[key]) });
    clear(body, h("h3", {}, "Patrimônio observado"),
      h("p", {}, `Último registro ${stamp(latest.received_ms)} UTC · patrimônio ${fmt.num(latest.equity)} · saldo ${fmt.num(latest.balance)} · ${data.scope.currency}`),
      h("p", { class: data.missing_seconds ? "notice" : "hint" },
        `${items.length} amostra(s) · ${data.missing_seconds} segundo(s) sem amostra entre os registros exibidos.` +
        (data.more ? " Janela limitada aos 3.600 registros recentes." : "")),
      chart, h("p", { class: "hint" }, "Últimos 30 registros. O intervalo ausente considera os segundos sem leitura desde a amostra anterior."),
      table([{ label: "Recepção UTC", value: p => stamp(p.received_ms) },
        { label: "Instância", value: p => p.instance }, amount("Saldo", "balance"), amount("Patrimônio", "equity"),
        amount("Flutuante", "profit"), amount("Crédito", "credit"), amount("Margem", "margin"),
        amount("Margem livre", "margin_free"), { label: "Intervalo ausente", value: p => p.gap_before ? `${p.gap_before} s` : "—" }],
      items.slice(-30).reverse(), { maxHeight: "320px" }));
    disposePlot = equityPlot(chart, items);
  }

  async function load(scope = null) {
    if (disposed || writing || !online) return;
    const mine = ++revision;
    writing = !!scope;
    save.disabled = refresh.disabled = true;
    try {
      const data = await api(scope ? "/api/equity/samples" : "/api/equity", scope ? { method: "POST", body: scope } : {});
      if (mine === revision && !disposed) display(data);
    } catch (error) {
      if (mine === revision && !disposed) {
        reset();
        clear(status, error.message + " Releia a conta e confira o último registro.");
      }
    } finally {
      if (scope) writing = false;
      if (!disposed && mine === revision) {
        refresh.disabled = !online;
        controls();
      } else if (scope && !disposed && online) load();
    }
  }

  const offStore = store.on(() => {
    const next = accountKey();
    if (previous === next || disposed) return;
    previous = next;
    revision++;
    reset();
    clear(status, next ? "Conferindo a conta atual…" : "Sem identidade de conta confirmada.");
    if (next) load();
  });
  const offStatus = ws.onStatus(state => {
    if (online === state.connected) return;
    online = state.connected;
    collector = null;
    controls();
    if (online) load();
    else {
      revision++;
      reset();
      refresh.disabled = true;
      clear(status, "Canal desconectado. Aguardando nova leitura da conta.");
    }
  });
  const off = ws.subscribe("equity:principal", message => {
    if (disposed || !online) return;
    collector = message.data?.collector || null;
    controls();
    if (message.type !== "state" || !message.data.available) {
      revision++;
      reset();
      refresh.disabled = false;
      clear(status, message.data?.reason || "Patrimônio indisponível.");
      return;
    }
    const { scope, latest } = message.data;
    if (identity(scope) !== accountKey()) {
      revision++;
      reset();
      clear(status, "Aguardando a confirmação da conta na barra superior.");
    } else if (identity(scope) !== identity(current?.scope)) {
      revision++;
      reset();
      clear(status, "Conferindo a conta atual…");
      load();
    } else if (latest?.received_ms !== current?.latest?.received_ms) load();
  });
  return () => { disposed = true; offStore(); off(); offStatus(); disposePlot?.(); };
}
