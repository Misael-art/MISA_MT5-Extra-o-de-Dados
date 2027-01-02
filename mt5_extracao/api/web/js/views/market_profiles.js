import { api, clear, confirmDialog, h, toast } from "../core.js";

const path = "/api/chart/layouts";
const sizes = ["side", "depth", "tape"];
export function dimensions(layout) {
  const result = {};
  for (const name of sizes) {
    const px = parseInt(layout.style.getPropertyValue("--trade-" + name), 10);
    if (Number.isSafeInteger(px) && px > 0) result[name] = px;
  }
  return result;
}
export function applyDimensions(layout, values) {
  for (const name of sizes) {
    const key = "mt5p.desk." + name;
    if (values[name]) {
      layout.style.setProperty("--trade-" + name, values[name] + "px");
      localStorage.setItem(key, values[name]);
    } else {
      layout.style.removeProperty("--trade-" + name);
      localStorage.removeItem(key);
    }
  }
}

// Cada gravação usa a revisão lida ao abrir. O nome não é uma chave:
// editar, esvaziar e renomear nunca substituem outro espaço da lista.
export function savedDesks(snapshot, apply) {
  const button = h("button", { type: "button", title: "Salvar ou abrir uma mesa",
    disabled: true, "aria-haspopup": "dialog" }, "Minhas mesas");
  const slot = h("select", { "aria-label": "Espaço da mesa" });
  const name = h("input", { type: "text", maxlength: 40, required: true, placeholder: "Ex. B3 ou Forex",
    autocomplete: "off", "aria-label": "Nome da mesa" });
  const info = h("p", { class: "trade-layout-info" });
  const message = h("p", { role: "status" });
  const save = h("button", { type: "button" }, "Salvar mesa atual");
  const load = h("button", { type: "button", class: "primary" }, "Abrir mesa");
  const remove = h("button", { type: "button" }, "Excluir mesa");
  const controls = h("fieldset", { disabled: true },
    h("label", {}, "Espaço", slot), info, h("label", {}, "Nome para salvar", name),
    h("div", { class: "toolbar" }, load, save, remove));
  const dialog = h("dialog", { class: "trade-profiles", "aria-label": "Minhas mesas" },
    h("div", { class: "toolbar" }, h("strong", {}, "Minhas mesas"),
      h("button", { type: "button", onclick: () => dialog.close() }, "Fechar")),
    controls, message,
    h("p", { class: "hint" }, "A base guarda a série, os estudos, a lista de ativos e os painéis. " +
      "Abrir troca a série e fecha a boleta SIM. Salve os desenhos antes de trocar. " +
      "Ordens, alertas, permissões e dados de conta ficam fora da configuração."));
  let items, controller;
  const current = () => items.find(item => item.slot === Number(slot.value));
  function show() {
    const { settings: s, version } = current();
    const data = snapshot();
    const tool = { depth: s?.combined ? "Escada e fita" : "Escada", tape: "Fita",
      volume: "Volume por preço", watch: "Cotações", times: "Tempos" };
    name.value = s?.name || (data ? data.symbol + " " + data.timeframe : "").slice(0, 40);
    info.textContent = s ? [s.symbol, s.timeframe, s.source === "terminal" ? "Terminal" : "Base",
      s.count + " velas", s.indicators.length + " estudos", tool[s.tool], "revisão " + version].filter(Boolean).join(" · ")
      : "Espaço livre para a configuração deste gráfico.";
    load.disabled = remove.disabled = !s;
    save.disabled = !data;
    message.textContent = data ? "Mesa atual · " + data.symbol + " · " + data.timeframe :
      "Carregue uma série antes de salvar a mesa atual.";
  }
  function fill(selected) {
    clear(slot, items.map(i => h("option", { value: i.slot }, i.slot + " · " + (i.settings?.name || "Livre"))));
    if (selected) slot.value = String(selected);
    if (!slot.value) slot.selectedIndex = 0;
    show();
  }
  slot.onchange = show;
  async function execute(action) {
    const signal = controller.signal;
    controls.disabled = true;
    try {
      await action(signal);
    } catch (error) {
      if (!signal.aborted) message.textContent = error.message;
    } finally {
      if (!signal.aborted && items) controls.disabled = false;
    }
  }
  async function write(erase) {
    const item = current();
    if (!erase && (!name.reportValidity() || !name.value.trim())) return;
    await execute(async signal => {
      const action = erase ? "Excluir" : "Substituir";
      if (item.settings && !await confirmDialog(action + " a mesa “" + item.settings.name + "”?",
        ["Espaço " + item.slot + " · revisão " + item.version, "Os desenhos e o diário SIM serão mantidos."], { signal })) return;
      const data = snapshot();
      if (!erase && !data) throw new Error("Reabra a lista depois de carregar o gráfico.");
      const settings = erase ? null : { ...data, name: name.value.trim() };
      const saved = await api(path, { method: "POST", signal, body: { ...item, settings } });
      if (signal.aborted) return;
      items[items.indexOf(item)] = saved;
      fill(saved.slot);
      message.textContent = (erase ? "Espaço liberado" : "Mesa salva") + " · revisão " + saved.version;
    });
  }
  save.onclick = () => write(false);
  remove.onclick = () => write(true);
  load.onclick = () => execute(async () => {
    const target = current().settings;
    apply(target);
    dialog.close();
    toast("Abrindo “" + target.name + "” em consulta.");
  });
  button.onclick = () => {
    controller = new AbortController();
    button.parentElement.after(dialog);
    items = null;
    clear(slot);
    info.textContent = name.value = "";
    message.textContent = "Consultando a base…";
    dialog.showModal();
    execute(async signal => {
      const data = await api(path, { signal });
      if (signal.aborted) return;
      items = data;
      fill(items.find(i => i.settings)?.slot);
    });
  };
  function close() {
    controller?.abort();
    dialog.remove();
  }
  dialog.onclose = () => { if (!dialog.open) close(); };
  return { button, close };
}
