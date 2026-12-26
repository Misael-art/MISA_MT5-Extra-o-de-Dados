// Cadastro local, sem abertura de ponte. A identidade de conta vem apenas de telemetria.
import { api, clear, confirmDialog, h, table } from "../core.js";

export function instanceRegistry(container) {
  const text = value => h("span", { style: "display:block;white-space:normal;overflow-wrap:anywhere;max-width:15rem" }, value);
  const short = value => h("span", {}, value);
  const rows = h("div"), found = h("div"), editor = h("div"), status = h("p", { role: "status" });
  // O cadastro pode chegar depois da troca de conta. Só o canal atual identifica a principal.
  const primary = { state: short("—"), account: text("—"), type: short("—"), mode: short("—") };
  const stateLabel = state => ({ cadastrada: "Cadastrada", conectado: "Conectado",
    backend_ausente: "Indisponível", terminal_desconectado: "Desconectado" })[state] || state || "Sem leitura";
  function showPrincipal(terminal) {
    const account = terminal?.state === "conectado" ? terminal.account : null;
    const login = account?.login_text ?? account?.login;
    clear(primary.state, stateLabel(terminal?.state));
    clear(primary.account, login && account.server ? login + " · " + account.server : "—");
    clear(primary.type, account?.trade_mode || "—");
    clear(primary.mode, account?.margin_mode || "—");
  }
  let revision = 0;
  const scan = h("button", { onclick: discover }, "Procurar instalações");
  const add = h("button", { onclick: () => edit({}) }, "Cadastrar instância");
  const reload = h("button", { onclick: () => refresh(true) }, "Reler instâncias");
  const toolbar = h("div", { class: "toolbar" }, scan, add, reload);
  clear(container,
    h("p", {}, h("strong", {}, "A principal alimenta as telas ao vivo. "),
      "Usar instalação preenche o formulário. Salvar ou editar altera só o cadastro local. Verificar faz uma leitura pontual sem trocar a origem."),
    toolbar, status, rows, found, editor);

  function verify(row) {
    const fields = row.cells;
    function reset() {
      clear(fields.state, "Cadastrada");
      for (const cell of [fields.account, fields.type, fields.mode]) clear(cell, "—");
      clear(fields.bridge, row.bridge.port + " · sem leitura");
    }
    const result = h("div", { role: "status" });
    const button = h("button", { type: "button", onclick: async () => {
      if (button.disabled) return;
      const request = revision;
      button.disabled = true;
      reset();
      clear(result, "Verificando a ponte…");
      try {
        const data = await api(`/api/instances/${encodeURIComponent(row.id)}/probe?revision=${row.revision}`);
        if (request !== revision || !button.isConnected) return;
        if (!data.available) { clear(result, text(data.message)); return; }
        if (data.id !== row.id || data.revision !== row.revision) throw new Error("Identidade da leitura divergente.");
        clear(fields.state, "Consultada");
        clear(fields.account, `${data.login} · ${data.server}`);
        clear(fields.type, data.trade_mode);
        clear(fields.mode, data.margin_mode);
        clear(fields.bridge, row.bridge.port + " · verificada");
        clear(result, text(`Leitura pontual em ${data.checked_at} UTC · ${data.currency} · ${data.company || "corretora indisponível"} · build ${data.build ?? "indisponível"}`));
      } catch (e) { clear(result, text(e.message)); }
      finally { button.disabled = false; }
    } }, "Verificar conexão");
    return h("div", {}, button, result);
  }

  async function refresh(retry = false) {
    const mine = ++revision;
    scan.disabled = add.disabled = true;
    clear(found);
    clear(editor);
    clear(rows, "Conferindo instâncias…");
    try {
      const data = await api(retry ? "/api/instances?retry=true" : "/api/instances");
      if (revision !== mine) return;
      const unavailable = data.registry_available === false;
      add.disabled = scan.disabled = unavailable;
      for (const row of data.instances) {
        if (row.id === "principal" && !row.revision) row.cells = primary;
        else if (row.wine_prefix && row.revision) row.cells = {
          state: short("Cadastrada"), account: text("—"), type: short("—"), mode: short("—"),
          bridge: text(row.bridge.port + " · inativa")
        };
      }
      clear(rows, table([
        { label: "Instância", value: r => h("span", { style: "white-space:normal;overflow-wrap:anywhere" }, /^#[0-9a-f]{6}$/i.test(r.color)
          ? h("span", { style: `color:${r.color}`, "aria-hidden": "true" }, "● ") : null, r.name) },
        { label: "Estado", value: r => r.cells?.state || short(stateLabel(r.state)) },
        { label: "Conta", value: r => r.cells?.account || (r.login_text ? text(`${r.login_text} · ${r.server}`) : "—") },
        { label: "Tipo", value: r => r.cells?.type || r.trade_mode || "—" }, { label: "Modo", value: r => r.cells?.mode || r.margin_mode || "—" },
        { label: "Ponte", value: r => r.cells?.bridge || (r.bridge.enabled ? String(r.bridge.port) : "não usada") },
        { label: "Terminal", value: r => r.terminal_path ? h("details", {},
          h("summary", {}, "Ver pasta"), text(r.terminal_path), r.wine_prefix ? text(r.wine_prefix) : null) : "—" },
        { label: "Cadastro", value: r => r.revision
          ? h("div", {}, h("button", { onclick: () => edit(r) }, text("Editar " + r.name)),
            r.wine_prefix ? verify(r) : text("Verificação nativa pendente")) : text("Configuração da sessão") }], data.instances),
        unavailable ? h("p", { role: "alert", class: "notice bad" },
          "Cadastro indisponível. Só a instância principal está visível. Confira a base e use Reler instâncias.")
          : h("details", {}, h("summary", {}, "Como a conexão é verificada"), h("p", { class: "hint" }, data.instances[0]?.registry)));
    } catch (e) { if (revision === mine) clear(rows, h("p", { class: "notice", role: "alert" },
      "Falha ao abrir o cadastro local. A origem da sessão foi preservada. Confira a base e use Reler instâncias. ", e.message)); }
  }

  async function discover() {
    const mine = revision;
    scan.disabled = true;
    clear(found, "Procurando terminais locais…");
    try {
      const data = await api("/api/instances/discovery");
      if (revision !== mine) return;
      clear(found, h("h3", {}, "Instalações encontradas"),
        h("p", { class: "hint" }, "A busca não inicia terminais. Corretora e versão dependem de verificação na conexão."),
        table([{ label: "Terminal", value: r => text(r.terminal_path) },
          { label: "Prefixo", value: r => text(r.wine_prefix || "Windows") },
          { label: "Cadastro", value: r => h("button", { onclick: () => edit(r) }, "Usar instalação") }],
        data.items, { empty: "Nenhum terminal encontrado nos locais padrão." }));
    } catch (e) { if (revision === mine) clear(found, e.message); }
    finally { if (revision === mine) scan.disabled = false; }
  }

  function edit(row) {
    const name = h("input", { type: "text", maxlength: 80, required: true, value: row.name ?? "", "aria-label": "Nome da instância" });
    const color = h("input", { type: "color", value: row.color ?? "#1976d2" });
    const path = h("input", { type: "text", value: row.terminal_path ?? "", readonly: !!row.id, required: true });
    const prefix = h("input", { type: "text", value: row.wine_prefix ?? "", readonly: !!row.id });
    const port = h("input", { type: "number", min: 1, max: 65535, step: 1, value: row.bridge?.port ?? "", "aria-label": "Porta da ponte" });
    const error = h("p", { role: "alert", class: "warn" });
    const save = h("button", { type: "submit", class: "primary" }, "Salvar instância");
    const back = h("button", { type: "button", onclick: () => clear(editor) }, "Voltar");
    const form = h("form", { onsubmit: async e => {
      e.preventDefault();
      if (save.disabled) return;
      const data = { name: name.value, color: color.value, terminal_path: path.value,
        wine_prefix: prefix.value || null, port: port.value ? port.valueAsNumber : null, confirm: true };
      if (row.id) Object.assign(data, { id: row.id, revision: row.revision });
      save.disabled = true;
      try {
        if (!await confirmDialog(`Salvar ${data.name} · ${data.color} · ${data.terminal_path} · ${data.wine_prefix || "Windows"} · porta ${data.port ?? "sem ponte"}? Apenas cadastro local, sem conexão ou negociação.`) || !form.isConnected) return;
        toolbar.inert = form.inert = true;
        const result = await api("/api/instances/registry", { method: "POST", body: data });
        clear(status, `${result.name} · revisão ${result.revision} salva. Conexão inativa.`);
        clear(found);
        await refresh();
        reload.focus();
      } catch (e) { clear(error, e.message, " Confira os dados e releia as instâncias se necessário."); }
      finally { toolbar.inert = form.inert = save.disabled = false; }
    } }, h("h3", {}, row.id ? "Editar cadastro" : "Nova instância"),
    h("p", { class: "hint" }, "No Windows, deixe prefixo e porta vazios. No Linux, use prefixo e porta exclusivos para cada terminal."),
    h("div", { class: "toolbar" }, h("label", {}, "Nome ", name), h("label", {}, "Cor ", color),
      h("label", {}, "Pasta do terminal ", path), h("label", {}, "Prefixo Wine ", prefix),
      h("label", {}, "Porta ", port), save, back), error);
    clear(editor, form);
    name.focus();
  }
  return { refresh, showPrincipal };
}
