// O manifesto descreve o campo. A decisão de aceitar um preset cabe ao adaptador.
import { h, clear } from "../core.js";

const units = {
  bar: "barras", second: "segundos", point: "pontos", fraction: "fração",
  lot: "lotes", multiplier: "multiplicador", percent: "%", account_money: "moeda da conta",
  broker_minute: "minuto do servidor", minute: "minutos", boolean: "sim ou não",
};

export function parameter(spec, initial, editable, prefix = "Parâmetro") {
  const { name, kind, minimum, maximum, exclusive_minimum: exclusive, unit } = spec;
  const attrs = { "aria-label": `${prefix} ${name}`, dataset: { param: name }, disabled: !editable, required: true };
  const input = kind === "bool"
    ? h("select", attrs, h("option", { value: "" }, "Escolha…"), h("option", { value: "true" }, "Sim"), h("option", { value: "false" }, "Não"))
    : h("input", { ...attrs, type: "number", min: minimum, max: maximum, step: kind === "int" ? "1" : "any", style: "width:9em" });
  const warning = h("span", { class: "bad", role: "status", style: "display:block" });
  const reset = () => {
    input.value = String(initial ?? "");
    input.setCustomValidity("");
    input.removeAttribute("aria-invalid");
    warning.textContent = "";
  };
  reset();
  const info = [units[unit] || unit || "unidade não informada"];
  if (kind !== "bool") {
    if (kind === "int") info.push("inteiro");
    if (minimum != null) info.push(`${exclusive ? ">" : "≥"} ${minimum}`);
    if (maximum != null) info.push(`≤ ${maximum}`);
  }
  const field = h("label", { class: "block" }, h("strong", {}, name), " ", input,
    h("span", { class: "hint", style: "display:block;overflow-wrap:anywhere" }, info.join(" · ")), warning);
  function validate() {
    const n = input.valueAsNumber;
    let problem = "";
    if (!input.value) problem = `Preencha o parâmetro ${name}.`;
    else if (kind !== "bool" && !Number.isFinite(n)) problem = `Número inválido em ${name}.`;
    else if (kind === "int" && !Number.isSafeInteger(n)) problem = `${name} exige um inteiro.`;
    else if (kind !== "bool" && minimum != null && (exclusive ? n <= minimum : n < minimum)) problem = `${name} deve ser ${exclusive ? "maior que" : "pelo menos"} ${minimum}.`;
    else if (kind !== "bool" && maximum != null && n > maximum) problem = `${name} deve ser no máximo ${maximum}.`;
    input.setCustomValidity(problem);
    input.setAttribute("aria-invalid", String(Boolean(problem)));
    warning.textContent = problem;
    return problem;
  }
  input.addEventListener("input", validate);
  function read() {
    const problem = validate();
    if (problem) throw new Error(problem);
    return kind === "bool" ? input.value === "true" : input.valueAsNumber;
  }
  return { name, input, field, read, reset, initial };
}

export function methodDetail(entry, family, back) {
  const editable = entry.stage === "Pesquisa" && !entry.blocked;
  const fields = entry.params.map(spec => parameter(spec, spec.default, editable, "Rascunho"));
  const changes = h("div", { role: "status" });
  function compare() {
    const diff = [];
    for (const field of fields) {
      if (field.initial == null && !field.input.value && !field.input.validity.badInput) continue;
      try {
        const value = field.read();
        if (value !== field.initial)
          diff.push(h("li", {}, `${field.name} · ${field.initial ?? "sem padrão"} → ${value}`));
      } catch {
        // O próprio campo exibe a recusa. Não comparar um valor rejeitado.
        diff.push(h("li", {}, `${field.name} · confira o valor informado.`));
      }
    }
    clear(changes, diff.length ? h("ul", {}, diff) : "Sem alterações.");
  }
  const heading = h("h3", { tabindex: "-1" }, `${entry.label} · ${entry.key} · v${entry.method_version}`);
  const section = h("section", { class: "card section" }, heading,
    h("p", {}, `${family} · ${entry.stage} · ${entry.stage_reason}`),
    entry.help && h("p", {}, entry.help),
    entry.warmup != null && h("p", {}, `Aquecimento declarado · ${entry.warmup} barras`),
    entry.evidence && h("p", {}, entry.evidence),
    h("p", { class: "hint" }, entry.implementations.map(i => `${i.registry} · ${i.key}`).join(" / ") || "Sem implementação disponível."),
    entry.requires.length > 0 && h("p", {}, "Requer ", entry.requires.join(", ")),
    entry.conflicts.length ? h("p", { class: "warn" }, "Conflitos declarados com ", entry.conflicts.join(", "))
      : h("p", { class: "hint" }, "Sem conflitos declarados. Compatibilidade entre métodos não verificada."),
    h("fieldset", { disabled: !editable, dataset: { method: entry.key }, oninput: compare, style: "min-width:0" },
      h("legend", {}, !fields.length ? "Sem parâmetros declarados" : editable ? "Rascunho local · somente pesquisa" : "Parâmetros · só consulta"),
      fields.length > 0 && h("div", { class: "toolbar" }, fields.map(f => f.field)),
      fields.length > 0 && h("p", { class: "hint" }, "Campos vazios indicam ausência de padrão no registro. " +
        (editable ? "Ao fechar ou trocar de método, o rascunho é descartado. Nenhum preset será alterado." : "")),
      editable && fields.length > 0 && [changes, h("button", { onclick: () => { fields.forEach(f => f.reset()); compare(); } }, "Restaurar valores declarados")]),
    h("button", { onclick: back }, "Voltar à lista de métodos"));
  return { section, heading };
}
