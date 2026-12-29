// A API fornece os padrões. A mesma seleção serve para o livro e para o lote.
import { h } from "./core.js";

const fields = {
  niveis: ["Adições", 1, 4, 1],
  teto_lotes: ["Teto em lotes (0 desliga)", 0, 1e9, "any"],
  k_atr: ["Distância em ATR", .001, 100, .001],
  espacamento_pontos: ["Distância em pontos", 1, 100000, 1],
  fator_lote: ["Lote por adição × inicial", .01, 100, "any"],
  alvo_r: ["Alvo coletivo em R", 0, 10, .001],
  parcial_r: ["Parcial Ultra após adição (R)", 0, 9.999, .001],
  parcial_pct: ["Reduzir cada posição (%)", 0, 99.99, .01],
  peso_0: ["Peso inicial", 1, 100, 1]
};

export function gradientInputs(modes, onChange) {
  const controls = new Map();
  const items = modes.filter(m => m.key.startsWith("gradiente_")).map(mode => {
    const inputs = new Map();
    controls.set(mode.key, inputs);
    const row = h("div", { class: "toolbar" }, Object.entries(mode.parameters).map(([key, value]) => {
      const [label, lower, max, step] = fields[key] || ["Peso da adição " + key.split("_")[1], 1, 100, 1];
      const min = key === "alvo_r" && mode.key === "gradiente_vetor" ? .001 : lower;
      const input = h("input", { type:"number", min, max, step, value, required:true,
        "aria-label":mode.name + " · " + label, oninput:onChange });
      inputs.set(key, input);
      return h("label", { class:"field" }, label, input);
    }));
    const levels = inputs.get("niveis");
    function refresh() {
      for (const [key, input] of inputs)
        if (key.startsWith("peso_")) input.closest("label").hidden = Number(key.slice(5)) > Number(levels.value);
    }
    levels.addEventListener("input", refresh);
    refresh();
    return h("details", {}, h("summary", {}, mode.name), h("p", { class:"hint" }, mode.help), row);
  });
  const widget = h("details", { class:"gradient-options" }, h("summary", {}, "Ajustar os Gradientes"),
    h("p", { class:"hint" }, "Ajustes aplicados somente aos modos marcados. Em Reposição, cada adição permite ainda um retorno. " +
      "Alvo 0 mantém a regra de origem, exceto no Vetor. Para a parcial Ultra, informe o percentual e um gatilho anterior ao alvo da grade. " +
      "Deixe os dois campos da parcial em zero para usar a regra da estratégia ou do perfil."),
    items);
  function read(selected) {
    for (const key of selected) {
      const row = controls.get(key);
      if (!row) continue;
      for (const input of row.values()) {
        if (!input.closest("label").hidden && !input.validity.valid) {
          widget.open = input.closest("details").open = true;
          input.focus();
          throw new Error("Confira " + input.getAttribute("aria-label") + ".");
        }
      }
    }
    return Object.fromEntries(selected.filter(k => controls.has(k)).map(key => [key,
      Object.fromEntries([...controls.get(key)].filter(([, input]) => !input.closest("label").hidden)
        .map(([k, input]) => [k, input.valueAsNumber]))]));
  }
  function fill(values) {
    for (const [key, params] of Object.entries(values)) {
      const row = controls.get(key);
      if (!row) throw new Error("Gradiente indisponível no lote.");
      for (const [field,value] of Object.entries(params)) {
        if (!row.has(field)) throw new Error("O catálogo mudou. Reabra o comparador.");
        row.get(field).value = value;
      }
      row.get("niveis").dispatchEvent(new Event("input"));
    }
    read(Object.keys(values));
  }
  return { widget, read, fill, lock: flag => controls.forEach(row => row.forEach(input => input.disabled = flag)) };
}
