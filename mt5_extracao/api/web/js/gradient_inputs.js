// A API fornece os padrões. A mesma seleção serve para o livro e para o lote.
import { h } from "./core.js";

const fields = {
  niveis: ["Adições", 1, 4, 1],
  teto_lotes: ["Teto em lotes (0 desliga)", 0, 1e9, "any"],
  k_atr: ["Distância em ATR", .001, 100, .001],
  espacamento_pontos: ["Distância em pontos", 1, 100000, 1],
  fator_lote: ["Lote por adição × inicial", .01, 100, "any"],
  alvo_r: ["Alvo coletivo em R", .001, 10, .001],
  peso_0: ["Peso inicial", 1, 100, 1]
};

export function gradientInputs(modes, onChange) {
  const controls = new Map();
  const items = modes.filter(m => m.key.startsWith("gradiente_")).map(mode => {
    const inputs = new Map();
    controls.set(mode.key, inputs);
    const row = h("div", { class: "toolbar" }, Object.entries(mode.parameters).map(([key, value]) => {
      const [label, min, max, step] = fields[key] || ["Peso da adição " + key.split("_")[1], 1, 100, 1];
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
    h("p", { class:"hint" }, "Ajustes aplicados somente aos modos marcados. Em Reposição, cada adição permite ainda um retorno."),
    items);
  function read(selected) {
    return Object.fromEntries(selected.filter(k => controls.has(k)).map(key => [key,
      Object.fromEntries([...controls.get(key)].filter(([, input]) => !input.closest("label").hidden)
        .map(([k, input]) => [k, input.valueAsNumber]))]));
  }
  return { widget, read, lock: flag => controls.forEach(row => row.forEach(input => input.disabled = flag)) };
}
