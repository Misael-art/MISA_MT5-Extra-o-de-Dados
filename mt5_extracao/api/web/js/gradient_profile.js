// Apenas edição. A composição, os limites e os resultados são conferidos pelo servidor.
import { h, clear } from "./core.js";

const slots = {
  orientation:"Sentido", entry:"Entrada", profit_exit:"Saída", protection:"Proteção",
  partial_exit_plan:"Parcial", sizing:"Dimensionamento", conditional_policy:"Prazo adicional"
};

const titles = {
  distance_points:"Distância (pontos)", return_points:"Retorno (pontos)", target_r:"Alvo (R)",
  target_points:"Alvo (pontos)", atr_multiplier:"Múltiplo do ATR", minimum_r:"Mínimo (R)",
  maximum_r:"Máximo (R)", stop_points:"Stop (pontos)", trigger_points:"Gatilho (pontos)",
  step_points:"Degrau (pontos)", stop_mode:"Stop inicial", stop_atr:"Stop em ATR",
  trailing_mode:"Stop móvel", trailing_atr:"Distância em ATR", trailing_points:"Distância (pontos)",
  trailing_trigger_r:"Ativar trailing em R", breakeven_trigger_r:"Break-even em R (0 desliga)",
  exit_on_opposite:"Sair no sinal contrário", exit_on_session_end:"Encerrar no fim do dia (requer janela de entrada)",
  offset_points:"Folga (pontos)", period:"Barras", volume:"Lotes iniciais",
  trigger_r:"Gatilho (R)", fraction:"Fração de cada posição", breakeven_after_confirmation:"Proteger após a redução",
  count:"Nº de etapas", trigger1_r:"Gatilho 1 (R)", trigger2_r:"Gatilho 2 (R)",
  quantity1:"Quantidade 1", quantity2:"Quantidade 2", base1:"Base 1", base2:"Base 2",
  minutes:"Minutos", max_seconds:"Prazo máximo (s)", progress_seconds:"Verificar progresso (s)",
  gain_seconds:"Se houver lucro (s)", loss_seconds:"Se houver perda (s)", tie_seconds:"Se houver empate (s)",
  minimum_profit:"Lucro mínimo", flat_band:"Faixa de empate", money_digits:"Casas da moeda",
  er_min_seconds:"Idade mínima (s)", maximum_er:"Eficiência máxima", channel_idle_seconds:"Canal sem renovação (s)",
  atr_base_seconds:"Base ATR (s)", atr_min_seconds:"Mínimo ATR (s)", threshold:"ADX mínimo",
  start_minute:"Início (min do dia)", end_minute:"Fim (min do dia)", exclude_start_minute:"Excluir desde (min)",
  exclude_end_minute:"Excluir até (min)", anchor_minute:"Início da sessão (min)", weekdays:"Dias (úteis = 31)",
  max_cycles:"Limite de ciclos (0 desliga)", seconds:"Espera (s)"
};

const selects = {
  stop_mode:["Pontos", "ATR"], trailing_mode:["Desligado", "Pontos", "ATR"],
  base1:["Volume inicial", "Saldo da posição"], base2:["Volume inicial", "Saldo da posição"]
};

function fields(module, onChange) {
  const inputs = new Map();
  const node = h("div", {class:"gradient-fields"});
  function number(name) { return Number(inputs.get(name)?.input.value); }
  function visibility() {
    const stop = number("stop_mode"), trail = number("trailing_mode");
    for (const [k, f] of inputs) {
      const second = ["quantity2","base2","trigger2_r"].includes(k);
      const inactive = (k === "stop_points" && stop === 1) || (k === "stop_atr" && stop === 0) ||
        (k === "trailing_points" && trail !== 1) || (k === "trailing_atr" && trail !== 2) ||
        (k === "trailing_trigger_r" && trail === 0);
      const hidden = inactive || (second && number("count") === 1) ||
        (["base1","base2"].includes(k) && module.mode === "staged_lots") ||
        (k.startsWith("er_") || k === "maximum_er") && module.mode !== "temporal_er_v1" ||
        (k === "channel_idle_seconds" && module.mode !== "temporal_donchian_v1");
      if (f.inactive && !inactive && number(k) === 0) {
        const suggested = {stop_atr:2, trailing_atr:2, trailing_points:50, stop_points:100}[k];
        if (suggested) f.input.value = suggested;
      }
      f.label.hidden = !!hidden;
      f.inactive = inactive;
    }
  }
  function sync() { visibility(); onChange(); }
  for (const [key, initial] of Object.entries(module.params)) {
    const choices = selects[key], check = typeof initial === "boolean";
    const text = titles[key] || key;
    const name = module.label + " · " + text;
    const input = choices ? h("select", {"aria-label":name, onchange:sync},
      choices.map((t, i)=>h("option", {value:i, selected:i===initial}, t))) :
      check ? h("input", {type:"checkbox", checked:initial, "aria-label":name, onchange:sync}) :
      h("input", {type:"number", min:0, step:"any", value:initial, required:true, "aria-label":name, oninput:sync});
    const label = check ? h("label", {class:"check"}, input, text) : h("label", {class:"method-field"}, text, input);
    inputs.set(key, {input, label, check, choices, initial});
    node.append(label);
  }
  visibility();
  function read() {
    const params = {};
    for (const [key,f] of inputs) {
      if (f.inactive) params[key] = 0;
      else if (f.label.hidden) params[key] = f.initial;
      else if (f.check) params[key] = f.input.checked;
      else if (f.choices) params[key] = Number(f.input.value);
      else {
        if (!f.input.validity.valid) { f.input.focus(); throw new Error("Confira " + f.input.getAttribute("aria-label")); }
        params[key] = f.input.valueAsNumber;
      }
    }
    return {mode:module.mode, params};
  }
  function fill(params) {
    for (const [key, field] of inputs) {
      if (!Object.hasOwn(params, key)) throw new Error("O perfil do livro está incompleto.");
      if (field.check) field.input.checked = params[key];
      else field.input.value = params[key];
    }
    visibility();
    const copy = read().params;
    if (Object.keys(params).some(k=>!["compound","risk_fraction"].includes(k) && copy[k] !== params[k]))
      throw new Error("Um parâmetro salvo não pode ser representado no editor.");
  }
  return {node, read, fill};
}

export function gradientProfile(catalog, changed) {
  const enabled = h("input", {type:"checkbox", onchange:()=>{ body.hidden = !enabled.checked; changed(); }});
  const body = h("div", {hidden:true, class:"gradient-profile"});
  const panel = h("div", {}, h("label", {class:"check"}, enabled, "Personalizar as regras dos Gradientes"), body);
  const modules = new Map(), selectors = new Map();
  const filters = [];
  if (!catalog) { panel.hidden = true; }
  else {
    body.append(h("p", {class:"hint"}, "O perfil vale para todas as grades marcadas. O controle conserva a estratégia original. " +
      "Pendente válida por uma barra em cada fase. O Super ATR sem stop próprio usa 100 pontos na grade padrão."));
    for (const [slot, label] of Object.entries(slots)) {
      const options = catalog[slot];
      const select = h("select", {"aria-label":"Gradientes · " + label},
        options.map(item=>h("option", {value:item.mode}, item.label)));
      const details = h("div");
      const cache = new Map();
      function render() {
        const item = options.find(x=>x.mode === select.value);
        if (!cache.has(item.mode)) cache.set(item.mode, fields(item, changed));
        const form = cache.get(item.mode);
        modules.set(slot, form);
        clear(details, form.node);
      }
      selectors.set(slot, {select, render});
      select.addEventListener("change", ()=>{render(); changed();});
      render();
      body.append(h("div", {class:"gradient-slot"}, h("label", {class:"method-field"}, label, select), details));
    }
    const extra = h("details", {}, h("summary", {}, "Filtros da grade"));
    for (const f of catalog.filters) {
      const form = fields(f, changed);
      form.node.hidden = true;
      const active = h("input", {type:"checkbox", onchange:()=>{form.node.hidden = !active.checked; changed();}});
      filters.push({form, active, mode:f.mode});
      extra.append(h("label", {class:"check"}, active, f.label), form.node);
    }
    body.append(extra);
    body.append(h("p", {class:"hint"}, "O risco é compartilhado por todas as posições do ciclo. " +
      "Use 0,5 para metade de cada posição. Em lotes, a quantidade é o total da cesta. " +
      "Uma redução confirmada encerra as adições. ATR e sinais usam barras fechadas."));
  }
  function refresh(available, crossing) {
    enabled.disabled = !available || crossing;
    if (enabled.disabled) { enabled.checked = false; body.hidden = true; }
    return enabled.checked;
  }
  function read() {
    if (!enabled.checked) return {};
    const profile = Object.fromEntries([...modules].map(([slot, form])=>[slot,form.read()]));
    profile.filters = filters.filter(f=>f.active.checked).map(f=>f.form.read());
    return {gradient_profile:profile};
  }
  function fill(data) {
    if (!catalog || enabled.disabled) throw new Error("O editor do perfil de origem está indisponível.");
    for (const [slot, {select, render}] of selectors) {
      select.value = data[slot].mode;
      if (!select.value) throw new Error("Método indisponível no perfil de pesquisa.");
      render();
      modules.get(slot).fill(data[slot].params);
    }
    for (const item of data.filters) {
      const match = filters.find(f=>f.mode === item.mode);
      if (!match) throw new Error("Filtro indisponível no lote.");
      match.active.checked = true;
      match.form.node.hidden = false;
      match.form.fill(item.params);
    }
    enabled.checked = true;
    body.hidden = false;
  }
  return {panel, read, refresh, fill};
}
