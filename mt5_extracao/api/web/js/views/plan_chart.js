// Escala de preço do contrato SIM. Quantidades, custos e risco vêm da revisão no serviço.
import { fmt, h } from "../core.js";

export function planChart(label, data, item, plan) {
  const position = price => ((price - data.min_price) / (data.max_price - data.min_price)) * 100;
  const entry = position(data.entry);
  const at = value => "left:" + value + "%";
  const segment = (price, key) => {
    const end = position(price);
    return [
      h("span", { class: "sim-line " + key, style: at(Math.min(entry, end)) + ";width:" + Math.abs(end - entry) + "%" }),
      h("span", { class: "sim-" + key, style: at(end) }),
    ];
  };
  const caption = h("figcaption", {}, h("strong", {}, item.side === "compra" ? "Compra" : "Venda"),
    ` · entrada ${data.entry} · Volume restante ${item.open} · Risco inicial ${fmt.num(plan.estimate.risk)}`);
  const axis = h("div", { class: "sim-axis", "aria-hidden": "true" },
    h("span", {}, data.min_price), h("span", { style: at(entry) }, data.entry), h("span", {}, data.max_price));
  const levels = plan.legs.map(leg => {
    const stop = leg.stop ?? plan.stop;
    const status = leg.remaining ? `Saldo ${leg.remaining} de ${leg.volume}` : "Sem saldo";
    return h("div", { class: leg.remaining ? "sim-level" : "sim-level done" },
      h("div", {}, `Alvo ${leg.number} a ${leg.price} · stop ${stop}`,
        leg.target_net != null && h("div", { class: "sim-estimate" },
          `Alvo ${fmt.signed(leg.target_net)} · stop ${fmt.signed(leg.stop_net)}`)),
      h("div", { class: "sim-track", "aria-hidden": "true" },
        segment(stop, "stop"), segment(leg.price, "target"), h("span", { class: "sim-entry", style: at(entry) })),
      h("strong", {}, status));
  });
  return h("figure", { class: "sim-plan num", "aria-label": label }, caption,
    h("div", { class: "sim-level sim-head" }, h("span", {}, "■ Stop · ● Alvo"), axis, h("span", {}, "Volume")),
    levels, plan.legs[0].target_net != null && h("div", { class: "hint" },
      "Valores líquidos estimados para os volumes originais, com comissões. Um alvo pode dar prejuízo."));
}
