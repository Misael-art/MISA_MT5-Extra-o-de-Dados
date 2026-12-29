import { api, clear, errorBox, h, table } from "./core.js";

import { historicalTerms } from "./instrument_history.js";

// Atualização explícita. O relatório guarda a origem mesmo se a seleção mudar depois.
export function contractControls(selection, changed) {
  const result = h("div", { role: "status" });
  const calibrate = h("input", { type: "checkbox" });
  const button = h("button", { type: "button", onclick: update }, "Atualizar contratos do MT5");
  const panel = h("details", { class: "section" },
    h("summary", {}, "Contratos e custos dos ativos selecionados"),
    h("p", { class: "hint" }, "Grava os contratos atuais na base local e verifica lucro, perda e margem. A leitura do terminal não envia ordens. Uma observação atual não comprova a vigência no passado."),
    h("div", { class: "toolbar wrap" }, button,
      h("label", { class: "check" }, calibrate, " Calibrar spread com os ticks locais"),
      h("button", { type:"button", onclick: () => {
        const names = [...new Set(selection())].filter(Boolean);
        if (names.length !== 1) { clear(result, "Selecione um ativo para preparar os ticks."); return; }
        location.hash = "#/dados?" + new URLSearchParams({ abrir: "ticks", symbol:names[0] });
      } }, "Preparar coleta de ticks")), result, historicalTerms(selection, changed));
  async function update() {
    if (button.disabled) return;
    const symbols = [...new Set(selection())];
    if (!symbols.length) { clear(result, "Selecione pelo menos um ativo da base."); return; }
    button.disabled = calibrate.disabled = true;
    clear(result, "Conferindo " + symbols.join(", ") + "…");
    try {
      const data = await api("/api/data/contracts", { method: "POST", body: { symbols, calibrate: calibrate.checked } });
      if (data.observed) changed();
      clear(result, h("p", {}, data.observed + " de " + data.items.length + " contratos atualizados. " + data.message),
        table([
          { label: "Ativo", value: r => r.symbol },
          { label: "Origem e observação", value: r => r.ok ? [r.contract.server, r.contract.observed_at].join(" · ") : "Recusado" },
          { label: "Ponto / valor do tick / passo", value: r => r.ok ? [r.point, r.tick_value + " " + r.contract.reference_currency, r.volume_step].join(" / ") : null },
          { label: "Referências nativas", wrap: true, value: r => r.reference?.buy ? ["buy", "sell"].map(k => {
            const c = r.reference[k];
            return (k === "buy" ? "Compra" : "Venda") + " · " + c.volume + " lote(s) · +" + c.gain + " / −" + c.loss + " · margem " + c.margin;
          }).join(" | ") : "Sem referência" },
          { label: "Restrições", wrap: true, value: r => r.ok ? [r.calibration, ...r.contract.blockers, ...r.contract.limitations].filter(Boolean).join(" ") : r.message }
        ], data.items, { maxHeight: "280px" }));
    } catch (e) { clear(result, errorBox(e)); }
    finally { button.disabled = calibrate.disabled = false; }
  }
  return panel;
}

export const vetoReasons = {
  pending_expired: "Pendente sem preenchimento na janela de validade",
  invalid_pending: "Preço da pendente incompatível com o contrato",
  gradient_level: "Nível fora da faixa de stop e alvo ou da distância mínima",
  gradient_margin: "Margem ou capital disponível insuficiente para o ciclo",
  gradient_budget: "Risco da grade acima do orçamento",
  gradient_atr: "ATR anterior indisponível ou distância menor que o tick",
  gradient_stride: "Espaçamento menor que o tick",
  gradient_volume: "Peso incompatível com o passo ou limite de volume",
  gradient_fixed_volume: "Lote fixo incompatível com o orçamento ou com os pesos",
  gradient_cap: "Teto de lotes da grade excedido",
  invalid_stop: "Stop inválido ou já atingido", invalid_reference: "Referência inválida", invalid_target: "Alvo inválido",
  minimum_volume: "Lote abaixo do mínimo", insufficient_margin: "Margem insuficiente", capital_exhausted: "Capital esgotado",
  expired_day: "Sinal expirou na virada do dia", session: "Fora da sessão ou limite diário", cooldown: "Intervalo entre entradas"
};

export function sideLabel(value) {
  return value === 1 ? "Compra" : value === -1 ? "Venda" : "Não registrado";
}

export function entryAudit(m) {
  if (m?.entry_attempts == null) return null;
  const counts = m.entry_vetoes;
  const known = counts && typeof counts === "object" && !Array.isArray(counts) &&
    Object.values(counts).every(n => Number.isInteger(n) && n >= 0);
  return h("details", { class: "section" },
    h("summary", {}, (m.entry_signals != null ? m.entry_signals + " sinais · " : "") + m.entry_attempts + " tentativas de entrada · " + m.trades + " operações · " +
      (known ? Object.entries(counts).map(([k, n]) => n + " " + (vetoReasons[k] || k)).join(" · ") || "sem vetos" : "vetos não registrados")),
    h("p", { class: "hint" }, known ? "Amostra dos primeiros 64 vetos no relógio da série. A contagem inclui todos." : "Contagem de vetos indisponível."),
    table([{ label: "Abertura", value: r => r.at }, { label: "Lado", value: r => sideLabel(r.direction) },
      { label: "Motivo", value: r => vetoReasons[r.reason] || r.reason }, { label: "Entrada", value: r => r.entry },
      { label: "Cotação de saída", value: r => r.close_side }, { label: "Stop", value: r => r.stop },
      { label: "Alvo", value: r => r.target }, { label: "Lotes", value: r => r.volume },
      { label: "Margem", value: r => r.margin }, { label: "Custo", value: r => r.cost },
      { label: "Disponível", value: r => r.available }], m.entry_veto_examples || [], { maxHeight: "270px", empty: known ? "Sem recusas." : "Lista de vetos indisponível." }));
}
