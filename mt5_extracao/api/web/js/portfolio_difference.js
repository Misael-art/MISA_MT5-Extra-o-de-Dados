// O serviço confere recibo e livros em centavos. Aqui só formatamos valores confirmados.
import { h, table, fmt } from "./core.js";

const REASON = {
  margin_or_price: "Margem ou proteção/preço", cap: "Limite global", owner: "Orçamento do robô",
  day_left: "Orçamento disponível do dia", weekly: "Perda semanal", daily: "Perda diária",
  drawdown: "Queda máxima", stop: "Stop", volume: "Risco e volume", other: "Outra recusa",
  ambiguous: "Mais de uma recusa", signal_without_request: "Sinal sem pedido",
  no_observation: "Sem observação no segundo", no_matching_signal: "Sem sinal do mesmo lado",
};
const PART = {
  study_only: "Apenas no estudo", native_only: "Apenas na carteira", sizing: "Mudança de volume",
  unit: "Resultado por unidade e saídas", commission: "Comissão", swap: "Swap", fee: "Taxas",
  unseparated: "Pareadas, custos sem separação",
};

export function differences(data, money) {
  const d = data.difference;
  if (!d) return null;
  const currency = cents => Number.isInteger(cents) ? money.format(cents / 100) : "Sem registro";
  const overlap = n => n + (n === 1 ? " entrada com outra posição aberta" : " entradas com outra posição aberta");
  const list = (rows) => Object.entries(rows).map(([k, n]) => (REASON[k] || k) + " · " + n).join(" / ") || "0";
  const pnl = (label, k) => ({ label, value: row => currency(row[k]), cls: row => fmt.signClass(row[k]) });
  return h("section", { "aria-label": "Diferença entre o estudo e a carteira" },
    h("h3", {}, "Estudo e carteira · " + currency(d.delta) + " de diferença"),
    h("p", {}, "Estudo " + currency(d.study) + " · Tester " + currency(d.native) +
      " · Binário " + data.binary_sha256.slice(0, 12)),
    h("p", { class: "hint" }, d.matched + (d.matched === 1 ? " entrada pareada" : " entradas pareadas") + " por participante, lado e segundo · " +
      d.study_only + " só no estudo · " + d.native_only + " só na carteira. " +
      (d.separated ? "Valores brutos por grupo e custos separados. Para medir volume, fixamos o resultado bruto por unidade do estudo." :
        "CSV individual ausente. Valores líquidos por grupo, sem estimar os custos.")),
    table([{ label: "Participante", value: r => r.key }, { label: "Pareadas", value: r => r.paired || 0 },
      { label: "Só estudo", value: r => r.study_only || 0 }, { label: "Só carteira", value: r => r.native_only || 0 },
      pnl("Estudo", "study"), pnl("Tester", "native"), pnl("Diferença", "delta")], d.by_owner),
    table([{ label: "Componente", value: r => PART[r.key] }, pnl("Efeito no líquido", "value")],
      Object.entries(d.components).filter(([, n]) => n).map(([key, value]) => ({ key, value })),
      { empty: "Nenhuma diferença monetária." }),
    h("details", {}, h("summary", {}, "Recusas, exposição e margem"),
      h("p", {}, "Estudo · " + overlap(d.study_overlap) + " · pico " + d.study_peak +
        " · Bloqueios do modelo · " + list(d.study_blocked)),
      h("p", {}, "Carteira · " + overlap(d.native_overlap) + " · pico " + d.native_peak +
        " · Recusas do Tester · " + list(d.native_blocked)),
      h("p", {}, "Pico de margem · " + currency(d.peak_margin) + " · Menor margem livre · " + currency(d.lowest_free)),
      h("p", { class: "hint" }, "As recusas acima abrangem o passe inteiro. A tabela localiza evidência no diário só para as entradas exclusivas do estudo."),
      table([{ label: "Observação no mesmo segundo", value: r => REASON[r.key] || r.key },
        { label: "Posições", value: r => r.count }, pnl("Diferença líquida", "delta")],
        Object.entries(d.study_only_evidence).map(([key, r]) => ({ key, ...r })), { empty: "Sem entradas exclusivas do estudo." })),
    h("p", { class: d.ticks.status === "diverged" ? "warn" : "hint" },
      (d.ticks.quotes_exact ? "Cotações coincidentes" : "Cotações sem confirmação") +
      " · " + (d.ticks.observed_ticks == null ? "—" : fmt.int(d.ticks.observed_ticks)) + " ticks · divergências em flags " +
      (d.ticks.mismatch_counts?.flags == null ? "—" : fmt.int(d.ticks.mismatch_counts.flags)) +
      ". O fechamento do caixa não comprova equivalência das ordens ou validade econômica."),
    d.ticks.changed_flag_bits && Object.keys(d.ticks.changed_flag_bits).length ? h("p", {class:"warn"},
      "Eventos divergentes por máscara · " +
      Object.entries(d.ticks.changed_flag_bits).map(([k,n])=>k+" em "+fmt.int(n)+" ticks").join(" · "),
      ". Não há equivalência integral da fita.") : null,
    h("a", { href: "/api/campaigns/archive/passes/" + encodeURIComponent(data.id) + "?positions=true",
      download: "carteira-" + data.id.slice(0, 8) + ".json" }, "Baixar conciliação por posição · JSON em centavos"));
}
