// Robôs (§8, §11.7): catálogo em leitura. Iniciar, pausar, zerar e parar ficam para a F8 (executor e travas).
import { api, clear, errorBox, fmt, h, soonCard, table, viewHeader } from "../core.js";

export function render(main) {
  const body = h("div");
  clear(main, viewHeader("Robôs", "Catálogo dos robôs do projeto, em leitura. Nada nesta tela inicia, pausa ou para robôs."),
    h("div", { class: "grid two" },
      soonCard("Robôs em operação", "Cartões por implantação com estado, sinal de vida, posição, resultado do dia e só as ações válidas para o estado (MP-ROB-13).", "F8"),
      soonCard("Bateria, pipeline, presets e PLAY DEMO", "Mesmas travas (play_issues, consentimento preso ao contexto) do MT5 Extração (MP-PAR-05).", "F8/F9")),
    h("div", { class: "section" }, body));
  clear(body, h("p", { class: "muted" }, "Carregando catálogo…"));
  api("/api/robots").then((data) => {
    if (!data.available) { clear(body, h("div", { class: "notice" }, `Catálogo indisponível: ${data.message}`)); return; }
    clear(body, h("p", { class: "muted" }, `${data.items.length} robô(s). ${data.live}`), table([
      { label: "Robô", value: (r) => r.name }, { label: "Chave", value: (r) => r.key }, { label: "Tipo", value: (r) => r.kind },
      { label: "Etapa", value: (r) => r.stage }, { label: "Versão", value: (r) => r.version || "—" },
      { label: "Timeframes", value: (r) => r.timeframes.join(", ") || "—" }, { label: "Mercados", value: (r) => r.markets || "—" },
      { label: "Risco", value: (r) => r.risk }, { label: "Presets", num: true, value: (r) => fmt.int(r.presets) },
      { label: "Backtests", num: true, value: (r) => fmt.int(r.runs) }, { label: "Baterias", num: true, value: (r) => fmt.int(r.checks) },
      { label: "Avisos", wrap: true, value: (r) => r.notes.join(" · ") || "—" },
    ], data.items, { maxHeight: "680px" }));
  }).catch((e) => clear(body, errorBox(e)));
}
