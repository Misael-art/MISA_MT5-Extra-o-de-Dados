// Dossiê (§11.8, plano DASH): em breve. O Dashboard somente leitura continua disponível pela CLI (mt5x dashboard).
import { clear, h, soonCard, viewHeader } from "../core.js";

export function render(main) {
  clear(main, viewHeader("Dossiê", "Narrativa contínua de um ativo ou robô (surpresa, contexto, evidência, validação e validade), pelo plano DASH sem alterar seu contrato."),
    h("div", { class: "grid two" },
      soonCard("Dossiê de ativo ou robô", "Página contínua com exportação HTML reabrível (PLUS-11).", "F9"),
      soonCard("Consolidação de servidores", "O Dashboard Flask e o painel vivo passam a ser rotas desta API, com o mesmo catálogo fechado de ações (§17.3).", "F9")));
}
