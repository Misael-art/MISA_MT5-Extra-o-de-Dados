// Backtests (§11.7, MP-PAR-04): em breve. Fila, Python e Strategy Tester continuam no MT5 Extração.
import { clear, h, soonCard, viewHeader } from "../core.js";

export function render(main) {
  clear(main, viewHeader("Backtests", "Fila, execução Python e Strategy Tester, resultados, comparação, paridade e relatórios chegam com a paridade do Laboratório. Até lá, use o MT5 Extração."),
    h("div", { class: "grid two" },
      soonCard("Fila e execução", "Backtests Python e Strategy Tester com retomada por checkpoint e o orçamento de CPU/RAM do runner existente.", "F9"),
      soonCard("Resultados e comparação", "Campanhas, matriz ativo × TF × robô, falhas e bloqueios, com fonte e revisão congeladas.", "F9"),
      soonCard("Paridade Python × MT5", "Diferenças explicadas por causa medida (INV-4).", "F9")));
}
