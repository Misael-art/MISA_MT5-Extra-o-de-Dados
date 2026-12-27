// Estudo e replay da carteira usam somente as evidências imutáveis da base da sessão.
import { api, clear, errorBox, fmt, h, table } from "./core.js";
import { assessmentButton } from "./run_evidence.js";
import { trialPanel } from "./ultra_tester.js";

const BASE = "/api/backtests/ultra/";
const refusal = {
  cap: "Teto da carteira", owner: "Posição já aberta", volume: "Lote acima do risco", margin: "Margem insuficiente",
  week_left: "Saldo da semana", peak_left: "Limite até o drawdown", daily: "Perda diária", weekly: "Perda semanal", drawdown: "Queda máxima", day_left: "Orçamento restante do dia",
};

function projection(view, show) {
  const { full, marginal } = view.study;
  const money = n => fmt.num(n / 100) + " " + view.currency;
  const decline = Object.entries(full.blocked).map(([name, n]) => (refusal[name] || name) + " · " + n).join(" / ");
  return h("div", { class: "section" },
    h("h4", {}, "Ultra de pesquisa · " + view.id.slice(0, 14) + " · " + view.symbol + " " + view.timeframe),
    h("p", { class: "hint" }, view.conditions + " condições · " + view.groups + " cálculos de sinal · teto " +
      fmt.num(+view.cap_pct) + "% · " + full.n + " entradas admitidas de " + view.study.source_trades +
      " · " + full.overlap + " durante outra posição · pico de " + full.peak + " posições"),
    h("p", {}, "Líquido projetado " + money(full.net_cents) + " · Margem bruta estimada no pico " +
      money(full.peak_margin_cents)),
    h("p", { class: "hint" }, "Recusas · " + (decline || "Nenhuma")),
    table([
      { label: "Prioridade", value: r => r.priority + 1 },
      { label: "Estratégia", value: r => r.strategy },
      { label: "Identificador MT5", value: r => r.magic },
      { label: "Pacote", value: r => r.package.slice(0, 12) + " · v" + r.revision },
      { label: "Risco", value: r => fmt.num(+r.risk_pct) + "%" },
      { label: "Admitidas", value: r => full.accepted_by_owner[r.priority] || 0 },
      { label: "Sem a rota", value: r => money(marginal[r.priority].without.net_cents) },
      { label: "Contribuição", value: r => money(marginal[r.priority].contribution_cents),
        cls: r => fmt.signClass(marginal[r.priority].contribution_cents) },
    ], view.routes),
    h("p", { class: "hint" }, "Cada contribuição compara a carteira inteira com a mesma ordem de prioridade sem aquela rota. " +
      "Os efeitos podem se sobrepor. Mantemos os volumes observados, sem desconto de hedge, e reservamos 20% do saldo para folga de margem. " +
      "O ensaio do Expert mede limites iniciais de 10 ms por tick e 100 ms por virada de barra. " +
      "O estudo usa a janela de procura. A reserva individual já foi aberta. Resultado conjunto e validação inédita continuam separados."),
    h("div", { class: "toolbar" },
      h("a", { class: "btn", href: BASE + "plans/" + view.id + "?download=true", download: "" }, "Baixar composição Ultra"),
      assessmentButton("Reproduzir composição", { action: "ultra_verify", plan: view.id }, show),
      view.verified && h("strong", {}, "Todas as origens e contribuições foram reproduzidas.")),
    trialPanel(view));
}

export function portfolioPanel(book) {
  if (!book.subject) return null;
  const content = h("div");
  const section = h("details", {}, h("summary", {}, "Compor Ultra · carteira por ativo e tempo"), content);
  let revision = 0;
  async function refresh(opened) {
    const mine = ++revision;
    clear(content, "Conferindo hipóteses e revisões Manual…");
    try {
      const data = await api(BASE + "groups/" + encodeURIComponent(book.run_id));
      if (mine !== revision || !section.isConnected) return;
      const result = h("section", { "aria-live": "polite" });
      const ready = data.items.filter(row => row.ready);
      const fields = new Map();
      const cap = h("input", { type: "number", min: "0.01", max: "1", step: "0.01", value: "1",
        "aria-label": "Teto de risco da carteira em porcentagem" });
      const show = row => clear(result, projection(row, show));
      let read = 0;
      async function load(ident) {
        const token = ++read;
        clear(result, "Lendo carteira…");
        try {
          const doc = await api(BASE + "plans/" + ident);
          if (token === read) show(doc);
        } catch (error) { if (token === read) clear(result, errorBox(error)); }
      }
      const list = data.items.length ? table([
        { label: "Incluir", value: row => {
          if (!row.ready) return "—";
          const box = h("input", { type: "checkbox", checked: ready.length <= data.max_owners,
            "aria-label": "Incluir " + row.robot + " " + row.label });
          fields.set(row.run, box);
          return box;
        } },
        { label: "Estratégia", value: row => row.robot.replace("python:", "") },
        { label: "Método", value: row => row.label },
        { label: "Origem", value: row => row.run.slice(0, 12) },
        { label: "Revisão Manual", value: row => row.ready ? row.manual + " · v" + row.revision : row.reason },
      ], data.items) : null;
      const request = () => {
        const participants = ready.filter(r => fields.get(r.run).checked).map(({ run, candidate, comparison, package: hash }) =>
          ({ run, candidate, comparison, package: hash }));
        if (participants.length < 2 || participants.length > data.max_owners) {
          throw new Error("Escolha entre 2 e " + data.max_owners + " participantes.");
        }
        return { action: "ultra_compose", run_id: book.run_id, participants, cap_pct: cap.valueAsNumber,
          signature: data.signature };
      };
      clear(content,
        h("p", { class: "hint" }, "Uma grade congelada, um ativo e um tempo. A prioridade segue a ordem registrada na grade. " +
          "Gere e reimporte cada revisão, confirme teste e replay no Tester e salve o Manual verificado. Sem ativação de conta."),
        data.message ? h("p", { class: "notice" }, data.message) : null, list,
        data.items.length && ready.length < 2 ? h("p", { class:"warn" }, "Faltam ao menos duas revisões compatíveis.") : null,
        ready.length >= 2 ? h("div", { class: "toolbar" },
          h("label", { class: "chip" }, "Teto de risco da carteira (%)", cap),
          assessmentButton("Congelar e medir contribuições", request, refresh)) : null,
        h("div", { class: "toolbar wrap" }, h("button", { onclick: () => refresh() }, "Atualizar revisões"),
          data.saved.map(item => h("button", { onclick: () => load(item.plan_sha256) },
            "Abrir " + item.plan_sha256.slice(0, 12) + " · " + fmt.dateTime(item.created_at)))), result);
      if (opened) show(opened);
    } catch (error) { if (mine === revision) clear(content, errorBox(error)); }
  }
  section.ontoggle = () => { if (section.open) refresh(); };
  return section;
}
