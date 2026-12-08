// Calendário de resultados (§11.6, §18.1.7): grade mensal e visão anual, com valor e cor por dia (texto, não só cor).
import { api, card, clear, errorBox, fmt, h, table, viewHeader } from "../core.js";
import { accountPicker, syncButton } from "./performance.js";

const MONTHS = ["janeiro", "fevereiro", "março", "abril", "maio", "junho", "julho", "agosto", "setembro", "outubro", "novembro", "dezembro"];
const DOW = ["seg", "ter", "qua", "qui", "sex", "sáb", "dom"];

export function render(main) {
  let account = "";
  let year = null;
  let month = null;
  let data = null;
  const body = h("div");
  const detail = h("div");
  const picker = accountPicker((value) => { account = value; load(); });
  clear(main, viewHeader("Calendário", "Resultado líquido por dia das operações fechadas, agrupado pela saída, na data do relógio que o MT5 grava no deal (servidor, pela convenção do projeto; não conferido em terminal real). A sessão do instrumento ainda não define o dia."),
    h("div", { class: "toolbar" }, picker, syncButton(() => load())), body, h("div", { class: "section" }, detail));

  async function load() {
    clear(body, h("p", { class: "muted" }, "Carregando…"));
    const params = new URLSearchParams();
    if (account) { const [login, server] = account.split("|"); params.set("login", login); params.set("server", server); }
    try { data = await api(`/api/calendar?${params}`); } catch (error) { clear(body, errorBox(error)); return; }
    if (data.error) { clear(body, h("div", { class: "notice" }, data.error)); return; }
    const last = data.days.length ? data.days[data.days.length - 1].date : new Date().toISOString().slice(0, 10);
    year = year ?? Number(last.slice(0, 4));
    month = month ?? Number(last.slice(5, 7)) - 1;
    draw();
  }

  function draw() {
    const byDate = new Map(data.days.map((d) => [d.date, d]));
    const yearMonths = data.months.filter((m) => m.month.startsWith(String(year)));
    const yearTotal = yearMonths.reduce((acc, m) => ({ n: acc.n + m.n }), { n: 0 });
    const first = new Date(Date.UTC(year, month, 1));
    const offset = (first.getUTCDay() + 6) % 7;
    const daysIn = new Date(Date.UTC(year, month + 1, 0)).getUTCDate();
    const cells = [];
    for (let i = 0; i < offset; i++) cells.push(h("div", { class: "cal-day out", "aria-hidden": "true" }));
    for (let d = 1; d <= daysIn; d++) {
      const date = `${year}-${String(month + 1).padStart(2, "0")}-${String(d).padStart(2, "0")}`;
      const cell = byDate.get(date);
      const cls = cell ? (cell.net > 0 ? "pos" : cell.net < 0 ? "neg" : "zero") : "";
      const label = cell ? `${d} de ${MONTHS[month]}: ${fmt.signed(cell.net)}, ${cell.n} operação(ões)` : `${d} de ${MONTHS[month]}: sem operações`;
      cells.push(h(cell ? "button" : "div", { class: `cal-day ${cls} ${cell ? "has" : ""}`, "aria-label": label, onclick: cell ? () => showDay(cell) : null },
        h("span", { class: "d" }, String(d)),
        cell ? h("span", { class: `v ${fmt.signClass(cell.net)}` }, fmt.signed(cell.net)) : null,
        cell ? h("span", { class: "n" }, `${cell.n} op · ${cell.wins}G/${cell.losses}P`) : null));
    }
    const monthCell = data.months.find((m) => m.month === `${year}-${String(month + 1).padStart(2, "0")}`);
    clear(body,
      h("div", { class: "seal" }, h("span", {}, `Conta ${data.account.login} · ${data.account.server}`), h("span", {}, `agrupado pela ${data.grouping}`), h("span", {}, `relógio: ${data.clock.basis}`), h("span", { class: "warn" }, data.clock.note),
        data.excluded.incompleta ? h("span", { class: "bad" }, `${data.excluded.incompleta} incompleta(s) fora`) : null,
        data.excluded.aberta ? h("span", {}, `${data.excluded.aberta} aberta(s) fora`) : null),
      h("div", { class: "toolbar section" },
        h("button", { "aria-label": "Mês anterior", onclick: () => { month -= 1; if (month < 0) { month = 11; year -= 1; } draw(); } }, "◀"),
        h("strong", {}, `${MONTHS[month]} de ${year}`),
        h("button", { "aria-label": "Próximo mês", onclick: () => { month += 1; if (month > 11) { month = 0; year += 1; } draw(); } }, "▶"),
        h("span", { class: "muted" }, monthCell ? `Mês: ${fmt.signed(monthCell.net)} em ${monthCell.n} operação(ões), ${monthCell.days} dia(s) com operação` : "Mês sem operações"),
        h("span", { class: "spacer" }),
        h("button", { "aria-label": "Ano anterior", onclick: () => { year -= 1; draw(); } }, `◀ ${year - 1}`),
        h("button", { "aria-label": "Próximo ano", onclick: () => { year += 1; draw(); } }, `${year + 1} ▶`)),
      h("div", { class: "cal-grid", role: "grid", "aria-label": `Calendário de ${MONTHS[month]} de ${year}` }, DOW.map((d) => h("div", { class: "dow" }, d)), cells),
      card(`Ano ${year}`, h("p", { class: "muted" }, `${yearTotal.n} operação(ões) fechada(s) no ano.`),
        h("div", { class: "months" }, MONTHS.map((name, i) => {
          const m = data.months.find((x) => x.month === `${year}-${String(i + 1).padStart(2, "0")}`);
          return h("button", { class: `cal-day ${m ? (m.net > 0 ? "pos" : m.net < 0 ? "neg" : "zero") + " has" : ""}`, onclick: () => { month = i; draw(); } },
            h("span", { class: "d" }, name), m ? h("span", { class: `v ${fmt.signClass(m.net)}` }, fmt.signed(m.net)) : h("span", { class: "n" }, "—"),
            m ? h("span", { class: "n" }, `${m.n} op · ${m.days} dia(s)`) : null);
        }))));
  }

  function showDay(cell) {
    clear(detail, card(`Dia ${fmt.isoDate(cell.date)}`,
      h("dl", { class: "kv" }, h("dt", {}, "Resultado líquido"), h("dd", { class: fmt.signClass(cell.net) }, fmt.signed(cell.net)),
        h("dt", {}, "Bruto"), h("dd", {}, fmt.signed(cell.gross)), h("dt", {}, "Custos"), h("dd", {}, fmt.num(cell.costs)),
        h("dt", {}, "Operações"), h("dd", {}, `${cell.n} (${cell.wins} ganhos, ${cell.losses} perdas)`),
        h("dt", {}, "Magics"), h("dd", {}, cell.magics.map((m) => (m === 0 ? "0 · manual" : String(m))).join(", ")),
        h("dt", {}, "Ativos"), h("dd", {}, cell.symbols.join(", "))),
      h("p", { class: "hint muted" }, "Curva do dia e detalhe por robô dependem do coletor residente (F3).")));
    detail.scrollIntoView({ behavior: "smooth", block: "nearest" });
  }
  load();
}
