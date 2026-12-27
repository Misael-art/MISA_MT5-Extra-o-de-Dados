import { h, fmt, table, clear } from "./core.js";
import { assessmentButton, displayStatistics } from "./run_evidence.js";

const roles = { train: "Procura", validation: "Confirmação", holdout: "Reserva" };
const calendar = millis => new Date(millis).toISOString().slice(0,10);

export function forwardInputs(dates, from, to, resume, strict, change) {
  const use = h("input", { type: "checkbox" });
  const validation = h("input", { type: "date" });
  const holdout = h("input", { type: "date" });
  const gap = h("input", { type: "number", min: "1", max: "366", value: "1" });
  const count = h("input", { type: "number", min: "1", max: "1000000", value: "1" });
  const unseen = h("input", { type: "checkbox" });
  const group = h("div", { hidden: true },
    h("p", { class: "hint" }, "Um ativo, um tempo de decisão e uma fonte por plano. De e Até delimitam a procura. " +
      "A sugestão separa cerca de 60%, 20% e 20% dos dias corridos. Confira a cobertura de cada janela na revisão."),
    h("div", { class: "toolbar wrap" }, h("label", { class: "chip" }, "Confirmar até", validation),
      h("label", { class: "chip" }, "Reservar até", holdout),
      h("label", { class: "chip" }, "Dias de embargo", gap), h("label", { class: "chip" }, "Hipóteses da pesquisa", count)),
    h("p", { class: "hint" }, "Inclua as hipóteses testadas em outros planos da mesma pesquisa. A revisão eleva a contagem ao mínimo conhecido."),
    h("label", { class: "chip" }, unseen, " Declaro que os dois períodos posteriores são inéditos, inclusive fora desta base."));
  let saved;
  use.addEventListener("change", () => {
    group.hidden = !use.checked;
    unseen.checked = false;
    if (use.checked) {
      saved = [dates.select.value, from.value, to.value, resume.checked, strict.checked];
      dates.select.value = "custom";
      strict.checked = true;
      resume.checked = false;
      const start = from.valueAsNumber, last = to.valueAsNumber;
      if (Number.isFinite(start) && last > start) {
        to.value = calendar(start + .6*(last-start));
        validation.value = calendar(start + .8*(last-start));
        holdout.value = calendar(last);
      }
    } else if (saved) {
      [dates.select.value, from.value, to.value, resume.checked, strict.checked] = saved;
    }
    dates.select.disabled = strict.disabled = resume.disabled = use.checked;
    change();
  });
  for (const el of [validation, holdout, gap, count, to, from]) {
    el.addEventListener("input", () => { if (use.checked) { unseen.checked = false; change(); } });
  }
  unseen.addEventListener("change", () => change());
  return { element: h("div", { class: "forward-plan" },
      h("label", { class: "chip" }, use, " Separar confirmação e reserva antes da procura"), group),
    reset() { if (use.checked) use.click(); },
    invalidate() { unseen.checked = false; },
    body: () => use.checked ? { forward: { validation_to: validation.value, holdout_to: holdout.value,
      gap_days: Number(gap.value), family: Number(count.value), unseen: unseen.checked } } : {} };
}

export function windows(plan) {
  if (!plan) return null;
  return h("div", {}, h("h3", {}, "Janelas congeladas para a pesquisa"),
    table([{ label: "Etapa", value: r => r.role }, { label: "Início", value: r => fmt.dateTime(r.first) },
      { label: "Fim", value: r => fmt.dateTime(r.last) }, { label: "Dias", num: true, value: r => fmt.int(r.days) },
      { label: "Barras", num: true, value: r => fmt.int(r.rows) }],
      Object.keys(roles).map(k => ({ ...plan.windows[k], role: roles[k] }))),
    h("p", { class: "hint" }, plan.gap_days + " dia(s) inteiro(s) de embargo. " + plan.criteria.family +
      " hipótese(s) · " + fmt.int(plan.criteria.draws) + " sorteios · " +
      plan.criteria.min_trades + " operações, " + plan.criteria.min_by_side + " de cada lado, por cenário e etapa. " +
      "Apenas a procura é calculada no lote. A seleção de um ensaio ou de um grupo é feita no livro após o término."));
}

export function forwardPanel(book, refresh) {
  const plan = book.forward;
  if (!plan) return null;
  const box = h("section", { class: "forward-plan" });
  const names = { select: "Congelar seleção", confirm: "Avaliar confirmação", holdout: "Abrir reserva uma vez" };
  const terms = { select: "Congelo as hipóteses marcadas e descarto as demais. Essa escolha é definitiva.",
    confirm: "Confirmo que a janela permanece inédita. Quero abrir a confirmação uma única vez.",
    holdout: "A reserva permanece inédita. Entendo que este acesso final é único, mesmo se houver interrupção." };
  const confirm = h("input", { type: "checkbox" });
  const group = plan.group;
  const entries = plan.choices || [];
  const members = new Set([book.run_id]);
  const count = h("span", { role: "status" });
  const checkboxes = new Map();
  const budget = h("p", {class:"hint", role:"status"});
  let over = false;
  const name = row => row.robot.replace("python:", "") + " · " + (row.variant || row.label) +
    (row.volume == null ? "" : " · volume " + (["automático", "ticks", "real"][row.volume] || row.volume));
  function update() {
    confirm.checked = false;
    clear(count, members.size + " de " + entries.length + " marcadas. A referência de cada método acompanha a comparação.");
    const units = entries.reduce((n,row) => n + (members.has(row.run) ? (row.method === "reference" ? 1 : 2) : 0), 0);
    over = Boolean(plan.max_jobs && 3*units > plan.max_jobs);
    budget.className = over ? "warn" : "hint";
    budget.textContent = "Até " + 2*units + " cálculos na seleção e " + 3*units +
      " por etapa posterior se todas passarem." + (plan.max_jobs ? " Limite registrado por etapa · " + plan.max_jobs + "." : "") +
      (over ? " Reduza a seleção antes de congelar." : "");
  }
  function pick(row) {
    const field = h("input", { type: "checkbox", checked: members.has(row.run), disabled: row.run === book.run_id,
      "aria-label": "Selecionar " + name(row), onchange: () => {
        if (field.checked) members.add(row.run); else members.delete(row.run);
        update();
      } });
    checkboxes.set(row.run, field);
    return h("label", { class: "check" }, field, name(row));
  }
  function toggle(all) {
    members.clear();
    members.add(book.run_id);
    if (all) for (const row of entries) members.add(row.run);
    for (const [key, field] of checkboxes) field.checked=members.has(key);
    update();
  }
  function paged(rows, render) {
    let start=0;
    const wrapper=h("div",{}), position=h("span",{class:"hint",role:"status"});
    const previous=h("button",{onclick:()=>{ start-=50; draw(); }},"Hipóteses anteriores");
    const next=h("button",{onclick:()=>{ start+=50; draw(); }},"Próximas hipóteses");
    function draw() {
      previous.disabled = !start;
      next.disabled = start+50>=rows.length;
      clear(position,(start+1)+" a "+Math.min(start+50,rows.length)+" de "+rows.length);
      checkboxes.clear();
      clear(wrapper,render(rows.slice(start,start+50)));
    }
    draw();
    return h("div",{},rows.length>50 && h("div",{class:"toolbar"},previous,position,next),wrapper);
  }
  const panel = plan.step === "select" && entries.length > 1 ?
    h("div", {},
      h("div", { class: "toolbar" }, h("button", { onclick: () => toggle(true) }, "Marcar toda a grade"),
        h("button", { onclick: () => toggle(false) }, "Só o ensaio aberto"), count),
      budget,
      h("details", {}, h("summary", {}, "Escolher as hipóteses antes de abrir a confirmação"),
        paged(entries,rows=>h("div", {class:"methods-list"}, rows.map(pick)))),
      h("p", { class: "hint" }, "Uma abertura por etapa para todo o grupo. Cada hipótese precisa passar pelos cenários original e adverso. " +
        "Só as aprovadas na etapa atual entram na próxima, com a mesma correção estatística da grade inteira.")) :
    group ? h("details", { open: true }, h("summary", {}, "Grupo congelado · " + group.active + " de " +
        group.selected + " em avaliação ou com critérios atendidos"),
      paged(group.entries,rows=>table([{ label: "Hipótese", value: name }, { label: "Ensaio", value: row => row.run.slice(0, 12) },
        { label: "Etapas avaliadas", value: row => row.assessed },
        { label: "Situação", value: row => !row.passed ? "Critérios pendentes" : group.incomplete ?
          "Acesso registrado, sem conclusão" : row.assessed === 3 ? "Etapas atendidas" : "Segue para a próxima" }], rows,
        { maxHeight: "260px" }))) : null;
  update();
  function request() {
    if (over) throw new Error(budget.textContent);
    if (!confirm.checked) throw new Error("Confirme a declaração antes de prosseguir.");
    const selected = [...members].filter(k => k !== book.run_id);
    return { action: "forward", run_id: book.run_id, protocol_id: plan.id, step: plan.step, acknowledge: true,
      ...(group ? { group: group.signature } : selected.length ? { members: selected } : {}) };
  }
  const completed = book.evidence.filter(v => v.kind === "forward").map(v => h("details", {},
    h("summary", {}, roles[v.payload.role] + " · " + (v.payload.passed ? "critérios atendidos" : "critérios pendentes")),
    displayStatistics(v.payload.statistics),
    v.payload.difference ? h("details", {}, h("summary", {}, "Referência nas mesmas datas"),
      h("p", { class: "hint" }, "Diferença diária média · " + fmt.pct(v.payload.difference.mean, 4) +
        " · p ajustado " + fmt.num(v.payload.difference.p_adjusted, 5) + ". A comparação é informativa."),
      displayStatistics(v.payload.reference)) : null));
  return clear(box, windows(plan), h("p", { class: "hint" }, "Protocolo " + plan.id.slice(0, 12) + " · " + plan.hypotheses + " alternativas"),
    plan.status ? h("p", { class: "notice" }, plan.status) : null, panel, completed,
    plan.step ? h("label", { class: "chip" }, confirm, terms[plan.step]) : null,
    plan.step ? assessmentButton(names[plan.step], request, refresh) : null);
}
