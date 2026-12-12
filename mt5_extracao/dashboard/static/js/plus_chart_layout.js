(function () {
  "use strict";
  // Controles de leitura do Plus. A fotografia e a ordem de prioridade que ela declara são canônicas.
  const root = document.querySelector("#sections");
  if (!root) return;
  const style = document.createElement("style");
  style.textContent = `
    #sections > [data-plus-primary="true"] .chart { height: max(460px, 52dvh); }
    .plus-chart-primary { display: grid; place-items: center; width: 26px; height: 26px; padding: 0;
      border: 1px solid transparent; border-radius: 4px; color: var(--muted); background: var(--surface); }
    .plus-chart-primary::before { content: ""; width: 10px; height: 10px; border: 1px solid currentColor; border-radius: 3px; }
    .plus-chart-primary[aria-pressed="true"] { color: var(--accent); }
    .plus-chart-primary[aria-pressed="true"]::before { background: currentColor; box-shadow: inset 0 0 0 2px var(--surface); }
    .plus-chart-primary:hover { border-color: var(--accent); }
    .plus-chart-primary[hidden] { display: none; }
  `;
  document.head.append(style);
  let primary = null;

  const panels = () => [...root.children].filter((node) =>
    node.matches(".story-section") && node.querySelector(".chart"));
  function select(next, move = false) {
    const sections = panels();
    primary = next?.dataset.sectionId ?? null;
    if (move && next !== sections[0]) root.insertBefore(next, sections[0]);
    for (const section of sections) {
      const selected = section === next;
      section.dataset.plusPrimary = String(selected);
      section.querySelector(".plus-chart-primary")?.setAttribute("aria-pressed", String(selected));
    }
    if (move) {
      next.querySelector(".plus-chart-primary").focus({ preventScroll: true });
      next.scrollIntoView({ block: "start" });
    }
    requestAnimationFrame(() => window.dispatchEvent(new Event("resize")));
  }

  function decorate() {
    const sections = panels();
    for (const section of sections) {
      let button = section.querySelector(".plus-chart-primary");
      if (!button) {
        button = document.createElement("button");
        const label = "Tornar " + section.querySelector("h2").textContent + " o gráfico principal";
        button.type = "button";
        button.className = "plus-chart-primary";
        button.title = label;
        button.setAttribute("aria-label", label);
        button.addEventListener("click", () => select(section, true));
        section.querySelector(".chart").before(button);
      }
      button.hidden = sections.length < 2;
    }
    const next = sections.find((section) => section.dataset.sectionId === primary) ?? sections[0];
    if (next !== sections[0]) root.insertBefore(next, sections[0]);
    select(next);
  }
  new MutationObserver(decorate).observe(root, { childList: true });
  decorate();
}());
