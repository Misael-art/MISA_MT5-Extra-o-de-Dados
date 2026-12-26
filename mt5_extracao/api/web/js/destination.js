// Áreas nomeadas. Uma rota explícita prevalece sobre a preferência da aba.
export const connectionPath = "#/configuracoes?aba=conexao";
export const params = () => new URLSearchParams(location.hash.split("?")[1] || "");

export function reveal(element, block = "nearest") {
  if (!element?.isConnected) return;
  if (!element.matches("a, button, input, select, textarea, summary, [tabindex]")) element.tabIndex = -1;
  element.focus({ preventScroll: true });
  const align = () => element.scrollIntoView({ block, behavior: "instant" });
  align();
  if (block !== "start") return;
  // A chegada dos painéis anteriores pode deslocar o destino. A primeira ação do leitor assume a rolagem.
  const events = new AbortController();
  const observer = new ResizeObserver(() => {
    if (document.activeElement !== element) { release(); return; }
    align();
  });
  const timer = setTimeout(release, 3000);
  function release() { observer.disconnect(); clearTimeout(timer); events.abort(); }
  for (const name of ["pointerdown", "wheel", "touchstart", "keydown"]) {
    window.addEventListener(name, release, { capture: true, passive: true, signal: events.signal });
  }
  element.addEventListener("blur", release, { once: true, signal: events.signal });
  observer.observe(document.getElementById("main"));
}

export function tabChoice(tabs, key) {
  const requested = params().get("aba"), saved = sessionStorage.getItem(key);
  const known = id => tabs.some(([k]) => k === id);
  return { id: known(requested) ? requested : known(saved) ? saved : tabs[0][0], explicit: known(requested) };
}

export function selectTab(tabs, key, id, focus) {
  sessionStorage.setItem(key, id);
  // Retirar o destino transitório. Mudar de aba ou recarregar deve recuperar a última escolha.
  const query = params();
  if (query.has("aba")) {
    query.delete("aba");
    history.replaceState(history.state, "", location.hash.split("?")[0] + (query.size ? "?" + query : ""));
  }
  if (focus) reveal(tabs.querySelector('[aria-selected="true"]'));
}
