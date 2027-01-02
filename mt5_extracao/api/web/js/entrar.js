// Troca a chave do fragmento (#k=...) por um cookie HttpOnly da sessão e apaga a chave do endereço.
const message = document.getElementById("entry-message");
const params = new URLSearchParams(location.hash.slice(1));
const key = params.get("k");
const destination = params.get("treino") === "b3" ? "/#/operar?destino=mesa&treino=b3" :
  params.get("mesa") === "1" ? "/#/operar?destino=mesa" : "/";
history.replaceState(null, "", "/entrar");
if (!key) {
  message.textContent = "Chave da sessão ausente. Abra o MT5 Plus pelo atalho da área de trabalho.";
} else {
  fetch("/api/session", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ key }) })
    .then(async (response) => {
      if (response.ok) { location.replace(destination); return; }
      const data = await response.json().catch(() => ({}));
      message.textContent = data.error || "Sessão recusada. Abra o MT5 Plus pelo atalho.";
    })
    .catch(() => { message.textContent = "A API do MT5 Plus não respondeu. Abra novamente pelo atalho."; });
}
