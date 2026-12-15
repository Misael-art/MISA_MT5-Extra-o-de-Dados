import { api, ApiError, toast } from "./core.js";

// Uma única submissão. Ao reconectar, consultar o mesmo ID, inclusive após pausa longa.
export async function runIndividual(path, body) {
  let id;
  try {
    ({ id } = await api(path + "?background=true", { method: "POST", body }));
  } catch (error) {
    if (error instanceof ApiError) throw error;
  }
  if (!id) throw new Error("Sem confirmação do pedido. Confira o monitor e os resultados individuais antes de repetir.");
  let disconnected = false;
  for (;;) {
    await new Promise(resolve => setTimeout(resolve, disconnected ? 1800 : 700));
    try {
      const result = await api("/api/backtests/individuals/" + id, { signal: AbortSignal.timeout(30000) });
      if (result.state === "running") { disconnected = false; continue; }
      if (result.run || result.view) {
        window.dispatchEvent(new Event("individual-update"));
        return result;
      }
    } catch (error) {
      if (error instanceof ApiError && error.status < 500) throw error;
    }
    if (!disconnected) toast("Reconectando ao teste individual. O pedido já foi registrado.", "warn");
    disconnected = true;
  }
}
