// WebSocket único da janela, com assinaturas por tópico (§9.2). Reconecta com recuo e reassina; para tópicos de
// trilha durável pede a retomada pelo último seq recebido. Estado conflável chega como último estado.

const listeners = new Map();      // tópico -> Set(callback)
const lastSeq = new Map();        // tópico durável -> seq
const lastState = new Map();      // tópico conflável -> seq nesta conexão
const status = { connected: false, lastMessage: 0, attempts: 0 };
const statusListeners = new Set();
let socket = null;
let timer = null;
let tapeSeconds = 60;  // Uma fita por janela, inclusive na retomada da conexão.
let marketPace = "standard";
const marketIds = new Map();
const marketTopic = name => /^(quote|depth|tape|watch|chart):/.test(name);
let nextMarketId = 0;

function subscribeTopics(topics) {
  const options = topics.some(name => name.startsWith("tape:")) ? { tape_seconds: tapeSeconds } : {};
  if (topics.some(marketTopic)) {
    options.market_pace = marketPace;
    options.market_id = ++nextMarketId;
    for (const name of topics.filter(marketTopic)) marketIds.set(name, options.market_id);
  }
  send({ op: "subscribe", topics, since: Object.fromEntries(lastSeq), checkpoint: true, ...options });
}

function notifyStatus() { for (const fn of statusListeners) fn({ ...status }); }

function connect() {
  const url = `${location.protocol === "https:" ? "wss" : "ws"}://${location.host}/api/ws`;
  const channel = new WebSocket(url);
  socket = channel;
  channel.addEventListener("open", () => {
    if (socket !== channel) return;
    lastState.clear();
    status.connected = true; status.attempts = 0; notifyStatus();
    if (listeners.size) subscribeTopics([...listeners.keys()]);
  });
  function recover() {
    // Assinar novamente no mesmo canal não muda seu cursor no servidor.
    status.connected = false;
    channel.close(4001, "Lacuna no diário");
    notifyStatus();
  }
  channel.addEventListener("message", (event) => {
    if (socket !== channel || channel.readyState !== WebSocket.OPEN) return;
    let message;
    try { message = JSON.parse(event.data); } catch { return; }
    status.lastMessage = Date.now();
    if (message.type === "checkpoint") {
      if (message.topic === "intents:simulacao" && listeners.has(message.topic) &&
          message.seq !== (lastSeq.get(message.topic) || 0)) recover();
      // O cursor confirmado pelo servidor não substitui eventos ainda não recebidos.
      return;
    }
    if (message.type === "state") {
      if (marketTopic(message.topic) && message.market_id !== marketIds.get(message.topic)) return;
      if (message.topic?.startsWith("tape:") && message.data?.window_seconds !== tapeSeconds) return;
      const previous = lastState.get(message.topic) || 0;
      if (!listeners.has(message.topic) || !Number.isSafeInteger(message.seq) || message.seq <= previous) return;
      lastState.set(message.topic, message.seq);
    }
    if (message.type === "gap") lastSeq.delete(message.topic);
    if (message.type === "event") {
      const previous = lastSeq.get(message.topic) || 0;
      if (!Number.isSafeInteger(message.seq) || (!message.gap && message.seq <= previous)) return;
      // O primeiro lote de atividade pode começar no item mais antigo retido.
      // Para intenções a sequência começa em 1, salvo uma lacuna declarada.
      if (!message.gap && (previous || message.topic === "intents:simulacao") && message.seq !== previous + 1) {
        return recover();
      }
      lastSeq.set(message.topic, message.seq);
    }
    const set = listeners.get(message.topic);
    if (set) for (const fn of set) fn(message);
    // Uma atualização de preço não altera o estado da conexão. Evitar
    // reconstruir o rodapé e anunciar seu conteúdo a cada quadro.
    if (!marketTopic(message.topic)) notifyStatus();
  });
  channel.addEventListener("close", () => {
    if (socket !== channel) return;
    status.connected = false; notifyStatus();
    status.attempts += 1;
    clearTimeout(timer);
    timer = setTimeout(connect, Math.min(15000, 500 * 2 ** Math.min(status.attempts, 5)));
  });
}

function send(message) { if (socket && socket.readyState === WebSocket.OPEN) socket.send(JSON.stringify(message)); }

export function subscribe(topic, callback, { seconds = 60, pace = "standard" } = {}) {
  if (!socket) connect();
  if (!listeners.has(topic)) {
    if (topic.startsWith("tape:")) tapeSeconds = seconds;
    if (topic.startsWith("quote:")) marketPace = pace;
    listeners.set(topic, new Set());
    subscribeTopics([topic]);
  }
  listeners.get(topic).add(callback);
  return () => {
    const set = listeners.get(topic);
    if (!set) return;
    set.delete(callback);
    if (!set.size) {
      listeners.delete(topic);
      lastState.delete(topic);
      marketIds.delete(topic);
      send({ op: "unsubscribe", topics: [topic] });
    }
  };
}

export function onStatus(callback) { statusListeners.add(callback); callback({ ...status }); return () => statusListeners.delete(callback); }
export function start() { if (!socket) connect(); }
