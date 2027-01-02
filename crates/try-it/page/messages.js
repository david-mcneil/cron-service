// Lists every request with its answer, and shows one of them in full.

const FILTERS = { all: "all messages", call: "requests to the service", event: "requests to targets" };
const STATUS = { 200: "OK", 400: "Bad Request", 401: "Unauthorized", 403: "Forbidden", 404: "Not Found", 409: "Conflict", 429: "Too Many Requests", 500: "Internal Server Error", 503: "Service Unavailable" };
const MOST_ROWS = 150;

const messages = { filter: "all", shown: null, rows: new Map(), drawnAt: 0 };

const pretty = text => {
  try { return JSON.stringify(JSON.parse(text), null, 2); } catch { return text; }
};

function summary(exchange) {
  const server = `server ${exchange.server + 1}`;
  if (exchange.kind === "call") return `${exchange.tenant ?? "operator"} → ${server}: <code>${escape(exchange.method)} ${escape(exchange.path)}</code>`;
  const host = new URL(exchange.url).host;
  if (exchange.failures) return `${server} → ${host}: a message about failures`;
  if (!exchange.schedule) return `${server} → ${host}: a code to confirm the target`;
  return `${server} → ${host}: <code>${escape(exchange.schedule)}</code>, attempt ${exchange.attempt}`;
}

function ending(exchange) {
  if (exchange.endedAt === null) return ["wait", "waits"];
  if (exchange.kind === "event") {
    const { outcome } = exchange;
    return [exchange.isOk ? "ok" : "no", outcome.status ?? { timed_out: "no answer", refused: "no connection", not_reached: "no connection", cut_off: "server killed" }[outcome]];
  }
  return [exchange.isOk ? "ok" : "no", exchange.status ?? "server killed"];
}

function drawMessages(time) {
  if (time - messages.drawnAt < 180 || $("#messages").hidden) return;
  messages.drawnAt = time;
  const wanted = session.exchanges.filter(e => messages.filter === "all" || e.kind === messages.filter).slice(-MOST_ROWS);
  const list = $("#list"), kept = new Set();
  for (const exchange of wanted) {
    const key = exchange.kind + exchange.id, [style, end] = ending(exchange);
    kept.add(key);
    let row = messages.rows.get(key);
    if (!row) {
      row = make("li", {}, `<button type="button"><time>${clockTime(exchange.at)}</time><span class="what">${summary(exchange)}</span><span class="end"></span></button>`);
      row.firstChild.addEventListener("click", () => showExchange(exchange));
      messages.rows.set(key, row);
      list.prepend(row);
    }
    const last = row.querySelector(".end");
    if (last.textContent !== String(end)) { last.textContent = end; last.className = `end ${style}`; }
    row.firstChild.setAttribute("aria-pressed", messages.shown === exchange);
  }
  for (const [key, row] of messages.rows) if (!kept.has(key)) { row.remove(); messages.rows.delete(key); }
  if (messages.shown) drawExchange(messages.shown);
  else setHtml($("#detail"), `<p class="note">Choose a message to read the request and its answer.</p>`);
}

function showExchange(exchange) {
  messages.shown = exchange;
  messages.drawnAt = 0;
  drawExchange(exchange);
}

function drawExchange(exchange) {
  let request, answer, title;
  if (exchange.kind === "call") {
    title = `${exchange.tenant ?? "The operator"} asks server ${exchange.server + 1}`;
    request = `${exchange.method} ${exchange.path}\n${exchange.key ? `Authorization: Bearer ${exchange.key}\n` : ""}${exchange.body ? `Content-Type: application/json\n\n${pretty(exchange.body)}` : ""}`;
    answer = exchange.endedAt === null ? "No answer yet." : exchange.status ? `${exchange.status} ${STATUS[exchange.status] ?? ""}\n\n${pretty(exchange.answer)}` : "The server was killed before it answered.";
  } else {
    const url = new URL(exchange.url);
    title = `Server ${exchange.server + 1} sends to ${url.host}`;
    const headers = Object.entries(exchange.headers).map(([name, value]) => `${name}: ${value}`).join("\n");
    request = `POST ${url.pathname}\nhost: ${url.host}\n${headers}\n\n${pretty(exchange.body)}`;
    const text = outcomeText(exchange);
    answer = text[0].toUpperCase() + text.slice(1);
    if (exchange.endedAt !== null) answer += `, after ${((exchange.endedAt - exchange.at) / 1000).toFixed(2)} s`;
  }
  setHtml($("#detail"), `<h3>${escape(title)}, ${new Date(exchange.at).toISOString().slice(11, 23)}</h3><pre>${escape(request)}</pre><h3>Answer</h3><pre>${escape(answer)}</pre>`);
}
