// Draws tenants, servers, targets and the table, and the requests between them.

const $ = selector => document.querySelector(selector);
const escape = text => String(text).replace(/[&<>"]/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" })[c]);
const colour = name => getComputedStyle(document.documentElement).getPropertyValue(name).trim();
const serverColour = server => `--s${server % 6}`;
const MOST_SERVERS = 6;

function make(tag, attributes = {}, html = "") {
  const element = document.createElement(tag);
  for (const [name, value] of Object.entries(attributes)) {
    if (name.startsWith("on")) element.addEventListener(name.slice(2), value);
    else element.setAttribute(name, value);
  }
  element.innerHTML = html;
  return element;
}

// Writes only what has changed, so that the browser does not lay out the page again.
function setHtml(element, html) {
  if (element.shown !== html) { element.innerHTML = html; element.shown = html; }
}

let toastTimer = 0;
function say(text) {
  $("#toast").textContent = text;
  $("#toast").classList.add("shown");
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => $("#toast").classList.remove("shown"), 3500);
}

const card = (kind, id) => $(`#${kind}-${id}`);
const hostId = host => host.replace(".", "-");

function buildStage() {
  $("#tenants .cards").replaceChildren(...TENANTS.map(tenant =>
    make("div", { class: "card", id: `tenant-${tenant}` }, `<div class="name">${tenant}</div><div class="state"></div>`)));
  $("#servers .cards").replaceChildren();
  $("#targets .cards").replaceChildren(...session.targets.map(({ host }) => {
    const options = Object.entries(BEHAVIOURS).map(([key, { name }]) => `<option value="${key}">${name}</option>`);
    const element = make("div", { class: "card", id: `target-${hostId(host)}` },
      `<div class="name">${host}</div><div class="state"></div><select aria-label="How ${host} behaves">${options.join("")}</select>`);
    element.querySelector("select").addEventListener("change", event => setTarget(host, event.target.value));
    element.querySelector(".state").addEventListener("click", async ({ target }) => {
      const { step, tenant } = target.dataset, { url } = session.targets.find(target => target.host === host);
      if (step === "send") report([await sendCode(tenant, url)]);
      if (step === "return") report([await confirmCode(tenant, url)]);
    });
    return element;
  }));
  $("#shards").replaceChildren(...session.view.shards.map(() => make("i")));
  packets.length = 0;
}

function serverCard(number) {
  const element = make("div", { class: "card", id: `server-${number}`, style: `border-left-color:var(${serverColour(number)})` },
    `<div class="name">Server ${number + 1}<span class="buttons"><button type="button" title="Ask it to stop. It hands its shards over first.">Stop</button><button type="button" title="End it at once, as in a crash">Kill</button></span></div><div class="state"></div>`);
  const [stop, kill] = element.querySelectorAll("button");
  stop.addEventListener("click", () => command({ do: "stop_server", server: number }));
  kill.addEventListener("click", () => command({ do: "kill_server", server: number }));
  return element;
}

let sample = { at: 0, reads: 0, writes: 0, text: "" };
function drawStage() {
  const { view } = session;
  const withWork = view.schedules.filter(s => s.state === "scheduled" || s.state === "delivering");
  for (const tenant of TENANTS) {
    const count = withWork.filter(s => s.tenant === tenant).length;
    const text = count === 1 ? "1 schedule with work left" : `${count || "no"} schedules with work left`;
    setHtml(card("tenant", tenant).querySelector(".state"), text);
  }
  view.servers.forEach((server, number) => {
    if (!card("server", number)) $("#servers .cards").append(serverCard(number));
    const element = card("server", number), polled = view.shards.filter(s => s === number).length;
    const { waiting, delivering } = server.load;
    const texts = {
      runs: `polls ${polled} of ${view.shards.length} shards<br>${delivering} in delivery, ${waiting} waiting`,
      stops: `hands over its shards, ${polled} left<br>${delivering} in delivery`,
      stopped: "has stopped",
      killed: polled ? `was killed, and still has the leases on ${polled} shards` : "was killed",
    };
    setHtml(element.querySelector(".state"), texts[server.state]);
    element.classList.toggle("gone", server.state === "killed" || server.state === "stopped");
    const [stop, kill] = element.querySelectorAll("button");
    stop.disabled = server.state !== "runs";
    kill.disabled = server.state !== "runs" && server.state !== "stops";
  });
  $("#add").disabled = view.servers.length >= MOST_SERVERS;
  for (const { host, url, behaviour } of session.targets) {
    const element = card("target", hostId(host));
    const tenants = TENANTS.filter(tenant => isRegistered(tenant, url));
    let text = tenants.length === TENANTS.length ? "registered by all tenants" : tenants.length ? `registered by ${tenants.join(" and ")}` : "not registered";
    const { tenant } = chosen, code = codeFor(tenant, url);
    if (!tenants.includes(tenant)) {
      text += code ? `<br>It got the code <code>${escape(code.slice(0, 8))}…</code> <button type="button" data-step="return" data-tenant="${tenant}">Return it as ${tenant}</button>`
        : `<br><button type="button" data-step="send" data-tenant="${tenant}">Register it for ${tenant}</button>`;
    }
    setHtml(element.querySelector(".state"), text);
    element.querySelector("select").value = behaviour;
  }
  const cells = $("#shards").children, byShard = new Map();
  for (const { shard, name } of withWork) byShard.set(shard, [...(byShard.get(shard) ?? []), name]);
  view.shards.forEach((server, shard) => {
    const names = byShard.get(shard) ?? [], key = `${server}|${names}`;
    if (cells[shard].key === key) return;
    cells[shard].key = key;
    cells[shard].style.background = server === null ? "" : `var(${serverColour(server)})`;
    cells[shard].className = names.length ? "has" : "";
    const polled = server === null ? "nobody polls it" : `polled by server ${server + 1}`;
    cells[shard].title = `Shard ${shard}: ${polled}${names.length ? `; lists ${names.slice(0, 5).join(", ")}${names.length > 5 ? " and more" : ""}` : ""}`;
  });
  $("#store").value = view.store;
  if (view.now - sample.at >= 1000 || view.now < sample.at) {
    const reads = view.servers.reduce((sum, s) => sum + s.reads, 0), writes = view.servers.reduce((sum, s) => sum + s.writes, 0);
    const seconds = (view.now - sample.at) / 1000;
    const text = seconds > 0 && seconds < 1e6 && reads >= sample.reads ? `${Math.round((reads - sample.reads) / seconds)} reads and ${Math.round((writes - sample.writes) / seconds)} writes a second` : "";
    sample = { at: view.now, reads, writes, text };
    setHtml($("#calls"), text);
  }
}

// Requests on their way, as dots that take real time and not simulated time.
const packets = [];
const MOST_PACKETS = 70, TRAVEL = 480;

function travel(from, to, colourName, delay = 0, shape = "dot") {
  if (packets.length < MOST_PACKETS && from && to) {
    packets.push({ from, to, colourName, shape, start: performance.now() + delay });
  }
}

function animate(exchange, hasEnded) {
  const server = card("server", exchange.server), table = $("#shards");
  const answered = exchange.isOk ? "--good" : "--bad";
  if (exchange.kind === "call") {
    const tenant = card("tenant", exchange.tenant);
    if (!hasEnded) return travel(tenant, server, "--ink");
    if (exchange.isOk && exchange.method !== "GET") travel(server, table, "--ink", TRAVEL);
    return travel(server, tenant, answered, TRAVEL * 1.6, exchange.isOk ? "dot" : "cross");
  }
  const target = card("target", hostId(new URL(exchange.url).host));
  if (!hasEnded) {
    clock.lastEvent = exchange.at;
    if (exchange.schedule) travel(table, server, serverColour(exchange.server));
    return travel(server, target, serverColour(exchange.server), exchange.schedule ? TRAVEL * 0.8 : TRAVEL);
  }
  clock.lastEvent = exchange.endedAt;
  if (exchange.outcome === "cut_off") return;
  travel(target, server, answered, TRAVEL * 1.8, exchange.isOk ? "dot" : "cross");
}

// The point of an element that is nearest to another one.
function edge(element, other, frame) {
  const a = element.getBoundingClientRect(), b = other.getBoundingClientRect();
  const x = Math.min(Math.max((b.left + b.right) / 2, a.left), a.right), y = Math.min(Math.max((b.top + b.bottom) / 2, a.top), a.bottom);
  const isBeside = b.left >= a.right || b.right <= a.left;
  return { x: (isBeside ? x : Math.min(x, a.right - 40)) - frame.left, y: (isBeside ? (a.top + a.bottom) / 2 : y) - frame.top };
}

function fit(canvas, height) {
  const scale = devicePixelRatio || 1, width = canvas.clientWidth;
  if (canvas.width !== Math.round(width * scale) || canvas.height !== Math.round(height * scale)) {
    canvas.width = Math.round(width * scale);
    canvas.height = Math.round(height * scale);
  }
  const drawing = canvas.getContext("2d");
  drawing.setTransform(scale, 0, 0, scale, 0, 0);
  drawing.clearRect(0, 0, width, height);
  return drawing;
}

// Says what goes from one column to the next.
function drawWays(drawing, frame) {
  const columns = ["#tenants", "#servers", "#targets"].map(name => $(name).getBoundingClientRect());
  drawing.strokeStyle = drawing.fillStyle = colour("--mut");
  drawing.lineWidth = 1.3; drawing.font = "11px -apple-system,BlinkMacSystemFont,Segoe UI,Roboto,Helvetica,Arial,sans-serif"; drawing.textAlign = "center";
  ["requests", "events"].forEach((name, n) => {
    const left = columns[n].right - frame.left + 6, right = columns[n + 1].left - frame.left - 6, y = 24;
    if (right - left < 40) return; // The columns are below each other.
    drawing.beginPath();
    drawing.moveTo(left, y); drawing.lineTo(right, y); drawing.moveTo(right - 6, y - 4); drawing.lineTo(right, y); drawing.lineTo(right - 6, y + 4);
    drawing.stroke();
    drawing.fillText(name, (left + right) / 2, y - 7);
  });
}

function drawPackets(time) {
  const canvas = $("#packets"), frame = $("#stage").getBoundingClientRect();
  const drawing = fit(canvas, frame.height);
  drawWays(drawing, frame);
  for (let n = packets.length - 1; n >= 0; n--) {
    const { from, to, colourName, shape, start } = packets[n], part = (time - start) / TRAVEL;
    if (part >= 1 || !from.isConnected) { packets.splice(n, 1); continue; }
    if (part < 0) continue;
    const a = edge(from, to, frame), b = edge(to, from, frame), smooth = part * part * (3 - 2 * part);
    const at = p => ({ x: a.x + (b.x - a.x) * p, y: a.y + (b.y - a.y) * p });
    const tail = at(Math.max(0, smooth - 0.16)), head = at(smooth);
    drawing.strokeStyle = drawing.fillStyle = colour(colourName);
    drawing.lineWidth = 3; drawing.lineCap = "round"; drawing.globalAlpha = 0.45;
    drawing.beginPath(); drawing.moveTo(tail.x, tail.y); drawing.lineTo(head.x, head.y); drawing.stroke();
    drawing.globalAlpha = 1;
    drawing.beginPath();
    if (shape === "cross") {
      for (const [dx, dy] of [[1, 1], [1, -1]]) { drawing.moveTo(head.x - 5 * dx, head.y - 5 * dy); drawing.lineTo(head.x + 5 * dx, head.y + 5 * dy); }
      drawing.stroke();
    } else { drawing.arc(head.x, head.y, 5.5, 0, 7); drawing.fill(); }
  }
}
