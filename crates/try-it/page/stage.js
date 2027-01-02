// Draws tenants, servers, targets and the table, and the requests between them.

const $ = selector => document.querySelector(selector);
const escape = text => String(text).replace(/[&<>"]/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" })[c]);
const color = name => getComputedStyle(document.documentElement).getPropertyValue(name).trim();
const serverColor = server => `--s${server % 6}`;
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

function thingCard(kind, id, shown) {
  return make("button", { type: "button", class: "card", id: `${kind}-${kind === "target" ? hostId(id) : id}`, onclick: () => pick(kind, id) }, shown);
}

function buildStage() {
  $("#tenants .cards").replaceChildren(...TENANTS.map(tenant => thingCard("tenant", tenant, `<span class="name">${tenant}</span><span class="state"></span>`)));
  $("#servers .cards").replaceChildren();
  $("#targets .cards").replaceChildren(...session.targets.map(({ host }) => thingCard("target", host, `<span class="name">${host}</span><span class="state"></span>`)));
  $("#shards").replaceChildren(...session.view.shards.map(() => make("i")));
  packets.length = 0;
  drawStage();
}

function serverCard(number) {
  const colors = `background:var(${serverColor(number)});color:var(--on${number % 6})`;
  return thingCard("server", number, `<span class="number" style="${colors}">${number + 1}</span><span class="name">Server ${number + 1}</span><span class="state"></span>`);
}

function serverText(number) {
  const { view } = session, { state, load } = view.servers[number], polled = view.shards.filter(s => s === number).length;
  return {
    runs: load.delivering ? `sends ${load.delivering}${load.waiting ? `, ${load.waiting} wait` : ""}` : `polls ${polled} of ${view.shards.length} shards`,
    stops: `hands over its shards, ${polled} left`,
    stopped: "has stopped",
    killed: polled ? `killed, still has ${polled} leases` : "was killed",
  }[state];
}

function networkText(number) {
  const lost = session.targets.map(target => target.host).filter(host => !isReached(number, host));
  if (!lost.length || !isAlive(number)) return "";
  return `<br><span class="no">cannot reach ${lost.length === session.targets.length ? "any target" : list(lost)}</span>`;
}

function targetText({ host, url, behavior }) {
  if (session.blocked.has(host)) return "blocked by the operator";
  if (!TENANTS.some(tenant => isRegistered(tenant, url))) return "not registered yet";
  const running = session.view.servers.filter(s => s.state === "runs"), paused = running.filter(s => s.paused.some(([, paused]) => paused === host));
  return BEHAVIORS[behavior].state + (paused.length ? `<br>paused by ${paused.length} of ${running.length} servers` : "");
}

let sample = { at: 0, reads: 0, writes: 0, text: "" };
function drawStage() {
  const { view } = session;
  const withWork = view.schedules.filter(s => s.state === "scheduled" || s.state === "delivering");
  for (const tenant of TENANTS) {
    const count = withWork.filter(s => s.tenant === tenant).length;
    setHtml(card("tenant", tenant).querySelector(".state"), count === 1 ? "1 schedule" : `${count || "no"} schedules`);
  }
  view.servers.forEach((server, number) => {
    if (!card("server", number)) $("#servers .cards").append(serverCard(number));
    setHtml(card("server", number).querySelector(".state"), serverText(number) + networkText(number));
    card("server", number).classList.toggle("gone", server.state === "killed" || server.state === "stopped");
  });
  $("#add").hidden = view.servers.length >= MOST_SERVERS;
  for (const target of session.targets) {
    const state = card("target", hostId(target.host)).querySelector(".state");
    setHtml(state, targetText(target));
    state.classList.toggle("no", target.behavior !== "ok" && target.behavior !== "slow");
  }
  setHtml($("#store .state"), { works: "what all servers share", slow: "is slow", fails: "fails" }[view.store]);
  $("#store .state").classList.toggle("no", view.store === "fails");
  const cells = $("#shards").children, byShard = new Map();
  for (const { shard, name } of withWork) byShard.set(shard, [...(byShard.get(shard) ?? []), name]);
  view.shards.forEach((server, shard) => {
    const names = byShard.get(shard) ?? [], key = `${server}|${names}`;
    if (cells[shard].key === key) return;
    cells[shard].key = key;
    cells[shard].style.background = server === null ? "" : `var(${serverColor(server)})`;
    cells[shard].className = names.length ? "has" : "";
    const polled = server === null ? "nobody polls it" : `polled by server ${server + 1}`;
    cells[shard].title = `Shard ${shard}: ${polled}${names.length ? `; lists ${names.slice(0, 5).join(", ")}${names.length > 5 ? " and more" : ""}` : ""}`;
  });
  if (view.now - sample.at >= 1000 || view.now < sample.at) {
    const reads = view.servers.reduce((sum, s) => sum + s.reads, 0), writes = view.servers.reduce((sum, s) => sum + s.writes, 0);
    const seconds = (view.now - sample.at) / 1000;
    const text = seconds > 0 && seconds < 1e6 && reads >= sample.reads ? `${Math.round((reads - sample.reads) / seconds)} reads and ${Math.round((writes - sample.writes) / seconds)} writes a second` : "";
    sample = { at: view.now, reads, writes, text };
    setHtml($("#calls"), text);
  }
}

// Requests on their way, as dots that take real time and not simulated time. One that
// is lost becomes a cross halfway.
const packets = [];
const MOST_PACKETS = 70, TRAVEL = 480;

function travel(from, to, colorName, delay = 0, shape = "dot") {
  if (packets.length < MOST_PACKETS && from && to) {
    packets.push({ from, to, colorName, shape, start: performance.now() + delay });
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
  const { host } = new URL(exchange.url), target = card("target", hostId(host));
  if (!hasEnded) {
    clock.lastEvent = exchange.at;
    const isFromTable = exchange.schedule || exchange.failures;
    if (isFromTable) travel(table, server, serverColor(exchange.server));
    return travel(server, target, serverColor(exchange.server), isFromTable ? TRAVEL * 0.8 : TRAVEL, isReached(exchange.server, host) ? "dot" : "lost");
  }
  clock.lastEvent = exchange.endedAt;
  if (exchange.outcome === "cut_off" || exchange.outcome === "not_reached") return;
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
  drawing.strokeStyle = drawing.fillStyle = color("--mut");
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
    const { from, to, colorName, shape, start } = packets[n], part = (time - start) / TRAVEL;
    if (part >= 1 || !from.isConnected) { packets.splice(n, 1); continue; }
    if (part < 0) continue;
    const isLost = shape === "lost" && part > 0.5, way = isLost ? 0.5 : part;
    const a = edge(from, to, frame), b = edge(to, from, frame), smooth = way * way * (3 - 2 * way);
    const at = p => ({ x: a.x + (b.x - a.x) * p, y: a.y + (b.y - a.y) * p });
    const tail = at(Math.max(0, smooth - 0.16)), head = at(smooth);
    drawing.strokeStyle = drawing.fillStyle = color(isLost ? "--bad" : colorName);
    drawing.lineWidth = 3; drawing.lineCap = "round"; drawing.globalAlpha = 0.45;
    drawing.beginPath(); drawing.moveTo(tail.x, tail.y); drawing.lineTo(head.x, head.y); drawing.stroke();
    drawing.globalAlpha = 1;
    drawing.beginPath();
    if (shape === "cross" || isLost) {
      for (const [dx, dy] of [[1, 1], [1, -1]]) { drawing.moveTo(head.x - 5 * dx, head.y - 5 * dy); drawing.lineTo(head.x + 5 * dx, head.y + 5 * dy); }
      drawing.stroke();
    } else { drawing.arc(head.x, head.y, 5.5, 0, 7); drawing.fill(); }
  }
}
