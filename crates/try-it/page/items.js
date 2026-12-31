// Shows everything that is stored in the table: the items, and what the indexes list.

// What each attribute holds. A test checks that none is missing.
const MEANS = {
  schedule: "What was accepted, as JSON. Only an update by the tenant changes it.",
  progress: "State, attempts and last error, as JSON. During an attempt, also the claim.",
  inputKey: "The sort key of the input, which has an item of its own.",
  tenant: "The tenant. Three of the indexes are divided by it.",
  targetHost: "The host that the event goes to. The due index has it too, for the limit on each target.",
  dueShard: "The part of the due index that lists the schedule.",
  dueAt: "When a server has to look at the schedule next. Only while there is work left.",
  unfinishedSince: "The same as createdAt, but only while there is work left.",
  failedOrder: "When it failed, as a negative number, so that the latest failure comes first.",
  expiresAt: "When the store may delete the item, in seconds.",
  createdAt: "When it was created. No later write changes it.",
  state: "The state, for people who look at the table.",
  input: "The input of the event.",
  leaseOwner: "The server that polls the shard.",
  leaseUntil: "When the lease runs out, unless the server renews it.",
  runningSince: "When the server started.",
  keyTenant: "The tenant that the key belongs to.",
  targetUrl: "The URL. It covers all paths below it.",
  codeHash: "The hash of the code that was sent there. A confirmed target has none.",
  host: "The host that the rule is about, with all names below it.",
  hostAccess: "Whether events may go there.",
};

const startsWith = text => item => item.partition.startsWith(text);
const KINDS = {
  schedules: { name: "Schedules", has: startsWith("schedule~"), about: "One item for each schedule. It has everything about the schedule, apart from a large input." },
  inputs: { name: "Large inputs", has: startsWith("input~"), about: "An input of more than 4 KB has an item of its own. To get one, create a schedule with a large input." },
  shards: { name: "Shard leases", has: item => item.sort.startsWith("shard"), about: "One item for each shard, with the server that may poll it at the moment. The server renews the lease as long as it runs." },
  servers: { name: "Running servers", has: item => item.partition === "servers" && item.sort.startsWith("server"), about: "The servers that run. Each works out from this list how many shards it should have." },
  keys: { name: "API keys", has: startsWith("api-keys~"), about: "The hash of every API key, with its tenant. The key itself is not stored." },
  targets: { name: "Registered targets", has: startsWith("targets~"), about: "The URLs that tenants have registered. A target that has not returned its code yet has codeHash and expiresAt." },
  hosts: { name: "Rules for hosts", has: startsWith("hosts"), about: "The hosts that the operator has blocked or allowed. To get one, block mail.example." },
};
const INDEXES = {
  due: "What a poll reads: for each shard, the schedules that have work left, the earliest first.",
  failed: "The failed schedules of each tenant, the latest first.",
  created: "All schedules of each tenant, the oldest first.",
  unfinished: "The schedules of each tenant that have work left. A server counts them when the tenant creates another.",
};
const TIMES = ["createdAt", "dueAt", "unfinishedSince", "failedOrder", "leaseUntil", "runningSince"];
const MOST_ITEMS = 300, LOOK_AFTER = 250; // Milliseconds of real time.

const explorer = {
  kind: "schedules",  // One of KINDS or INDEXES.
  chosen: null,       // The key of an item, as `idOf` writes it.
  contents: null,     // What the last look found.
  now: null,          // The chosen item at the last look.
  before: null,       // The same item in the last version that was different.
  rows: new Map(),
  commands: null,     // How many there had been at the last look.
  drawnAt: 0,
};

const inOrder = new Intl.Collator("en", { numeric: true }).compare;
const idOf = (partition, sort) => `${partition} ${sort}`;
const day = time => new Date(time).toLocaleDateString("en-GB", { weekday: "short", day: "numeric", month: "short", year: "numeric", timeZone: "UTC" });
const exactClock = time => new Date(time).toISOString().slice(11, 23);
const exactTime = time => `${day(time)}, ${exactClock(time)}`;
const shorten = text => text.replace(/([0-9a-f]{8})[0-9a-f]{24,}/g, "$1…");
const serverWith = id => { const n = session.view.servers.findIndex(s => s.id === id); return n < 0 ? "unknown" : `server ${n + 1}`; };

function readable(name, value) {
  if (TIMES.includes(name)) return exactTime(Math.abs(value));
  if (name === "expiresAt") return exactTime(value * 1000);
  if (name === "leaseOwner") return serverWith(value);
  return "";
}

// The item that an attribute leads to, if there is one.
function leadsTo(item, name, value) {
  if (name === "dueShard") return ["servers", `shard${pad(value)}`];
  if (name === "leaseOwner") return ["servers", `server${value}`];
  if (name === "inputKey") return [item.partition.replace("schedule~", "input~"), value];
  return null;
}

function forgetItems() {
  Object.assign(explorer, { kind: "schedules", chosen: null, contents: null, now: null, before: null, commands: null });
}

function drawAgain() {
  explorer.drawnAt = 0;
  explorer.commands = null;
}

function showKind(kind) {
  Object.assign(explorer, { kind, chosen: null, now: null, before: null });
  $("#entries").scrollTop = 0;
  drawAgain();
}

// Shows an item, and keeps the list if the item is in it.
function chooseItem(partition, sort) {
  const id = idOf(partition, sort);
  if (id !== explorer.chosen) Object.assign(explorer, { chosen: id, now: null, before: null });
  if (!(explorer.kind in INDEXES && partition.startsWith("schedule~"))) {
    explorer.kind = Object.keys(KINDS).find(kind => KINDS[kind].has({ partition, sort }));
  }
  drawAgain();
}

function goToItem(partition, sort) {
  chooseItem(partition, sort);
  const isCalm = matchMedia("(prefers-reduced-motion: reduce)").matches;
  $("#items").scrollIntoView({ behavior: isCalm ? "auto" : "smooth" });
}

const goToSchedule = ({ tenant, name }) => goToItem(`schedule~${tenant}~${name}`, "schedule");

// The rows of the list: an item each, with what stands before and after its key.
function listed() {
  const { contents, kind } = explorer;
  if (kind in INDEXES) {
    const index = contents.indexes.find(index => index.name === kind);
    return index.entries.map(({ partition, sort, item }) =>
      ({ item, before: kind === "due" ? `shard ${partition}` : partition, after: clockTime(Math.abs(sort)) }));
  }
  const endOf = { schedules: a => a.state, shards: a => serverWith(a.leaseOwner), servers: a => `since ${clockTime(a.runningSince)}`, keys: a => a.keyTenant, targets: a => (a.codeHash ? "not confirmed" : "confirmed"), hosts: a => a.hostAccess, inputs: a => `${a.input.length} characters` };
  const rows = contents.items.filter(KINDS[kind].has).map(({ partition, sort, attributes }) =>
    ({ item: [partition, sort], before: kind === "servers" ? serverWith(sort.slice(6)) : "", after: endOf[kind](attributes) }));
  return rows.sort((a, b) => inOrder(a.before + a.item[0], b.before + b.item[0]) || inOrder(a.item[1], b.item[1]));
}

function drawEntries(rows) {
  const list = $("#entries"), kept = new Set();
  rows.slice(0, MOST_ITEMS).forEach(({ item, before, after }, n) => {
    const id = idOf(...item);
    kept.add(id);
    let row = explorer.rows.get(id);
    if (!row) {
      row = make("li", {}, `<button type="button"></button>`);
      row.firstChild.addEventListener("click", () => chooseItem(...item));
      explorer.rows.set(id, row);
    }
    const key = item[1] === "schedule" ? item[0] : `${item[0]} / ${shorten(item[1])}`;
    setHtml(row.firstChild, `<span class="before">${escape(before)}</span><code>${escape(key)}</code><span class="end">${escape(after)}</span>`);
    row.firstChild.setAttribute("aria-pressed", id === explorer.chosen);
    if (list.children[n] !== row) list.insertBefore(row, list.children[n] ?? null);
  });
  for (const [id, row] of explorer.rows) if (!kept.has(id)) { row.remove(); explorer.rows.delete(id); }
  const more = rows.length - kept.size;
  setHtml($("#more"), rows.length === 0 ? "There is none at the moment." : more > 0 ? `And ${more} more.` : "");
}

const isObject = value => value !== null && typeof value === "object" && !Array.isArray(value);
const oneLine = value => isObject(value)
  ? `{${Object.entries(value).map(([name, value]) => `${JSON.stringify(name)}: ${oneLine(value)}`).join(", ")}}`
  : JSON.stringify(value);

// Lines of JSON. What fits in one line stays in one.
function linesOf(value, name = "", depth = 0) {
  const space = "  ".repeat(depth), line = space + name + oneLine(value);
  if (!isObject(value) || (depth > 0 && line.length < 76)) return [line];
  const inner = Object.entries(value).map(([name, value]) => linesOf(value, `${JSON.stringify(name)}: `, depth + 1));
  for (const lines of inner.slice(0, -1)) lines.push(`${lines.pop()},`);
  return [`${space}${name}{`, ...inner.flat(), `${space}}`];
}

// JSON with the lines marked that the version before did not have.
function drawJson(text, before) {
  const known = before === undefined ? null : new Set(before && linesOf(JSON.parse(before)));
  const lines = linesOf(JSON.parse(text)).map(line => {
    const times = [...line.matchAll(/: (\d{13})\b/g)].map(([, time]) => exactClock(Number(time)));
    const html = known === null || known.has(line) ? escape(line) : `<mark>${escape(line)}</mark>`;
    return html + (times.length ? `<i>  ${times.join(", ")}</i>` : "");
  });
  return `<pre>${lines.join("\n")}</pre>`;
}

function drawAttribute(item, name, before) {
  const value = item.attributes[name], old = before?.attributes[name];
  if (value === undefined) return `<tr class="gone"><th><code>${name}</code></th><td><mark>removed</mark> It was <code>${escape(readable(name, old) || shorten(String(old)))}</code>.</td></tr>`;
  const isJson = name === "schedule" || name === "progress", hasChanged = before && old !== value;
  let html = isJson ? drawJson(value, hasChanged ? old ?? "" : undefined) : name === "input" ? `<pre>${escape(value)}</pre>` : `<code>${escape(value)}</code>`;
  if (hasChanged && !isJson) html = `<mark>${html}</mark>`;
  const text = readable(name, value), to = leadsTo(item, name, value);
  if (text) html += ` <span class="readable">${escape(text)}</span>`;
  if (hasChanged && !isJson) html += old === undefined ? " (new)" : ` (was ${escape(TIMES.includes(name) ? exactClock(Math.abs(old)) : readable(name, old) || shorten(String(old)))})`;
  if (to) html += ` <button type="button" data-partition="${escape(to[0])}" data-sort="${escape(to[1])}">${name === "dueShard" ? "see its lease" : "see it"}</button>`;
  return `<tr><th><code>${name}</code></th><td>${html}<span class="note">${MEANS[name] ?? ""}</span></td></tr>`;
}

function drawItem() {
  const { contents, chosen, before, now: item } = explorer;
  if (!item) return setHtml($("#item"), `<p class="note">Choose an item to see its attributes.</p>`);
  const isStored = contents.items.some(({ partition, sort }) => idOf(partition, sort) === chosen);
  const names = [...new Set([...Object.keys(item.attributes), ...Object.keys(before?.attributes ?? {})])].sort();
  const order = ["schedule", "progress"]; // They are long, so they come last.
  names.sort((a, b) => order.indexOf(a) - order.indexOf(b));
  let text = isStored ? "" : `<p class="no">This item is no longer in the table. This is what it had at the end.</p>`;
  if (item.partition.startsWith("schedule~")) {
    const indexes = contents.indexes.filter(index => index.entries.some(entry => idOf(...entry.item) === chosen));
    text += `<p>Indexes that list it: ${indexes.map(({ name }) => `<button type="button" data-index="${name}">${name}</button>`).join(" ") || "none"}</p>`;
  }
  if (before) text += `<p class="note">Marked is what has changed since version ${escape(before.version)}.</p>`;
  setHtml($("#item"), `${text}<table>
    <tr><th><code>_pk</code></th><td><code>${escape(item.partition)}</code></td></tr>
    <tr><th><code>_sk</code></th><td><code>${escape(item.sort)}</code></td></tr>
    <tr><th><code>_version</code></th><td><code>${escape(item.version)}</code><span class="note">New with every write. A write names the version that it expects, and fails if another server was faster.</span></td></tr>
    ${names.map(name => drawAttribute(item, name, before)).join("")}</table>`);
}

function drawKinds() {
  const { contents, kind } = explorer;
  const counts = { ...Object.fromEntries(Object.entries(KINDS).map(([kind, { has }]) => [kind, contents.items.filter(has).length])), ...Object.fromEntries(contents.indexes.map(index => [index.name, index.entries.length])) };
  for (const button of document.querySelectorAll("#kinds button")) {
    setHtml(button.querySelector("small"), String(counts[button.dataset.kind]));
    button.setAttribute("aria-pressed", button.dataset.kind === kind);
  }
  setHtml($("#about"), escape(KINDS[kind]?.about ?? INDEXES[kind]));
}

// Looks at the table a few times a second, if somebody can see it and something
// can have changed.
function drawItems(time) {
  if (time - explorer.drawnAt < LOOK_AFTER || explorer.commands === session.commands) return;
  const { top, bottom } = $("#items").getBoundingClientRect();
  if (top > innerHeight || bottom < 0) return;
  explorer.drawnAt = time;
  explorer.commands = session.commands;
  explorer.contents = command({ do: "look" }).contents;
  const rows = listed();
  explorer.chosen ??= rows.length ? idOf(...rows[0].item) : null;
  const item = explorer.contents.items.find(({ partition, sort }) => idOf(partition, sort) === explorer.chosen);
  if (item && item.version !== explorer.now?.version) Object.assign(explorer, { before: explorer.now, now: item });
  drawKinds(); drawEntries(rows); drawItem();
}

function buildItems() {
  const chip = ([kind, name]) => `<button type="button" data-kind="${kind}">${name} <small></small></button>`;
  $("#kinds").innerHTML = `<div class="row"><span>Items</span><div class="chips">${Object.entries(KINDS).map(([kind, { name }]) => chip([kind, name])).join("")}</div></div>
    <div class="row"><span>Indexes</span><div class="chips">${Object.keys(INDEXES).map(name => chip([name, name])).join("")}</div></div>`;
  $("#kinds").addEventListener("click", event => {
    const kind = event.target.closest("button")?.dataset.kind;
    if (kind) showKind(kind);
  });
  $("#item").addEventListener("click", event => {
    const { index, partition, sort } = event.target.closest("button")?.dataset ?? {};
    if (partition) chooseItem(partition, sort);
    if (index) { explorer.kind = index; drawAgain(); }
  });
  $("#look").onclick = () => $("#items").scrollIntoView({ behavior: "smooth" });
  $("#shards").addEventListener("click", event => {
    const shard = [...$("#shards").children].indexOf(event.target);
    if (shard >= 0) goToItem("servers", `shard${pad(shard)}`);
  });
}
