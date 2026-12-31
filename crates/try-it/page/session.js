// What the page knows about the simulated world, and everything it can do to it.
//
// All commands go through `command`, which also turns what happened since the last
// one into exchanges: one request each, with its answer.

const TENANTS = ["acme", "globex", "initech"];
const START = Date.UTC(2027, 0, 4, 11, 59, 0); // A Monday.
const MOST_EXCHANGES = 600;

const session = {
  service: null,      // Runs a command, see world.js.
  view: null,         // The last answer of the service.
  exchanges: [],      // Oldest first. `kind` is "call" (to the API) or "event".
  open: new Map(),    // Those without an answer, by kind and ID.
  requests: new Map(),// The body that each schedule was created with, by name.
  planned: new Map(), // By schedule: its latest times to be looked at.
  registered: new Set(), // "tenant url", for those that are confirmed.
  codes: new Map(),   // The codes that targets got, by "tenant url".
  targets: [],
  listeners: [],      // Called with every new or ended exchange.
  lastId: 0,
  commands: 0,        // How many there were that can have changed something.
  names: 0,
};

const pad = number => String(number).padStart(2, "0");
const clockTime = at => new Date(at).toISOString().slice(11, 19);
const minuteOf = at => new Date(at).toISOString().slice(0, 16) + ":00";
const nextMinute = (from = session.view.now, more = 0) => (Math.floor(from / 60000) + 1 + more) * 60000;

function command(what) {
  if (what.do !== "look") session.commands++;
  const view = session.service(what);
  for (const happening of view.happenings) note(happening);
  for (const schedule of view.schedules) {
    if (schedule.state !== "scheduled") continue;
    const times = session.planned.get(schedule.name) ?? [];
    if (times.at(-1)?.at !== schedule.at) {
      // An update can move a run that has not started.
      if (times.at(-1)?.at > view.now) times.pop();
      times.push({ at: schedule.at, isRetry: schedule.attempts > 0 });
      if (times.length > 200) times.shift();
    }
    session.planned.set(schedule.name, times);
  }
  session.view = view;
  return view;
}

function note(happening) {
  const { kind, id, at } = happening;
  if (kind === "sent") {
    const headers = Object.fromEntries(happening.headers);
    if (!headers["x-schedule-name"]) session.codes.set(`${session.asking} ${happening.url}`, JSON.parse(happening.body).Code);
    add("event", id, {
      at, server: happening.server, url: happening.url, headers, body: happening.body,
      schedule: headers["x-schedule-name"], attempt: Number(headers["x-schedule-attempt"] ?? 1),
    });
  } else if (kind === "ended") {
    end("event", id, at, { outcome: happening.outcome, isOk: happening.outcome.status >= 200 && happening.outcome.status < 300 });
  } else if (kind === "answered") {
    end("call", id, at, { status: happening.status, answer: happening.body, isOk: happening.status < 300 });
  } else if (kind === "unanswered") {
    end("call", id, at, { isOk: false });
  }
}

function add(kind, id, exchange) {
  Object.assign(exchange, { kind, id, endedAt: null });
  session.exchanges.push(exchange);
  if (session.exchanges.length > MOST_EXCHANGES) session.exchanges.shift();
  session.open.set(kind + id, exchange);
  for (const listener of session.listeners) listener(exchange, false);
}

function end(kind, id, at, result) {
  const exchange = session.open.get(kind + id);
  if (!exchange) return;
  session.open.delete(kind + id);
  Object.assign(exchange, result, { endedAt: at });
  for (const listener of session.listeners) listener(exchange, true);
  exchange.whenEnded?.(exchange);
}

const running = () => session.view.servers.flatMap((server, number) => server.state === "runs" ? [number] : []);

let turn = 0;
// Sends a request to the API of a server, in turn unless one is named. The promise
// ends with the answer, which can need simulated time to pass.
function call({ method, path, tenant, key = tenant, body, server }) {
  const servers = running();
  server ??= servers[turn++ % servers.length];
  if (server === undefined) { say("No server runs, so nobody answers."); return Promise.resolve(null); }
  const id = ++session.lastId;
  const text = body === undefined ? "" : JSON.stringify(body);
  return new Promise(resolve => {
    add("call", id, { at: session.view.now, server, method, path, tenant, key, body: text, whenEnded: resolve });
    command({ do: "call", id, server, method, path, key: key ?? "", body: text });
  });
}

// A request body for a schedule. `when` has the fields that say when.
const scheduleBody = (when, url, input, retry) => ({
  FlexibleTimeWindow: { Mode: "OFF" },
  ...when,
  Target: { Url: url, Input: JSON.stringify(input), ...(retry && { RetryPolicy: retry }) },
});

async function createSchedule({ tenant, name, when, url, input, retry, server }) {
  name ??= `${tenant}-${++session.names}`;
  const body = scheduleBody(when, url, input ?? { from: name }, retry);
  const exchange = await call({ method: "POST", path: `/schedules/${name}`, tenant, body, server });
  if (exchange?.isOk) session.requests.set(name, { tenant, body });
  return exchange;
}

// The code that the target got, if it got one.
const codeFor = (tenant, url) => session.codes.get(`${tenant} ${url}`);
const isRegistered = (tenant, url) => session.registered.has(`${tenant} ${url}`);

async function sendCode(tenant, url) {
  session.asking = tenant;
  return call({ method: "POST", path: "/targets", tenant, body: { Url: url } });
}

async function confirmCode(tenant, url) {
  const exchange = await call({ method: "POST", path: "/targets/confirm", tenant, body: { Url: url, Code: codeFor(tenant, url) ?? "none" } });
  if (exchange?.isOk) session.registered.add(`${tenant} ${url}`);
  return exchange;
}

const NEW_TARGETS = () => [
  { host: "shop.example", url: "https://shop.example/hook", behaviour: "ok" },
  { host: "mail.example", url: "https://mail.example/hook", behaviour: "ok" },
  { host: "new.example", url: "https://new.example/hook", behaviour: "ok" },
];

const BEHAVIOURS = {
  ok: { name: "accepts events", command: { answers: { status: 200, after_ms: 150 } } },
  slow: { name: "accepts after 3 seconds", command: { answers: { status: 200, after_ms: 3000 } } },
  failing: { name: "fails, status 503", command: { answers: { status: 503, after_ms: 150 } } },
  refusing: { name: "refuses, status 400", command: { answers: { status: 400, after_ms: 150 } } },
  silent: { name: "never answers", command: "is_silent" },
  down: { name: "is down", command: "is_down" },
};

function setTarget(host, behaviour) {
  session.targets.find(target => target.host === host).behaviour = behaviour;
  command({ do: "set_target", host, behaviour: BEHAVIOURS[behaviour].command });
}

// Begins again: servers that have divided the shards, and every tenant with two
// registered targets.
async function startAgain(servers = 3) {
  Object.assign(session, {
    exchanges: [], open: new Map(), requests: new Map(), planned: new Map(), registered: new Set(), codes: new Map(),
    targets: NEW_TARGETS(), names: 0,
  });
  turn = 0;
  command({ do: "start", now: START, servers });
  command({ do: "pass", milliseconds: 30000 });
  for (const { url } of session.targets.slice(0, 2)) {
    for (const tenant of TENANTS) {
      const sent = sendCode(tenant, url);
      command({ do: "pass", milliseconds: 1000 });
      await sent;
      await confirmCode(tenant, url);
    }
  }
  command({ do: "pass", milliseconds: START + 60000 + 5000 - session.view.now });
  session.exchanges = [];
}
