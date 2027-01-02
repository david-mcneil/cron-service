// The panel beside the picture. It shows one thing at a time: where to begin, a step
// of a guide, or what can be done with the thing that was clicked.

const panel = { draw: null, picked: null };

function showPanel(html, draw = null) {
  $("#panel").innerHTML = html;
  $("#panel").scrollTop = 0;
  Object.assign(panel, { draw, picked: null });
}

const BACK = `<button type="button" class="link back" data-home>← All guides</button>`;
const toPick = (kind, id, text) => `<button type="button" class="link" data-kind="${kind}" data-id="${id}">${text}</button>`;

function showHome() {
  const [first, ...others] = GUIDES;
  showPanel(`<h2>See how it works</h2>
    <p>A guide runs the servers and explains what happens, step by step.</p>
    <button type="button" class="main start" data-guide="0">Start here<span>${titleOf(first)}, in ${first.steps.length} steps</span></button>
    <h3>What happens when…</h3>
    <ul>${others.map(one => `<li class="${guide.seen.has(one) ? "seen" : ""}"><button type="button" class="link" data-guide="${GUIDES.indexOf(one)}">${one.when}</button></li>`).join("")}</ul>
    <h3>Try it yourself</h3>
    <p>Click something in the picture, and what you can do with it appears here. A ${toPick("tenant", "acme", "tenant")} can create schedules. You can stop a ${toPick("server", 0, "server")} or break its network, and make a ${toPick("target", "shop.example", "target")} or the ${toPick("table", "all", "table")} fail.</p>`);
}

const options = (names, chosen) => names.map(name => `<option${String(name) === chosen ? " selected" : ""}>${escape(name)}</option>`).join("");
const field = (name, label, names, chosen) => `<label>${label}<select name="${name}">${options(names, chosen)}</select></label>`;
const act = (name, button, text) => `<div class="act"><button type="button" data-act="${name}">${button}</button><p>${text}</p></div>`;
const choices = (title, name, all) => `<fieldset><legend>${title}</legend>${Object.entries(all).map(([value, { name: text, about }]) =>
  `<label class="pick"><input type="radio" name="${name}" value="${value}"><span>${text} <small>${about}</small></span></label>`).join("")}</fieldset>`;

const urlOf = host => session.targets.find(target => target.host === host).url;
const MESSAGES_URL = () => `${urlOf("mail.example")}/failures`;
const admin = (method, path, body) => call({ method, path, key: "admin", body });

// The API key of a tenant is its name. The service knows only the SHA-256 hash.
const KEY_HASHES = {
  acme: "822b33ad87c148a0a20a5ba7cd5ebcaa68d36a18e7aad165554903f52ca82757",
  globex: "5bc1a08d28e40fe79ca3ecb077b3bd14ff00df9bad0c4a0d74ecd0805ecf0b1f",
  initech: "4cdc1a4207f45b03d3c39228a396cfa037430d1f166de87c8da97e92870b98bb",
};

const WHEN = {
  "the next minute": () => ({ ScheduleExpression: `at(${minuteOf(nextMinute())})` }),
  "in one hour": () => ({ ScheduleExpression: `at(${minuteOf(nextMinute(session.view.now, 59))})` }),
  "every minute": () => ({ ScheduleExpression: "cron(* * * * ? *)" }),
  "every 5 minutes": () => ({ ScheduleExpression: "cron(0/5 * * * ? *)" }),
  "every hour": () => ({ ScheduleExpression: "cron(0 * * * ? *)" }),
  "weekdays at 9:00 in New York": () => ({ ScheduleExpression: "cron(0 9 ? * MON-FRI *)", ScheduleExpressionTimezone: "America/New_York" }),
  "within 5 minutes from the next": () => ({ ScheduleExpression: `at(${minuteOf(nextMinute())})`, FlexibleTimeWindow: { Mode: "FLEXIBLE", MaximumWindowInMinutes: 5 } }),
};
const INPUTS = { "small": tenant => ({ from: tenant }), "large, 5 KB": tenant => ({ from: tenant, text: "x".repeat(5000) }) };
const COUNTS = [1, 20, 100];

// What was chosen last, so that it is still chosen for the next tenant.
const chosen = { host: "shop.example", when: "the next minute", input: "small", count: "1", mistake: "a time that has passed" };

const MISTAKES = {
  "a time that has passed": tenant => createSchedule({ tenant, when: { ScheduleExpression: `at(${minuteOf(session.view.now - 3600e3)})` }, url: urlOf("shop.example") }),
  "a target that is not registered": tenant => createSchedule({ tenant, when: WHEN["the next minute"](), url: "https://other.example/hook" }),
  "a private address as target": tenant => createSchedule({ tenant, when: WHEN["the next minute"](), url: "https://127.0.0.1/hook" }),
  "a name that is taken": async tenant => {
    const name = `${tenant}-taken`, send = hours => createSchedule({ tenant, name, when: { ScheduleExpression: `rate(${hours} hours)` }, url: urlOf("shop.example") });
    if (!session.requests.has(name)) await send(5);
    return send(6);
  },
  "a field that does not exist": tenant => call({ method: "POST", path: `/schedules/${tenant}-field`, tenant, body: { ...scheduleBody(WHEN["the next minute"](), urlOf("shop.example"), {}), Color: "red" } }),
  "a wrong API key": tenant => call({ method: "GET", path: "/schedules", tenant, key: "wrong" }),
  "the name of another tenant's schedule": tenant => {
    const other = session.view.schedules.find(s => s.tenant !== tenant)?.name ?? "other-1";
    return call({ method: "GET", path: `/schedules/${other}`, tenant });
  },
};

// What can be clicked. `html` is written once. `draw` runs with every picture, and
// returns the state of the thing if there is something to say. `acts` has what the
// buttons do, and an act returns the exchanges that it caused.
const THINGS = {
  tenant: tenant => {
    const count = () => Number(chosen.count);
    return {
      element: card("tenant", tenant), title: tenant,
      about: "A customer of the service. It creates schedules with requests to the API.",
      html: `<h3>Create a schedule</h3>
        <div class="form">
          ${field("host", "Event to", session.targets.map(target => target.host), chosen.host)}
          ${field("when", "When", Object.keys(WHEN), chosen.when)}
          ${field("input", "Input", Object.keys(INPUTS), chosen.input)}
          ${field("count", "Number of schedules", COUNTS, chosen.count)}
          <button type="button" class="main" data-act="create"></button>
        </div>
        <details><summary>Show the request</summary><pre></pre></details>
        <h3>When something fails</h3>
        ${act("tell", `Have ${tenant} told of failures`, "The service then sends a message to mail.example, up to 3 minutes after an event has failed for good or a run was missed.")}
        ${act("failures", "List what has failed", `What ${tenant} gets when it asks for its failures.`)}
        <h3>Make a mistake</h3>
        <div class="form">
          ${field("mistake", "Send", Object.keys(MISTAKES), chosen.mistake)}
          <button type="button" data-act="mistake">Send this request</button>
        </div>
        <h3>As the operator of the service</h3>
        ${act("key", "", "A server notices this within about a minute, and the one that gets the call at once.")}
        ${act("stop", `Cancel all schedules of ${tenant}`, "For a tenant that causes trouble, or has left. Remove its API key first, or it could go on creating new ones.")}`,
      draw(box) {
        const body = scheduleBody(WHEN[chosen.when](), urlOf(chosen.host), INPUTS[chosen.input](tenant));
        setHtml(box.querySelector("[data-act=create]"), count() === 1 ? "Create it" : `Create ${count()} schedules`);
        setHtml(box.querySelector("[data-act=key]"), session.withoutKey.has(tenant) ? "Give it its API key again" : "Remove its API key");
        if (box.querySelector("details").open) setHtml(box.querySelector("pre"), escape(`POST /schedules/${tenant}-${session.names + 1}\nAuthorization: Bearer ${tenant}\n\n${JSON.stringify(body, null, 2)}`));
      },
      acts: {
        create: () => Promise.all(Array.from({ length: count() }, () =>
          createSchedule({ tenant, when: WHEN[chosen.when](), url: urlOf(chosen.host), input: INPUTS[chosen.input](tenant) }))),
        tell: () => askForMessages(tenant, MESSAGES_URL()),
        failures: () => call({ method: "GET", path: "/schedules?State=FAILED", tenant }),
        mistake: () => MISTAKES[chosen.mistake](tenant),
        async key() {
          const path = `/admin/keys/${KEY_HASHES[tenant]}`, isRemoved = session.withoutKey.has(tenant);
          const answer = await (isRemoved ? admin("PUT", path, { Tenant: tenant }) : admin("DELETE", path));
          if (answer?.isOk && isRemoved) session.withoutKey.delete(tenant);
          else if (answer?.isOk) session.withoutKey.set(tenant, answer.server);
          return answer;
        },
        async stop() {
          // This server knows already that the key is gone.
          const server = running().find(id => id === session.withoutKey.get(tenant));
          let answer, token = "";
          do {
            answer = await call({ method: "DELETE", path: `/admin/tenants/${tenant}/schedules${token && `?NextToken=${encodeURIComponent(token)}`}`, key: "admin", server });
            token = answer?.isOk ? JSON.parse(answer.answer).NextToken : null;
          } while (token);
          return answer;
        },
      },
    };
  },

  server: id => {
    const number = Number(id);
    return {
      element: card("server", number), title: `Server ${number + 1}`,
      about: "All servers do the same work: each takes requests of tenants, and sends the events of its shards.",
      html: act("stop", "Stop it", "As when a new version is installed. It first hands its shards to the other servers, and no event is late.")
        + act("kill", "Kill it", "As in a crash. Nobody polls its shards until its leases have run out, which takes up to 15 seconds.")
        + `<fieldset><legend>Break its network, so that it cannot reach…</legend>${session.targets.map(({ host }) =>
          `<label class="pick"><input type="checkbox" name="network" value="${host}"><span>${host}</span></label>`).join("")}<p class="note">The other servers still reach it, and this one still reaches the table.</p></fieldset>`
        + act("metrics", "Read its metrics", "The numbers that an operator would watch."),
      draw(box) {
        const { state } = session.view.servers[number];
        box.querySelector("[data-act=stop]").disabled = state !== "runs";
        box.querySelector("[data-act=kill]").disabled = !isAlive(number);
        for (const input of box.querySelectorAll("[name=network]")) {
          input.checked = !isReached(number, input.value);
          input.disabled = !isAlive(number);
        }
        box.querySelector("[data-act=metrics]").disabled = state !== "runs";
        return serverText(number);
      },
      acts: {
        stop: () => { command({ do: "stop_server", server: number }); },
        kill: () => { command({ do: "kill_server", server: number }); },
        network: host => { setNetwork(number, host, !isReached(number, host)); },
        metrics: () => call({ method: "GET", path: "/metrics", server: number }),
      },
    };
  },

  target: host => ({
    element: card("target", hostId(host)), title: host,
    about: "A web server of a tenant. The service sends events to it as HTTP requests.",
    html: `<div class="register anew"></div>${choices("When it gets an event, it…", "behavior", BEHAVIORS)}
      <h3>As the operator of the service</h3><div class="rule anew"></div>`,
    draw(box) {
      const target = session.targets.find(target => target.host === host);
      box.querySelector(`[name=behavior][value=${target.behavior}]`).checked = true;
      const tenants = TENANTS.filter(tenant => isRegistered(tenant, target.url)), missing = TENANTS.find(tenant => !tenants.includes(tenant));
      setHtml(box.querySelector(".register"), !missing ? "" : `<h3>Register it for ${missing}</h3>` + (codeFor(missing, target.url)
        ? act("confirm", "Return the code", `${host} got the code <code>${escape(codeFor(missing, target.url).slice(0, 8))}…</code> from the service. ${missing} returns it, and has shown that the target is its own.`)
        : act("register", "Ask for a code", `A tenant can only send events to a target of its own. The service sends a code to ${host}, and ${missing} has to return it.`)));
      setHtml(box.querySelector(".rule"), session.blocked.has(host)
        ? act("allow", "Allow events to it again", `The servers accept schedules for ${host} again, each within about a minute.`)
        : act("block", "Block it", `The service then refuses new schedules for ${host}, and sends nothing to it. Each server notices within about a minute.`));
      return tenants.length === TENANTS.length ? "Registered by all tenants" : tenants.length ? `Registered by ${tenants.join(" and ")}` : "Not registered by any tenant";
    },
    acts: {
      behavior: value => { setTarget(host, value); },
      register: () => sendCode(TENANTS.find(tenant => !isRegistered(tenant, urlOf(host))), urlOf(host)),
      confirm: () => confirmCode(TENANTS.find(tenant => !isRegistered(tenant, urlOf(host))), urlOf(host)),
      block: () => setRule(host, "PUT", { Access: "BLOCKED" }),
      allow: () => setRule(host, "DELETE"),
    },
  }),

  table: () => ({
    element: $("#table-card"), title: "The table",
    about: "Everything that the service has to remember is here. All servers share it, so each can go on with the work of another.",
    html: choices("When a server reads or writes it, it…", "store", STORES) + act("look", "See what it holds", "Every item and index, as the servers have written them."),
    draw(box) {
      box.querySelector(`[name=store][value=${session.view.store}]`).checked = true;
      return $("#calls").textContent;
    },
    acts: {
      store: behavior => { command({ do: "set_store", behavior }); },
      look: () => { openTab("items", true); },
    },
  }),

  schedule: name => {
    const stored = () => session.view.schedules.find(s => s.name === name), { tenant } = stored(), path = `/schedules/${name}`;
    const times = { scheduled: "A server looks at it next at", delivering: "A server has claimed it until", delivered: "Delivered at", failed: "Failed at", canceled: "Canceled at" };
    return {
      title: name, about: `A schedule of ${tenant}.`,
      html: act("read", "Read it", `What ${tenant} gets when it asks for the schedule.`)
        + act("change", "Change it to every 2 minutes", "The tenant replaces when it is due, and keeps the rest.")
        + act("cancel", "Cancel it", "No event is sent any more, unless one is on its way.")
        + act("look", "See it in the table", "The item as the servers have written it."),
      draw(box) {
        const schedule = stored(), isOver = !schedule || isFinished(schedule);
        box.querySelector("[data-act=cancel]").disabled = isOver;
        box.querySelector("[data-act=change]").disabled = isOver || !session.requests.has(name);
        if (!schedule) return "No longer in the table";
        const { state, at, attempts, last_error: error } = schedule;
        return `${times[state]} ${clockTime(at)}. Attempts so far: ${attempts}.${error ? ` Last error: ${error}.` : ""}`;
      },
      acts: {
        read: () => call({ method: "GET", path, tenant }),
        change: () => {
          const { ScheduleExpressionTimezone, ...body } = session.requests.get(name).body;
          return call({ method: "PUT", path, tenant, body: { ...body, ScheduleExpression: "cron(0/2 * * * ? *)" } });
        },
        cancel: () => call({ method: "DELETE", path, tenant }),
        look: () => goToItem(`schedule~${tenant}~${name}`, "schedule"),
      },
    };
  },
};

async function setRule(host, method, body) {
  const exchange = await admin(method, `/admin/hosts/${host}`, body);
  if (exchange?.isOk) session.blocked[method === "PUT" ? "add" : "delete"](host);
  return exchange;
}

// Shows what can be done with a thing. In a guide the picture belongs to the guide.
function pick(kind, id) {
  if (isGuided()) return;
  leaveGuide();
  const thing = THINGS[kind](id), box = $("#panel");
  showPanel(`${BACK}<h2>${escape(thing.title)}</h2><p>${thing.about}</p><p class="state"></p>${thing.html}`, () => {
    const state = thing.draw(box);
    box.querySelector(".state").hidden = !state;
    setHtml(box.querySelector(".state"), escape(state ?? ""));
  });
  panel.picked = thing;
  timeline.chosen = kind === "schedule" ? id : null;
  panel.draw();
  thing.element?.classList.add("is-picked");
  if (box.getBoundingClientRect().bottom < 60) box.scrollIntoView(); // The columns are below each other.
}

function unpick() {
  document.querySelectorAll(".is-picked").forEach(element => element.classList.remove("is-picked"));
  timeline.chosen = null;
}

const SOON = 300; // Milliseconds of real time in which an answer is not missed.

async function doAct(element, value) {
  // Some parts are drawn anew by what the act does, and the answer has to stay.
  const thing = panel.picked, below = element.closest(".anew") ?? element.closest(".act, .form");
  const result = thing.acts[element.dataset.act ?? element.name](value);
  if (!result) return;
  const late = setTimeout(() => showAnswer(below, clock.isRunning ? "No answer yet." : "No answer yet, because the clock is paused."), SOON);
  const exchanges = await result;
  clearTimeout(late);
  if (panel.picked === thing) report([exchanges].flat().filter(Boolean), below);
}

function showAnswer(below, text, kind = "") {
  $("#panel .answer")?.remove();
  if (below.isConnected) below.after(make("p", { class: `answer ${kind}`, role: "status" }, text));
}

// Says below a button how its requests ended. The first that was refused is shown.
function report(exchanges, below) {
  const refused = exchanges.filter(e => !e.isOk), shown = refused[0] ?? exchanges.at(-1);
  if (!shown) return;
  showExchange(shown);
  let text = `Status ${shown.status}.`;
  if (refused.length) {
    const why = shown.answer ? `Status ${shown.status}: ${JSON.parse(shown.answer).Message}.` : "The server was killed before it answered.";
    text = `${exchanges.length > 1 ? `${refused.length} of ${exchanges.length} were refused. ` : ""}${why}`;
  } else if (shown.method === "POST" && shown.path.startsWith("/schedules/")) {
    const names = exchanges.map(e => e.path.slice("/schedules/".length)), at = session.view.schedules.find(s => s.name === names[0])?.at;
    text = `${names.length > 1 ? `${names.length} schedules are` : `${names[0]} is`} stored.${at ? ` Due at ${clockTime(at)}.` : ""}`;
  }
  showAnswer(below, `${escape(text)} ${toTab("messages", "See the request")}`, refused.length ? "no" : "ok");
}

function buildPanel() {
  const box = $("#panel");
  box.addEventListener("click", ({ target }) => {
    const button = target.closest("button");
    if (!button) return;
    const { home, guide: number, kind, id, tab, act } = button.dataset;
    if (home !== undefined) { leaveGuide(); showHome(); }
    if (number) startGuide(GUIDES[number]);
    if (kind) pick(kind, id);
    if (tab) openTab(tab, true);
    if (act) doAct(button);
  });
  box.addEventListener("change", ({ target }) => {
    if (target.type === "radio" || target.type === "checkbox") return doAct(target, target.value);
    if (target.name in chosen) chosen[target.name] = target.value;
  });
}
