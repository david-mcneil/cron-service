// Everything that can be clicked, apart from the cards and the guides.

const WHEN = {
  "at the next minute": () => ({ ScheduleExpression: `at(${minuteOf(nextMinute())})` }),
  "in one hour": () => ({ ScheduleExpression: `at(${minuteOf(nextMinute(session.view.now, 59))})` }),
  "every minute": () => ({ ScheduleExpression: "cron(* * * * ? *)" }),
  "every 5 minutes": () => ({ ScheduleExpression: "cron(0/5 * * * ? *)" }),
  "weekdays at 9:00 in New York": () => ({ ScheduleExpression: "cron(0 9 ? * MON-FRI *)", ScheduleExpressionTimezone: "America/New_York" }),
  "within 5 minutes from the next one": () => ({ ScheduleExpression: `at(${minuteOf(nextMinute())})`, FlexibleTimeWindow: { Mode: "FLEXIBLE", MaximumWindowInMinutes: 5 } }),
};
const COUNTS = { 1: 1, 20: 20, 100: 100 };
const INPUTS = { "small": tenant => ({ from: tenant }), "large, 5 KB": tenant => ({ from: tenant, text: "x".repeat(5000) }) };

const chosen = { tenant: "acme", host: "shop.example", when: "at the next minute", count: "1", input: "small" };

function chips(element, names, field, changed) {
  const buttons = names.map(name => make("button", { type: "button" }, escape(name)));
  const show = () => buttons.forEach((button, n) => button.setAttribute("aria-pressed", names[n] === chosen[field]));
  buttons.forEach((button, n) => button.addEventListener("click", () => { chosen[field] = names[n]; show(); changed(); }));
  show();
  element.replaceChildren(...buttons);
}

const urlOf = host => session.targets.find(target => target.host === host).url;

function buildCreate() {
  const box = $("#create");
  box.innerHTML = `<div class="row"><span>Tenant</span><div class="chips"></div></div><div class="row"><span>Target</span><div class="chips"></div></div>
    <div class="row"><span>When</span><div class="chips"></div></div><div class="row"><span>Input</span><div class="chips"></div></div><div class="row"><span>How many</span><div class="chips"></div></div>
    <button type="button" class="main">Create</button><details><summary>The request</summary><pre></pre></details>`;
  const [tenants, hosts, whens, inputs, counts] = box.querySelectorAll(".chips");
  const body = () => scheduleBody(WHEN[chosen.when](), urlOf(chosen.host), INPUTS[chosen.input](chosen.tenant));
  const preview = () => { box.querySelector("pre").textContent = `POST /schedules/${chosen.tenant}-${session.names + 1}\nAuthorization: Bearer ${chosen.tenant}\n\n${JSON.stringify(body(), null, 2)}`; };
  chips(tenants, TENANTS, "tenant", preview);
  chips(hosts, session.targets.map(target => target.host), "host", preview);
  chips(whens, Object.keys(WHEN), "when", preview);
  chips(inputs, Object.keys(INPUTS), "input", preview);
  chips(counts, Object.keys(COUNTS), "count", preview);
  box.querySelector("details").addEventListener("toggle", preview);
  box.querySelector("button.main").addEventListener("click", async () => {
    const { tenant, host, when, count, input } = chosen;
    const all = Array.from({ length: COUNTS[count] }, () => createSchedule({ tenant, when: WHEN[when](), url: urlOf(host), input: INPUTS[input](tenant) }));
    preview();
    report(await Promise.all(all));
  });
  preview();
}

// Says how requests ended, and shows the first that was refused.
function report(exchanges) {
  const done = exchanges.filter(Boolean), refused = done.filter(e => !e.isOk);
  if (!done.length) return;
  showExchange(refused[0] ?? done.at(-1));
  if (!refused.length) return say(done.length === 1 ? `Status ${done[0].status}.` : `All ${done.length} were accepted.`);
  const reason = refused[0].answer ? JSON.parse(refused[0].answer) : null;
  const why = reason?.Message ? `: ${reason.Message}` : ".";
  say(done.length === 1 ? `Status ${refused[0].status}${why}` : `${refused.length} of ${done.length} got status ${refused[0].status}${why}`);
}

const REFUSED = {
  "a time that has passed": () => createSchedule({ tenant: "acme", when: { ScheduleExpression: `at(${minuteOf(session.view.now - 3600e3)})` }, url: urlOf("shop.example") }),
  "a target that is not registered": () => createSchedule({ tenant: "acme", when: WHEN["at the next minute"](), url: "https://other.example/hook" }),
  "a private address as target": () => createSchedule({ tenant: "acme", when: WHEN["at the next minute"](), url: "https://127.0.0.1/hook" }),
  "a name that is taken": async () => {
    const name = "acme-taken", send = minutes => createSchedule({ tenant: "acme", name, when: { ScheduleExpression: `rate(${minutes} hours)` }, url: urlOf("shop.example") });
    if (!session.requests.has(name)) await send(5);
    return send(6);
  },
  "a field that does not exist": () => call({ method: "POST", path: "/schedules/acme-field", tenant: "acme", body: { ...scheduleBody(WHEN["at the next minute"](), urlOf("shop.example"), {}), Colour: "red" } }),
  "a wrong API key": () => call({ method: "GET", path: "/schedules", tenant: "acme", key: "wrong" }),
  "a schedule of another tenant": async () => {
    const other = session.view.schedules.find(s => s.tenant !== "globex")?.name ?? "acme-1";
    return call({ method: "GET", path: `/schedules/${other}`, tenant: "globex" });
  },
};

const admin = (method, path, body) => call({ method, path, key: "admin", body });
const OPERATOR = {
  "block mail.example": () => admin("PUT", "/admin/hosts/mail.example", { Access: "BLOCKED" }),
  "unblock it": () => admin("DELETE", "/admin/hosts/mail.example"),
  "stop all schedules of initech": async () => {
    let answer, token = "";
    do {
      answer = await admin("DELETE", `/admin/tenants/initech/schedules${token && `?NextToken=${encodeURIComponent(token)}`}`);
      token = answer?.isOk ? JSON.parse(answer.answer).NextToken : null;
    } while (token);
    return answer;
  },
  "read the metrics": () => call({ method: "GET", path: "/metrics" }),
};

function buildRequests(element, requests) {
  element.replaceChildren(...Object.entries(requests).map(([name, send]) =>
    make("button", { type: "button", onclick: async () => report([await send()]) }, name)));
}

function choice(element, names, get, set) {
  const buttons = names.map(([value, name]) => make("button", { type: "button", onclick: () => set(value) }, name));
  element.replaceChildren(...buttons);
  return () => buttons.forEach((button, n) => button.setAttribute("aria-pressed", names[n][0] === get()));
}

// Goes to just before the next event and lets it happen.
async function showNext() {
  const due = nextDue();
  if (due === null) return say("No schedule waits for its time. Create one first.");
  jumpTo(due - 700);
  const last = session.exchanges.at(-1), hasEnded = () => session.view.now > due + 300 && clock.lastEvent <= session.view.now - 400;
  await runUntil(() => (session.exchanges.at(-1) !== last && hasEnded()) || session.view.now > due + 5000);
}

// What can be done with the schedule that was chosen in the drawing.
function drawChosen() {
  const box = $("#chosen"), schedule = session.view.schedules.find(s => s.name === timeline.chosen);
  if (!schedule) { setHtml(box, ""); box.name = null; return; }
  if (box.name !== schedule.name) {
    box.name = schedule.name;
    setHtml(box, `<span class="name">${escape(schedule.name)}</span><p></p><div class="chips"></div>`);
    const { tenant, name } = schedule, path = `/schedules/${name}`;
    buildRequests(box.querySelector(".chips"), {
      "read it": () => call({ method: "GET", path, tenant }),
      "see it in the table": () => goToSchedule(schedule),
      "change it to every 2 minutes": () => {
        const request = session.requests.get(name);
        const { ScheduleExpressionTimezone, ...body } = request.body;
        return call({ method: "PUT", path, tenant, body: { ...body, ScheduleExpression: "cron(0/2 * * * ? *)" } });
      },
      "cancel it": () => call({ method: "DELETE", path, tenant }),
    });
  }
  const times = { scheduled: "a server looks at it next at", delivering: "a server has claimed it until", delivered: "delivered at", failed: "failed at", cancelled: "cancelled at" };
  const text = `In the table: <code>${schedule.state}</code>, ${times[schedule.state]} ${clockTime(schedule.at)}, attempts so far ${schedule.attempts}${schedule.shard === null ? "" : `, shard ${schedule.shard}`}.${schedule.last_error ? ` Last error: ${escape(schedule.last_error)}.` : ""}`;
  setHtml(box.querySelector("p"), text);
}

let drawChoices = () => {};
function buildControls() {
  buildCreate();
  buildRequests($("#refused"), REFUSED);
  buildRequests($("#operator"), OPERATOR);
  $("#store").onchange = event => command({ do: "set_store", behaviour: event.target.value });
  $("#add").onclick = () => command({ do: "add_server" });
  $("#run").onclick = () => { clock.until = null; setRunning(!clock.isRunning); };
  $("#step").onclick = () => { clock.until = null; setRunning(false); command({ do: "pass", milliseconds: 1000 }); };
  $("#next").onclick = showNext;
  $("#slows").onchange = event => { clock.slowsDown = event.target.checked; };
  $("#again").onclick = () => { leaveGuide(); begin(); };
  const speeds = choice($("#speeds"), SPEEDS.map(speed => [speed, `${speed}×`]), () => clock.speed, setSpeed);
  const spans = choice($("#spans"), Object.keys(SPANS).map(name => [name, name]), () => timeline.span, name => { timeline.span = name; timeline.isChosen = true; });
  const filters = choice($("#filter"), Object.entries(FILTERS), () => messages.filter, value => { messages.filter = value; messages.drawnAt = 0; });
  drawChoices = () => { speeds(); spans(); filters(); };
}

function setSpeed(speed) {
  clock.speed = speed;
  if (!timeline.isChosen) timeline.span = SPAN_FOR_SPEED[speed];
}

function drawClock() {
  const { now } = session.view;
  $("#now").textContent = clockTime(now);
  $("#day").textContent = new Date(now).toLocaleDateString("en-GB", { weekday: "short", day: "numeric", month: "short", year: "numeric", timeZone: "UTC" }) + ", UTC";
  $("#run").textContent = clock.isRunning ? "Pause" : "Run";
}
