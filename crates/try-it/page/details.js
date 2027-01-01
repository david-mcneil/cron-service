// The tabs below the picture, and the clock above it.

const TABS = { times: "Schedules over time", messages: "Messages", items: "What the table holds" };
const toTab = (name, text = TABS[name]) => `<button type="button" class="link" data-tab="${name}">${text}</button>`;

// Only the open tab is drawn. `isWanted` is for somebody who asked to see it.
function openTab(name, isWanted = false) {
  for (const tab of Object.keys(TABS)) {
    $(`#${tab}`).hidden = tab !== name;
    $(`#tab-${tab}`).setAttribute("aria-selected", tab === name);
    $(`#tab-${tab}`).tabIndex = tab === name ? 0 : -1;
  }
  messages.drawnAt = 0;
  drawAgain();
  const isCalm = matchMedia("(prefers-reduced-motion: reduce)").matches;
  if (isWanted) $("#details").scrollIntoView({ block: "nearest", behavior: isCalm ? "auto" : "smooth" });
}

function buildTabs() {
  $("#tabs").replaceChildren(...Object.entries(TABS).map(([name, text]) =>
    make("button", { type: "button", role: "tab", id: `tab-${name}`, "aria-controls": name, onclick: () => openTab(name) }, text)));
  $("#tabs").addEventListener("keydown", event => {
    const way = { ArrowLeft: -1, ArrowRight: 1 }[event.key], names = Object.keys(TABS);
    if (!way) return;
    const name = names.at((names.indexOf(event.target.id.slice("tab-".length)) + way) % names.length);
    openTab(name);
    $(`#tab-${name}`).focus();
  });
  openTab("times");
}

function fill(select, names, changed) {
  select.replaceChildren(...names.map(([value, name]) => make("option", { value }, name)));
  select.addEventListener("change", () => changed(select.value));
}

// Goes to just before the next event and lets it happen.
async function showNext() {
  const due = nextDue();
  if (due === null) return say("No schedule waits for its time. Click a tenant to create one.");
  jumpTo(due - 700);
  const last = session.exchanges.at(-1), hasEnded = () => session.view.now > due + 300 && clock.lastEvent <= session.view.now - 400;
  await runUntil(() => (session.exchanges.at(-1) !== last && hasEnded()) || session.view.now > due + 5000);
}

function setSpeed(speed) {
  clock.speed = speed;
  if (!timeline.isChosen) timeline.span = SPAN_FOR_SPEED[speed];
}

function buildClock() {
  $("#run").onclick = () => { clock.until = null; setRunning(!clock.isRunning); };
  $("#next").onclick = showNext;
  $("#again").onclick = async () => { await begin(); showHome(); };
  fill($("#speed"), SPEEDS.map(speed => [speed, `${speed}×`]), value => setSpeed(Number(value)));
  fill($("#span"), Object.entries(SPANS).map(([name, { text }]) => [name, text]), name => { timeline.span = name; timeline.isChosen = true; });
  fill($("#filter"), Object.entries(FILTERS), value => { messages.filter = value; messages.drawnAt = 0; });
}

function drawClock() {
  const { now } = session.view;
  $("#now").textContent = clockTime(now);
  $("#day").textContent = new Date(now).toLocaleDateString("en-GB", { weekday: "short", day: "numeric", month: "short", year: "numeric", timeZone: "UTC" }) + ", UTC";
  $("#run").textContent = clock.isRunning ? "Pause" : "Run";
  $("#speed").value = clock.speed;
  $("#span").value = timeline.span;
}
