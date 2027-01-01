// Starts the page.

const LEGEND = [
  ['<circle cx="13" cy="6" r="4.5" fill="none" stroke="currentColor" stroke-width="2"/>', "due"],
  ['<circle cx="13" cy="6" r="4.5" fill="none" stroke="currentColor" stroke-width="2" stroke-dasharray="2.5 2"/>', "next retry"],
  ['<rect x="2" y="1" width="22" height="10" rx="3" fill="currentColor"/>', "attempt, in the color of its server"],
  ['<path d="M9 6l3 4 6-8" fill="none" stroke="var(--good)" stroke-width="2"/>', "accepted"],
  ['<path d="M9 2l8 8M17 2l-8 8" fill="none" stroke="var(--bad)" stroke-width="2"/>', "failed"],
  ['<path d="M13 0v12" stroke="currentColor" stroke-width="1.5"/>', "time of the event"],
];

async function decode(text) {
  const bytes = Uint8Array.from(atob(text), c => c.charCodeAt(0));
  const stream = new Blob([bytes]).stream().pipeThrough(new DecompressionStream("gzip"));
  return new Response(stream).arrayBuffer();
}

function draw() {
  const time = performance.now();
  drawClock(); drawStage(); drawTimeline(); drawPackets(time); drawMessages(time); drawItems(time); panel.draw?.();
}

// A new world with something in it, so that there is something to see.
async function begin() {
  leaveGuide();
  setRunning(false);
  Object.assign(timeline, { isChosen: false, lanes: new Map() });
  messages.shown = null;
  forgetItems();
  setSpeed(10);
  await startAgain(); buildStage();
  await createSchedule({ tenant: "acme", when: { ScheduleExpression: "cron(* * * * ? *)" }, url: urlOf("shop.example") });
  await createSchedule({ tenant: "globex", when: { ScheduleExpression: "cron(0/2 * * * ? *)" }, url: urlOf("mail.example") });
  setRunning(true);
}

async function main() {
  session.service = await loadService(await decode(SERVICE));
  session.listeners.push((exchange, hasEnded) => animate(exchange, hasEnded));
  $("#legend").innerHTML = LEGEND.map(([shape, text]) => `<li><svg viewBox="0 0 26 12" aria-hidden="true">${shape}</svg>${text}</li>`).join("");
  $("#add").onclick = () => command({ do: "add_server" });
  $("#table-card").onclick = event => { if (!event.target.closest("#shards")) pick("table"); };
  buildTabs(); buildClock(); buildTimeline(); buildItems(); buildPanel();
  await begin();
  showHome();
  requestAnimationFrame(frame);
}

main().catch(error => { document.body.prepend(make("p", { class: "card no" }, `The page could not start: ${escape(error.message)}`)); });
