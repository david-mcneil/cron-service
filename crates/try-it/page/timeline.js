// Draws a row for each schedule: when it is due, and every attempt.

const SPANS = {
  "30 s": { text: "30 seconds", length: 30e3 }, "1 min": { text: "1 minute", length: 60e3 }, "3 min": { text: "3 minutes", length: 180e3 },
  "15 min": { text: "15 minutes", length: 900e3 }, "2 h": { text: "2 hours", length: 7200e3 }, "1 day": { text: "1 day", length: 86400e3 },
};
const SPAN_FOR_SPEED = { 1: "3 min", 10: "3 min", 60: "15 min", 600: "2 h" };
const LABELS = 178, AXIS = 26, ROW = 34, LANE = 3, MOST_ALONE = 8, NOW_AT = 0.45;
const TICKS = [5e3, 10e3, 30e3, 60e3, 300e3, 900e3, 1800e3, 3600e3, 4 * 3600e3, 6 * 3600e3];

const timeline = { span: "3 min", isChosen: false, chosen: null, spots: [], rows: [], lanes: new Map() };

const isFinished = schedule => !["scheduled", "delivering"].includes(schedule.state);

// One row for each schedule, or one for all of a tenant at a target if they are many.
function rowsToDraw(from) {
  const recent = session.view.schedules.filter(s => !isFinished(s) || s.at >= from), groups = new Map();
  for (const schedule of recent) {
    const key = `${schedule.tenant} ${new URL(schedule.url).host}`;
    groups.set(key, [...(groups.get(key) ?? []), schedule]);
  }
  return [...groups].flatMap(([key, schedules]) => schedules.length > MOST_ALONE
    ? [{ schedules, isGroup: true, name: `${schedules.length} schedules`, tenant: schedules[0].tenant, key }]
    : schedules.map(schedule => ({ schedules: [schedule], name: schedule.name, tenant: schedule.tenant, key: schedule.name })));
}

// In a row for many schedules, attempts at the same time are below each other. An
// attempt keeps the lane that was free when it began.
function laneOf(attempt, key) {
  if (attempt.lane === undefined) {
    const lanes = timeline.lanes.get(key) ?? timeline.lanes.set(key, []).get(key);
    const free = lanes.findIndex(last => last.endedAt !== null && last.endedAt <= attempt.at);
    attempt.lane = free < 0 ? lanes.length : free;
    lanes[attempt.lane] = attempt;
  }
  return attempt.lane;
}

const lanesOf = row => timeline.lanes.get(row.key)?.length ?? 0;
const heightOf = row => row.isGroup ? Math.max(ROW, lanesOf(row) * LANE + 14) : ROW;

function stateText({ schedules, isGroup }) {
  const host = new URL(schedules[0].url).host;
  if (isGroup) return `${schedules[0].tenant}, ${schedules.filter(isFinished).length} finished`;
  const [{ state, at, attempts }] = schedules;
  if (state === "scheduled") return `${attempts ? "retry" : "due"} ${clockTime(at)}, ${host}`;
  return `${state === "delivering" ? "in delivery" : state}, ${host}`;
}

function drawTimeline() {
  if ($("#times").hidden) return;
  const canvas = $("#lanes"), span = SPANS[timeline.span].length, { now } = session.view;
  const from = now - span * NOW_AT, rows = timeline.rows = rowsToDraw(from);
  const height = AXIS + Math.max(ROW, rows.reduce((sum, row) => sum + heightOf(row), 0)) + 6;
  canvas.style.height = `${height}px`;
  const g = fit(canvas, height), width = canvas.clientWidth, scale = (width - LABELS) / span;
  const x = at => LABELS + (at - from) * scale;
  const colors = Object.fromEntries(["ink", "mut", "rule", "soft", "card", "good", "bad"].map(name => [name, color(`--${name}`)]));
  const font = "-apple-system,BlinkMacSystemFont,Segoe UI,Roboto,Helvetica,Arial,sans-serif";
  timeline.spots = [];

  g.textBaseline = "middle"; g.font = `12px ${font}`;
  const tick = TICKS.find(t => t * scale >= 62) ?? TICKS.at(-1);
  for (let at = Math.ceil(from / tick) * tick; x(at) < width - 4; at += tick) {
    g.strokeStyle = colors.rule; g.lineWidth = 1;
    g.beginPath(); g.moveTo(Math.round(x(at)) + 0.5, AXIS - 4); g.lineTo(Math.round(x(at)) + 0.5, height); g.stroke();
    g.fillStyle = colors.mut; g.textAlign = "center";
    if (x(at) > LABELS + 20 && x(at) < width - 24 && Math.abs(at - now) * scale > 46) g.fillText(new Date(at).toISOString().slice(11, tick < 60e3 ? 19 : 16), x(at), 11);
  }

  const attempts = new Map();
  for (const exchange of session.exchanges) {
    if (exchange.kind !== "event" || !exchange.schedule || (exchange.endedAt ?? now) < from) continue;
    attempts.set(exchange.schedule, [...(attempts.get(exchange.schedule) ?? []), exchange]);
  }

  let top = AXIS;
  for (const row of rows) {
    const size = heightOf(row);
    row.top = top; row.bottom = top + size;
    if (timeline.chosen && row.schedules.some(s => s.name === timeline.chosen)) {
      g.fillStyle = colors.soft; g.fillRect(0, top, width, size);
    }
    g.textAlign = "left"; g.fillStyle = colors.ink; g.font = `600 13px ${font}`;
    g.fillText(row.name, 6, top + size / 2 - 7, LABELS - 14);
    g.fillStyle = colors.mut; g.font = `11.5px ${font}`;
    g.fillText(stateText(row), 6, top + size / 2 + 8, LABELS - 14);
    g.strokeStyle = colors.rule; g.beginPath(); g.moveTo(0, top + size + 0.5); g.lineTo(width, top + size + 0.5); g.stroke();

    g.save(); g.beginPath(); g.rect(LABELS, 0, width - LABELS, height); g.clip();
    if (row.isGroup) drawWaiting(g, row, x, top + size / 2, colors, font);
    row.schedules.forEach(schedule => {
      const middle = top + size / 2, thick = row.isGroup ? LANE - 1 : 14;
      if (!row.isGroup) for (const { at, isRetry } of session.planned.get(schedule.name) ?? []) {
        if (isRetry || at < from) continue;
        g.strokeStyle = colors.mut; g.lineWidth = 1.5;
        g.beginPath(); g.moveTo(x(at), middle - 13); g.lineTo(x(at), middle + 13); g.stroke();
      }
      for (const attempt of attempts.get(schedule.name) ?? []) {
        const y = row.isGroup ? top + 7 + (laneOf(attempt, row.key) + 0.5) * LANE : middle;
        const left = x(attempt.at), end = attempt.endedAt ?? now, wide = Math.max(row.isGroup ? 3 : 7, (end - attempt.at) * scale);
        g.fillStyle = color(serverColor(attempt.server)); g.globalAlpha = attempt.endedAt ? 1 : 0.6;
        g.beginPath(); g.roundRect(left, y - thick / 2, wide, thick, Math.min(3, thick / 2)); g.fill();
        g.globalAlpha = 1;
        if (!row.isGroup && wide > 14) {
          g.fillStyle = color(`--on${attempt.server % 6}`); g.font = `600 11px ${font}`; g.textAlign = "center";
          g.fillText(attempt.server + 1, left + Math.min(wide / 2, 12), y + 0.5);
        }
        if (attempt.endedAt && !row.isGroup) drawEnd(g, left + wide + 8, y, attempt.isOk, 4, colors);
        if (attempt.endedAt && row.isGroup) { g.fillStyle = attempt.isOk ? colors.good : colors.bad; g.fillRect(left + wide - 2, y - thick / 2, 3, thick); }
        timeline.spots.push({ left: left - 2, right: left + wide + (row.isGroup ? 0 : 14), top: y - thick / 2 - 2, bottom: y + thick / 2 + 2, attempt });
      }
      const last = attempts.get(schedule.name)?.at(-1);
      if (schedule.state === "delivering" && last?.endedAt && !row.isGroup) {
        g.strokeStyle = colors.bad; g.setLineDash([4, 3]); g.lineWidth = 1.5;
        const left = x(last.endedAt) + 18, right = x(schedule.at);
        g.beginPath(); g.moveTo(left, middle); g.lineTo(right, middle); g.moveTo(right, middle - 6); g.lineTo(right, middle + 6); g.stroke(); g.setLineDash([]);
        g.fillStyle = colors.bad; g.textAlign = "left"; g.font = `11.5px ${font}`;
        g.fillText(`claimed until ${clockTime(schedule.at)}`, right + 5, middle);
      }
      if (schedule.state === "scheduled" && !row.isGroup) {
        g.strokeStyle = colors.ink; g.fillStyle = colors.card; g.lineWidth = 2;
        if (schedule.attempts) g.setLineDash([2.5, 2]);
        g.beginPath(); g.arc(x(schedule.at), middle, 5, 0, 7); g.fill(); g.stroke(); g.setLineDash([]);
      }
    });
    g.restore();
    top += size;
  }
  if (!rows.length) {
    g.fillStyle = colors.mut; g.textAlign = "left"; g.font = `13px ${font}`;
    g.fillText("No schedules yet. Click a tenant to create one.", LABELS + 8, AXIS + ROW / 2);
  }
  g.strokeStyle = colors.ink; g.lineWidth = 1.5;
  g.beginPath(); g.moveTo(x(now), AXIS - 6); g.lineTo(x(now), height); g.stroke();
  g.fillStyle = colors.ink; g.font = `600 11.5px ${font}`; g.textAlign = "center";
  const label = "now", half = 17;
  g.fillRect(x(now) - half, 2, half * 2, 17); g.fillStyle = colors.card; g.fillText(label, x(now), 11);
}

// How many schedules of a row are due at about the same time, or wait for a slot.
function drawWaiting(g, row, x, y, colors, font) {
  const { now } = session.view, spots = new Map();
  for (const { state, at } of row.schedules) {
    if (state !== "scheduled") continue;
    const key = at <= now ? "wait" : Math.round(x(at) / 34);
    const spot = spots.get(key) ?? { at: Math.max(at, now), count: 0 };
    spot.count++;
    spots.set(key, spot);
  }
  g.textAlign = "left"; g.font = `11.5px ${font}`; g.lineWidth = 2;
  for (const [key, { at, count }] of spots) {
    g.fillStyle = key === "wait" ? colors.ink : colors.mut;
    if (key === "wait") { g.fillText(`${count} wait for a slot`, x(at) + 8, y); continue; }
    g.strokeStyle = colors.ink; g.beginPath(); g.arc(x(at), y, 5, 0, 7); g.stroke();
    g.fillText(count, x(at) + 9, y);
  }
}

// A tick or a cross, so that the outcome does not depend on a color alone.
function drawEnd(g, x, y, isOk, size, colors) {
  g.strokeStyle = isOk ? colors.good : colors.bad; g.lineWidth = size > 2 ? 2.2 : 1.4;
  g.beginPath();
  if (isOk) { g.moveTo(x - size, y); g.lineTo(x - size / 4, y + size * 0.8); g.lineTo(x + size, y - size); }
  else { g.moveTo(x - size, y - size); g.lineTo(x + size, y + size); g.moveTo(x + size, y - size); g.lineTo(x - size, y + size); }
  g.stroke();
}

const outcomeText = ({ outcome, endedAt }) => endedAt === null ? "no answer yet"
  : outcome === "timed_out" ? "no answer within 5 seconds" : outcome === "refused" ? "the connection was refused"
  : outcome === "not_reached" ? "no connection within 3 seconds"
  : outcome === "cut_off" ? "the server was killed" : `status ${outcome.status}`;

function buildTimeline() {
  const canvas = $("#lanes"), at = event => {
    const box = canvas.getBoundingClientRect();
    return { x: event.clientX - box.left, y: event.clientY - box.top };
  };
  const spotAt = ({ x, y }) => timeline.spots.findLast(s => x >= s.left && x <= s.right && y >= s.top && y <= s.bottom);
  canvas.addEventListener("pointermove", event => {
    const spot = spotAt(at(event)), tip = $("#tip");
    tip.style.display = spot ? "block" : "none";
    if (!spot) return;
    const { attempt } = spot;
    tip.textContent = `${attempt.schedule}, attempt ${attempt.attempt}\nsent by server ${attempt.server + 1} at ${new Date(attempt.at).toISOString().slice(11, 23)}\n${outcomeText(attempt)}\nClick to read the request`;
    tip.style.left = `${Math.min(event.clientX + 14, innerWidth - 300)}px`; tip.style.top = `${event.clientY + 14}px`;
  });
  canvas.addEventListener("pointerleave", () => { $("#tip").style.display = "none"; });
  canvas.addEventListener("click", event => {
    const point = at(event), spot = spotAt(point), row = timeline.rows.find(r => point.y >= r.top && point.y < r.bottom);
    if (spot) { showExchange(spot.attempt); openTab("messages"); }
    else if (row && !row.isGroup) pick("schedule", row.name);
  });
}
