// Lets simulated time pass while the page is drawn.

const SPEEDS = [1, 10, 60, 600];
const SLOW_BEFORE = 1000, SLOW_AFTER = 400; // Simulated milliseconds around an event.
const FASTEST_TO_SLOW = 10; // Whoever chooses a higher speed wants to see the time pass.

const clock = {
  isRunning: false,
  speed: 10,
  slowsDown: true,
  until: null,     // Stops when this returns true.
  left: 0,         // The part of a millisecond that has not passed yet.
  lastFrame: null,
  lastEvent: -Infinity,
};

// When a server has to look at a schedule next.
function nextDue() {
  const times = session.view.schedules.filter(s => s.state === "scheduled").map(s => s.at);
  return times.length ? Math.min(...times) : null;
}

function currentSpeed() {
  if (!clock.slowsDown || clock.speed > FASTEST_TO_SLOW) return clock.speed;
  const { now } = session.view, due = nextDue();
  const isNear = due !== null && due - now < SLOW_BEFORE && due - now > -SLOW_AFTER;
  return isNear || now - clock.lastEvent < SLOW_AFTER ? 1 : clock.speed;
}

function frame(time) {
  const elapsed = Math.min(100, time - (clock.lastFrame ?? time));
  clock.lastFrame = time;
  if (clock.isRunning && elapsed > 0) {
    const speed = currentSpeed();
    clock.left += elapsed * speed;
    let milliseconds = Math.floor(clock.left);
    // Does not jump over the moment from which it should go slowly.
    if (speed > 1 && speed <= FASTEST_TO_SLOW && clock.slowsDown) {
      const due = nextDue(), room = due === null ? Infinity : due - SLOW_BEFORE + 1 - session.view.now;
      if (room > 0) milliseconds = Math.min(milliseconds, room);
    }
    if (milliseconds >= 1) {
      clock.left = 0;
      command({ do: "pass", milliseconds });
    }
    if (clock.until?.()) { clock.until = null; clock.isRunning = false; }
  }
  draw();
  requestAnimationFrame(frame);
}

function setRunning(isRunning) {
  clock.isRunning = isRunning;
  clock.left = 0;
}

// Runs the clock until something is the case. Ends early if `clock.until` is replaced.
function runUntil(condition, speed) {
  if (speed) clock.speed = speed;
  if (condition()) return Promise.resolve();
  return new Promise(resolve => {
    clock.until = () => condition() && (resolve(), true);
    setRunning(true);
  });
}

// Goes to a moment at once, without showing the time between.
function jumpTo(at) {
  while (session.view.now < at) {
    command({ do: "pass", milliseconds: Math.min(60000, at - session.view.now) });
  }
}
