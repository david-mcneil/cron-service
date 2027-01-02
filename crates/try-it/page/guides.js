// Guides: each shows one behavior of the service, step by step.
//
// A step runs something and then says what has happened. `say` is shown while it
// runs, `then` afterward. Both can use what the steps before have kept in `kept`.
// `mark` has what the text is about, and can name a tab, which is then opened.

const p = (...texts) => texts.filter(Boolean).map(text => `<p>${text}</p>`).join("");
const at = time => `<b>${clockTime(time)}</b>`;
const seconds = milliseconds => `${(milliseconds / 1000).toFixed(milliseconds < 10000 ? 1 : 0)} s`;
const server = number => `server ${number + 1}`;
const eventsOf = name => session.exchanges.filter(e => e.kind === "event" && e.schedule === name);
const toMail = () => session.exchanges.filter(e => e.kind === "event" && new URL(e.url).host === "mail.example" && e.schedule);
const stored = name => session.view.schedules.find(s => s.name === name);
const list = items => items.length < 2 ? items.join("") : `${items.slice(0, -1).join(", ")} and ${items.at(-1)}`;
const lateness = milliseconds => milliseconds < 1 ? "exactly at its time" : `${milliseconds} milliseconds after its time`;
const once = () => { const due = nextMinute(); return { due, when: { ScheduleExpression: `at(${minuteOf(due)})` } }; };
// For the minute that has begun, so that many events are due at the same moment.
const atOnce = () => { const due = session.view.now; return { due, when: { ScheduleExpression: `at(${minuteOf(due)})` } }; };
const hasPassed = time => () => session.view.now >= time;

const GUIDES = [
  {
    name: "From a request to an event",
    span: "1 min",
    steps: [
      {
        mark: ["#tenant-acme", "#server-0", "#table", "#messages"],
        run: async kept => {
          Object.assign(kept, once());
          kept.call = await createSchedule({ tenant: "acme", name: "first", when: kept.when, url: urlOf("shop.example"), server: 0 });
          kept.minute = kept.due; kept.due = stored("first").at;
          showExchange(kept.call); chooseItem("schedule~acme~first", "schedule");
        },
        then: kept => p(
          `The tenant acme asked ${server(0)} for one event at ${at(kept.minute)}. The request and its answer are under ${toTab("messages")}.`,
          `A caller names only the minute. The service picks a moment in the first half of it, here ${at(kept.due)}, so that not all events of a minute come at once.`,
          `Server 1 stored the <b>schedule</b> in the table before it answered with status 200. You can read what it wrote under ${toTab("items")}. No server has to remember it, so any of them could stop now and the event would still be sent.`),
      },
      {
        mark: ["#table", "#times"],
        run: async kept => { kept.shard = stored("first").shard; kept.poller = session.view.shards[kept.shard]; },
        then: kept => p(
          `The table has an index of the times at which schedules are due. It is split into ${session.view.shards.length} parts, called <b>shards</b>. This schedule is in shard ${kept.shard}, the cell with a dot.`,
          `Every shard has one server that asks it about once a second what is due. This is a <b>poll</b>. The server has a <b>lease</b> on the shard, which is the right to poll it for some seconds, and renews it as long as it runs. Shard ${kept.shard} belongs to ${server(kept.poller)}.`),
      },
      {
        mark: ["#servers", "#target-shop-example", "#times"],
        say: kept => p(`The clock runs until ${at(kept.due)}. It slows down shortly before the event.`),
        run: async kept => { await runUntil(() => eventsOf("first").length, 10); setRunning(false); kept.sent = eventsOf("first")[0]; showExchange(kept.sent); },
        then: kept => p(
          `${server(kept.sent.server).replace("s", "S")} sent the event ${lateness(kept.sent.at - kept.due)}. It had found the schedule with a poll before, and waited for the moment.`,
          `Before it sent anything, it wrote to the table that it makes this attempt. This is a <b>claim</b>. It keeps the other servers from sending the same event. Under ${toTab("items")}, the claim is in <code>progress</code>.`,
          `The store in this page answers without any delay. A real one needs some milliseconds for the claim, and the event is late by that much.`),
      },
      {
        mark: ["#target-shop-example", "#times"],
        run: async () => { await runUntil(() => stored("first").state === "delivered", 1); setRunning(false); },
        then: () => p(
          `The target answered with status 200, so the event is <b>delivered</b>. The server wrote that to the table. The schedule has no work left, so its <code>dueAt</code> is gone, and the due index no longer lists it.`,
          `The row below the picture shows the attempt in the color of the server, with a tick for its outcome. Point at it to see its times.`),
      },
    ],
  },
  {
    when: "a tenant uses a new target",
    span: "3 min",
    steps: [
      {
        mark: ["#target-new-example", "#messages"],
        run: async kept => { Object.assign(kept, once(), { url: urlOf("new.example") }); showExchange(await createSchedule({ tenant: "acme", name: "early", when: kept.when, url: kept.url })); },
        then: () => p(
          `acme asked for an event to new.example, and got status 400 with the reason <code>TARGET_NOT_REGISTERED</code>.`,
          `Without this rule, anybody with an API key could have the service send requests to the servers of other people. So a tenant first has to show that a target is its own.`),
      },
      {
        mark: ["#target-new-example", "#messages"],
        run: async kept => { const sent = sendCode("acme", kept.url); await runUntil(() => codeFor("acme", kept.url), 1); await runUntil(() => ![...session.open.values()].length, 1); setRunning(false); await sent; showExchange(session.exchanges.findLast(e => e.kind === "event")); },
        then: kept => p(
          `acme sent <code>POST /targets</code> with the URL. The service then sent a code to that URL, and to nobody else: <code>${escape(codeFor("acme", kept.url))}</code>`,
          `Only somebody who can read what new.example receives knows this code. The answer to acme does not have it.`),
      },
      {
        mark: ["#target-new-example"],
        run: async kept => { showExchange(await confirmCode("acme", kept.url)); },
        then: () => p(`acme read the code at its target and returned it with <code>POST /targets/confirm</code>. The target is now registered for acme, with all paths below the URL. The other tenants still cannot use it.`),
      },
      {
        mark: ["#times"],
        run: async kept => { Object.assign(kept, once()); await createSchedule({ tenant: "acme", name: "allowed", when: kept.when, url: kept.url }); kept.due = stored("allowed").at; await runUntil(() => stored("allowed")?.state === "delivered", 10); setRunning(false); },
        then: kept => p(`The same request as at the beginning was accepted this time, and the event arrived at ${at(kept.due)}.`),
      },
    ],
  },
  {
    when: "a target fails for a while",
    span: "1 min",
    steps: [
      {
        mark: ["#target-shop-example"],
        run: async kept => { setTarget("shop.example", "failing"); Object.assign(kept, once()); await createSchedule({ tenant: "acme", name: "patient", when: kept.when, url: urlOf("shop.example") }); kept.due = stored("patient").at; },
        then: kept => p(`shop.example now answers every request with status 503. acme has an event for it at ${at(kept.due)}.`),
      },
      {
        mark: ["#times"],
        say: () => p("The clock runs until some attempts have failed."),
        run: async kept => {
          await runUntil(() => eventsOf("patient").filter(e => e.endedAt).length >= 5 && stored("patient").state === "scheduled", 10); setRunning(false);
          const all = eventsOf("patient"); kept.gaps = all.slice(1).map((e, n) => seconds(e.at - all[n].endedAt));
          showExchange(all.at(-1));
        },
        then: kept => p(
          `Status 503 can pass, so the service tries again. The pauses were ${list(kept.gaps)}.`,
          `The longest possible pause doubles after each attempt, from 1 second up to 5 minutes. The service picks a random time between half of it and all of it. Many events that failed together then do not all come back at the same moment.`,
          `The dashed circle is the next retry, at ${at(stored("patient").at)}. A retry goes to a shard that another server polls, if there is one. So if the network of one server is broken, it makes only one of the attempts of an event.`),
      },
      {
        mark: ["#times", "#target-shop-example"],
        run: async kept => { setTarget("shop.example", "ok"); await runUntil(() => stored("patient").state === "delivered", 10); setRunning(false); kept.all = eventsOf("patient"); showExchange(kept.all.at(-1)); },
        then: kept => p(
          `shop.example works again, and attempt ${kept.all.length} was accepted ${seconds(kept.all.at(-1).endedAt - kept.due)} after the time of the event.`,
          `All ${kept.all.length} requests had the same <code>Idempotency-Key</code>, so a target can tell that they are one event.`,
          `Status 503 may pass. After status 400, another attempt could not help, and an event fails at once. The next steps show that.`),
      },
      {
        mark: ["#tenant-acme", "#target-shop-example", "#messages"],
        run: async kept => {
          showExchange(await askForMessages("acme", MESSAGES_URL())); setTarget("shop.example", "refusing");
          Object.assign(kept, once()); await createSchedule({ tenant: "acme", name: "hopeless", when: kept.when, url: urlOf("shop.example") }); kept.due = stored("hopeless").at;
        },
        then: kept => p(
          `acme wants to know when an event fails for good. It gave the service a URL at another target, mail.example, with <code>PUT /failure-messages</code>. It does this once, and not for each schedule.`,
          `shop.example now answers with status 400, and acme has another event for it at ${at(kept.due)}.`),
      },
      {
        mark: ["#target-mail-example", "#messages"],
        say: () => p("The clock runs until the service has told acme."),
        run: async kept => {
          const told = () => session.exchanges.find(e => e.failures && e.endedAt);
          await runUntil(() => eventsOf("hopeless")[0]?.endedAt, 10); kept.failed = eventsOf("hopeless")[0].endedAt;
          await runUntil(told, 60); setRunning(false); kept.told = told(); showExchange(kept.told);
        },
        then: kept => p(
          `The event failed at ${at(kept.failed)}, after its first attempt. ${seconds(kept.told.at - kept.failed)} later, ${server(kept.told.server)} sent a <b>failure message</b> to mail.example. It names the schedule and says what went wrong.`,
          `The service waits for a while before it sends one. If a thousand events fail because a target is down, acme gets one message about all of them.`,
          `Under ${toTab("items")}, the <b>message setting</b> of acme says up to when it has been told. acme can also ask at any time, with <code>GET /schedules?State=FAILED</code>.`),
      },
    ],
  },
  {
    when: "a server crashes while it sends",
    span: "1 min",
    steps: [
      {
        mark: ["#servers", "#target-shop-example"],
        say: () => p("The clock runs until a server has sent an event to a target that needs 3 seconds to answer."),
        run: async kept => {
          setTarget("shop.example", "slow"); Object.assign(kept, once());
          await createSchedule({ tenant: "acme", name: "order", when: kept.when, url: urlOf("shop.example") });
          await runUntil(() => eventsOf("order").length, 10);
          const { at: sentAt, server: sender } = eventsOf("order")[0];
          await runUntil(hasPassed(sentAt + 1200), 1); setRunning(false);
          Object.assign(kept, { sentAt, sender });
        },
        then: kept => p(`${server(kept.sender).replace("s", "S")} has sent the event and waits for the answer. shop.example needs 3 seconds for it. The next step kills the server.`),
      },
      {
        mark: ["#servers", "#times"],
        run: async kept => { kept.held = session.view.shards.filter(s => s === kept.sender).length; command({ do: "kill_server", server: kept.sender }); kept.until = stored("order").at; },
        then: kept => p(
          `${server(kept.sender).replace("s", "S")} is gone, and nobody knows whether shop.example got the event.`,
          `The table still has two things from it: the leases on ${kept.held} shards, and the claim on this schedule until ${at(kept.until)}. The others leave both alone until they run out. From their side, a crashed server looks the same as a slow one.`),
      },
      {
        mark: ["#table", "#servers", "#times"],
        say: () => p("The clock runs until the leases have run out."),
        run: async kept => {
          const from = session.view.now; clock.slowsDown = false;
          await runUntil(() => session.view.shards.every(s => s !== null && s !== kept.sender), 1); setRunning(false);
          clock.slowsDown = true; kept.pause = session.view.now - from;
        },
        then: kept => p(
          `After ${seconds(kept.pause)}, the other servers had all its shards. A lease lasts 15 seconds, so events in these shards can be late by about that much after a crash.`,
          `A server that is stopped in a planned way hands its shards over first, and no event is late. To compare, you can click a server after this guide and choose <b>Stop it</b>.`),
      },
      {
        mark: ["#times", "#target-shop-example"],
        run: async kept => { await runUntil(() => stored("order").state === "delivered", 10); setRunning(false); kept.all = eventsOf("order"); showExchange(kept.all.at(-1)); },
        then: kept => p(
          `When the claim had run out, ${server(kept.all.at(-1).server)} sent the event again, and it was accepted.`,
          `shop.example has now received it twice. The service promises to deliver <b>at least once</b>: it repeats an event if it cannot be sure. The target finds the same <code>Idempotency-Key</code> in both requests and can ignore the second.`),
      },
    ],
  },
  {
    when: "a target never answers",
    span: "1 min",
    steps: [
      {
        mark: ["#target-mail-example", "#times"],
        run: async kept => {
          setTarget("mail.example", "silent"); Object.assign(kept, atOnce());
          for (let n = 1; n <= 60; n++) await createSchedule({ tenant: "acme", name: `mail-${n}`, when: kept.when, url: urlOf("mail.example") });
          for (let n = 1; n <= 3; n++) await createSchedule({ tenant: "acme", name: `shop-${n}`, when: kept.when, url: urlOf("shop.example") });
        },
        then: kept => p(
          `mail.example now takes requests and never answers them. acme has 60 events for it, and 3 for shop.example. All of them are for the minute that has begun, so they are due at once.`,
          `The 60 share one row, because they are so many.`),
      },
      {
        mark: ["#times", "#servers"],
        run: async kept => {
          await runUntil(() => [1, 2, 3].every(n => stored(`shop-${n}`).state === "delivered") && session.view.now > kept.due + 2500, 10); setRunning(false);
          kept.late = Math.max(...[1, 2, 3].map(n => eventsOf(`shop-${n}`)[0].at - kept.due));
          kept.open = [...session.open.values()].filter(e => e.kind === "event").length;
        },
        then: kept => p(
          `All 3 events for shop.example were sent within ${seconds(kept.late)}.`,
          `Only ${kept.open} of the 60 are on their way to mail.example. Each server makes at most 10 deliveries at once to one target of a tenant. These limits are called <b>slots</b>. The other events wait, and leave room for everybody else.`),
      },
      {
        mark: ["#times"],
        run: async kept => { await runUntil(hasPassed(kept.due + 45000), 10); setRunning(false); kept.waits = session.view.schedules.filter(s => s.name.startsWith("mail-") && s.state === "scheduled").length; },
        then: () => p(
          `A target has 5 seconds to answer. Then the server gives up the attempt. When 5 different events have failed, the server <b>pauses</b> mail.example. From then on one event at a time tries it, less and less often, and the others wait.`,
          `Click mail.example and choose <b>accepts it</b>. All of them arrive, at the latest about a minute after that.`),
      },
    ],
  },
  {
    when: "many events wait for a target that is down",
    span: "15 min",
    steps: [
      {
        mark: ["#target-mail-example", "#times"],
        run: async kept => {
          setTarget("mail.example", "silent"); Object.assign(kept, once());
          for (let n = 1; n <= 100; n++) await createSchedule({ tenant: "acme", name: `mail-${n}`, when: kept.when, url: urlOf("mail.example") });
        },
        then: kept => p(
          `mail.example takes requests and never answers them. acme has 100 events for it in the first half of the minute that begins at ${at(kept.due)}.`,
          `Each event can have 11 attempts within about 15 minutes. If every event used them, mail.example would get 1,100 requests, and none of them would help.`),
      },
      {
        mark: ["#target-mail-example", "#servers", "#times"],
        say: () => p(`The clock runs until all servers have noticed that mail.example is down.`),
        run: async kept => {
          const isPaused = () => session.view.servers.every(s => s.paused.some(([, host]) => host === "mail.example"));
          await runUntil(() => isPaused() || hasPassed(kept.due + 60000)(), 10); setRunning(false); kept.first = toMail().length;
        },
        then: kept => p(
          `The servers sent ${kept.first} requests until all of them had noticed.`,
          `When 5 different events have failed in a row, a server <b>pauses</b> the target. From now on it lets one event at a time try whether mail.example works again: after about 5 seconds, then 10, 20 and 40, and then once a minute. The other events wait and use up no attempts.`),
      },
      {
        mark: ["#times", "#messages"],
        run: async kept => { await runUntil(hasPassed(kept.due + 600000), 60); setRunning(false); kept.sent = toMail().length; },
        then: kept => p(
          `mail.example has been down for 10 minutes, and has got ${kept.sent} requests in all. Each of the three servers finds out for itself and makes its own tries, so that none has to ask another.`,
          `A pause is for one tenant and one path. Another path at mail.example would get its events as usual, and so would another tenant.`),
      },
      {
        mark: ["#target-mail-example", "#times"],
        run: async kept => {
          setTarget("mail.example", "ok"); kept.works = session.view.now;
          const isDone = () => session.view.schedules.filter(s => s.name.startsWith("mail-")).every(s => s.state === "delivered");
          await runUntil(() => isDone() || hasPassed(kept.works + 300000)(), 60); setRunning(false);
          kept.delivered = session.view.schedules.filter(s => s.name.startsWith("mail-") && s.state === "delivered").length;
          kept.took = session.view.now - kept.works;
        },
        then: kept => p(
          `mail.example works again, and ${kept.delivered === 100 ? "all 100" : kept.delivered} events have arrived. The last one came ${seconds(kept.took)} later. On each server, the first event that was accepted ended the pause, and the others followed at once.`,
          `An event waits like this until it is older than its caller allows, by default one hour. Then it fails, and acme can be told of that.`),
      },
    ],
  },
  {
    when: "one server cannot reach a target",
    span: "15 min",
    steps: [
      {
        mark: ["#server-1", "#target-mail-example"],
        run: async kept => {
          setNetwork(1, "mail.example", false); Object.assign(kept, atOnce());
          for (let n = 1; n <= 60; n++) await createSchedule({ tenant: "acme", name: `mail-${n}`, when: kept.when, url: urlOf("mail.example") });
          kept.here = session.view.schedules.filter(s => s.name.startsWith("mail-") && session.view.shards[s.shard] === 1).length;
        },
        then: kept => p(
          `The network between server 2 and mail.example is broken. Servers 1 and 3 still reach mail.example, and server 2 still reaches the table.`,
          `acme has 60 events for mail.example. All of them are for the minute that has begun, so they are due at once. Each is in a random shard, and ${kept.here} of them are in shards of server 2.`),
      },
      {
        mark: ["#servers", "#target-mail-example", "#times"],
        run: async kept => {
          await runUntil(hasPassed(kept.due + 4500), 10); setRunning(false);
          const accepted = toMail().filter(e => e.isOk);
          kept.own = accepted.filter(e => e.attempt === 1).length; kept.others = accepted.length - kept.own; kept.lost = toMail().filter(e => e.server === 1 && e.endedAt).length;
          showExchange(toMail().find(e => e.server === 1));
        },
        then: kept => p(
          `Servers 1 and 3 have delivered the ${kept.own} events of their own shards${kept.others ? `, and already ${kept.others} that server 2 could not deliver` : ""}.`,
          `Server 2 made ${kept.lost} attempts, as many as it makes at once to one target of a tenant. It got no connection within 3 seconds and gave them up. Like after any failure, it plans a retry for each event.`),
      },
      {
        mark: ["#times", "#servers"],
        run: async kept => {
          const isDone = () => session.view.schedules.filter(s => s.name.startsWith("mail-")).every(s => s.state === "delivered");
          kept.wasPaused = false; clock.slowsDown = false;
          await runUntil(() => { kept.wasPaused ||= session.view.servers[1].paused.length > 0; return isDone() || hasPassed(kept.due + 300000)(); }, 10); setRunning(false); clock.slowsDown = true;
          const accepted = toMail().filter(e => e.isOk);
          kept.delivered = accepted.length; kept.retried = accepted.filter(e => e.attempt > 1).length;
          kept.last = Math.max(...accepted.map(e => e.at)) - kept.due;
        },
        then: kept => p(
          `${kept.delivered === 60 ? "All 60" : kept.delivered} events have arrived, the last one after ${seconds(kept.last)}. ${kept.retried} of them needed more than one attempt.`,
          `A retry always goes to a shard that <b>another server</b> polls, and that one makes the next attempt. This is the same after every failure, so no server has to find out whose network is broken.`,
          kept.wasPaused ? `After 5 failures server 2 paused mail.example, as if it were down, and its other events waited. Then it saw in the table that others had delivered what had failed here. It ended the pause, so that these events could move on as well.` : ""),
      },
      {
        mark: ["#times", "#servers"],
        run: async kept => {
          const every = 5 * 60000, first = Math.ceil(session.view.now / every) * every, all = [];
          for (let n = 1; n <= 30; n++) all.push(await createSchedule({ tenant: "acme", name: `often-${n}`, when: { ScheduleExpression: "cron(0/5 * * * ? *)" }, url: urlOf("mail.example") }));
          kept.count = all.filter(e => e.isOk).length;
          const failed = () => session.exchanges.filter(e => e.schedule?.startsWith("often-") && e.outcome === "not_reached").length;
          clock.slowsDown = false;
          await runUntil(hasPassed(first + every / 2), 60); kept.first = failed();
          await runUntil(hasPassed(first + 1.5 * every), 600); kept.second = failed() - kept.first;
          await runUntil(hasPassed(first + 2.5 * every), 600); setRunning(false); clock.slowsDown = true; kept.third = failed() - kept.first - kept.second;
          kept.isGone = !session.view.schedules.some(s => s.name.startsWith("often-") && session.view.shards[s.shard] === 1);
        },
        then: kept => p(
          `acme now also has ${kept.count} schedules that run every 5 minutes. In their first run, ${kept.first} attempts of server 2 failed, in the second ${kept.second}, and in the third ${kept.third}. A schedule stays in the shard that a retry has moved it to, so schedules that repeat leave server 2 by themselves.${kept.isGone ? " In the table, none of their dots is in a cell of server 2 any more." : ""}`,
          `New events still go to all shards, and about a third of them belong to server 2. They come late until somebody repairs its network or stops it. Its log tells an operator: <code>another server can reach an endpoint that fails here</code>.`),
      },
    ],
  },
  {
    when: "a tenant sends far too much",
    span: "30 s",
    steps: [
      {
        mark: ["#tenant-initech", "#messages"],
        run: async kept => {
          setTarget("shop.example", "slow"); Object.assign(kept, atOnce());
          await createSchedule({ tenant: "globex", name: "globex-report", when: kept.when, url: urlOf("mail.example") });
          const all = [];
          for (let n = 1; n <= 250; n++) all.push(await createSchedule({ tenant: "initech", name: `flood-${n}`, when: kept.when, url: urlOf("shop.example"), server: 0 }));
          kept.refused = all.filter(e => !e.isOk); showExchange(kept.refused[0]);
        },
        then: kept => p(
          `initech sent 250 requests to server 1 at the same moment. The first ${250 - kept.refused.length} were accepted, and the other ${kept.refused.length} got status 429.`,
          `Each server accepts 50 requests a second from a tenant, and up to 100 at once after a quiet time. The requests of other tenants do not count toward that. globex has asked for one event. All of them are for the minute that has begun, so they are due at once.`),
      },
      {
        mark: ["#times", "#servers"],
        run: async kept => {
          await runUntil(() => stored("globex-report").state === "delivered" && session.view.now > kept.due + 1500, 10); setRunning(false);
          kept.late = eventsOf("globex-report")[0].at - kept.due; kept.open = [...session.open.values()].filter(e => e.schedule?.startsWith("flood")).length;
        },
        then: kept => p(
          `The event of globex was sent within ${seconds(kept.late)}. Of the ${250 - kept.refused.length} events of initech, ${kept.open} are on their way and the others wait for a slot.`,
          `The servers go through the tenants in turn, so a long queue of one tenant does not stand before the events of another.`),
      },
      {
        mark: ["#times"],
        run: async kept => { const mine = () => session.view.schedules.filter(s => s.name.startsWith("flood")); await runUntil(() => mine().every(isFinished), 10); setRunning(false); kept.took = Math.max(...mine().map(s => s.at)) - kept.due; },
        then: kept => p(`The events of initech have all arrived, the last after ${seconds(kept.took)}. Its target needs 3 seconds for each, so initech has to wait for its own target, and nobody else does.`),
      },
    ],
  },
  {
    when: "the store fails for a while",
    span: "3 min",
    steps: [
      {
        mark: ["#table"],
        run: async kept => { Object.assign(kept, once()); await createSchedule({ tenant: "acme", name: "report", when: { ScheduleExpression: "cron(* * * * ? *)" }, url: urlOf("shop.example") }); await runUntil(() => eventsOf("report").some(e => e.endedAt), 10); await runUntil(hasPassed(kept.due + 20000), 10); command({ do: "set_store", behavior: "fails" }); setRunning(false); kept.failed = session.view.now; },
        then: kept => p(`acme gets an event every minute, and the first has arrived. At ${at(kept.failed)} the store began to fail: every call to it ends with an error.`),
      },
      {
        mark: ["#messages", "#table"],
        run: async kept => {
          let answer; const body = scheduleBody({ ScheduleExpression: "rate(1 hour)" }, urlOf("shop.example"), {});
          call({ method: "POST", path: "/schedules/other", tenant: "acme", body }).then(e => { answer = e; });
          await runUntil(() => answer && session.view.now > kept.failed + 100000, 10); setRunning(false); showExchange(answer);
        },
        then: kept => p(
          `A new schedule got status 503. The service only says that it has accepted a schedule once it is stored, so here the caller knows that it has to ask again.`,
          `No event has been sent since then. A server that cannot write its claim does not send, because another one could be sending the same event. The leases have run out too, so the shards have lost their colors.`),
      },
      {
        mark: ["#table", "#times"],
        run: async kept => { command({ do: "set_store", behavior: "works" }); kept.back = session.view.now; const known = eventsOf("report").length; clock.slowsDown = false; await runUntil(() => eventsOf("report").filter(e => e.endedAt).length > known && session.view.shards.every(s => s !== null), 1); setRunning(false); clock.slowsDown = true; kept.all = eventsOf("report").slice(known); showExchange(kept.all[0]); },
        then: kept => p(
          `The store works again since ${at(kept.back)}. The servers took their shards, found what was due, and sent the event of <b>${kept.all[0].headers["x-schedule-time"].slice(11, 19)}</b>.`,
          `Nothing was lost, because everything that matters is in the table. If a schedule has missed several runs, the service makes up the latest one and leaves out the others.`),
      },
    ],
  },
];

const guide = { current: null, step: 0, kept: null, turn: 0, seen: new Set() };
const titleOf = ({ name, when }) => name ?? `When ${when}`;

// From the first step until the last one has run. The picture belongs to the guide for
// that time, and cannot be clicked or reached with the keyboard.
const isGuided = () => document.body.classList.contains("guided");
function setGuided(isGuided) {
  document.body.classList.toggle("guided", isGuided);
  for (const part of document.querySelectorAll(".column, #store")) part.inert = isGuided;
}

function mark(selectors) {
  document.querySelectorAll(".is-marked").forEach(element => element.classList.remove("is-marked"));
  for (const selector of selectors) {
    if (selector.slice(1) in TABS) openTab(selector.slice(1));
    else $(selector).classList.add("is-marked");
  }
}

// The servers go on from where they are.
function leaveGuide() {
  unpick();
  if (!guide.current) return;
  Object.assign(guide, { current: null, turn: guide.turn + 1 });
  Object.assign(clock, { until: null, slowsDown: true });
  setGuided(false);
  mark([]);
  setRunning(true);
}

async function startGuide(one) {
  leaveGuide();
  setRunning(false);
  Object.assign(timeline, { isChosen: true, span: one.span, lanes: new Map() });
  messages.shown = null;
  forgetItems();
  await startAgain(); buildStage();
  Object.assign(guide, { current: one, step: 0, kept: {} });
  setGuided(true);
  await runStep();
}

async function runStep() {
  const { current, step, kept } = guide, turn = ++guide.turn, { say: before, run, then, mark: marked } = current.steps[step];
  const isLast = step === current.steps.length - 1;
  showPanel(`${BACK}<h2>${titleOf(current)}</h2><p class="step">Step ${step + 1} of ${current.steps.length}</p>
    <div class="text busy" aria-live="polite">${before?.(kept) ?? p("The clock runs.")}</div><button type="button" class="main" disabled>Wait…</button>`);
  const text = $("#panel .text"), button = $("#panel .main");
  mark(marked);
  await run(kept);
  if (turn !== guide.turn) return;
  text.innerHTML = then(kept);
  text.classList.remove("busy");
  button.disabled = false;
  button.textContent = "Next step";
  if (isLast) endGuide(button);
  else button.addEventListener("click", () => { guide.step++; runStep(); });
  button.focus({ preventScroll: true });
}

// The picture can be clicked again, and the text stays until something is.
function endGuide(button) {
  guide.seen.add(guide.current);
  setGuided(false);
  const next = GUIDES[GUIDES.indexOf(guide.current) + 1];
  button.textContent = next ? "Next guide" : "Back to all guides";
  button.dataset[next ? "guide" : "home"] = next ? GUIDES.indexOf(next) : "";
  button.before(make("p", {}, next ? `This guide ends here. The next one shows what happens when ${next.when}.` : "This was the last guide."));
  button.after(make("p", { class: "note" }, "Or click something in the picture, and go on from here yourself."));
}
