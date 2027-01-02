# Decision: delivery slots

**Status:** proposed on 2027-01-01 by an agent. An engineer approved the proposed changes 2 to 4 on 2027-01-02, and decided on the same day against a limit for all slow targets together (D-ENG-17). The rest is not accepted yet.

**Statements it concerns:** L-DEL-1 to L-DEL-5, L-FIX-32, L-FIX-33, B-TIME-1, B-TIME-5, B-TEN-2 to B-TEN-4, P-REL-10, P-REL-11, D-ENG-8, D-ENG-9, D-ENG-17, D-AGT-4.

## The problem

Targets belong to tenants, and the service does not control how long they take to answer. A delivery uses a connection, two open files, some memory, and sometimes a thread for as long as it lasts. A target that answers in 0.2 seconds uses these for 0.2 seconds. One that hangs uses them for 5 seconds, the longest that L-DEL-1 allows, which is 25 times as much.

Without limits, whoever has the slowest targets gets the most of the server. One tenant, or one host that is down, could use all of it, and the events of everybody else would be late.

## The decision

A delivery slot is permission to have one delivery in progress. An event needs four of them at once, and holds them from before its claim until its outcome is stored:

| Slots of | On each server | What the limit protects |
|---|---|---|
| The server | 10,000 | The server |
| One tenant | 50 | The other tenants |
| One host of a tenant | 10 | The other targets of the tenant |
| One host, for all tenants together | 2,500 | Events for other hosts |

An event without a slot waits in the memory of the server. Waiting writes nothing and uses up no attempt. When a slot becomes free, tenants take turns, and within a tenant the target with the fewest deliveries in progress goes first.

All four limits are fixed numbers in the configuration. None of them adapts to what the server observes, and each server applies them by itself. An endpoint that keeps failing gets less than they allow, see [pausing endpoints](pausing-endpoints.md).

## What speaks for it

- **The worst case is known.** Memory, connections and threads have an upper limit, whatever targets do.
- **One bad tenant or one bad host cannot hurt the others.** The tests of B-TEN-2 to B-TEN-4 show this.
- **Waiting is cheap.** It costs no writes, no attempts and no time of a claim, so a backlog adds no load to the store.
- **Nothing has to be coordinated.** No server asks another, and no call to the store is needed to get a slot.
- **It is small.** The limits and the turns are about 700 lines without tests, and can be tested without a network.

## What speaks against it

- **Many slow targets together are not contained.** Each tenant and each host can be far below its limit while all of them use up the server. This is the largest weakness, see the evidence.
- **Free slots stay unused.** A tenant with a large backlog gets 10 slots for its target even if the other 9,990 are free.
- **The total depends on the number of servers.** A target gets up to 10 deliveries at once from each server, so 30 from three and 100 from ten. Adding servers for other tenants raises the load on this target.
- **A host is a name.** Two services behind one name share the 10 slots. A thousand names behind one provider count as a thousand hosts, so an outage of the provider gets past the limit for a host.
- **10 fits nobody in particular.** It is too much for some targets and too little for others, and only the tenant knows.

## Evidence

The numbers come from tests that run the real dispatcher in simulated time. To repeat them:

```sh
cargo test -p cron-service slow_targets -- --nocapture
```

### Many tenants whose targets hang

Every tenant has a target of its own and a schedule that runs every minute. Healthy targets answer within 0.4 seconds. The server has a fortieth of its slots and gets a fortieth of 80,000 events, so each slot has as many as at full size. The settings were 4,000 slots and 10 seconds until 2027-01-02, and are 10,000 and 5 since then. The load test with real HTTP and all 80,000 events needed 5.9 seconds without hanging targets, and the simulation 5.4.

Seconds after the full minute until events for **healthy** targets had started:

| Targets that hang | Slots | Timeout | Half | 99% | Last |
|---|---|---|---|---|---|
| None | 4,000 | 10 s | 2.6 | 5.3 | 5.4 |
| 1% | 4,000 | 10 s | 2.9 | 6.1 | 6.4 |
| 5% | 4,000 | 10 s | 6 | 13 | 13 |
| 10% | 4,000 | 10 s | 14 | 26 | 27 |
| 20% | 4,000 | 10 s | 23 | 45 | 45 |
| 10% | 4,000 | 5 s | 6 | 13 | 14 |
| 10% | 10,000 | 10 s | 2 | 7 | 7 |
| 20% | 10,000 | 10 s | 8 | 19 | 20 |
| None | 10,000 | 5 s | 1.0 | 2.0 | 2.1 |
| 10% | 10,000 | 5 s | 1.6 | 3.4 | 3.5 |
| 20% | 10,000 | 5 s | 3 | 6 | 6 |

These are the numbers for 80,000 events at one moment. Until 2027-01-02, every full minute was like this. Since then the service spreads the events over the first 30 seconds of their minute (B-TIME-5), and one moment has so many only after an outage. Seconds after their fire times, with 10,000 slots and a timeout of 5 seconds:

| Targets that hang | Half | 99% | Last |
|---|---|---|---|
| None | 0.0 | 0.1 | 0.1 |
| 10% | 0.0 | 0.1 | 0.1 |
| 20% | 0.1 | 0.5 | 0.8 |

Every run of a healthy target was attempted in all of these.

A trial that is not in the repository also had a limit for slow targets, which are those whose last attempt took more than 2 seconds: together they can use at most 1,000 of the 4,000 slots. With 10% of hanging targets and a timeout of 10 seconds, the last event then started after 6 seconds in place of about 26. About a quarter of the hanging targets got no attempt in their minute. Such a limit helps only from the second minute on, because a server has to see a slow answer first. It will not be built: with 10,000 slots and a timeout of 5 seconds, the last event starts after 3.5 seconds without it, and after 0.1 if the events are spread over their minute.

Only targets that hang cost this much. A refused connection or an error status ends the delivery at once.

One-time events are worse, because of their retries. By default an event gets 11 attempts within about 15 minutes, which is 55 seconds of a slot if all of them hang. If at least 5 events for the same path fail, the server [pauses](pausing-endpoints.md) it since 2027-01-02, and all of them together use at most one slot. At the peak load of L-LOAD-2, spread evenly, and with three servers, all slots are in use once about 13% of the events have gone to hanging targets for 15 minutes. With 4,000 slots and a timeout of 10 seconds it was about 2.5%. This is calculated.

### Real HTTP, without hanging targets

The load test, twice with each setting, alternately, on 8 hardware threads that the server shared with the load tool:

| Events at one moment | Targets answer in | Slots | Last event started after |
|---|---|---|---|
| 40,000 | 1 s | 4,000 | 9.9 and 10.0 s |
| 40,000 | 1 s | 10,000 | 4.2 and 4.3 s |
| 80,000 | 0.2 s | 4,000 | 7.0 and 7.0 s |
| 80,000 | 0.2 s | 10,000 | 7.1 and 7.2 s |

With fast targets, the processors are the limit, and more slots change next to nothing.

### Memory

One server over HTTPS, with the in-memory store, and with all slots in use by targets that take the request and never answer. Measured on 2027-01-02, for 30 to 78 seconds, in a trial that is not in the repository:

| Slots | Input | Peak memory | For each delivery |
|---|---|---|---|
| 4,000 | 100 bytes | 271 MB | 61 KB |
| 10,000 | 100 bytes | 682 MB | 64 KB |
| 10,000 | 60 KB | 3,019 MB, of which about 590 are the schedules in the store | 243 KB |

Every delivery had one open file. The targets had addresses in place of names, so there were no lookups.

### One tenant with many events at one moment

8,000 events of one tenant for one healthy host, due at the same moment, with three servers. The same tenant has a schedule that runs every minute for the same host, and one for another host.

| The target answers in | Slots for the target, on each server | Last event started after | Every minute, same host: runs without an attempt | Every minute, other host |
|---|---|---|---|---|
| 0.2 s | 10 | 73 s | 1 | none |
| 1 s | 10 | 288 s | 4 | none |
| 1 s | 50 | 57 s | none | none |

If the target answers in 4 seconds, the burst takes about 18 minutes, which is calculated.

With `MaximumEventAgeInSeconds` at its lowest value of 60 and answers after 1 second, 6,309 of the 8,000 events failed without having been sent once.

### The order of the turns

Turns go by the name of the tenant. In a trial with healthy targets and nothing due between the full minutes, 98% of the tenants in the last tenth of one minute were in the last tenth of the next one too, about 5 seconds late each time. With 1% of hanging targets, this was gone. Since events are spread over their minute, hardly any tenant has to wait for its turn.

### Not checked

- Events for healthy targets beside hanging ones over real HTTP, and anything of this on DynamoDB.
- The memory of a server that also looks up names, uses DynamoDB or has a full backlog.

## What tenants and targets notice

| What they see | When | What tells them why |
|---|---|---|
| Events start seconds after their fire time | Very many events are due at one moment, such as after an outage. In normal operation, events are spread over their minute since 2027-01-02 (B-TIME-5). | Nothing |
| Events of a burst wait, and thousands of them wait for minutes | More than 30 are due at one moment for one host, with three servers, or more come in a minute than the host can take | Nothing. The schedule says `SCHEDULED` with no attempts. |
| A schedule that runs every minute misses runs | Another schedule of the tenant has a burst for the same host | The list of failures, and `LastFailure` in the schedule, with the number of missed runs. |
| An event fails without having been sent, although the target is healthy | It waited longer than its `MaximumEventAgeInSeconds` | "the event expired before it could be delivered" |
| All events are late | Very many targets of other tenants hang | Nothing |
| A target gets more requests at once than before | The operator has added servers | Nothing |

[`api.html`](../../api.html) says how many deliveries a target gets at once, how long it has to answer, and that an event can fail without having been sent.

## Other approaches

| Approach | What it would improve | Why it is not chosen |
|---|---|---|
| More slots, and a shorter timeout | Many slow targets together: 20% of hanging targets cost nothing noticeable | **Done on 2027-01-02.** Targets that need 5 to 10 seconds have to answer 202 first. |
| A limit for all slow targets together | The same, for longer outages and larger shares | **Decided against on 2027-01-02.** More slots and a shorter timeout do more. It would do nothing in the first minute, leave some of the slow targets without an attempt, and make a server behave differently after what it has seen. [Pauses](pausing-endpoints.md) do a part of this since 2027-01-02, for paths with several events. |
| A concurrency or a rate that the tenant chooses for its target | 10 would no longer have to fit everybody. Cloud Tasks and EventBridge API destinations have such a setting. | Another setting to understand, and nobody has asked. Good if tenants do. |
| Limits that adapt to each target | No number to choose | Hard to predict and to test. [limits.md](../limits.md) says that no limit adapts to load, so the worst case is known in advance. |
| Letting a tenant use free slots of others | Faster bursts | The slots come back only after up to 5 seconds if the target hangs, and the target gets a load that nobody agreed to. |
| Limits for the whole fleet | The same load on a target with any number of servers | Calls to the store for each delivery, or a limit that changes whenever a server joins. |
| A queue for each tenant, such as SQS | Nothing here. Something still has to limit the deliveries that wait for an answer. | Another service to run, and a second place for events. |
| Cells: groups of tenants with servers of their own | An outage reaches only some tenants | Useful at a larger size, and independent of this decision, see D-GAP-5. |

## Proposed changes

1. Keep the four limits and the turns.
2. Raise `delivery_slots` to 10,000, the highest that L-FIX-32 allows, and `delivery_slots_per_host` to 2,500. The limit on open files has to grow to about 24,000, and a server needs 4 GB of memory. **Done on 2027-01-02.**
3. Lower `timeout_ms` to 5,000. **Done on 2027-01-02.** This is what EventBridge API destinations and Shopify allow. GitHub allows 10 seconds. Targets notice it, so it is best done before there are tenants.
4. Say in `api.html` how many deliveries a target gets at once, and that an event can fail without having been sent. **Done on 2027-01-02.**
5. Add a promise to [behavior.md](../behavior.md): with 10% of hanging targets, events for the others start within 10 seconds of their fire time.

## When to look at this again

- `cron_delivery_slots_in_use` stays above half of `delivery_slots` for 5 minutes in normal operation. Then add servers, and look at the four limits again.
- Several tenants ask for more, or for fewer, deliveries at once. Then let them choose.
- There are more than ten servers, so that a target gets 100 deliveries at once.

## Sources

- [Using dependency isolation to contain concurrency overload](https://aws.amazon.com/builders-library/dependency-isolation/), Amazon Builders' Library: the same problem with slow dependencies, fixed limits for each of them, and why timeouts alone are not enough.
- [Avoiding insurmountable queue backlogs](https://aws.amazon.com/builders-library/avoiding-insurmountable-queue-backlogs/), Amazon Builders' Library: putting the excess of one customer aside.
- [EventBridge API destinations](https://docs.aws.amazon.com/eventbridge/latest/userguide/eb-api-destinations.html): a timeout of 5 seconds and an invocation rate for each destination.
- [Cloud Tasks queues](https://docs.cloud.google.com/tasks/docs/configuring-queues): a rate and a number of tasks at once for each queue.
- Timeouts of webhooks: [Shopify](https://shopify.dev/docs/apps/build/webhooks/subscribe/https), [GitHub](https://docs.github.com/en/webhooks/testing-and-troubleshooting-webhooks/troubleshooting-webhooks).
