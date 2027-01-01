# Decision: events are delivered at least once

**Status:** proposed on 2027-01-01 by an agent. No engineer has accepted it yet.

**Statements it concerns:** D-AGT-1, B-DEL-2, B-DEL-4, B-DEL-5, B-DEL-8, L-DEL-1, L-DEL-8, L-FIX-11, P-REL-2, P-REL-5.

## The problem

A server sends an event to a target and then writes to the table that it has arrived. These are two systems, and nothing can change both at once. If the server crashes in between, or the answer of the target is lost, nobody knows whether the event has arrived. Then it can be sent again and may arrive twice, or not be sent again and may be lost.

Two servers can also find the same event at the same time, for example while a shard moves from one to the other.

## The decision

An event is sent again if its outcome is not known.

1. Before a server sends an event, it claims it with a write that only one server can make. The claim lasts 30 seconds and counts as an attempt.
2. It sends the event. Every attempt carries the same `Idempotency-Key`, so the target can recognize a repeat.
3. It stores the outcome. If that fails, it tries up to three times.
4. If no outcome is stored, the claim runs out, and the event comes due again like any other.

A caller who would rather lose an event than get it twice sets `MaximumRetryAttempts` to 0. Then it is sent at most once.

## What speaks for it

- **No event is lost without a trace.** It arrives, or its schedule shows why it failed.
- **The caller can choose the other side,** for each schedule.
- **Nobody has to clean up after a crash.** The claim runs out by itself.
- **Two servers never send the same event at the same time,** even if both have found it.

## What speaks against it

- **Every target has to recognize repeats.** Many will not, and their owners find out when a customer is charged twice.
- **A slow target gets many repeats.** One that handles every event, and always needs longer than the timeout, looks the same as one that is down.
- **After a crash, the events in progress are late.** They wait until their claims run out, 30 seconds after they started.
- **The claim costs a write** to the table and two to the index, half of what a run costs. See [the due index](due-index.md).

## Evidence

Simulated, with three servers that get 60 events a second for a minute. Each case ran three times with its own seed. The trial is not in the repository.

| What happens | Events | Sent more than once | The repeat comes after |
|---|---|---|---|
| Nothing | 3,600 | 0 | |
| A server is stopped as planned | 3,600 | 0 | |
| A server crashes, targets answer after 0.2 s | 3,600 | 0, 17 and 23 | 30 s |
| A server crashes, targets answer after 2 s | 3,600 | 34, 41 and 42 | 30 s |
| Targets answer after 11 s, with a timeout of 10 s | 60 | 60, each of them 11 times | 13 to 14 s |

- **A crash repeats what was in progress, and nothing else.** In production that is the number of slots in use on that server: about 270 when it starts 1,333 events a second and targets answer in 0.2 seconds, and up to 4,000 at a full minute. This is calculated.
- **Most repeats will come from slow targets.** They need no fault of the service, and each event comes 11 times. At the end it counts as failed, although the target has handled it every time.

The tests that hold the promise are `every_promise_holds_despite_faults`, `no_sequence_breaks_a_promise_about_a_one_time_event` and `an_event_is_sent_when_the_answer_to_its_claim_is_lost`.

**Not checked:** how often servers crash, and how many targets need longer than the timeout.

## What tenants and targets notice

| What they see | When | What tells them why |
|---|---|---|
| An event arrives twice, 30 seconds apart | A server has crashed | The same `Idempotency-Key`. `X-Schedule-Attempt` is higher. |
| An event arrives 11 times and is listed as failed | The target needs longer than the timeout | `LastError` says that the target did not answer in time |
| An event with `MaximumRetryAttempts` 0 fails without having been sent | A server crashed between the claim and the delivery | `LastError` says that the outcome is not known |

## Other approaches

| Approach | What it would improve | Why it is not chosen |
|---|---|---|
| At most once by default | No repeats | Every crash and every short outage of a target loses events, and most callers would not notice until later. |
| Exactly once | No repeats, and no losses | It needs the target to take part. A target that remembers the `Idempotency-Key` gives the same result. |
| No claims, only the leases of shards | Half of the writes | Whenever a shard moves, two servers can send the same event. That would be in every deployment and not only after a crash. An attempt would not be counted before it is made, so "at most once" could not be promised. |
| Shorter claims that the server renews | Repeats after a crash come sooner | More writes for every slow delivery. A claim has to outlast a slow answer and the calls to the store. |
| No retry after a timeout | Slow targets get no repeats | A target that was down for a moment would lose its events. |

## Proposed changes

1. Keep at least once, with a claim for each event.
2. Say in `api.html` what a slow target gets, which only the README does today: an event is sent again after a timeout, even if the target is still working on it. Name the remedy beside it, which is to store the event and to answer 202 at once.
3. If the timeout is lowered to 5 seconds, as [delivery slots](delivery-slots.md) proposes, more targets are affected. Do both at the same time.

## When to look at this again

- Tenants report repeats, and their targets were not slow.
- `cron_attempts_total{outcome="retried"}` grows without an outage of a target. Then many targets need longer than the timeout.
