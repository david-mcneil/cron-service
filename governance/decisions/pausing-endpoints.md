# Decision: pausing endpoints that keep failing

**Status:** accepted on 2027-01-02. An engineer approved how it works, and decided that a pause is for one path and not for a whole host. An agent chose the numbers in L-FIX-58 to L-FIX-62.

**Statements it concerns:** D-ENG-15, B-DEL-12, B-TEN-3, L-DEL-4, L-FIX-42, L-FIX-58 to L-FIX-62.

## The problem

Every event has its own retries: up to 11 attempts within about 15 minutes. An event learns nothing from the others. If 100 events wait for an endpoint that is down, each of them finds that out again with every attempt.

An engineer saw this on the [try-it page](https://david-mcneil.github.io/cron-service/try-it.html). One tenant had 100 schedules that run every hour, and their target did not answer. It got 1,100 requests within a quarter of an hour, 650 of them in the first two minutes. All of them failed, and so did all 100 events, because their attempts were used up.

That is bad for everybody. The target gets the most requests when it can handle the least. The requests hold delivery slots that others need. And the events are lost although the target may work again half an hour later.

## The decision

A server remembers which endpoints keep failing. An **endpoint** is one path at a host that a tenant's events go to, without the query of the URL.

| Case | What happens |
|---|---|
| 5 different events in a row fail, and another attempt could help | The server **pauses** the endpoint. Events for it wait, and do not use up attempts. |
| An endpoint is paused | One event tries it after about 5 seconds, then 10, 20 and 40, and from then on once a minute. It is the event that has waited for longest. |
| The endpoint accepts an event, or refuses one for good, for example with status 400 | The pause ends, and all events that wait can start, 10 at a time on each server (L-DEL-4). |
| An event gets older than its `MaximumEventAgeInSeconds` while it waits | It fails without another request. |
| A run of a recurring schedule is over while it waits, because the next one is due | It fails without a request, and the next run waits in its place. |
| Another server can reach the endpoint | This server ends its pause, and does not begin another one for a minute. Its own network may be broken. |
| Another tenant sends events to the same URL | It is another endpoint, with pauses of its own. |

"Another attempt could help" is the same rule that decides about retries: no answer, no connection, or a status such as 429 or 503.

Each server finds this out for itself, and keeps it in memory. Nothing of it is stored, and no server asks another.

**A server can be wrong about an endpoint.** If its own network is broken and it still reaches the table, every endpoint seems to be down. Without a further rule it would hold back the events in its shards, which the other servers could deliver. An event that has failed moves to another shard at random, and most of the time another server polls that one. So after a failed try, the server looks whether one of the last 5 events that failed here has been accepted since. If so, the endpoint works, and the events that wait here get their attempt, fail, and go to the others.

## What speaks for it

- **A target that is down gets few requests,** and these tell the service when it works again.
- **Events outlast longer outages.** Waiting uses up no attempts, so an event has until its maximum age, by default one hour. Without pauses it failed after 7 to 14 minutes.
- **Others are not affected.** A paused endpoint uses at most one slot on each server. Without a pause, one that hangs holds up to 10.
- **A single bad event pauses nothing.** The failures have to come from different events, and every success in between starts the count anew.
- **One server without a network does as little harm as before.** It notices after its next failed try that others can deliver what it cannot, and stops holding events back.
- **Waiting costs no writes.** Events wait in the due index, as they do when all slots are in use.
- **Nobody has to configure anything.**

## What speaks against it

- **A tenant hears of failures later.** An event now fails when it is too old, by default after an hour, and the [message](failure-messages.md) comes after that. Before, it came after about a quarter of an hour.
- **After an outage, events wait for up to a minute longer** than they have to, until the next one tries the endpoint.
- **If a whole host is down, every path finds out for itself.** The limit of 10 deliveries at once still holds for all paths together.
- **URLs with an ID in the path are never paused.** With `/orders/123/remind`, every event has an endpoint of its own, and none of them gets 5 failures. These events are retried as before.
- **An endpoint that fails for many events is slow for the others.** If a third of the events fail at random, about one event in 300 begins a pause, and if half of them fail, one in 60. Good events then wait for 5 seconds or longer. The first one that is accepted ends the pause. With one failure in ten, this happens once in about 100,000 events.
- **Every poll reads the waiting events again,** once a second. DynamoDB charges for at least 4 KB, which is more than 25 entries of the index. So about 6,000 waiting events, spread over the 256 shards, cost nothing more. With 40,000, polls cost about six times as much as when they find nothing. This is calculated, and it replaces the writes of the attempts that a pause saves.
- **A failed try costs up to 5 more reads,** to see what became of the events that have failed before.
- **A little more work for every event,** also when nothing fails. In the load test with 20,000 events for the same minute, the last one started after 1.63 seconds in place of 1.53, and the servers used about 1% more processor time.
- **A server remembers at most 50,000 failing endpoints** (L-FIX-62), which limits the memory. What fails beyond that is not paused.
- **Every server makes its own tries.** With three servers, an endpoint gets three a minute.
- **An event can fail late.** Its age is checked when its turn comes, and the event that has been due for longest is first. If the events for an endpoint have different maximum ages, one with a low age can wait behind others that are still good. It fails when its turn comes, and is not sent.

## Evidence

Simulations with the real dispatcher, in simulated time. To repeat them:

```sh
cargo test -p cron-service simulation::pauses -- --nocapture
```

Three servers, and 100 schedules of one tenant that run at the start of every hour and send to one path, which never answers:

| | Without pauses | With pauses |
|---|---|---|
| Requests in the first two minutes | 650 | 43 |
| Requests within the hour | 1,100, all in the first quarter | 190 |
| The endpoint works again after 40 minutes | All 100 events have failed long before | All 100 are accepted, the last one 34 seconds later |

| What else was checked | Result | Test |
|---|---|---|
| Another path at the same host gets an event every minute | From the second minute on, all of them start within a second of their time. At the start of the hour, requests that hang have all slots of the host for 5 seconds. | `an_endpoint_that_is_down_delays_no_others_at_its_host` |
| Three schedules whose events always fail, and a fourth that works, on the same path | The fourth is never late. | `a_few_bad_events_delay_no_others` |
| One of three servers reaches no target | It attempts its events all the same, and the others deliver them. At most 15 of 1,000 events fail, as without pauses. | `a_server_without_a_network_does_not_fail_its_events` |
| Any order of polls, starts and ends, with failures at random | No limit is passed, and no event that could start is left waiting. | `limits_hold_and_no_slot_stays_idle` |
| Every order in which two servers, a caller and the store can act on a schedule, where a server may have paused the endpoint | All promises about attempts hold. | `every_sequence.rs` |

**Not checked:** how often endpoints in practice fail for most of their events and not for all. That decides whether 5 is the right number.

## What tenants and targets notice

| What they see | When | What tells them |
|---|---|---|
| A target gets one request a minute from each server, and then all that have waited | It was down for a while | [`api.html`](../../api.html#tenant) |
| A schedule stays `SCHEDULED` after its time, with few or no attempts | Its endpoint is paused | Nothing names the pause. `LastError` has the error of the last attempt, if there was one. |
| An event fails without having been sent | It got too old while its endpoint was paused | `LastError`: "the event expired while its target did not accept events" |

An operator sees the pauses in `cron_paused_endpoints` and in the log. Events that wait for a paused endpoint do not count as late, because more servers or a faster table would not help them.

## Other approaches

| Approach | What it would improve | Why it is not chosen |
|---|---|---|
| A pause for a whole host | Fewer requests if all of a host is down | Paths of one host can belong to different programs. Delaying events for one that works is worse than some more requests. An engineer decided this. |
| A pause for a host that all tenants share | The same, for all tenants together | Tenants could delay each other's events. A host can also refuse one tenant and not another. |
| Longer waits after each failure, without pauses | Fewer requests | Each event would still find out for itself, and would learn late that the target works again. |
| A state that all servers share, in the table | One server less than the others would have to find out | A write for every change, and a read before every event, to save a few requests. |
| Telling the tenant of a pause | It would know of an outage before events fail | The next step if tenants ask. Today a [message](failure-messages.md) comes once events have failed. |
| A setting for the numbers | A tenant could ask for more or fewer tries | Nobody has asked, and each setting has to be understood by everybody. |

## When to look at this again

- Tenants use URLs with an ID in the path, and targets that are down get thousands of requests. Then a second rule for the whole host can help, for example after 50 different events.
- `cron_paused_endpoints` changes all the time in normal operation. Then 5 is too low.
- Tens of thousands of events wait for paused endpoints at the same time, and polls become a large part of the costs. A server could then read those shards less often.
- There are more than ten servers, so that an endpoint that is down gets ten requests a minute.

## Sources

- [Circuit breaker pattern](https://docs.aws.amazon.com/prescriptive-guidance/latest/cloud-design-patterns/circuit-breaker.html), AWS Prescriptive Guidance: the same idea. Calls to a service stop when too many of them fail, and from time to time one is made to see whether it works again.
- [Delivery and retry of Azure Event Grid](https://learn.microsoft.com/en-us/azure/event-grid/delivery-and-retry): a service for events that also delays new deliveries to an endpoint that keeps failing. Its example is an endpoint whose first 10 events have failed.
