# Decision: missed runs, retries and giving up

**Status:** proposed on 2027-01-01 by an agent. No engineer has accepted it yet.

**Statements it concerns:** D-AGT-3, B-DEL-2, B-REC-2, B-REC-3, L-FIX-42.

## The problem

A target can be down for minutes or for a night, and so can this service. Afterward there are events whose time has passed. Some are still useful, such as a report for yesterday. Others only do harm, such as 60 runs of the same cleanup at once.

The service cannot tell them apart. Every attempt also uses a delivery slot and four writes, so trying for ever is not free.

## The decision

| Case | What happens |
|---|---|
| An attempt fails, and another one could help | The event is tried again after about 1 second, then 2, 4 and so on, and after at most 5 minutes. By default there are 10 retries. |
| 5 different events for the same path fail in a row | The server [pauses](pausing-endpoints.md) this endpoint. The events wait without using up attempts, until it works again or they are too old. |
| The attempts are used up, or the event is older than `MaximumEventAgeInSeconds`, by default one hour | The event fails. |
| The next run of the same schedule comes due | The run before it gets no more attempts. |
| The service was down, and several runs have been missed | Only the latest one is made up for, if it is not too old. |
| An event has failed | `GET /schedules?State=FAILED` lists it for 7 days, and a recurring schedule with a run that failed or was missed. `LastFailure` says what went wrong. A tenant that wants to be told gets a [message](failure-messages.md). |

## What speaks for it

- **An outage adds little load.** Runs that were missed do not come back all at once, neither for a target nor for the service.
- **Runs of a schedule never overlap,** and a slow target does not get more and more of them to catch up with.
- **Everything ends.** No event is tried for ever.

## What speaks against it

- **A short outage of a target loses events that are few.** With the default, one that is down for a quarter of an hour loses its one-time events, if fewer than 5 wait for the same path. More of them wait for up to an hour.
- **The age that a caller can choose promises too much.** It goes up to 24 hours, and the 20 retries that are allowed are used up after about an hour.
- **A daily run can be lost to an outage of the service.** If the service is down for longer than the age, by default one hour, the run is left out, and the next one is a day later.

## Evidence

**How long a target can be down before a one-time event fails.** Calculated from the waits in `retry.rs`, for a target that refuses at once and has too few events to be paused. If it hangs, each attempt adds 5 seconds.

| Retries | Shortest | Half of the events | Longest |
|---|---|---|---|
| 10, the default | 7 minutes | 10 minutes | 14 minutes |
| 20, the most that are allowed | 32 minutes | 48 minutes | 64 minutes |
| 20, if the waits could grow to an hour | 4.6 hours | 6.9 hours | 9.1 hours |
| 185, the most in EventBridge Scheduler, with our waits | 7 hours | 11 hours | 15 hours |

**What more retries cost.** An event whose target hangs uses a slot for 5 seconds with every attempt: 55 seconds in all with 10 retries, 105 with 20, and 930 with 185. Many retries therefore make the weakness in [delivery slots](delivery-slots.md) worse, and longer waits do not.

**Runs that were missed.** The tests `only_the_latest_missed_run_is_made_up_for` and `runs_that_an_outage_leaves_out_are_counted` show what happens. An outage of 10 minutes costs a schedule that runs every minute 9 runs.

**Not checked:** how long targets are down in practice. That is the number that should decide the default.

## What tenants and targets notice

| What they see | When | What tells them |
|---|---|---|
| A one-time event never arrives | The target was down for more than about 10 minutes, or for more than an hour if its path was paused | A failure message, if they have given a URL for it. The list of failures, for 7 days. |
| A nightly job did not run | It failed 11 times, or the service was down for more than an hour | The same |
| Runs are missing after an outage | Always, except for the latest one | The same. The log and a metric tell the operator. |

## Other approaches

| Approach | What it would improve | Why it is not chosen |
|---|---|---|
| Longer waits and more retries by default | An event survives an outage of some hours | **Proposed below.** |
| Pausing paths that keep failing | Events outlast an hour without more requests | **Done,** see [pausing endpoints](pausing-endpoints.md). |
| As many retries as EventBridge Scheduler allows, 185 | The same | 17 times the slots and the writes for an event whose target stays down |
| Making up for all runs that were missed | Nothing is left out | A schedule that runs every minute would get 600 runs at once after 10 hours. Targets seldom want that. |
| A choice for each schedule, all runs or the latest | Both kinds of jobs get what they need | Another setting, and nobody has asked. |
| A message to the tenant when an event fails | Somebody notices | **Done,** see [messages about failures](failure-messages.md). |
| A list of schedules whose last run failed | A nightly job that fails is easy to find | **Done,** see below. |

## Proposed changes

1. Keep the rule that only the latest missed run is made up for.
2. Let the waits grow to one hour in place of 5 minutes, and make 20 retries and an age of 24 hours the default. Half of the events then survive an outage of almost 7 hours. Where a path is paused, the age alone decides, and the retries are only for paths with few events. An event whose target stays down uses twice as many slots and writes as now. Recurring schedules keep giving way to their next run.
3. **Done on 2027-01-02.** `GET /schedules?State=FAILED` also lists recurring schedules with a run that failed or was missed.
4. **Done on 2027-01-02.** A tenant can have [messages about failures](failure-messages.md) sent to a URL.

## When to look at this again

- Tenants report events that were lost while their target was down.
- `cron_attempts_total{outcome="failed"}` shows that more than a few events in a thousand fail.

## Sources

- [Retry policy of EventBridge Scheduler](https://docs.aws.amazon.com/scheduler/latest/APIReference/API_RetryPolicy.html): at most 185 retries and an age of 24 hours
- [Dead-letter queues of EventBridge Scheduler](https://docs.aws.amazon.com/scheduler/latest/UserGuide/configuring-schedule-dlq.html): a queue that gets the events that failed
