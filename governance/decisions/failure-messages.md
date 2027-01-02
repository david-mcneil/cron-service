# Decision: messages about failures

**Status:** accepted on 2027-01-02. An engineer approved how it works. An agent chose the lengths of time in L-FIX-52 to L-FIX-57.

**Statements it concerns:** D-ENG-14, D-GAP-10, B-DEL-10, B-DEL-11, B-REC-6, B-SEC-7, L-FIX-52 to L-FIX-57.

## The problem

An event can fail in two ways. The target does not accept it, or the service never sends it, because all servers were down until the event was too old. Both can happen to an event that is due once and to a run of a recurring schedule.

The list of failures shows all of them, for 7 days. A tenant finds them only if it asks. A tenant with a nightly job would have to ask every day, for years, to learn of the one night when the job did not run. Nobody does that, so most failures would stay unnoticed.

## The decision

A tenant can give the service one URL, with `PUT /failure-messages`. The service sends a **failure message** there, by HTTP POST and signed like an event. It names the schedules that have got into the list of failures since the last message.

| Case | What happens |
|---|---|
| Something fails | A message comes 1.5 to 3 minutes later. |
| More fails soon after | The next message comes at least 5 minutes after the last one, and tells of everything since. |
| Thousands of events fail at once | One message names 20 of them and says that there are more. The list has all. |
| A recurring schedule fails at every run | It is named when that starts, and again once 20 hours have passed (B-REC-6). If it recovers and fails again, that is news. |
| The URL does not accept a message | The service tries again after 1 minute, then 2, 4 and so on, and after at most an hour. The message that gets through tells of everything since the last one that did. |
| All servers are down | No message comes until one of them runs again. It then tells of the events that were missed. |

**Nobody stores the messages.** The setting of the tenant says up to when it has been told. A check reads the list of failures from there on and makes one message of what it finds. The setting is an item with a due time of its own, so servers find it in the due index, as they find events.

**The check is planned before the failure is stored.** A server that is about to store a failure first makes sure that a check will follow. If it crashes in between, the check finds nothing, and that does no harm. In the other order, the failure would be stored and nobody would look for it.

**A check leaves out the last minute.** An index is a little behind the table, so a failure of the last minute may not be in it yet. The next check looks at that minute.

## What speaks for it

- **A tenant does this once.** It gives one URL, and does not have to do anything for each schedule or remember what it has already seen.
- **No failure that is in the list gets lost on the way,** whether a server crashes, a message is refused or the URL is down for days. The messages are made from the list, so there is nothing that could differ from it.
- **Many failures cost little.** What a message costs does not depend on how many events have failed.
- **Nothing new has to run.** There is no other queue, and no other kind of work for a server. Checks use the due index, the claims and the delivery slots that events use.
- **Nobody gets messages against their will.** The URL follows the same rule as the URL of a schedule: the tenant has confirmed it as a target, or the operator allows its host.

## What speaks against it

- **The message comes from the service that it reports on.** While all servers are down, nobody is told. Whoever needs to know at once needs a monitor outside of the service (D-GAP-10).
- **The URL can be down for the same reason as the target.** If both run on one server, the message arrives once that server works again. `GET /failure-messages` shows whether the last message was accepted, but the tenant has to look there.
- **A tenant that gives no URL is not told,** and the service cannot make it give one.
- **It is not immediate.** The first message takes up to 3 minutes. That is too slow for somebody who wants to react to a single event.
- **A message can miss a failure** that takes longer than a minute to get into the index, for example because a server was suspended at the wrong moment. The failure is then in the list and in no message.
- **A message can come twice,** as an event can. Its header `Idempotency-Key` does not help here, because the second message is made anew and has another key. Its content is the same or has grown.

## Evidence

| What was checked | Result | Test |
|---|---|---|
| 10,000 events fail at the same minute | One message. The setting is read and written at most 10 times each. | `ten_thousand_failures_make_one_message` |
| Servers crash, calls of the store fail or get no answer, and messages are refused, at random | Every schedule in the list was named in a message that was accepted. | `every_promise_holds_despite_faults` |
| Failures, checks and refusals in any order | Every failure is covered by a check that comes late enough. | `no_failure_is_forgotten`, 2,000 random orders |
| The URL is down for three hours | 6 to 9 tries. The message that gets through names both schedules that had failed. | `a_tenant_is_told_everything_once_its_url_works_again` |
| All servers are down for ten minutes | One message names the event that was missed and the recurring schedule, with its 9 runs. An event that was only late is not in it. | `a_tenant_is_told_what_an_outage_prevented` |
| The URL hangs | The events of the tenant start on time. | `a_url_for_messages_that_hangs_delays_no_events` |

These are simulations. **Not checked:** how far the indexes of DynamoDB are behind in practice, which decides whether the minute that a check leaves out is enough.

## What tenants and targets notice

| What they see | When | What tells them |
|---|---|---|
| One message with up to 20 schedules | Something has failed | The message, and the list for the rest |
| A schedule is named once a day | It fails at every run, whether it runs every minute or every night | The message. `LastFailure` has the error of the latest failure. |
| A message comes late and tells of many failures | The URL did not accept messages for a while | `LastError` in `GET /failure-messages` |
| Nothing | The whole service is down | Only a monitor outside of the service |

## Other approaches

| Approach | What it would improve | Why it is not chosen |
|---|---|---|
| One message for each failure | Simple to understand, and each has its own key for repeats | An outage of a target would cause thousands of messages, often to the same system that is down. They would need attempts and slots like events. |
| A URL for each schedule, as EventBridge Scheduler has a dead-letter queue for each | Different people can be told of different schedules | A tenant would have to set it for every schedule, and the one that it forgets is the one that fails unnoticed. A receiver can sort by name. |
| A stored queue of messages | A message would stay the same when it is sent again | A schedule and a message would have to be written together, and the store has no writes that cover two items. A second copy of the failures could also differ from the list. |
| A number in each schedule that counts the missed runs | No message needed | **Built and taken out again.** A tenant would have to read all its schedules again and again, and remember the number that it saw last. |
| A header in each event with the last run that was accepted | A target can see by itself that runs are missing | It says something only when the next event arrives. An event that is due once has no next one. |
| Only the list, with a better way to ask for news | Nothing has to be sent | Somebody still has to ask, all the time, for something that seldom happens. |
| E-mail or chat | People read it without a program of their own | The service would need accounts with other providers, and templates and addresses for each. A small program at the URL can pass the message on. |

## Proposed changes

None at present.

## When to look at this again

- Tenants ask for different URLs for different schedules.
- `cron_failure_messages_total{outcome="retried"}` is a large part of all messages, which means that tenants have URLs that do not work and do not know it.
- A tenant finds a failure in the list that no message named.

## Sources

- [Dead-letter queues of EventBridge Scheduler](https://docs.aws.amazon.com/scheduler/latest/UserGuide/configuring-schedule-dlq.html): a queue for each schedule that gets the events that failed
- [Global secondary indexes of DynamoDB](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/GSI.html): an index follows the table a moment later, and in unlikely cases after a longer time
