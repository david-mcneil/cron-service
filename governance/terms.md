# Terms

The words of this service. Code, logs, documents and conversations use them with these meanings, and do not use other words for the same things.

| Term | Meaning | In the code |
|---|---|---|
| Tenant | A customer of the service. Its API keys give access to its own schedules only. | `Name` |
| Schedule | What a caller asked for: when, where to and what. One item in the table, whether it runs once or repeats. | `Schedule` |
| Request | The part of a schedule that the caller chose | `Request` |
| Progress | How far the service has got with a schedule | `Progress` |
| Event | The message that a target gets | |
| Run | One time that a rule gives, with all attempts to deliver its event | `Run` |
| Attempt | One request to a target, with its outcome | `attempts` |
| Target | The URL that an event is sent to, and its input. For limits: one host that a tenant's events go to. | `Target`, `DueTarget` |
| Window | The time in which the caller allows an event to start | `Window` |
| Fire time | When an event should be sent for the first time | `fire_at` |
| Due time | When a server has to look at a schedule next | `due_at` |
| Claim | The right of one server to make one attempt, for a limited time | `Event::Claim`, `ClaimId` |
| Shard | One of the parts of the due index | `SHARD_COUNT` |
| Lease | The right of one server to poll one shard, for a limited time | `Lease` |
| Poll | One query for what is due in one shard | `Polls` |
| Backlog | The events that a server has found and not started | `Backlog` |
| Slot | Permission to have one delivery or one request in progress | `Slots` |
| Store | The key-value store under the service | `KvStore` |
| Storage | The module that turns schedules, leases and keys into items | `storage` |

## Where the code does not keep to them yet

| ID | Now | Problem | Proposal |
|---|---|---|---|
| V-1 | `domain::Event` is what happens to a schedule: claim, accept, fail | An event is the message | `Transition` |
| V-2 | The field `Schedule::event_id` identifies the schedule, and `run_id()` returns an `EventId` | The ID of a schedule and of an event have one type and one name | A `ScheduleId`, and `event_id()` for the event |
| V-3 | Slots are called `max_in_flight` in the settings and `cron_in_flight` in the metrics | Two words for one thing. A change reaches operators. | Decide on one |
| V-4 | `HttpTarget` is the client that delivers, and implements `Deliver` | A target is where an event goes | `HttpDelivery` |
| V-5 | `First` and `FirstRun` are two types for the start of a schedule | The names do not tell them apart | One type, or names that do |
| V-6 | `run_delay` is a planned delay within the window, and `start_delay` is lateness | "Delay" means both | `lateness` for the second |
