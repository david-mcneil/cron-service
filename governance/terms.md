# Terms

The words of this service. Code, logs, documents and conversations use them with these meanings, and do not use other words for the same things.

| Term | Meaning | In the code |
|---|---|---|
| Tenant | A customer of the service. Its API keys give access to its own schedules only. | `Name` |
| Schedule | What a caller asked for: when, where to and what. One item in the table, whether it runs once or repeats. | `Schedule` |
| Request | The part of a schedule that the caller chose | `Request` |
| Progress | How far the service has got with a schedule | `Progress` |
| Transition | Something that happens to a schedule and changes its progress, such as a claim or the end of an attempt | `Transition` |
| Event | The message that a target gets | `EventId` |
| Run | One time that a rule gives, with all attempts to deliver its event | `Run` |
| Attempt | One request to a target, with its outcome | `attempts` |
| Target | The URL that an event is sent to, and its input. For limits: one host that a tenant's events go to. | `Target`, `DueTarget` |
| Rule for a host | The decision of an operator that events may or may not go to a host and the names below it | `HostRule` |
| Origin | The scheme, host and port of a URL | |
| Signing key | The secret of the service from which all signing secrets are calculated | `SigningKey` |
| Signing secret | What the targets of one tenant at one origin need to check signatures | `SigningSecret` |
| Registered target | A URL that a tenant has named, and confirmed with the code that was sent there. It covers the paths below it. | `RegisteredTarget` |
| Window | The time in which the caller allows an event to start | `Window` |
| Run delay | How long after its time each run of a recurring schedule fires. The service picks it within the window. | `run_delay` |
| Lateness | How long after its fire time an event is first attempted | `cron_lateness_seconds` |
| Fire time | When an event should be sent for the first time | `fire_at` |
| Due time | When a server has to look at a schedule next | `due_at` |
| Claim | The right of one server to make one attempt, for a limited time | `Transition::Claim`, `ClaimId` |
| Shard | One of the parts of the due index | `SHARD_COUNT` |
| Lease | The right of one server to poll one shard, for a limited time | `Lease` |
| Poll | One query for what is due in one shard | `Polls` |
| Backlog | The events that a server has found and not started | `Backlog` |
| Slot | Permission to have one delivery or one request in progress. Settings and metrics use the word too. | `Slots`, `delivery_slots` |
| Store | The key-value store under the service | `KvStore` |
| Storage | The module that turns schedules, leases and keys into items | `storage` |
