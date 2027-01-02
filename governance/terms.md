# Terms

The words of this service. Code, logs, documents and conversations use them with these meanings, and do not use other words for the same things. They are in alphabetical order.

| Term | Meaning | In the code |
|---|---|---|
| API server | A server that only takes calls of the API | `Role::Api` |
| Attempt | One request to a target, with its outcome | `attempts` |
| Backlog | The events that a server has found and not started | `Backlog` |
| Claim | The right of one server to make one attempt, for a limited time | `Transition::Claim`, `ClaimId` |
| Due time | When a server has to look at a schedule next. It stays the same during an attempt. | `due_at` |
| Endpoint | One path at a host that a tenant's events go to, without the query of the URL. Pauses are for one endpoint. | `path_hash` |
| Event | The message that a target gets | `EventId` |
| Failure message | What a tenant gets when events fail or runs are missed. It names the schedules and goes to the URL of the message setting. | |
| Fire time | When an event should be sent for the first time. The service picks it within the window, or within the first half of the minute if there is none. | `fire_at` |
| Lateness | How long after its fire time an event is first attempted. If an earlier attempt or a pause kept it from starting, the time counts from the end of that. | `cron_lateness_seconds` |
| Lease | The right of one server to poll one shard, for a limited time | `Lease` |
| Message setting | Where a tenant wants to get its failure messages. A tenant has one or none. | `MessageSetting` |
| Origin | The scheme, host and port of a URL | |
| Pause | The time in which a server sends an endpoint only one event now and then, because others have failed there | `Pauses` |
| Poll | One query for what is due in one shard | `Polls` |
| Progress | How far the service has got with a schedule | `Progress` |
| Registered target | A URL that a tenant has named, and confirmed with the code that was sent there. It covers the paths below it. | `RegisteredTarget` |
| Request | The part of a schedule that the caller chose | `Request` |
| Rule for a host | The decision of an operator that events may or may not go to a host and the names below it | `HostRule` |
| Run | One time that a rule gives, with all attempts to deliver its event | `Run` |
| Run delay | How long after its time each run of a recurring schedule fires. The service picks it once, like a fire time. | `run_delay` |
| Schedule | What a caller asked for: when, where to and what. One item in the table, whether it runs once or repeats. | `Schedule` |
| Shard | One of the parts of the due index | `SHARD_COUNT` |
| Signing key | The secret of the service from which all signing secrets are calculated | `SigningKey` |
| Signing secret | What the targets of one tenant at one origin need to check signatures | `SigningSecret` |
| Slot | Permission to have one delivery or one request in progress. Settings and metrics use the word too. | `Slots`, `delivery_slots` |
| Storage | The module that turns schedules, leases and keys into items | `storage` |
| Store | The key-value store under the service | `KvStore` |
| Target | The URL that an event is sent to, and its input. For limits: one host that a tenant's events go to. | `Target`, `DueTarget` |
| Tenant | A customer of the service. Its API keys give access to its own schedules only. | `Name` |
| Transition | Something that happens to a schedule and changes its progress, such as a claim or the end of an attempt | `Transition` |
| Window | The time in which the caller allows an event to start | `Window` |
| Worker | A server that only sends events | `Role::Worker` |
