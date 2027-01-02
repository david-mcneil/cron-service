# Limits

Everything that the service uses or accepts has a limit. The limits are fixed by configuration or in the code, and none of them adapts to load, so the worst case is known in advance. An endpoint that keeps failing gets even less than they allow (L-FIX-58).

The column "Source" is copied from the code or from `config.example.toml`. `check.py` fails if they differ, so a limit cannot change without a change here. It also fails if the code of the service has a number or a duration as a constant that this file does not name.

An agent may not change a limit alone. See [agents.md](agents.md).

## The load it is built for

These are the numbers that the limits were chosen for. They are requirements, and nothing in the code enforces them. [Scale](https://david-mcneil.github.io/cron-service/scale.html) compares them with the ceilings below and with measurements.

| ID | Requirement |
|---|---|
| L-LOAD-1 | About 100,000 tenants with about 500,000 schedules in total |
| L-LOAD-2 | About 4,000 runs per second at peak times |
| L-LOAD-3 | At most 10,000 runs for one tenant per day. This is agreed with tenants. L-API-7 enforces it for what a tenant has planned. One-time events that have finished make room for others, so a tenant can still go beyond it, and the log says who does (L-FIX-44). |

## Set by the operator

All of these hold for each server, except L-API-7 and L-API-8. The total of a fleet is the limit times the number of servers.

| ID | Limit | Source | Why this value |
|---|---|---|---|
| L-API-1 | Requests in progress | `max_concurrent_requests = 500` | Beyond this, answering 503 at once is better than being slow for everybody |
| L-API-2 | Requests in progress for one tenant | `max_concurrent_requests_per_tenant = 100` | One tenant cannot use all of L-API-1 |
| L-API-3 | Requests per second for one tenant | `requests_per_second = 50.0` | |
| L-API-4 | Requests at once after a pause | `burst = 100` | |
| L-API-5 | Open connections from callers | `max_connections = 2000` | Has to fit into the limit on open files. Strangers can use them up, D-GAP-9. |
| L-API-6 | Time for one request | `request_timeout_ms = 5000` | |
| L-API-7 | Runs in a day that the schedules of one tenant with work left can have, on all servers together | `max_runs_per_day = 10000` | L-LOAD-3. Each schedule counts for the most runs that it can have in a day, and one that runs once counts as 1, so this also limits how many there are. A server counts only when what it has allowed itself reaches a tenth of this, so a tenant can go over it by about a tenth for each server. With calls to several servers at the same moment, each of them can allow up to the whole limit, because none sees yet what the others allow. |
| L-API-8 | Schedules that are stored for one tenant, with the finished ones, on all servers together | `max_stored_schedules = 100000` | L-LOAD-3 with one-time events for the time of L-DEL-11, and L-API-7 on top, are 80,000. The rest is for the days that DynamoDB can take to delete what has expired. Each has at most L-FIX-1, so a tenant can fill about 7 GB. A tenant can go over it like L-API-7. |
| L-STO-1 | Time for one call to the store | `call_timeout_ms = 2000` | |
| L-DEL-1 | Time for one attempt, with its connection | `timeout_ms = 5000` | A target that hangs keeps its slots for only this long. One that needs longer answers 202 and works afterward. |
| L-DEL-2 | Deliveries in progress | `delivery_slots = 10000` | If a tenth of all targets hang in a minute with very many events, the others still start within seconds. Each can need a thread and two open files, and takes about 64 KB of memory, or 243 KB with a large input. |
| L-DEL-3 | Deliveries in progress for one tenant | `delivery_slots_per_tenant = 50` | One tenant cannot use all of L-DEL-2 |
| L-DEL-4 | Deliveries in progress for one host of a tenant | `delivery_slots_per_target = 10` | A slow target leaves room for the tenant's others |
| L-DEL-5 | Deliveries in progress for one host, all tenants together | `delivery_slots_per_host = 2500` | A popular host that is down leaves room for others |
| L-DEL-6 | Index entries read by one poll of one shard | `poll_limit = 500` | |
| L-DEL-7 | Time between polls of a shard | `poll_interval_ms = 1000` | |
| L-DEL-8 | Length of a claim | `claim_ms = 30000` | Has to outlast L-DEL-1 and four calls of L-STO-1 |
| L-DEL-9 | Length of a shard lease | `lease_ms = 15000` | Another server has to take over within L-FIX-9 |
| L-DEL-10 | Time to finish deliveries when stopping, after the other servers have taken over | `drain_timeout_ms = 15000` | |
| L-DEL-11 | How long a finished schedule can be read | `retention_days = 7` | |
| L-DEL-12 | Events found and not started, in memory | `backlog_limit = 100000` | Three servers can hold 300,000, and L-LOAD-2 can bring 240,000 to one minute. After an outage they can all be due at once. What does not fit is found again later. |

## Fixed in the code

| ID | Limit | Source | Why this value |
|---|---|---|---|
| L-FIX-1 | Size of an input | `MAX_INPUT_BYTES: usize = 64 * 1024` | |
| L-FIX-2 | Length of a URL | `MAX_URL_LENGTH: usize = 2048` | |
| L-FIX-3 | Retries a caller can ask for | `MAX_RETRIES: u32 = 20` | Covers an outage of about an hour |
| L-FIX-4 | Retries without a `RetryPolicy` | `DEFAULT_RETRIES: u32 = 10` | |
| L-FIX-5 | Age at which an event is given up, by default | `DEFAULT_MAX_AGE_SECONDS: u32 = 60 * 60` | |
| L-FIX-6 | First and longest wait between attempts | `FIRST_RETRY: Duration = Duration::from_secs(1)`, `LONGEST_RETRY: Duration = Duration::from_secs(5 * 60)` | |
| L-FIX-7 | How far ahead the time in `at(...)` and a `StartDate` can be. A `cron` rule can have its first run later, such as one for 29 February. | `MAX_AHEAD: Duration = Duration::from_secs(366 * 24 * 60 * 60)` | Pending schedules take up storage |
| L-FIX-8 | Shards | `SHARD_COUNT: u32 = 256` | L-CEIL-1 allows a minute of L-LOAD-2 to start within seconds, even if all of it is due at once. More than 256 servers add no delivery capacity. Can be raised, not lowered. |
| L-FIX-9 | Time kept free at the end of a window, or of a minute without one | `END_MARGIN: Duration = Duration::from_secs(30)` | A takeover after a crash fits into it, which B-TIME-2 depends on |
| L-FIX-10 | Time to connect to a target | `CONNECT_TIMEOUT: Duration = Duration::from_secs(3)` | |
| L-FIX-11 | Tries to store an outcome | `RECORD_ATTEMPTS: u32 = 3` | After that the claim runs out and the event is sent again |
| L-FIX-12 | Schedules returned by one list call | `MAX_RESULTS: std::ops::RangeInclusive<usize> = 1..=100` | |
| L-FIX-13 | Size of a stored item | `MAX_ITEM_BYTES: usize = 400 * 1024` | The smallest limit of the stores that the data should fit into |
| L-FIX-14 | Lines of log that wait for their reader | `MOST_QUEUED_LINES: usize = 20_000` | Beyond this, lines are dropped and counted |
| L-FIX-15 | Targets of a tenant | `MAX_TARGETS: usize = 100` | Every new schedule and every update reads all of them |
| L-FIX-16 | How long the code for a target can be returned | `CODE_LIFETIME: Duration = Duration::from_secs(60 * 60)` | |
| L-FIX-17 | Time for a target to accept a code | `CODE_TIMEOUT: Duration = Duration::from_secs(4)` | Less than L-API-6, because the caller is waiting |
| L-FIX-18 | Codes being sent at once, for all tenants, for one, and to one host | `CODES_AT_ONCE: usize = 50`, `CODES_AT_ONCE_PER_TENANT: usize = 5`, `CODES_AT_ONCE_PER_HOST: usize = 10` | Each can need a thread |
| L-FIX-19 | Codes that a server sends to one host, at once and then per minute | `CODES_PER_HOST_BURST: u32 = 20`, `CODES_PER_HOST_AND_MINUTE: f64 = 12.0` | Whoever runs the host may not want them |
| L-FIX-20 | The same for each tenant | `CODES_PER_HOST_OF_TENANT_BURST: u32 = 5`, `CODES_PER_HOST_OF_TENANT_AND_MINUTE: f64 = 1.0` | One tenant alone cannot use up L-FIX-19 |
| L-FIX-21 | Codes that a server sends for one tenant to all hosts, at once and then per minute | `CODES_PER_TENANT_BURST: u32 = 20`, `CODES_PER_TENANT_AND_MINUTE: f64 = 6.0` | Any number of host names can lead to one place |
| L-FIX-22 | Size of the body of a request to the API, and of one to the port for operators | `MAX_BODY_BYTES: usize = 6 * MAX_INPUT_BYTES + 16 * 1024`, `MAX_BODY_BYTES: usize = 1024` | JSON can turn one byte of L-FIX-1 into six |
| L-FIX-23 | Length of the name of a tenant or a schedule, and of a `ClientToken` | `MAX_LENGTH: usize = 64`, `MAX_TOKEN_LENGTH: usize = 64` | |
| L-FIX-24 | Length of a window | `MAX_LENGTH: Duration = Duration::from_secs(24 * 60 * 60)` | |
| L-FIX-25 | How long after the end of its window an event is still accepted | `LATE_REQUEST_GRACE: Duration = Duration::from_secs(2 * 60)` | B-TIME-3. Somebody who means "now" can only give the minute that has begun. |
| L-FIX-26 | Longest period of a `rate` rule, and length of a rule | `MAX_PERIOD: Duration = Duration::from_secs(366 * 24 * 60 * 60)`, `MAX_EXPRESSION: usize = 256` | |
| L-FIX-27 | Schedules that one call stops, and how many of them at the same time | `STOPPED_PER_CALL: usize = 100`, `STOPS_AT_ONCE: usize = 10` | The call has to end within L-API-6 |
| L-FIX-28 | Schedules that a list call reads for each request that it counts as, and how many of them at the same time | `READS_PER_REQUEST: usize = 10`, `READS_AT_ONCE: usize = 10` | Without it, L-API-3 would allow a hundred times as many reads |
| L-FIX-49 | Input that a call stores for each request that it counts as | `INPUT_PER_REQUEST: usize = 8 * 1024` | An input of 64 KB costs about 14 times the writes of a small one. At the rate of L-API-3, one tenant could use 3,400 writes per second on each server, and AWS allows 40,000 for the table by default. |
| L-FIX-29 | Requests that sending one code counts as | `REQUESTS_PER_CODE: usize = 10` | |
| L-FIX-30 | Time for a caller to send the header of the next request, and to read an answer | `HEADER_TIMEOUT: Duration = Duration::from_secs(75)`, `WRITE_TIMEOUT: Duration = Duration::from_secs(30)` | Longer than the 60 seconds for which load balancers keep idle connections |
| L-FIX-31 | How long a server can go on with an old set of API keys or rules for hosts | `REFRESH_INTERVAL: Duration = Duration::from_secs(60)` | |
| L-FIX-32 | Highest setting for L-DEL-2 | `MOST_DELIVERY_SLOTS: usize = 10_000` | Each delivery can need a thread |
| L-FIX-33 | Events in memory for one tenant or one target, for each of its slots | `WAITING_PER_SLOT: usize = 10` | Enough to go on until the next poll |
| L-FIX-34 | How far ahead polls look, in intervals of L-DEL-7 | `LOOK_AHEAD: u32 = 2` | Events are in memory before they are due, which B-TIME-1 depends on |
| L-FIX-35 | How much sooner than L-DEL-7 the next poll comes while a shard has more | `CATCH_UP_FACTOR: u32 = 10` | |
| L-FIX-36 | Index entries that a server remembers to leave alone, and for how long | `MAX_REMEMBERED: usize = 50_000`, `SETTLED_PAUSE: Duration = Duration::from_secs(10)`, `UNREADABLE_PAUSE: Duration = Duration::from_secs(10 * 60)` | Forgetting one too early costs a read |
| L-FIX-37 | Hosts whose addresses a server remembers, for how long, and for how long if they cannot be reached or the lookup failed | `MAX_HOSTS: usize = 100_000`, `MAX_AGE: Duration = Duration::from_secs(30)`, `MAX_BAD_AGE: Duration = Duration::from_millis(500)` | L-LOAD-1, if every tenant has its own host. Without the last one, a host that is down could use up L-CEIL-3. `a_retry_does_not_get_the_same_bad_answer` checks that it is short enough. |
| L-FIX-38 | Hosts with idle connections, and how long those are kept | `MAX_KEPT_HOSTS: usize = 100`, `MAX_IDLE_TIME: Duration = Duration::from_secs(4)` | Has to fit into the limit on open files. Many servers close idle connections after five seconds. |
| L-FIX-39 | How much of a target's answer is read, and for how long | `MAX_IGNORED_BODY: usize = 64 * 1024`, `MAX_IGNORED_BODY_TIME: Duration = Duration::from_secs(1)` | Beyond this the connection is not used again |
| L-FIX-40 | Runs left out by an outage that are counted | `MOST_LEFT_OUT: usize = 7 * 24 * 60` | A week with a run every minute |
| L-FIX-41 | How much longer an input is kept than its schedule should need it | `INPUT_MARGIN: Duration = Duration::from_secs(30 * 24 * 60 * 60)` | Half of it covers an outage of the service |
| L-FIX-42 | What a caller can choose as the age at which an event is given up, in seconds | `MAX_AGE_SECONDS: RangeInclusive<u32> = 60..=24 * 60 * 60` | |
| L-FIX-43 | How long a server waits until it counts again what a tenant has, for each schedule that it counted | `PAUSE_PER_SCHEDULE: Duration = Duration::from_millis(1)` | A tenant with many schedules could otherwise cause a long count with every call. With 10,000 schedules it is 10 seconds. |
| L-FIX-44 | Runs of a tenant in a day that a server starts before it logs the tenant | `AGREED_RUNS_PER_DAY: u32 = 10_000` | L-LOAD-3. Each server counts its own, so it names only tenants that are certainly over it. |
| L-FIX-45 | Characters of the message of an error | `MAX_MESSAGE: usize = 500` | Some messages repeat a part of the request. The answer could otherwise be three times as long as the request. |
| L-FIX-46 | Length of a host name, and of its parts between two periods | `MAX_HOST_LENGTH: usize = 253`, `MAX_LABEL_LENGTH: usize = 63` | No longer name can be looked up |
| L-FIX-47 | Size of the first line and the headers of a request | `MAX_HEAD_BYTES: usize = 32 * 1024` | Nobody needs a key to fill this for each of L-API-5. That is 64 MB. |
| L-FIX-48 | Refused calls that a server logs for one tenant, at once and then per second. All callers without a valid key count as one tenant. | `LOGGED_REFUSALS_BURST: u32 = 10`, `LOGGED_REFUSALS_PER_SECOND: f64 = 1.0` | L-API-3 does not hold for refused calls, so nothing else limits these lines |
| L-FIX-50 | How far behind the table an index can be, when a server adds up what a tenant has | `INDEX_DELAY: Duration = Duration::from_secs(2)` | What the server has allowed since then counts as well. Otherwise many calls at the same moment would all be allowed. |
| L-FIX-51 | How long a recurring schedule that keeps failing is not news again | `NEWS_AGAIN_AFTER: Duration = Duration::from_secs(20 * 60 * 60)` | B-REC-6. Less than a day, so that a nightly run that takes longer on some days is news every time. |
| L-FIX-52 | Time from a failure to the first message about it: at least, and how much more at random | `CHECK_AFTER: Duration = Duration::from_secs(90)`, `SPREAD: Duration = Duration::from_secs(90)` | B-DEL-10. Many events are due at the same moment, and can fail together. Their tenants are not all told at once. |
| L-FIX-53 | How long it can take until a failure is stored and in its index, without a message missing it | `SETTLING_TIME: Duration = Duration::from_secs(60)` | A server stores an outcome within L-DEL-8. That leaves half a minute for the index. |
| L-FIX-54 | Time between two messages to a tenant | `MESSAGE_INTERVAL: Duration = Duration::from_secs(5 * 60)` | B-DEL-11 |
| L-FIX-55 | How long to wait after a message that was not accepted, at first and at most | `FIRST_WAIT: Duration = Duration::from_secs(60)`, `LONGEST_WAIT: Duration = Duration::from_secs(60 * 60)` | A URL that is down for days costs little, and one that works again gets its message within an hour. |
| L-FIX-56 | Failures that one message names | `MAX_NAMED: usize = 20` | Each costs a read. The list of failures has all of them. |
| L-FIX-57 | How long a server remembers that a tenant has no URL for messages | `REMEMBERED_ABSENCE: Duration = Duration::from_secs(60)` | Otherwise each failure would cost a read. The first check after the tenant has given a URL covers this time. |
| L-FIX-58 | Different events that have to fail in a row before a server pauses their endpoint | `FAILURES_BEFORE_PAUSE: usize = 5` | One event that fails by itself may be the cause, and already waits longer after each attempt. With L-DEL-4 at 10, an endpoint that hangs is paused after its first 10 events. |
| L-FIX-59 | Time until one event tries a paused endpoint: at first, and at most | `FIRST_PAUSE: Duration = Duration::from_secs(5)`, `LONGEST_PAUSE: Duration = Duration::from_secs(60)` | B-DEL-12. Events start about a minute after their endpoint works again, at the latest. Each server makes at most about 60 tries an hour. |
| L-FIX-60 | How long a server remembers an endpoint after its last failure | `REMEMBERED: Duration = Duration::from_secs(10 * 60)` | Longer than L-FIX-59, so an endpoint is not forgotten while events wait for it |
| L-FIX-61 | How long a server does not pause an endpoint again after another server could reach it | `NO_PAUSE: Duration = Duration::from_secs(60)` | The network of this server may be broken. In this time, the events that have waited get an attempt and then go to the others. |
| L-FIX-62 | Failing endpoints that one server remembers | `MOST_ENDPOINTS: usize = 50_000` | Calculated: about 60 MB if one event has failed at each, as with an ID in the path, and at most 250 MB with several events and the longest names. What fails beyond that is not paused, and each event has only its own retries. |

These constants are no limits, or only the code notices them. They can change without an engineer: `ACCEPT_PAUSE`, `CHANGE_ATTEMPTS`, `CLEANUP_INTERVAL`, `COUNTED_AT_ONCE`, `DAY`, `DAY_IN_SECONDS`, `DEFAULT_RESULTS`, `DELETED_PER_CALL`, `HANDOVER_CHECK_INTERVAL`, `KEY_PARTS`, `LEFTOVERS_PER_REFRESH`, `LEFTOVER_AFTER`, `MAX_JOIN_AGE`, `MAX_LAST_WRITE`, `MAX_LOGGED_PATH`, `MAX_WAIT`, `MINUTE`, `MIN_CLEANUP`, `MIN_CLEANUP_PAUSE`, `MOST_REQUESTS`, `OTHER_BLOCKING_THREADS`, `PATH_HASH_LENGTH`, `REMEMBERED_TENANTS`, `REST_OF_ONE_EVENT`, `REST_OF_RECURRING`, `SHARDS_IN_USE`, `WRITE_STEP`.

Limits that depend on each other are checked together when a server starts. `a_claim_has_to_outlast_a_delivery`, `a_lease_has_to_outlast_its_renewal`, `a_takeover_has_to_fit_in_the_margin_of_a_window`, `one_tenant_cannot_have_every_slot` and `a_full_backlog_has_to_fill_every_slot` test those checks.

## Known ceilings

These were calculated from the limits that AWS documents. They have not been measured on DynamoDB.

L-LOAD-2, spread evenly, is below L-CEIL-1. Schedules are for whole minutes, so it can also mean 240,000 events for one of them. They are spread over 30 seconds (B-TIME-5), which makes about 8,000 per second and is below L-CEIL-1 as well. After an outage, all of them can be due at one moment. At L-CEIL-1 those take about 12 seconds to start with the first quota, and about 2 seconds with a higher one. L-CEIL-3 depends on how many different hosts the targets have.

| ID | Ceiling | What happens beyond it |
|---|---|---|
| L-CEIL-1 | About 128,000 events per second for the whole service, from the due index, and 20,000 until AWS has raised its quota of 40,000 writes per second, which holds for the index and for the table | Events start late, and some create calls get 503 |
| L-CEIL-2 | About 1,000 failures per second for one tenant | Some of its events are sent again |
| L-CEIL-3 | About 500 different target hosts per second for each server on AWS, from name lookups | Attempts fail and are repeated |
| L-CEIL-4 | About 540 API calls per second for the whole service if every one of them is the most expensive, and about 32,000 if all are usual create calls. This is while L-LOAD-2 is delivered, and until AWS has raised its quotas for the table. | Calls get 503. Events use the same table, so some start late or are sent again. |

### How many calls the API can take

L-CEIL-4 follows from what one call can cost at most. That is known, because everything that the cost depends on has a limit: L-FIX-1, L-FIX-2, L-FIX-12 and L-FIX-15. Calls that need more than others count as several requests, by L-FIX-28, L-FIX-29 and L-FIX-49.

AWS counts a read for every 4 KB and a write for every 1 KB. This is what a call takes for each request that it counts as:

| Call | Reads | Writes to the table | Writes to the due index |
|---|---|---|---|
| Create, usual | 1 | 1 | 1 |
| Create, most expensive | 54 | 12 | 1 |
| Update, usual | 2 | 1 | 2 |
| Update, most expensive | 59 | 21 | 2 |
| Show, most expensive | 18 | 0 | 0 |
| List, most expensive | 10 | 0 | 0 |

A usual call has an input of 100 bytes and a tenant with one target. The most expensive one has an input of 8 KB, or 64 KB for showing a schedule, and its tenant has 100 targets with URLs of 2,048 characters. Every create and update call reads all targets of the tenant, which is 54 of the 59 reads. An update also deletes the input that it replaces, and AWS counts that by size as well. No other call takes more than an update. The numbers were counted on DynamoDB Local on 2027-01-01, in a trial that is not in the repository.

By default, AWS allows [40,000 reads and 40,000 writes per second](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/ServiceQuotas.html) for the table, and as many for each index. The events of L-LOAD-2 take about 8,000 of each, so 32,000 are left:

| What sets the limit | Usual create calls per second | Most expensive updates per second |
|---|---|---|
| Reads of the table, whole service | 32,000 | 540 |
| Writes to the table, whole service | 32,000 | 1,520 |
| Writes to the due index, whole service | 32,000 | 16,000 |
| L-API-1, each server, if the table answers in 5 ms | 50,000 | 14,000 |
| L-API-1, each server, if every call takes as long as L-API-6 allows | 100 | 100 |
| Processor, each core | At least 1,400, measured with the store in memory | Not measured |

- **Usual calls stay far below this.** Creating all schedules of L-LOAD-1 within an hour takes 140 calls per second.
- **A few tenants could reach it on purpose.** L-API-3 holds for each server, so with three servers a tenant can send 150 calls per second. Four tenants that send only the most expensive updates would be enough. It takes about ten if the targets of each tenant stay in one partition of the table, because DynamoDB allows [3,000 reads per second](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-partition-key-design.html) there.
- **More servers do not help,** because all of them use the same table. A higher quota does.

## What has no limit

| ID | What | Consequence |
|---|---|---|
| L-NONE-2 | One-time events of a tenant per day | L-API-7 counts only those with work left, and L-API-8 holds a tenant to about 100,000 in the days for which they are stored. L-DEL-3 keeps the events of other tenants on time, and L-FIX-44 tells operators who it is. |
| L-NONE-3 | Rules for hosts | Every server reads all of them once a minute. Only operators can add them. |
