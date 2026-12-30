# Limits

Everything that the service uses or accepts has a limit. The limits are fixed by configuration or in the code, and none of them adapts to load, so the worst case is known in advance.

The column "Source" is copied from the code or from `config.example.toml`. `check.py` fails if they differ, so a limit cannot change without a change here.

An agent may not change a limit alone. See [agents.md](agents.md).

## The load it is built for

These are the numbers that the limits were chosen for. They are requirements, and nothing in the code enforces them.

| ID | Requirement |
|---|---|
| L-LOAD-1 | About 100,000 tenants with about 500,000 schedules in total |
| L-LOAD-2 | About 4,000 runs per second at peak times |
| L-LOAD-3 | At most 10,000 runs for one tenant per day. This is agreed with tenants, and the service does not enforce it. |

## Set by the operator

All of these hold for each server. The total of a fleet is the limit times the number of servers.

| ID | Limit | Source | Why this value |
|---|---|---|---|
| L-API-1 | Requests in progress | `max_concurrent_requests = 500` | Beyond this, answering 503 at once is better than being slow for everybody |
| L-API-2 | Requests in progress for one tenant | `max_concurrent_requests_per_tenant = 100` | One tenant cannot use all of L-API-1 |
| L-API-3 | Requests per second for one tenant | `requests_per_second = 50.0` | |
| L-API-4 | Requests at once after a pause | `burst = 100` | |
| L-API-5 | Open connections from callers | `max_connections = 2000` | Has to fit into the limit on open files |
| L-API-6 | Time for one request | `request_timeout_ms = 5000` | |
| L-STO-1 | Time for one call to the store | `call_timeout_ms = 2000` | |
| L-DEL-1 | Time for one attempt, with its connection | `timeout_ms = 10000` | A target that needs longer answers 202 and works afterwards |
| L-DEL-2 | Deliveries in progress | `delivery_slots = 4000` | Each can need a thread and two open files |
| L-DEL-3 | Deliveries in progress for one tenant | `delivery_slots_per_tenant = 50` | One tenant cannot use all of L-DEL-2 |
| L-DEL-4 | Deliveries in progress for one host of a tenant | `delivery_slots_per_target = 10` | A slow target leaves room for the tenant's others |
| L-DEL-5 | Deliveries in progress for one host, all tenants together | `delivery_slots_per_host = 1000` | A popular host that is down leaves room for others |
| L-DEL-6 | Index entries read by one poll of one shard | `poll_limit = 500` | |
| L-DEL-7 | Time between polls of a shard | `poll_interval_ms = 1000` | |
| L-DEL-8 | Length of a claim | `claim_ms = 30000` | Has to outlast L-DEL-1 and four calls of L-STO-1 |
| L-DEL-9 | Length of a shard lease | `lease_ms = 15000` | Another server has to take over within L-FIX-9 |
| L-DEL-10 | Time to finish deliveries when stopping | `drain_timeout_ms = 15000` | |
| L-DEL-11 | How long a finished schedule can be read | `retention_days = 7` | |
| L-DEL-12 | Events found and not started, in memory | `backlog_limit = 100000` | Three servers can hold 300,000, and L-LOAD-2 can bring 240,000 to one full minute. What does not fit is found again later. |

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
| L-FIX-8 | Shards | `SHARD_COUNT: u32 = 256` | L-CEIL-1 allows a full minute of L-LOAD-2 to start within seconds. More than 256 servers add no delivery capacity. Can be raised, not lowered. |
| L-FIX-9 | Time kept free at the end of a window | `END_MARGIN: Duration = Duration::from_secs(30)` | A takeover after a crash fits into it, which B-TIME-2 depends on |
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

Limits that depend on each other are checked together when a server starts. `a_claim_has_to_outlast_a_delivery`, `a_lease_has_to_outlast_its_renewal`, `a_takeover_has_to_fit_in_the_margin_of_a_window` `one_tenant_cannot_have_every_slot` and `a_full_backlog_has_to_fill_every_slot` test those checks.

## Known ceilings

These were calculated from the limits that AWS documents. They have not been measured on DynamoDB.

| ID | Ceiling | What happens beyond it |
|---|---|---|
| L-CEIL-1 | About 64,000 events per second for the whole service, from the due index, and 10,000 until AWS has raised its quota of 40,000 writes per second for the index | Events start late, and some create calls get 503 |
| L-CEIL-2 | About 1,000 failures per second for one tenant | Some of its events are sent again |
| L-CEIL-3 | About 500 different target hosts per second for each server on AWS, from name lookups | Attempts fail and are repeated |

## What has no limit

| ID | What | Consequence |
|---|---|---|
| L-NONE-1 | Pending schedules of a tenant | A tenant can fill the table, at the rate of L-API-3 |
| L-NONE-3 | Rules for hosts | Every server reads all of them once a minute. Only operators can add them. |
| L-NONE-2 | Runs of a tenant per day | See L-LOAD-3 |
