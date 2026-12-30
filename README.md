# cron-service

Schedules one-time events and delivers them by HTTP POST, at least once, at some moment within a time window that the caller chooses.

## Try it

```sh
scripts/try-it.sh
```

This starts a server, schedules an event, waits for its delivery and shows what the target received. To explore by hand, start a development server, which needs no database and no configuration:

```sh
cargo run -- dev
```

```sh
curl localhost:8080/schedules/hello -H 'Authorization: Bearer dev' -d '{
  "ScheduleExpression": "at('$(date -u -d '+5 seconds' +%Y-%m-%dT%H:%M:%S)')",
  "FlexibleTimeWindow": { "Mode": "OFF" },
  "Target": { "Url": "http://localhost:8080/dev/inbox/hello", "Input": "{\"greeting\":\"hello\"}" }
}'
curl localhost:8080/schedules/hello -H 'Authorization: Bearer dev'   # its state
curl localhost:8080/dev/inbox                                        # what was delivered
```

(On macOS, write the date as `date -u -v+5S +%Y-%m-%dT%H:%M:%S`.)

The inbox is a target built into development mode. Add `?status=503&times=2` to its URL to make the first two attempts fail. `DELETE /dev/inbox` empties it.

### In automated tests

- **Any language:** run `cron-service dev --port 0`. It picks a free port and prints its address as the only line on standard output. Each process has its own empty store.
- **Rust:** `let server = cron_service::dev::start(0).await?;`, then use `server.address()`. See `crates/cron-service/tests/end_to_end.rs`.

## API

Requests need `Authorization: Bearer <key>`. Each key belongs to one tenant, and tenants cannot see each other's schedules. The JSON follows EventBridge Scheduler's `CreateSchedule` and `ListSchedules`.

| Request | Effect |
|---|---|
| `POST /schedules/{Name}` | Creates a schedule |
| `GET /schedules/{Name}` | Returns it, with its state, attempts and last error |
| `GET /schedules?State=FAILED` | Lists the schedules that have failed, latest first |
| `DELETE /schedules/{Name}` | Cancels it; status 409 while a delivery is in progress |
| `GET /health`, `GET /metrics` | For operators, without a key; do not expose them publicly |

```json
{
  "ScheduleExpression": "at(2027-01-05T13:00:00)",
  "FlexibleTimeWindow": { "Mode": "FLEXIBLE", "MaximumWindowInMinutes": 15 },
  "Target": {
    "Url": "https://example.com/hook",
    "Input": "{\"order\":42}",
    "RetryPolicy": { "MaximumRetryAttempts": 4, "MaximumEventAgeInSeconds": 3600 }
  },
  "ClientToken": "7f3a"
}
```

- Times are in UTC. `rate(...)`, `cron(...)` and unknown fields are errors.
- With `FLEXIBLE`, the event fires at a random moment in the window. With `OFF`, it fires at the given time. An event created, or due for a retry, less than about two seconds ahead can start up to about a second late, because a poll has to find it first.
- An event that fires late because its create call arrived late still gets its full `MaximumEventAgeInSeconds`.
- With `MaximumRetryAttempts` set to 0, an event is attempted at most once. If a server crashes just before it sends the event, the event fails without having been sent.
- Repeating a create call with the same `ClientToken` returns the existing schedule. After a timeout or status 503, repeat the call.
- A finished schedule can be read for 7 days, and its name can be used again after that.

### Finding failed events

`GET /schedules?State=FAILED` returns `Schedules`, each as in `GET /schedules/{Name}` but without its `Input`, and a `NextToken` if there may be more. A failed schedule is listed for 7 days. These parameters are optional:

- `Since=2027-01-05T13:00:00`: only those that failed at this time or later.
- `MaxResults`: 1 to 100, and 20 if it is left out. A page can have fewer schedules, or none, and still come with a `NextToken`.
- `NextToken`: continues after the page that returned it.

A new failure can take about a second to appear. To send a failed event again, create a schedule with another name.

### What a target receives

A POST with `Input` as its body and these headers: `Idempotency-Key` (the same for every attempt of an event), `X-Schedule-Name` and `X-Schedule-Attempt`.

A 2xx answer accepts the event. Status 408, 409, 425, 429 and 5xx, and connection errors, lead to a retry. Any other answer is final. **An event can arrive more than once**, so a target should ignore an `Idempotency-Key` that it has already handled.

## How it works

Each schedule is one item in a key-value table. While it has work left to do, it has a `dueAt` time, which places it in a sparse index. Servers poll that index.

| State | `dueAt` | Next states |
|---|---|---|
| Scheduled | the fire time, or the next retry | Delivering, Cancelled |
| Delivering | when the server's claim runs out | Delivered, Scheduled, Failed |
| Delivered, Failed, Cancelled | none | deleted after the retention time |

If a server crashes during a delivery, its claim runs out and the schedule is due again. The same poll that finds new work finds it, so there is no recovery code that runs only after a failure.

| Where | What it does |
|---|---|
| `crates/kv` | The storage interface, an in-memory store, and the tests that every store must pass |
| `crates/kv-dynamodb` | The same interface on DynamoDB |
| `crates/cron-service/src/domain` | The rules: windows, retries and the state machine, without any I/O |
| `.../repository` | How schedules and shard leases are stored |
| `.../service.rs` | Create, get and cancel |
| `.../api` | HTTP, JSON, API keys and limits |
| `.../dispatcher` | Finds due schedules, claims them and retries |
| `.../delivery` | Makes one delivery attempt; decides which addresses are allowed |

[`architecture.html`](architecture.html) describes the running system: data, sharding, failure modes, and how the design follows the Reliable Services principles. [`code-guide.html`](code-guide.html) walks through the source code, with a diagram. Open them in a browser.

To add a store, implement `KvStore` and run `kv::conformance::check_all` against it.

## Tests

```sh
cargo test                                           # everything that needs no other service
DYNAMODB_LOCAL_DIR=<directory> scripts/test-dynamodb.sh   # the DynamoDB tests; needs Java
SIMULATION_SEED=17 cargo test simulation             # replay one simulated run
```

The simulation runs several servers that crash, against a store that fails, stalls and loses answers. It checks that no event is early, forgotten, attempted too often or attempted after its cancellation. Other tests in the same file check that one tenant's backlog does not hold up another tenant.

## Running it in production

```sh
cargo build --release --features dynamodb
target/release/cron-service serve --config config.toml
```

`config.example.toml` explains every setting.

- **Run at least three servers** in different availability zones, all with the same configuration. Each serves the API and delivers events. The servers divide the deliveries evenly between them, and do so again whenever one is added, stops or crashes. An added server gets its share after about 20 seconds. The ones left after losing a zone have to be able to carry the whole load. More than 16 servers add no delivery capacity, because there are 16 shards to divide.
- **Use the DynamoDB store.** The in-memory store loses every schedule when the process stops.
- **Give a server access to the whole table:** `GetItem`, `Query` (also on the indexes), `PutItem`, `UpdateItem`, `DeleteItem` and `DescribeTimeToLive`, and with `create_table` also `CreateTable`, `DescribeTable` and `UpdateTimeToLive`. It tests its access when it starts, and exits if something is missing.
- **Set the limit on open files** well above `api.max_connections`, `dispatcher.max_in_flight` and the connections to DynamoDB together. Idle connections to targets come on top: up to `max_in_flight_per_target` for each of about 100 hosts, so about 1,000 with the default settings.
- **To stop a server,** take it out of the load balancer, then send SIGTERM. Allow it 25 seconds before you kill it. A server that is killed loses nothing, but callers with a request in flight have to repeat it.
- **To replace all servers,** for example with a new version, start and stop them one at a time, about 20 seconds apart. A new server needs that long to get its share of the shards. If you go faster, few servers do all the deliveries for a while.
- **Alert on `cron_start_delay_seconds`,** which grows when events start late, on `cron_oldest_due_seconds`, which is how long the longest waiting event in the shards of a server has been due, on `cron_shards_held`, added up over all servers, staying below 16 for a minute, which means that nobody polls some shards, and on `cron_shard_polls_total{result="error"}`, which counts polls that failed. No single one of them covers every failure.
- **Capacity:** a server makes at most `max_in_flight` deliveries at once, `max_in_flight_per_tenant` for one tenant, and `max_in_flight_per_target` for one host that a tenant's events go to. The second has to be smaller than the first, so that no tenant can use everything. The third keeps a slow or hanging target from holding up the tenant's other targets. With the default of 10, a tenant with a single target gets at most 100 deliveries per second from each server if the target answers in 100 ms, so raise it if your targets can take more. A server starts the next delivery as soon as one finishes. A poll reads at most `poll_limit` index entries per shard, and the next one continues where it ended. While there is more to find, the server polls ten times as often. With the default settings, a backlog of a million events in one shard therefore delays a new event there by a few minutes.
- **Limit of the due index:** about 4,000 events per second for the whole service, however many servers there are. This is calculated and not measured. DynamoDB allows 1,000 writes per second to one partition of an index, there are 16 shards, and an event takes four index writes: one when it is created, two when it is claimed and one when it finishes. A retry adds four. Beyond that, DynamoDB also refuses writes to the table, so create calls fail with status 503. More shards raise the limit, and each adds a query per poll interval.
- **Limit of failures:** about 1,000 per second for one tenant, by the same calculation, because the index of failed schedules has one partition for each tenant. Beyond that, some outcomes of this tenant are not stored, and those events may be sent again.

### Metrics

`GET /metrics` returns these in the Prometheus text format. Each server reports only its own numbers. No metric has a label for the tenant, because the number of time series would grow with the number of tenants. The logs name the tenant.

| Metric | Type | What it shows |
|---|---|---|
| `cron_start_delay_seconds` | histogram | How long after its fire time the first attempt of an event started |
| `cron_oldest_due_seconds` | gauge | How long the longest waiting event has been due |
| `cron_waiting` | gauge | Events in memory that wait for a slot or come due within about two poll intervals. A backlog in the store can be larger |
| `cron_in_flight` | gauge | Delivery slots in use, out of `max_in_flight` |
| `cron_attempts_total` | counter by `outcome` | Attempts to deliver, by how they ended |
| `cron_delivery_seconds` | histogram | How long targets took to answer an attempt, or until it was given up |
| `cron_shards_held` | gauge | Shards that this server polls |
| `cron_shard_polls_total` | counter by `result` | Polls that worked or failed |
| `cron_api_requests_total` | counter by `status` | API requests |
| `cron_api_request_seconds` | histogram | How long API requests took |
| `cron_store_call_seconds` | histogram by `operation` and `result` | How long calls to the store took. The result `conflict` is normal: another server or request changed the item first |

If events start late, `cron_in_flight` at its limit points to slow targets or too few slots, and long or failed store calls point to the store.

### Logs

Logs go to standard error, as JSON from `serve` and as plain text from `dev`. `RUST_LOG` sets the level, for example `RUST_LOG=warn`. The default is `info`, which logs:

- **`handled a request`** for each API request, with the tenant if the key was valid, the method, path, status and duration.
- **`attempted delivery`** for each attempt, with the tenant, schedule, event ID, host of the target, attempt number, outcome, duration and error. The event ID is also sent to the target, so one ID finds the event on both sides.
- **`the shards of this server changed`**, with the shards that it now has.
- **`started`** and **`stopping`**.

Warnings are problems that the service handles itself, such as a store call that failed. Errors need somebody to look at them. API keys and the inputs of events are not logged.

### Upgrades that change the stored form

The item of a schedule has two JSON attributes: `schedule`, which holds what was accepted and never changes, and `progress`, which holds how far the delivery has got. A server changes `progress` and the attributes that follow from it, and leaves the rest of the item as it is.

- **A new attribute** is ignored and kept by servers that do not know it. This suits data that an older server can safely ignore.
- **A new field in `schedule` or `progress`** makes an older server refuse the schedule, because it would otherwise deliver something other than what was asked for, or erase the field. Such a change takes two deployments: first a version that can read the new form, and once all servers run it, a version that writes it.

Earlier commits in this repository stored schedules in another form or had no `failed` index, so do not use a table that they created. A server does not start if an index is missing. `SHARD_COUNT` in `repository/mod.rs` describes how to add shards.

## Not included yet

Recurring schedules, time zones, listing schedules in other states, updating schedules, a notification when an event fails, targets other than HTTP, signed deliveries, and a limit on how many schedules a tenant can have pending.

## License

[MIT](LICENSE)
