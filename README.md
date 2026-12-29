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

Requests need `Authorization: Bearer <key>`. Each key belongs to one tenant, and tenants cannot see each other's schedules. The JSON follows EventBridge Scheduler's `CreateSchedule`.

| Request | Effect |
|---|---|
| `POST /schedules/{Name}` | Creates a schedule |
| `GET /schedules/{Name}` | Returns it, with its state, attempts and last error |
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
- With `FLEXIBLE`, the event fires at a random moment in the window. With `OFF`, it fires at the given time, plus up to about a second for polling.
- Repeating a create call with the same `ClientToken` returns the existing schedule. After a timeout or status 503, repeat the call.
- A finished schedule can be read for 7 days, and its name can be used again after that.

### What a target receives

A POST with `Input` as its body and these headers: `Idempotency-Key` (the same for every attempt of an event), `X-Schedule-Name` and `X-Schedule-Attempt`.

A 2xx answer accepts the event. Status 408, 409, 425, 429 and 5xx, and connection errors, lead to a retry. Any other answer is final. **An event can arrive more than once**, so a target should ignore an `Idempotency-Key` that it has already handled.

## How it works

Each schedule is one item in a key-value table. While it has work left to do, it has a `dueAt` time, which places it in a sparse index. Workers poll that index.

| State | `dueAt` | Next states |
|---|---|---|
| Scheduled | the fire time, or the next retry | Delivering, Cancelled |
| Delivering | when the worker's claim runs out | Delivered, Scheduled, Failed |
| Delivered, Failed, Cancelled | none | deleted after the retention time |

If a worker crashes during a delivery, its claim runs out and the schedule is due again. The same poll that finds new work finds it, so there is no recovery code that runs only after a failure.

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

The simulation runs several workers that crash, against a store that fails, stalls and loses answers. It checks that no event is early, forgotten, attempted too often or attempted after its cancellation.

## Running it in production

```sh
cargo build --release --features dynamodb
target/release/cron-service serve --config config.toml
```

`config.example.toml` explains every setting.

- **Run at least three servers** in different availability zones, all with the same configuration. Each serves the API and delivers events. Set `dispatcher.max_shards` so that the servers left after losing a zone still cover all 16 shards. If they do not, servers log a warning and some events wait.
- **Use the DynamoDB store.** The in-memory store loses every schedule when the process stops.
- **To stop a server,** take it out of the load balancer, then send SIGTERM. A server that is killed loses nothing, but callers with a request in flight have to repeat it.
- **Alert on `cron_start_delay_seconds`,** which grows whenever events start late, and on a drop in the rate of `cron_shard_polls_total{result="ok"}`, which means that shards are not being polled.
- **Capacity:** a server starts at most `max_in_flight` deliveries at a time, and a shard yields at most `poll_limit` events per poll.

## Not included yet

Recurring schedules, time zones, listing and updating schedules, targets other than HTTP, signed deliveries, and a limit on how many schedules a tenant can have pending.
