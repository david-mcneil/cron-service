# cron-service

Schedules events and delivers them by HTTP POST, at least once, at some moment within a time window that the caller chooses. A schedule runs once, or again and again by a `rate` or `cron` rule.

| You want to | Read |
|---|---|
| Try it, use the API, or run it | This file |
| Watch it work in a browser, with crashes, retries and slow targets | [The page to try it](https://david-mcneil.github.io/cron-service/try-it.html) |
| See why something is late, lost or refused | [When something is wrong](#when-something-is-wrong) |
| Understand how the running system works, and what happens when parts of it fail | [Architecture](https://david-mcneil.github.io/cron-service/architecture.html), in stages. You can stop after any of them. |
| Find your way in the code | [Code guide](https://david-mcneil.github.io/cron-service/code-guide.html) |
| Look up what a call of the API takes, guarantees and costs, and how it can fail | [API](https://david-mcneil.github.io/cron-service/api.html) |
| Generate a client, or load the API into a tool | [`openapi.json`](openapi.json), which is an OpenAPI 3.1 description. Tools can read it from `https://david-mcneil.github.io/cron-service/openapi.json`. |
| See how much load it can take, with measurements, and plan a deployment | [Scale](https://david-mcneil.github.io/cron-service/scale.html) |
| Know what the service promises, its limits, and what a change needs | [`governance/`](governance/README.md) |

The HTML pages are published at [david-mcneil.github.io/cron-service](https://david-mcneil.github.io/cron-service/), because GitHub shows such files only as source text. In a copy of the repository, open the files themselves.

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
  "ScheduleExpression": "at('$(date -u +%Y-%m-%dT%H:%M:00)')",
  "Target": { "Url": "http://localhost:8080/dev/inbox/hello", "Input": "{\"greeting\":\"hello\"}" }
}'
curl localhost:8080/schedules/hello -H 'Authorization: Bearer dev'   # its state
curl localhost:8080/dev/inbox                                        # what was delivered
```

Schedules are for whole minutes. This one is for the current minute, which has begun, so the event is delivered at once.

The inbox is a target built into development mode. Add `?status=503&times=2` to its URL to make the first two attempts fail. `DELETE /dev/inbox` empties it.

### In a browser

A page can run whole servers by itself and shows what they do. You click to create schedules, make a target slow or silent, kill a server, or let the clock run faster. Guides lead through a retry, a crash, a tenant that floods the service, and more. You can also look at every item that the servers have stored, and see what each write changes.

[Open the page](https://david-mcneil.github.io/cron-service/try-it.html), or build it from your copy of the code:

```sh
rustup target add wasm32-wasip1   # once
scripts/build-try-it-page.sh
```

This makes one file, `target/try-it.html`. It opens without a server or a connection, so you can also send it to somebody. The servers in it are the code of this repository. The clock, the store, the targets and the network between them are simulated.

### In automated tests

- **Any language:** run `cron-service dev --port 0`. It picks a free port and prints its address as the only line on standard output. Each process has its own empty store.
- **Rust:** `let server = cron_service::dev::start(0).await?;`, then use `server.address()`. See `crates/cron-service/tests/end_to_end.rs`.

## API

Requests need `Authorization: Bearer <key>`. Each key belongs to one tenant, and tenants cannot see each other's schedules. The JSON follows EventBridge Scheduler's `CreateSchedule`, `UpdateSchedule` and `ListSchedules`. The [API page](https://david-mcneil.github.io/cron-service/api.html) has every field, limit and guarantee of each call.

| Request | Effect |
|---|---|
| `POST /schedules/{Name}` | Creates a schedule |
| `PUT /schedules/{Name}` | [Updates it](#updating-a-schedule) |
| `GET /schedules/{Name}` | Returns it, with its state, attempts and last error |
| `GET /schedules` | [Lists all schedules](#listing-schedules), oldest first |
| `GET /schedules?State=FAILED` | Lists what has failed, latest first: one-time events, and recurring schedules with a run that failed or was missed |
| `DELETE /schedules/{Name}` | Cancels it; status 409 while a one-time event is being delivered |
| `POST /targets`, `POST /targets/confirm` | [Registers a target](#registering-a-target), which has to happen before events can go there |
| `GET /targets`, `DELETE /targets?Url={Url}` | Lists the registered targets, or removes one |
| `PUT`, `GET`, `DELETE /failure-messages` | Sets, shows or removes the URL for messages about failures |
| `GET /signing-secrets?Url={Url}` | Returns the secrets with which a target can [check signatures](#checking-that-an-event-is-genuine) |
| `PUT`, `GET`, `DELETE /admin/keys/{Hash}` | Manages the [keys of tenants](#keys); needs an admin key |
| `GET`, `DELETE /admin/tenants/{Tenant}/schedules` | Lists or [stops the schedules of a tenant](#stopping-a-tenant); needs an admin key |
| `GET /admin/hosts`, `PUT`, `DELETE /admin/hosts/{Host}` | [Allows and blocks hosts](#allowing-and-blocking-hosts); needs an admin key |
| `GET /health`, `GET /metrics` | For operators, without a key; do not expose them publicly |

```json
{
  "ScheduleExpression": "cron(0 9 ? * MON-FRI *)",
  "ScheduleExpressionTimezone": "Europe/Berlin",
  "FlexibleTimeWindow": { "Mode": "FLEXIBLE", "MaximumWindowInMinutes": 15 },
  "Target": {
    "Url": "https://example.com/hook",
    "Input": "{\"order\":42}",
    "RetryPolicy": { "MaximumRetryAttempts": 10, "MaximumEventAgeInSeconds": 3600 }
  },
  "ClientToken": "7f3a"
}
```

- This one is a [recurring schedule](#recurring-schedules). For a single event, `ScheduleExpression` has the form `at(yyyy-mm-ddThh:mm:00)`, with a time that is at most 366 days ahead.
- `ScheduleExpressionTimezone` is a name from the [IANA database](https://www.iana.org/time-zones), and `UTC` if it is left out. All other times, in requests and in answers, are in UTC.
- Times in requests are whole minutes: their seconds have to be `00`.
- An event is still accepted up to two minutes after its time or the end of its window, and is then delivered at once.
- `Url` starts with `https://` and has at most 2,048 characters. It cannot have spaces, control characters or backslashes, so write a space as `%20`.
- Unknown fields are errors, and so is a query on a call that takes none.
- Every error has a [`Reason`](#errors) that a program can use.
- **Status 429 means that a tenant sends too much,** or that a host has [been sent enough codes](#registering-a-target). With the default settings, each server takes 50 requests per second from a tenant, or 100 at once after a pause, and works on at most 100 of them at the same time. Status 503 means that the server is busy or could not reach its store. Both come with a `Retry-After` header: wait that many seconds, then repeat the request.
- With `FLEXIBLE`, the event fires at a random moment in the window. With `OFF`, or without a `FlexibleTimeWindow`, it fires at a random moment in the first 30 seconds of its minute, so that not everything happens at second 0. An event for the minute that has begun fires at once. The answer has the moment as `FireTime`. An event created, or due for a retry, less than about two seconds ahead can start up to about a second late, because a poll has to find it first.
- `Input` has at most 64 KB. For the rate limit, creating or updating a schedule counts as one request for every 8 KB of it.
- An event that fires late because its create call arrived late still gets its full `MaximumEventAgeInSeconds`.
- Without a `RetryPolicy`, an event is attempted up to 11 times, spread over about 7 to 14 minutes plus the time that the attempts take. `MaximumRetryAttempts` can be up to 20.
- If 5 different events in a row fail at the same path of a host, each server [pauses](governance/decisions/pausing-endpoints.md) it. One event at a time tries the path, later on once a minute, and the others wait without using up attempts. They are sent once it works again, and those that get older than `MaximumEventAgeInSeconds` fail.
- With `MaximumRetryAttempts` set to 0, an event is attempted at most once. If a server crashes just before it sends the event, the event fails without having been sent.
- Repeating a create call with the same `ClientToken` returns the existing schedule. After a timeout or status 503, repeat the call. Once the schedule has been [updated](#updating-a-schedule), a repeat gets status 409.
- A finished schedule can be read for 7 days, and its name can be used again after that.

### Recurring schedules

`ScheduleExpression` can also be one of these:

- `rate(5 minutes)`: a number of minutes, hours or days. The first run is for `StartDate`, or fires at once if there is none.
- `cron(0 9 ? * MON-FRI *)`: the fields are minutes, hours, day of month, month, day of week and year. Days of the week are `SUN` to `SAT` or 1 to 7, where 1 is Sunday. One of the two fields for days has to be `?`. Lists, ranges and steps such as `0/15` work; `L`, `W` and `#` do not.

`StartDate` and `EndDate`, such as `2027-01-05T13:00:00`, are optional and limit the times of the runs. `StartDate` can be at most 366 days ahead. Both are included, and both are in UTC whatever the time zone.

Where clocks change, a `cron` rule follows the clocks of its time zone:

- **When they are set forward,** a time that they skip is left out. A schedule for 2:30 does not run on that day. An `at(...)` for a skipped time is an error.
- **When they are set back,** a time that comes twice counts once, the second time. This also applies to `at(...)`.
- **A rule for every hour,** such as `cron(0/15 * * * ? *)`, goes on through both.
- **A `rate` ignores clock changes.** `rate(1 day)` means 24 hours, so use `cron` for a fixed time of day.

- **The window applies to each run.** The service picks a delay within the window, or within the first 30 seconds if there is none. It does this once, when the schedule is created, and every run fires that long after its time.
- **Give a window to schedules for a full hour or for midnight,** if they do not need the exact minute. Many others are for the same one.
- **Runs of one schedule never overlap.** When the next run fires, retries of the one before it stop. If an attempt is still in progress at that moment, the next run waits for it.
- **Missed runs are not all made up.** After an outage, the service makes up the latest one, unless it is older than `MaximumEventAgeInSeconds`, and leaves out the others. `LastFailure` in the schedule says how many, and so do the logs and `cron_runs_left_out_total`.
- **A failed run does not end the schedule.** `LastRun` in `GET /schedules/{Name}` shows how the previous run ended, and `LastFailure` what last went wrong. `GET /schedules?State=FAILED` lists a recurring schedule as well, for 7 days after a run failed or was missed. One that keeps failing gets to the top of the list about once a day.
- **A schedule can be canceled at any time.** An attempt that is in progress can still reach its target.
- **It ends after its last run,** if the rule or `EndDate` has one. It can then be read for 7 days.

### Updating a schedule

`PUT /schedules/{Name}` takes the same body as creating a schedule, without `ClientToken`. It replaces everything: a field that is left out gets its default, and not the value it had. Repeating the call changes nothing further, so repeat it after a timeout or status 503.

- **If the times stay the same** (the expression, its time zone, the window and `StartDate`), the present run goes on. `EndDate` may change, but not to a time before that run. An event that is waiting for a retry is sent with the new target, input and retry policy, and its attempts so far count.
- **If the times change,** the present run gets no further attempts, and the schedule starts again with the new times. A run whose time has come and that has not started, for example because it waits for its moment in the window, is then left out. The logs and `cron_runs_left_out_total` say so. A `rate` without a `StartDate` runs at once. If an attempt is in progress, the first new run waits until that attempt must have ended, which can take 30 seconds. `LastRun` shows how that attempt went.
- **The `EventId` of a one-time event stays,** also if its time changes. A target that has handled the event ignores it if it comes again after an update. A recurring schedule has another `EventId` for each run. It keeps the present one if its times stay the same.
- **Status 409** means that the schedule has finished or was canceled, or that a one-time event is being delivered at this moment.

### Listing schedules

`GET /schedules` returns `Schedules`, each as in `GET /schedules/{Name}` but without its `Input`, and a `NextToken` if there may be more. Finished schedules are listed for 7 days. A change can take about a second to appear. These parameters are optional:

- `State=FAILED`: only those that have failed, and recurring ones with a run that failed or was missed. The latest failure comes first.
- `Since=2027-01-05T13:00:00`: with `State=FAILED`, only those that got to the top of that list at this time or later.
- `MaxResults`: 1 to 100, and 20 if it is left out. For the rate limit, a call counts as one request for every 10 results it asks for. A page can have fewer schedules, or none, and still come with a `NextToken`.
- `NextToken`: continues after the page that returned it.

To send a failed event again, create a schedule with another name.

### Registering a target

Before a tenant can send events to a URL, it has to show that it can read what arrives there. Otherwise anybody with an API key could send events to a stranger.

```sh
curl "$server/targets" -H "Authorization: Bearer $key" -d '{"Url":"https://example.com/hooks"}'
# The service sends {"Type":"TargetConfirmation","Code":"...",...} to that URL. Look it up there, then:
curl "$server/targets/confirm" -H "Authorization: Bearer $key" -d '{"Url":"https://example.com/hooks","Code":"..."}'
```

- A confirmed URL covers all paths below it, with any query: `https://example.com/hooks` covers `https://example.com/hooks/a?b=1`. One with a query covers only itself. The scheme, host and port have to be the same.
- The code can be returned for an hour. Another `POST /targets` sends a new one. The target should accept it with a 2xx answer within 4 seconds. If it does not, the call gets status 400, and the code still works if it arrived.
- Creating or updating a schedule for any other URL is refused with status 400.
- Removing a target does not stop the schedules that use it. A create or update call that was accepted before can still be repeated.
- A tenant can have 100 targets. Registering one counts as 10 requests for the rate limit.
- A host gets few codes, because whoever runs it may not want them. A tenant can have 5 sent to one host and then one a minute, on each server. All tenants together can have 20 and then 12 a minute. Over all hosts, a tenant can have 20 and then 6 a minute. Beyond that, the call gets status 429. Without `require_registered_targets`, these limits do not apply.
- Some services show nobody what they receive, so no code can be read there. An operator can [allow such a host](#allowing-and-blocking-hosts), and then no tenant has to register it.
- `delivery.require_registered_targets = false` turns this off, as in development mode. Registering works there too, for trying it out.

### Getting messages about failures

A tenant that gives the service a URL is told there when an event fails or a run is missed, and does not have to ask for the list again and again. The URL has to belong to a [registered target](#registering-a-target).

```sh
curl -X PUT "$server/failure-messages" -H "Authorization: Bearer $key" -d '{"Url":"https://example.com/hooks/failures"}'
```

Each message is a POST that is [signed like an event](#checking-that-an-event-is-genuine):

```json
{
  "Failures": [
    {
      "Name": "nightly-report",
      "Reason": "FAILED",
      "ScheduleTime": "2027-01-05T02:00:00.000Z",
      "Attempts": 11,
      "LastError": "the target answered with status 503"
    }
  ],
  "HasMore": false
}
```

- **It comes up to 3 minutes after the failure,** and the next one at least 5 minutes later. It names up to 20 schedules. If `HasMore` is `true`, `GET /schedules?State=FAILED` lists the others.
- **`Reason`** is `FAILED` if the target did not accept the event, and `MISSED` if the service never sent it, for example because it was down. An event that was only late is no failure.
- **A recurring schedule that keeps failing** is named about once a day. If it recovers and fails again, it is named again.
- **If the URL does not accept a message,** the service tries again, at first after a minute and later once an hour. `GET /failure-messages` shows the error. The message that gets through names everything since the last one that did, up to 7 days back.
- **While the whole service is down, it sends no messages.** If you have to know at once that an event did not come, use a monitor outside of the service that expects it.

### Errors

An answer with an error has this body:

```json
{ "Reason": "NAME_TAKEN", "Message": "a schedule with this name already exists" }
```

- **`Reason` is for programs.** A reason keeps its name and its meaning. New ones can be added, so handle one that you do not know by its status.
- **`Message` is for people.** Its wording can change.

| Reason | Status | What it means | What the caller can do |
|---|---|---|---|
| `INVALID_REQUEST` | 400, 404, 405, 413 | A field, the path or the method is wrong, or the body is too large | Correct the program. `Message` says what is wrong |
| `TIME_HAS_PASSED` | 400 | The time of the event is more than two minutes ago | Choose a later time |
| `TARGET_NOT_ALLOWED` | 400 | No event can go to this URL, because of its form, its address or a rule of the operator | Use another URL |
| `TARGET_NOT_REGISTERED` | 400 | The tenant has not confirmed the target | [Register it](#registering-a-target) |
| `TARGET_DID_NOT_ACCEPT` | 400 | The code was sent, and the target did not answer with 2xx in time | Return the code if it arrived, or correct the target and ask for another |
| `WRONG_CODE` | 400 | The code is wrong or has run out | Ask for another one |
| `TOO_MANY_TARGETS` | 400 | The tenant has as many targets as it can have | Remove one |
| `TOO_MANY_SCHEDULES` | 400 | With this schedule, those of the tenant with work left could have more runs in a day than they can have, or there would be too many stored ones together with those that have finished. The message says which | Cancel some with work left or make them less frequent, or wait until some have finished. It can take about 10 seconds until that counts. Finished ones are deleted some days after the time for which they can be read |
| `INVALID_API_KEY` | 401 | There is no API key in the request, or it is not valid | Use a valid key |
| `NOT_FOUND` | 404 | There is no schedule or API key like this | Stop asking for it |
| `NAME_TAKEN` | 409 | A schedule with this name exists | Choose another name, or [update](#updating-a-schedule) the schedule |
| `TOKEN_REUSED` | 409 | The `ClientToken` belongs to a call with other details, or the schedule has been updated since | Read the schedule to see what is stored |
| `DELIVERY_IN_PROGRESS` | 409 | The event is being delivered at this moment | Try again in a few seconds |
| `SCHEDULE_FINISHED` | 409 | The schedule has ended, so it cannot be changed | Create another one |
| `KEY_OF_OTHER_TENANT` | 409 | The API key belongs to another tenant. Only operators get this | Remove the key first, or make another |
| `TENANT_HAS_KEYS` | 409 | The tenant still has API keys, so its schedules cannot be stopped. Only operators get this | Remove its keys first. Each server notices within about a minute |
| `TOO_MANY_REQUESTS` | 429 | The tenant sends too much, or a host has been sent enough codes | Wait as long as `Retry-After` says |
| `SERVER_BUSY` | 503 | The server is busy or has no API, and did nothing | Wait as long as `Retry-After` says, then repeat the call |
| `OUTCOME_UNKNOWN` | 503 | The call may or may not have taken effect | Repeat it, with the same `ClientToken` if it has one |
| `INTERNAL_ERROR` | 500 | The service has a defect, or an item in its table cannot be read | Tell the operator |

### What a target receives

A POST with `Input` as its body and these headers:

| Header | Content |
|---|---|
| `Content-Type` | `application/json` if `Input` is JSON, otherwise `text/plain; charset=utf-8` |
| `Idempotency-Key` | The same for every attempt of an event. Each run of a recurring schedule is an event of its own |
| `X-Schedule-Name` | The name of the schedule |
| `X-Schedule-Time` | The time in the expression, or the time that the rule gives for this run, without the delay within the window |
| `X-Schedule-Attempt` | 1 for the first attempt |
| `webhook-id` | The same as `Idempotency-Key` |
| `webhook-timestamp` | When this attempt was sent, in seconds since 1970 |
| `webhook-signature` | One or more signatures, separated by spaces |

A 2xx answer accepts the event. Status 408, 409, 425, 429 and 5xx, and connection errors, lead to a retry. Any other answer is final. **An event can arrive more than once**, so a target should ignore an `Idempotency-Key` that it has already handled.

**A target has 5 seconds to answer.** The time covers the whole attempt, including the connection, which has to be made within 3 seconds. After that the service closes the connection, and the attempt counts as failed and is made again like any other. The target may still be working on the event at that moment, so one that needs longer should store the event, answer with status 202 at once, and do the work afterward. The operator can change the limit for all targets with `delivery.timeout_ms`.

### Checking that an event is genuine

Anybody who knows the URL of a target can send requests to it. The signature shows that a request comes from this service and was made for this tenant. It follows [Standard Webhooks](https://www.standardwebhooks.com), which has libraries for many languages. They need a secret:

```sh
curl "$server/signing-secrets?Url=https://example.com/hook" -H "Authorization: Bearer $key"
# {"Secrets":["whsec_..."]}
```

- A secret is for one tenant and one origin, which is the scheme, host and port of a URL. Whoever runs one target of a tenant cannot forge events for its others.
- A signature is `v1,` and then the HMAC-SHA256, in Base64, of `{webhook-id}.{webhook-timestamp}.{body}`. The key is what follows `whsec_`, decoded from Base64. Use the body exactly as it arrived.
- A target should also refuse a `webhook-timestamp` that is more than a few minutes old, so that nobody can record a request and send it again later.
- While the operator replaces the key of the service, there are two secrets, and every request has a signature for each. One match is enough.
- The secrets are calculated from `signing_keys` in the configuration and are not stored. A single tenant cannot get a new secret. If one leaks, the target can move to another host or port, or the operator replaces the key for everybody.

### Keys

The API keys of tenants are in the store. An operator adds them with an admin key, whose hash is in the configuration. The service only ever sees the SHA-256 hash of a tenant's key when it is added:

```sh
key=$(openssl rand -hex 32)                          # give this to the tenant
hash=$(printf %s "$key" | sha256sum | cut -d' ' -f1)
curl -X PUT "$server/admin/keys/$hash" -H "Authorization: Bearer $admin_key" -d '{"Tenant":"acme"}'
```

- A tenant exists as soon as it has a key, and can have several. To replace a key, add the new one first, then remove the old one with `DELETE`.
- The server that handles the call applies it at once. The others follow within about a minute, **also when a key is removed**.
- Removing the keys of a tenant does not stop its schedules, see [below](#stopping-a-tenant).
- A development server has the key `dev` for the tenant `dev`, and the admin key `admin`.
- Every server keeps all keys in memory, so checking one needs no call to the store.

### Allowing and blocking hosts

An operator can block a host for all tenants, or allow it:

```sh
curl -X PUT "$server/admin/hosts/example.com" -H "Authorization: Bearer $admin_key" -d '{"Access":"BLOCKED"}'
```

- A rule covers the host, on every port, and all names below it. If several rules match, the most specific one counts. With `example.com` blocked and `hooks.example.com` allowed, events can go to the second only.
- A schedule with a blocked host is refused with status 400, unless the call repeats one that was accepted before. One that was accepted earlier fails at its next attempt, without a retry. A recurring schedule goes on, and each of its runs fails.
- `GET /admin/hosts` lists all rules, and `DELETE /admin/hosts/{host}` removes one. The server that handles a call applies it at once, and the others follow within about a minute.
- With `delivery.only_allowed_hosts = true`, a host needs a rule that allows it.
- Nobody has to [register a target](#registering-a-target) on a host that a rule allows. Anybody with an API key can then send events to every URL there, so allow only hosts where the URL itself is a secret, or which can deal with that.
- A rule for a name says nothing about its addresses. `delivery.blocked_addresses` in the configuration lists ranges of addresses that events never go to, whatever name leads there.
- No rule can allow a private address.

### Stopping a tenant

`DELETE /admin/tenants/{Tenant}/schedules` cancels up to 100 schedules of a tenant without API keys, whatever they are doing. An attempt in progress can still reach its target. The answer has the number that were `Stopped`, and a `NextToken` if there may be more:

```sh
token=
while :; do
  answer=$(curl -sS --fail --retry 5 -X DELETE -H "Authorization: Bearer $admin_key" \
    "$server/admin/tenants/acme/schedules${token:+?NextToken=$token}") || break
  echo "$answer"
  token=$(printf %s "$answer" | sed -n 's/.*"NextToken":"\([^"]*\)".*/\1/p')
  [ -n "$token" ] || break
done
```

**Remove the keys of the tenant first.** A program that still has one could create new schedules in the meantime, so the call is refused with `TENANT_HAS_KEYS` until the server that handles it knows of no key. That is at once on the server that removed the last one, and within about a minute on the others. Wait that minute in any case, because a server that does not know yet still accepts the key. A stopped schedule cannot be started again.

## How it works

Each schedule is one item in a key-value table. While it has work left to do, it has a `dueAt` time, which places it in a sparse index. Servers poll that index.

| State | `dueAt` | Next states |
|---|---|---|
| Scheduled | the fire time, or the next retry | Delivering, Canceled |
| Delivering | the same as before the attempt | Delivered, Scheduled, Failed, and Canceled if it recurs |
| Delivered, Failed, Canceled | none | deleted after the retention time |

A recurring schedule stays one item. When a run ends, the schedule becomes Scheduled again for the next one.

If a server crashes during a delivery, its claim runs out and the schedule is due again. The same poll that finds new work finds it, so there is no recovery code that runs only after a failure.

| Where | What it does |
|---|---|
| `crates/kv` | The storage interface, an in-memory store, and the tests that every store must pass |
| `crates/kv-dynamodb` | The same interface on DynamoDB |
| `crates/cron-service/src/domain` | The rules: windows, recurrence, retries and the state machine, without any I/O |
| `.../storage` | How schedules, API keys, registered targets, rules for hosts, message settings and shard leases are stored |
| `.../service.rs` | Create, update, get, list and cancel; how many schedules and runs a tenant can have |
| `.../api_keys.rs` | The keys of tenants, kept in memory |
| `.../api` | HTTP, JSON, access and limits |
| `.../dispatcher` | Finds due schedules, claims them and retries |
| `.../delivery` | Makes one delivery attempt; decides which addresses are allowed |
| `.../targets.rs` | Has tenants show that a target is theirs |
| `.../failure_messages` | Tells tenants of their failures: where, when and what |
| `.../signing.rs` | Signs what is sent to targets |
| `crates/try-it` | [The page](#in-a-browser) that runs servers in a browser |

To add a store, implement `KvStore` and run `kv::conformance::check_all` against it.

## Tests

```sh
cargo test --workspace                               # everything that needs no other service
DYNAMODB_LOCAL_DIR=<directory> scripts/test-dynamodb.sh   # the DynamoDB tests; needs Java
SIMULATION_SEED=17 cargo test simulation             # replay one simulated run
WRITE_OPENAPI=1 cargo test openapi                   # write openapi.json after a change to the API
```

To measure how late events start under a load, in real time and over real HTTP:

```sh
ulimit -n 100000
cargo run --release --example load -- run --tenants 80000 --seconds 12
```

This starts servers in a process of their own and gives each tenant a schedule. The target is a small HTTP server in the load tool, which nearly every tenant reaches at an address of its own on this machine. The store is in memory and takes 5 ms for each call, and `--shard-writes 1000` gives it the limit of DynamoDB's index as well. The result is one JSON object. `--help` lists the options. [`scale.html`](https://david-mcneil.github.io/cron-service/scale.html) shows the results of such runs.

Run nothing else at the same time, and compare short runs. A laptop can get hot within ten seconds of a high load, and then lowers its clock speed.

On GitHub, [`checks.yml`](.github/workflows/checks.yml) runs all tests, `clippy` and `governance/check.py` for every push to `main` and every pull request. It also looks for known security problems in the libraries, and does all of this once a week as well. [`pages.yml`](.github/workflows/pages.yml) publishes the HTML pages after every push to `main`.

The simulation runs several servers that crash, against a store that fails, stalls and loses answers. It checks that no event is early, forgotten, attempted too often or attempted after its cancellation, and that the runs of a recurring schedule never overlap, also while it is being updated. Other tests in the same file check that one tenant's backlog does not hold up another tenant.

The simulation picks what happens at random. A further test, in [`every_sequence.rs`](crates/cron-service/src/dispatcher/every_sequence.rs), leaves nothing to chance: for one schedule with a few attempts, it tries every order in which two servers, a caller and the store can act, including crashes, lost answers and late writes. If a promise does not hold, it prints the steps that led there.

## Running it in production

```sh
cargo build --release --features dynamodb
target/release/cron-service serve --config config.toml
```

`config.example.toml` explains every setting. The [capacity worksheet](https://david-mcneil.github.io/cron-service/scale.html#worksheet) calculates how many servers a load needs, which quota to ask AWS for, and what DynamoDB costs.

- **Run at least three servers** in different availability zones, all with the same configuration. Each takes calls of the API and delivers events, unless you [split the two](#separate-servers). The servers divide the deliveries evenly between them, and do so again whenever one is added, stops or crashes. An added server gets its share after about 20 seconds. The ones left after losing a zone have to be able to carry the whole load. More than 256 servers add no delivery capacity, because there are 256 shards to divide.
- **Use the DynamoDB store.** The in-memory store loses every schedule when the process stops.
- **Give a server only the access that it needs,** which is what the policy below allows. It can delete every kind of item except schedules, and cannot delete the table. With `create_table`, it also needs `CreateTable`, `UpdateTimeToLive` and `UpdateContinuousBackups`. A server tests its access to the items when it starts, and exits if something is missing.

  ```json
  {
    "Version": "2012-10-17",
    "Statement": [
      {
        "Effect": "Allow",
        "Action": ["dynamodb:GetItem", "dynamodb:Query", "dynamodb:PutItem", "dynamodb:UpdateItem"],
        "Resource": [
          "arn:aws:dynamodb:REGION:ACCOUNT:table/cron-service",
          "arn:aws:dynamodb:REGION:ACCOUNT:table/cron-service/index/*"
        ]
      },
      {
        "Effect": "Allow",
        "Action": ["dynamodb:DescribeTable", "dynamodb:DescribeTimeToLive", "dynamodb:DescribeContinuousBackups"],
        "Resource": "arn:aws:dynamodb:REGION:ACCOUNT:table/cron-service"
      },
      {
        "Effect": "Allow",
        "Action": "dynamodb:DeleteItem",
        "Resource": "arn:aws:dynamodb:REGION:ACCOUNT:table/cron-service",
        "Condition": {
          "ForAllValues:StringLike": {
            "dynamodb:LeadingKeys": ["input~*", "targets~*", "failure-messages~*", "api-keys~*", "hosts", "servers", "access-check"]
          }
        }
      }
    ]
  }
  ```

  The condition limits `DeleteItem` by [partition key](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/specifying-conditions.html). It has not been tried on AWS, so try it in the IAM policy simulator first: `DeleteItem` has to be allowed for `input~a~b` and refused for `schedule~a~b`.
- **Protect the table from mistakes.** A server does not start if the table has no deletion protection, or no point-in-time recovery, with which DynamoDB keeps backups of the last 35 days. If DynamoDB does not say, the server logs a warning and starts. `create_table = true` turns on both for a new table, and the recovery for one that exists. AWS charges for it by the size of the table. For a table that nobody would miss, set `store.allow_unprotected_table = true`.
- **To undo a deletion,** stop all servers, [restore the table to the moment before it](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/PointInTimeRecovery.Tutorial.html), and start them with the new table. A restore always makes a new table, and does not turn on expiry, deletion protection or recovery there; one server that is started with `create_table = true` turns on expiry and recovery, and deletion protection takes a call to `UpdateTable`. The new table knows nothing of what happened after that moment. Events that were sent since then are sent again, with the same `Idempotency-Key`, unless it is too late for them. Schedules that were created since then are missing.
- **Set the limit on open files** above what can be open at the same time: `api.max_connections` for callers, up to `dispatcher.delivery_slots` for targets and as many again for DynamoDB. Idle connections to targets come on top: up to `delivery_slots_per_target` for each of about 100 hosts. With the default settings that adds up to 23,000, so set the limit to 24,000. Many systems start a process with 1,024. If the number of threads is limited too, allow for `delivery_slots` plus 100: a lookup of a host name occupies one for as long as it takes.
- **Give each server 4 GB of memory.** With the default settings, a server whose 10,000 deliveries all went to targets that hang used 0.7 GB with small inputs, and 3 GB with inputs of 60 KB. Of these 3 GB, 0.6 were the schedules in the in-memory store of the test. Lower `dispatcher.delivery_slots` and `dispatcher.delivery_slots_per_host` for a smaller machine. The test was over TLS, and without DynamoDB or lookups of host names.
- **Protect the API from slow connections** if strangers can reach it. A server takes `max_connections` from callers at the same time, 2,000 by default, and anybody can hold one for 75 seconds without an API key. While strangers hold all of them, the other callers have to wait. Events are still sent, because deliveries need none of these connections. The service cannot tell a stranger from a slow caller at that point, so this is for whatever is in front of it. Amazon CloudFront, for example, [closes the connections of clients that read or write slowly](https://docs.aws.amazon.com/whitepapers/latest/aws-best-practices-ddos-resiliency/aws-best-practices-ddos-resiliency.html). A load balancer that only passes connections on does not help. A lower limit for each address, in a firewall, does.
- **To stop a server,** take it out of the load balancer, then send SIGTERM. It refuses API requests from then on, and goes on sending events until the other servers have taken over its shards, so no event is late because of it. This takes up to about 8 seconds, and then it finishes the deliveries in progress. Allow it 40 seconds before you kill it, which is enough if the table is slow as well. A system that runs containers may allow less by default. A server that is killed loses nothing, but its events are late, as after a crash, and callers with a request in flight have to repeat it.
- **Update the time zone rules** when a country changes them. They are part of the program, through the library `jiff-tzdb`, so this takes a build with a newer version of it (`cargo update jiff-tzdb`) and a deployment. A test checks three zones that changed in 2026. The next run of a schedule is worked out when the one before it ends, so a run that was already planned keeps its old time. An `at(...)` keeps the moment that was worked out when it was created. To correct it, update the schedule with the same expression.
- **To replace all servers,** for example with a new version, start and stop them one at a time, about 20 seconds apart. A new server needs that long to get its share of the shards. If you go faster, few servers do all the deliveries for a while.
- **Alert on `cron_lateness_seconds`,** which grows when events start late, on `cron_oldest_due_seconds`, which is how long the longest waiting event in the shards of a server has been due, on `cron_shards_held`, added up over all servers, staying below 256 for a minute, which means that nobody polls some shards, and on `cron_shard_polls_total{result="error"}`, which counts polls that failed. No single one of them covers every failure.
- **Alert when the metrics are missing as well.** The servers produce them, so while all servers are down there are none, and many monitoring systems do not raise an alert on a value that is not there.
- **Alert when one server fails more often than the others.** Compare the share of `retried` and `failed` in `cron_attempts_total` between the servers. If it is far higher on one, that server probably cannot reach targets that the others can, see [below](#when-something-is-wrong). A server cannot tell this by itself.
- **If software replaces servers on its own,** let it replace one at a time. It should stop if that does not help, or if several servers show the same trouble. The cause is then probably something that they share, and fewer servers would make it worse.
- **Capacity:** a server makes at most `delivery_slots` deliveries at once, `delivery_slots_per_tenant` for one tenant, `delivery_slots_per_target` for one host that a tenant's events go to, and `delivery_slots_per_host` for one host and all tenants together. The limits for a tenant and for a host have to be smaller than the first one, so that neither can use everything. The one for a target keeps a slow or hanging target from holding up the tenant's other targets. With the default of 10, a tenant with a single target gets at most 100 deliveries per second from each server if the target answers in 100 ms, so raise it if your targets can take more. In the same way, a host that many tenants use gets at most 25,000 per second from each server. A server starts the next delivery as soon as one finishes. It keeps up to `backlog_limit` events in memory that are due and wait for a slot, with something of every tenant, and finds the others again once half of those have started. A poll reads at most `poll_limit` index entries per shard, and the next one continues where it ended. While there is more to find, the server polls ten times as often. With the default settings, a backlog of a million events in one shard therefore delays a new event there by a few minutes.
- **Limit of the due index:** about 20,000 events per second for the whole service with the quotas of a new AWS account, and up to about 128,000 with higher ones, however many servers there are. This is calculated and not measured. An event takes two writes to the index, when its outcome is stored, and two to the table. A retry adds as many. By default, AWS allows [40,000 writes per second](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/ServiceQuotas.html) to an index and to a table, and raises both on request. One partition of an index takes 1,000, and there are 256 shards. Beyond the limit, DynamoDB also refuses writes to the table, so create calls fail with status 503. All servers together make 256 queries per second and renew 256 leases every five seconds, also when nothing is due.
- **Prepare the table for a high load.** A new on-demand table takes about 4,000 writes per second, and grows to twice its previous peak within 30 minutes. A run takes two writes to the table and two to the due index. If you expect thousands of runs per second from the start, raise the warm throughput of the table and of its `due` index beforehand.
- **Limit of name lookups:** a server remembers the addresses of a host for up to 30 seconds, and events that are due at the same moment share one lookup. Every other host costs a question to the name server, or two if it asks for IPv4 and IPv6 addresses separately. A host that cannot be looked up or reached is looked up again after half a second at the earliest, however many attempts fail. On AWS, a network interface can send [1,024 packets per second](https://docs.aws.amazon.com/AmazonVPC/latest/UserGuide/AmazonDNS-concepts.html) to the name server, and this cannot be raised. That is about 500 different hosts per second for each server. If your events go to more, run a caching name server on each machine, or more servers. This is calculated and not measured.
- **Limit of failures:** about 1,000 per second for one tenant, by the same calculation, because the index of failed schedules has one partition for each tenant. Beyond that, some outcomes of this tenant are not stored, and those events may be sent again.

### Separate servers

A server does both: it takes calls of the API, and it delivers events. With `--only`, it does one of the two:

```sh
cron-service serve --config config.toml --only api
cron-service serve --config config.toml --only worker
```

Each kind can then have as many servers as it needs, and a flood of calls takes no processor time from the deliveries. All of them use the same configuration file and the same table, and need nothing else from each other. Both kinds can also run beside servers that do both.

- **Run at least three of each kind.** Without workers, the API goes on accepting events and nobody delivers them. The alert on `cron_shards_held` shows this, because only servers that deliver events hold shards.
- **Send calls only to servers with the API.** A worker answers `/health` and `/metrics`, and every other call with status 503 and the reason `SERVER_BUSY`.
- **Both kinds have to reach the targets.** An API server sends the codes with which tenants register targets, and a worker sends the events.
- The in-memory store belongs to one process, so a server with `--only` does not start with it.

### Metrics

`GET /metrics` returns these in the Prometheus text format. Each server reports only its own numbers. No metric has a label for the tenant, because the number of time series would grow with the number of tenants. The logs name the tenant.

| Metric | Type | What it shows |
|---|---|---|
| `cron_lateness_seconds` | histogram | How long after its fire time the first attempt of an event started. If an update made it wait for the attempt before it, or its endpoint was paused, the time counts from the end of that wait |
| `cron_oldest_due_seconds` | gauge | How long the longest waiting event has been due, without those for paused endpoints |
| `cron_waiting` | gauge | Events in memory that wait for a slot or come due within about two poll intervals. A backlog in the store can be larger |
| `cron_paused_endpoints` | gauge | Endpoints that this server has paused because they keep failing. An endpoint is one path at a host that a tenant's events go to. One event at a time tries it, and the others wait |
| `cron_delivery_slots_in_use` | gauge | Delivery slots in use, out of the `delivery_slots` of the server |
| `cron_attempts_total` | counter by `outcome` | Attempts to deliver, by how they ended |
| `cron_runs_left_out_total` | counter by `reason` | Runs of recurring schedules whose time came and that were never attempted. `behind`: later ones had come due as well by the time the service got to them. `paused`: the same, because their endpoint was paused. `update`: the caller changed the times first |
| `cron_failure_messages_total` | counter by `outcome` | Messages that tell tenants of their failures: `delivered`, or `retried` if the URL did not accept one and it will be sent again |
| `cron_delivery_seconds` | histogram | How long targets took to answer an attempt, or until it was given up |
| `cron_shards_held` | gauge | Shards that this server polls |
| `cron_shard_polls_total` | counter by `result` | Polls that worked or failed |
| `cron_api_requests_total` | counter by `status` | API requests, without those that have an unknown path or an unsupported method |
| `cron_api_request_seconds` | histogram | How long API requests took |
| `cron_log_lines_dropped_total` | counter | Log lines that were dropped because standard error was not read fast enough |
| `cron_store_call_seconds` | histogram by `operation` and `result` | How long calls to the store took. The result `conflict` is normal: another server or request changed the item first |

### Logs

Logs go to standard error, as JSON from `serve` and as plain text from `dev`. `RUST_LOG` sets the level, for example `RUST_LOG=warn`. The default is `info`, which logs:

- **`handled a request`** for each API request except those with an unknown path or an unsupported method, with the tenant if the key was valid, the method, path, status and duration. Of the calls that a server refuses (status 401, 429, or 503 with the reason `SERVER_BUSY`), it logs about one a second for each tenant, and one for all callers without a valid key. The metrics count all of them.
- **`attempted delivery`** for each attempt, with the tenant, schedule, event ID, host of the target, attempt number, outcome, duration and error. The event ID is also sent to the target, so one ID finds the event on both sides.
- **`paused an endpoint that keeps failing`** and **`an endpoint that was paused works again`**, with the tenant, the host and the schedule whose event showed it. Every server finds out for itself, so each of them logs this.
- **`another server can reach an endpoint that fails here`**: the network of this server may be broken, see [below](#when-something-is-wrong).
- **`sent a failure message`** for each message to a tenant about its failures, with the tenant, the host of its URL, how many failures it names, outcome and error.
- **`the shards of this server changed`**, with the shards that it now has.
- **`a tenant has more runs today than was agreed`**, with the tenant, once a day (in UTC). The agreed number is 10,000, and `api.max_runs_per_day` keeps the schedules of a tenant to it. A tenant can still go beyond it with one-time events, because new ones can follow as soon as others have finished. Nothing is refused then. Each server counts only the runs that it starts itself, so it does not notice a tenant that goes over the number on all servers together and on none alone.
- **`an update left out runs that had not started`**, with the tenant, the schedule and how many.
- **`started`**, **`stopping`**, and **`handed over the shards`** when a server that stops has ended its polls. `not_taken` is the number of shards that no other server has taken. If others are running, it should be 0.

A server never waits for whoever reads its logs. If they are not read fast enough, it keeps up to 20,000 lines in memory, drops any more, and counts those in `cron_log_lines_dropped_total`.

An error that ends the program is logged too, and so is a panic. Of a path, only the first 300 characters are logged.

Warnings are problems that the service handles itself, such as a store call that failed. Errors need somebody to look at them. API keys, signing keys, the inputs of events and the URLs of targets are not logged. Of a target, only the host is. The hash of a key is, when an operator manages it.

### When something is wrong

| What you see | Where to look | What it can be, and what to do |
|---|---|---|
| Events start late: `cron_lateness_seconds` or `cron_oldest_due_seconds` grows | `cron_delivery_slots_in_use` is at `delivery_slots` | Every slot is taken. If `cron_delivery_seconds` has grown, targets are slow: the log lines `attempted delivery` name their hosts, and an operator can [block](#allowing-and-blocking-hosts) one that hangs. Otherwise there is more to deliver than usual, and more servers help. |
| | Slots are free, and `cron_store_call_seconds` is long or has results other than `ok` and `conflict` | The table is slow or refuses calls. Look at the throttled requests of the table and of its `due` index. See "Limit of the due index" and "Prepare the table" under [running it](#running-it-in-production). |
| | Slots are free and the store is fast | One tenant, target or host has reached its own limit, `delivery_slots_per_tenant`, `delivery_slots_per_target` or `delivery_slots_per_host`. This is how others are protected from it. Raise the limit if its targets can take more. |
| `cron_shards_held`, added up over all servers, stays below 256 | The log lines `the shards of this server changed`, `could not read the shard leases` and `could not write a shard lease` | Servers are missing, or cannot reach the table. Nobody polls the other shards, and their events wait. |
| `cron_shard_polls_total{result="error"}` grows | The log line `could not poll a shard` | It says what the store answered. |
| Many attempts fail: `cron_attempts_total` with `retried` or `failed` | `host` and `error` in the lines `attempted delivery` | One host: its operator has to look. Many hosts at once: the network of the service, or its name server. |
| | The same metric on the other servers, and the log line `another server can reach an endpoint that fails here` | Only this server fails, and the others reach the same hosts. Its network is broken, to one host or to all. Replace the server: when it stops, the others take over its shards. Until then, its events for these hosts arrive late, because another server has to send them again. |
| Events are given up without an attempt: `cron_attempts_total{outcome="expired"}` | The `error` in the lines `gave up on an event`, and whether events start late, see above | They got older than their caller allows with `MaximumEventAgeInSeconds`, or the next run of their schedule was due. If the error says that the target did not accept events, they waited for an endpoint that was paused. |
| An event did not arrive | `GET /schedules/{Name}`, then its `EventId` in the log | `SCHEDULED` with an error waits for the next attempt. `FAILED` has given up. `DELIVERED` means that the target answered with a status from 200 to 299. |
| An event arrived twice | Both have the same event ID | This is possible after a crash, or when the outcome of an attempt could not be stored. The log has two lines `attempted delivery`, or a warning in place of one. Targets have to recognize repeats. |
| Runs are missing: `cron_runs_left_out_total` grows | Its `reason` | `behind`: the service was down or late, and only the latest missed run is made up for. `paused`: their target did not accept events for longer than a schedule has between two runs. `update`: the caller changed the times. |
| A tenant hears nothing of its failures | `GET /failure-messages` with its key, and the lines `sent a failure message` | Status 404: it has given no URL. `LastError`: its URL does not accept the messages. |
| Callers get status 503 | `cron_store_call_seconds`, and the number of requests | The store fails, or more than `max_concurrent_requests` were in progress. |
| Callers get status 429 | `tenant` in the lines `handled a request` | This tenant is over its limits, and the others are not affected. To end what it has scheduled, [stop it](#stopping-a-tenant). |
| A line of level `ERROR` | Its text | It needs a person. Everything that the service handles itself is a warning. |

[One event in the table, the logs and the metrics](https://david-mcneil.github.io/cron-service/architecture.html#example) shows what these look like when all is well.

### Upgrades that change the stored form

The item of a schedule has two JSON attributes: `schedule`, which holds what was accepted and changes only when the caller updates it, and `progress`, which holds how far the delivery has got. A server changes `progress` and the attributes that follow from it, and leaves the rest of the item as it is.

- **A new attribute** is ignored and kept by servers that do not know it. This suits data that an older server can safely ignore.
- **A new field in `schedule` or `progress`** makes an older server refuse the schedule, because it would otherwise deliver something other than what was asked for, or erase the field. Such a change takes two deployments: first a version that can read the new form, and once all servers run it, a version that writes it.

Earlier commits in this repository stored schedules, large inputs or API keys in another form, or had other indexes, so do not use a table that they created. A server does not start if an index is missing or lacks an attribute. `SHARD_COUNT` in `storage/mod.rs` describes how to add shards.

## Not included yet

Listing the keys of a tenant, targets other than HTTP, and a new signing secret for a single tenant.

## License

[MIT](LICENSE)
