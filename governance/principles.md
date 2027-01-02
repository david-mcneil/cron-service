# Principles

How the code has to be built. Each principle says what breaks without it, and what checks it. "Review" means that only a person or a reviewing agent can notice.

## Reliability

| ID | Principle | Without it | Checked by |
|---|---|---|---|
| P-REL-1 | Every write to the store names the version that it expects. | A server silently overwrites a change that it has not seen. | `KvStore` offers no other write |
| P-REL-2 | A write that got no answer may have happened. Code that handles this can be repeated safely. | Lost or doubled changes after a timeout. | `an_event_is_sent_when_the_answer_to_its_claim_is_lost`, `every_promise_holds_despite_faults` |
| P-REL-3 | What must happen together is one write to one item. | A crash between two writes leaves half a change. | Review |
| P-REL-4 | The normal path is also the recovery path. There is no code that runs only after a failure. | Recovery code is seldom run, and fails when it is needed. | Review |
| P-REL-5 | Anything a server holds is a right that runs out by itself. | Someone has to notice a crash and clean up. | `the_others_take_over_after_a_crash` |
| P-REL-6 | An index only suggests candidates. The item is read again before anything is done with it. | Decisions on old data. | `conforms_with_a_lagging_index`, review |
| P-REL-7 | Only one layer retries. Retries in libraries are off. | Attempts multiply during an outage. | Review |
| P-REL-8 | Waits that many parts share vary at random, and so do the moments of events for the same minute. | Everybody comes at the same moment. | `the_events_of_a_minute_are_spread_over_half_of_it`, `around_stays_within_ten_percent`, `delays_stay_between_half_and_all_of_the_longest` |
| P-REL-9 | Without the store, the service returns an error. There is no second way of working. | A fallback that is seldom used and fails in its own way. | Review |
| P-REL-10 | Everything has a limit: memory, tasks, connections, queues, sizes and waiting times. | One tenant or one outage uses up the server. | [limits.md](limits.md), review |
| P-REL-11 | An event that waits is not written to. | Waiting costs writes, and load grows with the backlog. | Review. No test counts the writes. |

## Structure

| ID | Principle | Without it | Checked by |
|---|---|---|---|
| P-STR-1 | `domain` holds the rules. It does no I/O, reads no clock and picks no random number. | Rules can only be tested by running servers. | `check.py` |
| P-STR-2 | One function changes the state of a schedule, and it has an answer for every transition in every state. | States that nobody thought of. | `every_transition_has_an_answer_in_every_state` |
| P-STR-3 | Only `storage` knows the layout of the table. Errors of the store do not leave it. | A change of the layout reaches every module. | `check.py` |
| P-STR-4 | The API and the dispatcher do not call each other. They meet in `storage`. | An event can be delivered only by the server that accepted it. | `check.py` |
| P-STR-5 | The JSON of the API and the stored form are separate types. | Neither can change without the other. | Review |
| P-STR-6 | `kv` promises only what DynamoDB, Firestore, Cosmos DB and Postgres can all do. | Moving to another cloud means a rewrite. | `conforms`, `rejects_keys_that_are_not_portable`. Only DynamoDB and the in-memory store have been tried. |
| P-STR-7 | A module exists because something can change behind it. Its comment says what. | Layers that only pass calls on. | Review |
| P-STR-8 | A rule about schedules, targets, API keys or hosts is applied in the module that `api` calls, or in `domain`. `api` itself only translates between HTTP and their types, and decides who may call and how often. It does not use `delivery`, which has the rules for URLs. | Code that calls the module some other way skips the rule, and nobody notices. | A test for each rule that calls the module without HTTP (T-KIND-10), such as `a_schedule_needs_a_target_that_the_tenant_has_confirmed`, `a_schedule_needs_a_url_that_events_can_go_to` and `a_request_beyond_a_limit_is_refused`; review. |
| P-STR-9 | HTTP, the names in the JSON of the API, and the `kv` crate are each known only to the files that deal with them. A message that names a call of the API gets that name from `api`. | A change of the protocol or of the store reaches modules that have nothing to do with it. | `check.py`, which has the list of files |
| P-STR-10 | A module uses only what the [table below](#which-module-uses-which) names for it. | A dependency that nobody decided on slips in, and two parts can no longer be changed separately. | `check.py` |
| P-STR-11 | `storage` writes only through `guard.rs`. That file refuses to delete a schedule, to replace one with work left or let it expire, to remove a part of one, to delete an input that is needed, and to write an item of a kind that it does not know. It repeats these rules on purpose, apart from the code that has to keep to them. | One mistake deletes what tenants rely on, and nobody can bring it back. | `check.py`, `no_schedule_can_be_deleted`, `no_schedule_with_work_left_can_be_replaced`, `no_schedule_with_work_left_can_expire`, `no_part_of_a_schedule_can_be_removed`, `an_input_that_its_schedule_refers_to_cannot_be_lost`, `no_item_of_an_unknown_kind_can_be_written` |
| P-STR-12 | No program, test or script here can delete a table, a backup or many items at once, or turn off what protects them. | A command that was meant for a test reaches the table of the tenants. | `check.py` |
| P-STR-13 | Tests of a store run only against one on the same machine. They refuse any other address. | A wrong variable points a test at the table of the tenants. | `check.py`, and the script and the tests themselves |
| P-STR-14 | The access rights that the README gives a server do not let it delete a schedule or a table. Items that a server deletes are in other partitions than schedules, because access rights can only tell partitions apart. | A mistake that gets past the guard still deletes schedules. | `check.py`, for the text in the README |
| P-STR-15 | Everything that needs a network, files or threads is behind the feature `server` of `cron-service`. `parts` puts a server together, for production and for the page in `crates/try-it`. | The page shows something else than the service that runs in production, or can no longer be built. | `scripts/build-try-it-page.sh`, which GitHub runs |

### Which module uses which

This table belongs to P-STR-10. A name such as `storage::StorageError` allows only that item. `parts`, `server`, `config`, `dev`, `main` and `try_it` put a server together or run one, so they are not listed, and no listed module may use them. The code guide has [a drawing](https://david-mcneil.github.io/cron-service/code-guide.html#uses) of the same, which `check.py` compares with the table.

| Module | Uses |
|---|---|
| `api` | `api_keys`, `domain`, `failure_messages`, `host_rules`, `metrics`, `rate_limit`, `service`, `settings`, `signing`, `slots`, `storage::AddKeyOutcome`, `storage::StorageError`, `targets` |
| `api_keys` | `clock`, `domain`, `random`, `storage` |
| `clock` | `domain` |
| `connections` | Nothing |
| `delivery` | `clock`, `domain`, `host_rules`, `random`, `signing` |
| `dispatcher` | `clock`, `delivery`, `domain`, `failure_messages`, `metrics`, `random`, `settings`, `slots`, `storage` |
| `domain` | Nothing |
| `failure_messages` | `clock`, `delivery`, `domain`, `metrics`, `random`, `storage`, `targets` |
| `host_rules` | `clock`, `domain`, `random`, `storage` |
| `logs` | Nothing |
| `metered_store` | `metrics` |
| `metrics` | `logs` |
| `random` | Nothing |
| `rate_limit` | Nothing |
| `service` | `api_keys`, `clock`, `domain`, `metrics`, `random`, `storage`, `targets` |
| `settings` | Nothing |
| `signing` | `domain` |
| `slots` | Nothing |
| `storage` | `domain` |
| `targets` | `clock`, `delivery`, `domain`, `random`, `rate_limit`, `signing`, `slots`, `storage` |

## Code

| ID | Principle | Without it | Checked by |
|---|---|---|---|
| P-CODE-1 | Time and random numbers come from `Clock` and `Random`. | A failed simulation cannot be repeated. | `check.py`, `a_seed_always_gives_the_same_run` |
| P-CODE-2 | No `unsafe`. Outside tests, also nothing that stops with a panic: no `unwrap` or `expect`, no `panic!`, `unreachable!` or `todo!`, and no index or range into a list or a text. What can never fail, such as an index that is always in range, may stay, with the reason in an `#[expect]`. The one exception for `unsafe` is the attribute that gives the functions of `crates/try-it` a name for the page. | A panic takes a task or a server down. | Lints in the `Cargo.toml` files |
| P-CODE-3 | Different things have different types, even if both are text. | One ID is passed where another is meant. | The compiler, review |
| P-CODE-4 | Nothing that blocks runs on a thread that runs tasks. | One slow call holds up everything on that thread. | Review |
| P-CODE-5 | Every task has a permit or an owner that waits for it, and can be dropped at any moment. | Tasks pile up, or stopping loses work. | Review |
| P-CODE-6 | A mistake in the configuration stops the server when it starts. | It shows up during an incident. | `unknown_settings_are_errors`, `zero_limits_are_errors` |
| P-CODE-7 | Idiomatic Rust, and the plainest form that does the job. | The next reader, person or agent, has to work it out first. | Review |
| P-CODE-8 | A comment says why, in plain words. It does not repeat the code or tell its history. | Comments that nobody trusts. | Review |
| P-CODE-9 | A new library needs a reason that is written down, and an MIT or Apache 2.0 license. | More to update, and more that can be attacked. | `cargo audit` for known problems, review |
| P-CODE-10 | Every `.rs` file starts with a comment that says what the file is for and why it exists. It is written for an engineer who is new to the team, and uses the words of [terms.md](terms.md). | The reader has to work out the purpose of a file from its code. | `check.py` that there is one, review of what it says |
| P-CODE-11 | A function that other modules call has a comment that says what it is for in the service and, where that helps, who needs it. The comment uses the words of [terms.md](terms.md). Constructors, getters, conversions, helpers for tests and private functions need one only if the name leaves something open. | The reader has to go through the callers of a function to learn why it exists. | Review |
| P-CODE-12 | A lint is silenced with `#[expect]` and a reason, and never with `#[allow]`. | A lint stays silenced after its cause is gone, and nobody knows why it was. | `clippy`, which also reports an `#[expect]` that is not needed any more |
| P-CODE-13 | A result that is ignored, with `let _ =` or `.ok();`, says why in an `#[expect]`. | An error that somebody forgot looks the same as one that does not matter. | `clippy` |
| P-CODE-14 | No lock of the standard library is held across an `await`. Where a lock has to be, it is one of Tokio. | A task that waits for the lock stops its thread, with every other task on it. | `clippy`, and the compiler for whatever runs as a task |
| P-CODE-15 | In `domain` and `storage`, a `match` on one of our own types names every case, without a `_` for the rest. | Somebody adds a state or a kind of item, and nobody decides what the older code does with it. | `clippy`, for these two modules |

## Operating

| ID | Principle | Without it | Checked by |
|---|---|---|---|
| P-OPS-1 | A change of the stored form takes two releases: first one that can read it, then one that writes it. | Servers of the old version refuse or damage schedules during a deployment. | `reads_schedules_written_by_earlier_releases`, `the_stored_form_of_a_recurring_schedule_stays_the_same` |
| P-OPS-2 | Metrics have no label for the tenant. Logs name the tenant. | The number of time series grows with the number of tenants. | Review |
| P-OPS-3 | A warning is handled by the service. An error needs a person. | Alerts that nobody reads. | Review |
| P-OPS-4 | A number in a document says whether it was measured, simulated or calculated. | Plans that rest on guesses. | Review |
| P-OPS-5 | In a drawing, each shape, color and type of line stands for one kind of thing, and a legend below the drawing explains it. | Readers guess whether a box is a server, a task or data. | `governance/check.py`, review |

The reliability principles are taken from the Reliable Services series. The [architecture](https://david-mcneil.github.io/cron-service/architecture.html#principles) compares the service with all of them.
