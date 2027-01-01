# Proof

What has to pass before a change is accepted. The person who accepts a change relies on this evidence, so it has to be complete and true.

## Always

| ID | Command | What it shows |
|---|---|---|
| T-ALL-1 | `cargo fmt --check` | The format |
| T-ALL-2 | `cargo clippy --locked --workspace --all-targets -- -D warnings`, and again with `--all-features` | The lints, with and without DynamoDB |
| T-ALL-3 | `cargo test --locked --workspace` | Unit, simulation and end-to-end tests |
| T-ALL-4 | `scripts/test-dynamodb.sh` | The service and the store on DynamoDB Local |
| T-ALL-5 | `python3 governance/check.py` | These artifacts still describe the code |
| T-ALL-6 | `RUSTDOCFLAGS="-D warnings" cargo doc --locked --workspace --no-deps --document-private-items --all-features` | The links in comments lead somewhere |

GitHub runs all of these for every push to `main` and every pull request, and `cargo audit` as well.

## By kind of change

| ID | If the change touches | It also needs |
|---|---|---|
| T-KIND-1 | A promise in [behavior.md](behavior.md) | A test that fails without the change, named beside the promise |
| T-KIND-2 | `dispatcher`, or claims and leases | Simulations with at least 40 seeds that were not used before, for both `every_promise_holds_despite_faults` and `recurring_schedules_run_every_time_despite_faults`. If the steps of `attempts` change, the same change in `every_sequence.rs`. |
| T-KIND-3 | The state machine | `every_transition_has_an_answer_in_every_state` extended for the new transition or state |
| T-KIND-4 | The stored form | A test that reads what the previous release wrote |
| T-KIND-5 | `kv` or a store | `conformance::check_all` on every store |
| T-KIND-6 | Which addresses are allowed | A test for each new address or spelling, and a review by a person |
| T-KIND-7 | How fast or how fair deliveries are | A simulation with a number in its assertion, compared with the number before. The [load test](../README.md#tests) before and after, with nothing else running, if the work for each event or each poll changes. |
| T-KIND-8 | Structure only | The same tests as before, unchanged except for names |
| T-KIND-9 | A defect | A test that shows the defect first |
| T-KIND-10 | A rule about schedules, targets, API keys or hosts | A test that breaks the rule by calling the module itself, without HTTP |
| T-KIND-11 | `crates/try-it`, or how a server is put together | `scripts/build-try-it-page.sh`, and every guide in the page run to its end |

## From time to time

A small loss of speed in one change is hard to see, and many of them add up.

| ID | When | What |
|---|---|---|
| T-TIME-1 | Every three months, and before a release that changes the work for each event or each poll | A profile of the servers in the [load test](../README.md#tests), with nothing else running, and another on DynamoDB Local. A profile shows which functions use the processor. Where the machine can count them, it includes cache misses, wrongly predicted branches, and the time in which the processor waits for instructions or for data. |

- What costs more than its use explains is changed, one thing at a time, and measured as in T-KIND-7. A change that makes no difference there is taken back.
- The result replaces the one below, with its date. Whoever starts a change looks at the date, and reports when three months have passed.

**Last done on 2027-01-01,** with the counters of the processor, for one server on four slow cores. Nothing in the service's own code stood out, so nothing was changed.

- **In the load test,** with 20,000 events due at the same minute, an event takes about 0.3 ms of processor time. Allocating and freeing memory is 26% of it, the HTTP client 19%, the service's own code 20%, and Tokio 12%. Most of the rest is the store of the load test. There are 0.67 instructions per cycle, about 6,500 cache misses per event, and 3% of the branches are wrongly predicted. Only 14% of what the processor could do is useful work. It waits for data in 34%, for instructions in 31%, and 20% is lost to wrong predictions. No single function causes this.
- **On DynamoDB Local,** an event takes about 0.7 ms, and polling all shards takes a quarter of a core even without events. The client library of AWS, with its HTTP calls, is 54% of the time under load, and the service's own code 13%.
- **Another allocator was tried and not added.** With jemalloc in place of the one of the C library, the load test takes 19% less processor time, in three runs each. On DynamoDB Local it saves 8% of the cycles, and events do not arrive sooner. That is too little for a library in C that has to be built and kept up to date. It is worth another look if processor time decides how many servers are needed.

The shares and counts leave out the time in the kernel, which could not be observed. The times include it. They cannot be compared with those of 2026-12-31, which were measured in another way.

## Rules for tests

- **T-RULE-1.** The name of a test is a sentence that says what holds, such as `a_server_that_keeps_crashing_takes_no_shards_along`. An engineer can review the names without reading the tests.
- **T-RULE-2.** A failing test is never deleted, weakened or given more time to make it pass. If the test is wrong, the report says why.
- **T-RULE-3.** A simulation that fails prints its seed. The seed is part of the report.
- **T-RULE-4.** A run that ended because of a time limit is no result. It is repeated, with nothing else running.
- **T-RULE-5.** Tests do not wait for real time where simulated time will do.

## What has never been shown

| ID | Gap |
|---|---|
| T-GAP-1 | Nothing has run on real DynamoDB. The tests use DynamoDB Local, which has no throughput limits and no index lag. |
| T-GAP-2 | There has been no load test over a network, with TLS or on several machines. The numbers for speed come from simulations, and from [load tests](https://david-mcneil.github.io/cron-service/scale.html) on one machine with real HTTP and an in-memory store with added delays. |
| T-GAP-3 | No faults have been injected into a deployed system. |
| T-GAP-4 | `dispatcher/every_sequence.rs` tries every order of steps for claims, with one schedule, two servers and a few attempts. It assumes that the servers have the same time, and it repeats the steps of an attempt by hand. There is nothing like it for the leases of shards. |
