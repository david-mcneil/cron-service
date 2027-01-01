# Working on cron-service

This service stores schedules and sends their events by HTTP POST, at least once and on time. Engineers decide what it has to do, and those decisions are in [`governance/`](governance/README.md). The code has to agree with them.

Before you change anything:

1. Read [`governance/agents.md`](governance/agents.md). It says what you may do alone, when to ask first, and what to report.
2. Read [`governance/terms.md`](governance/terms.md), and use its words in code, comments, logs and documents.
3. Find the statements that your task touches in [`behavior.md`](governance/behavior.md), [`limits.md`](governance/limits.md) and [`principles.md`](governance/principles.md), and name them by their IDs.

[`architecture.html`](architecture.html) explains how the running system works, and [`code-guide.html`](code-guide.html) where that is in the code. [`api.html`](api.html) is what callers can rely on, and [`openapi.json`](openapi.json) describes the same for tools.

Before you say that a change is finished, run these. [`governance/proof.md`](governance/proof.md) lists what some kinds of change need as well.

```sh
cargo fmt --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo test --locked --workspace
RUSTDOCFLAGS="-D warnings" cargo doc --locked --workspace --no-deps --document-private-items --all-features
python3 governance/check.py
scripts/test-dynamodb.sh        # needs Java and DynamoDB Local
```

To see the service work, run `scripts/try-it.sh`.
