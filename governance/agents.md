# Working as an agent

Read this file and [terms.md](terms.md) first. Then read the statements in the other files that your task touches.

## What you may do alone

| ID | You may | On the condition that |
|---|---|---|
| A-MAY-1 | Fix code that breaks a written promise | A test shows the defect first |
| A-MAY-2 | Restructure code | No behaviour, limit or stored form changes |
| A-MAY-3 | Add tests, and correct documents that do not match the code | The code is what agrees with these artifacts |
| A-MAY-4 | Propose an edit to an artifact | It is separate from the code and marked as a proposal |

## What needs an engineer first

| ID | Ask before you |
|---|---|
| A-ASK-1 | Change anything in this folder, including a limit |
| A-ASK-2 | Change what callers, targets or operators can notice |
| A-ASK-3 | Change the stored form of data |
| A-ASK-4 | Change which addresses can be targets, how keys are handled, or what is logged |
| A-ASK-5 | Add a library, a service or a kind of store |
| A-ASK-6 | Commit, push, deploy, or touch data or systems outside the repository |
| A-ASK-7 | Remove or weaken a test |
| A-ASK-8 | Add a way to delete or overwrite data of tenants, change when it expires, or weaken `storage/guard.rs`, the protection of the table or the checks for either |
| A-ASK-9 | Run anything against a table that is not on your own machine, even if it only reads |

Permission covers what was named, and that one time.

## How to work

- **A-DO-1.** For anything larger than a fix, write a plan first. Name the statements that it touches.
- **A-DO-2.** If a task contradicts an artifact, stop and say which one. Do not choose between them.
- **A-DO-3.** If an artifact does not answer a question that callers would notice, ask. If only the code would notice, choose the plainest answer and mention it.
- **A-DO-4.** Make each commit one change that passes on its own.
- **A-DO-5.** When you find a defect, look for the same mistake elsewhere, and say what you found.
- **A-DO-6.** Leave out what nobody asked for. Propose it.

## What to report

- **A-REP-1.** What changed, by the IDs of the statements.
- **A-REP-2.** What you ran, and the result. A failure is reported with its output.
- **A-REP-3.** What you did not check, and why.
- **A-REP-4.** What you chose where the artifacts were silent. These choices are candidates for [decisions.md](decisions.md).

## What a person still reads

Most code is reviewed by its evidence. A person reads the change itself when it touches:

- `delivery/policy.rs`, `delivery/request.rs` and `delivery/http.rs`, which keep callers out of the internal network
- `domain/schedule.rs`, the state machine
- `storage/encoding.rs`, the stored form
- `storage/guard.rs`, which keeps the data of tenants from being deleted
- how claims and leases are taken and given up
- the tests that are named in [behaviour.md](behaviour.md)
