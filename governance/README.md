# Governing the code

Engineers on this team work above the code. They decide what the service must do, how it has to be built, and what it may use. They write those decisions down in this folder. Agents write and maintain the code, and everything they do has to agree with what is written here.

An **agent** is a program such as Claude Code that reads the repository, changes it and runs its tests. [`CLAUDE.md`](../CLAUDE.md) in the root of the repository sends it here. A **governing artifact** is a file in this folder. It is shared by the whole team, versioned with the code, and changed only by a decision of an engineer.

## The artifacts

| File | What it settles | What keeps it true |
|---|---|---|
| [behavior.md](behavior.md) | What callers, targets and operators can rely on | Tests named beside each statement |
| [limits.md](limits.md) | How much of everything the service uses or accepts, and why | `check.py` compares each value with the code |
| [principles.md](principles.md) | How the code has to be built | Tests, lints, `check.py`, and review where nothing else can |
| [proof.md](proof.md) | What has to pass before a change is accepted, and which test each kind of change needs | The commands in it |
| [terms.md](terms.md) | The words of this service, each with one meaning | Review |
| [decisions.md](decisions.md) | What was chosen, what was left out, and what is an accepted gap. Some decisions have a record of their own in [decisions](decisions). | Review |
| [agents.md](agents.md) | What an agent may do alone, and when it has to ask | The person who runs the agent |

[effort.html](https://david-mcneil.github.io/cron-service/governance/effort.html) shows what the work up to one commit went into, in changed lines and in tokens. It is a record, and governs nothing.

If two of them disagree, the order is: behavior, limits, principles, then the rest. The disagreement is a defect in these files, and an engineer has to settle it.

If the code disagrees with an artifact, the code is wrong until an engineer decides otherwise.

## How a change happens

1. An engineer states the change as an edit to an artifact: a new promise, another limit, a different decision. A defect that breaks a promise already written here needs no edit.
2. An agent plans the change, and names the statements that it touches by their IDs.
3. The agent changes the code and the tests, and runs what [proof.md](proof.md) asks for.
4. The agent reports what it did, what it ran with which result, and what it did not check.
5. An engineer reviews the artifact edit, the names of the tests and the evidence. Reading the code is for the places that [agents.md](agents.md) lists.

An incident goes through the same steps, and starts with a question: which statement was broken? If there is none, the first change is to write one.

## Keeping them useful

- Each statement has an ID, such as `B-DEL-3`. IDs are never used again for something else.
- A statement says what must hold and why. How the code does it is in the [code guide](https://david-mcneil.github.io/cron-service/code-guide.html).
- A statement that nothing checks says so. Those are the places to look at first when something goes wrong.
- A statement that no longer helps is removed.

`python3 governance/check.py` checks that every test named here exists, that every limit matches the code and none is missing, that IDs are unique, that the modules keep to their borders, and that the drawing of them in the code guide is right.

## Where these came from

They were extracted from a service that already existed: from its code, its tests, its documents, and the choices made while it was built. Most have therefore been followed but never formally agreed. Read them as a first proposal. [decisions.md](decisions.md) separates what an engineer decided from what an agent chose.

`principles.md`, `proof.md` and `agents.md` would serve another service with few changes. `behavior.md`, `limits.md`, `terms.md` and most of `decisions.md` belong to this one.
