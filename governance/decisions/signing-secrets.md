# Decision: signing secrets are calculated

**Status:** proposed on 2027-01-01 by an agent. No engineer has accepted it yet.

**Statements it concerns:** D-AGT-10, D-AGT-5, D-GAP-3.

## The problem

Anybody who knows the URL of a target can send requests to it. A target has to be able to tell the events of this service from forged ones. For that the service and the target share a secret, and the service signs every event with it.

The service needs the secret for each delivery, up to 4,000 times a second. There can be more than 100,000 secrets, and whoever gets one can forge events for that target.

## The decision

The secrets are not stored. Each one is calculated from a key of the service, the name of the tenant, and the origin of the URL, which is its scheme, host and port. The key is in the configuration of every server. There can be several keys, and every event then has a signature for each. This is how a key is replaced without a gap.

The format follows Standard Webhooks, so targets can use a library.

## What speaks for it

- **A delivery reads nothing.** Calculating a secret takes no call to the store.
- **The table holds no secrets.** A copy or a backup of it is of no use to somebody who wants to forge events.
- **A leak at one target stays there.** Its secret is good for one tenant and one origin.
- **Nothing has to be created or deleted** together with a tenant or a target.

## What speaks against it

- **A single tenant cannot get a new secret.** If one leaks, the target has to move to another host or port. Otherwise the operator has to replace the key for everybody, and each tenant has to give all its targets a new secret.
- **The key is a secret of the whole service.** Whoever gets it can forge events for every tenant. It is on every server.
- **The target holds the same secret as the service.** So whoever can read the configuration of a target can forge events for it.

## Evidence

Tested: a secret differs for each tenant and each origin, a request has a signature for every key, and signatures match the example of the specification (`each_tenant_has_a_secret_for_each_origin`, `every_key_gives_a_signature`, `signatures_follow_the_specification`).

Not checked: no key has been replaced in a running system, and nobody has measured how long tenants take to follow.

## What tenants and targets notice

| What they see | When |
|---|---|
| "I cannot replace a secret that leaked" | A secret ends up in a log, a repository or the hands of somebody who has left |
| They have to change all their targets, without having done anything wrong | The operator replaces the key because of somebody else |

The first is ordinary. Secrets leak from targets, and tenants expect to be able to replace one.

## Other approaches

| Approach | What it would improve | Why it is not chosen |
|---|---|---|
| A number that goes into the calculation and that a tenant can raise | A new secret for one tenant and origin, without stored secrets | **Proposed below.** |
| A random secret for each target, stored | The same, and no key that opens everything | The table holds secrets that have to be encrypted, and every delivery has to read one or every server has to keep all of them in memory. |
| A pair of keys, of which targets get only the public one | A leak at a target does no harm | Support in the libraries differs, and a leaked key of the service still opens everything. It can be added beside the present signature later. |
| A key that never leaves a service such as AWS KMS | The key cannot be copied from a server | A call to that service for each delivery, or calculated secrets in memory again. |

## Proposed changes

1. Keep secrets that are calculated.
2. Let a tenant get a new one. The number of times that a tenant has asked for a new secret for an origin goes into the calculation. Nearly all are zero, so the others fit into a small list that every server reads once a minute, as it does with API keys and rules for hosts. For 24 hours, events have a signature for the old and the new secret. This takes one new call of the API, `POST /signing-secrets?Url=`. The secrets that exist stay as they are.
3. Until then, write down in the README how the operator replaces the key for everybody, step by step, and try it once with two servers.

## When to look at this again

- A tenant reports a secret that leaked. Without the second change, there is no good answer.
- A tenant has to prove to others that it cannot forge events itself. Then the pair of keys is needed.

## Sources

- [Standard Webhooks](https://www.standardwebhooks.com), the specification that the signatures follow
