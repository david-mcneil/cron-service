# Decision: all tenants share one fleet and one table

**Status:** proposed on 2027-01-01 by an agent. No engineer has accepted it yet.

**Statements it concerns:** D-GAP-5, D-GAP-6, L-LOAD-1, L-LOAD-2, L-CEIL-1.

## The problem

100,000 tenants can share one copy of the service, or be divided among several. With one copy, a fault can reach all of them. With several, each fault reaches only a part, and there is more to run.

A copy of the whole service with servers and a table of its own, for a group of tenants, is called a cell.

## The decision

There is one cell. All tenants share all servers, all shards and one table, in one region. Limits for each tenant and each host keep them apart inside it.

## What speaks for it

- **It is the least to run:** one fleet, one table, one deployment, one address.
- **Tenants share the room for peaks.** One that is busy uses what others leave.
- **Nothing has to know where a tenant is.** There is no router, and no tenant is ever moved.

## What speaks against it

The limits keep one tenant from hurting another. They do not help against a fault of the service itself:

| Fault | Who is affected | What limits it today |
|---|---|---|
| A bad version is deployed | Everybody | Servers are replaced one at a time. Nothing stops a deployment by itself. |
| The table or the index is throttled | Everybody | Nothing |
| A mistake in the configuration, such as a blocked address range | Everybody | The checks when a server starts |
| A schedule that crashes the server that handles it | Everybody on that server, for as long as it has attempts | Attempts are counted before they start, so it runs out of them |
| Many targets hang at the same time | Everybody | [Delivery slots](delivery-slots.md) |
| The signing key gets out | Everybody | [Signing secrets](signing-secrets.md) |
| The region is lost | Everybody | Nothing |

## Evidence

**One cell is large enough.** The load that the service is built for is 4,000 events per second. One server has started 13,600 per second in the [load test](https://david-mcneil.github.io/cron-service/scale.html), and the index allows 20,000 with the first quota, which is calculated. The reason for cells is the reach of a fault, and not the load.

**What cells would cost,** calculated. Each needs at least three servers, and a table that costs something even while nothing is due. Both grow in step with the number of cells.

| Cells | Tenants that a fault in one reaches | Servers, at least |
|---|---|---|
| 1 | 100,000 | 3 |
| 4 | 25,000 | 12 |
| 10 | 10,000 | 30 |

**The code is ready for it.** Several copies can run today, each with a table of its own. What is missing is a way to send each caller to the right one, and a tool that moves a tenant.

**Not checked:** nobody has run two cells side by side, and no fault has been tried on a deployed system (T-GAP-3).

## What tenants and targets notice

Nothing, until there is a fault. Then all of them notice it at the same moment.

## Other approaches

| Approach | What it would improve | Why it is not chosen |
|---|---|---|
| Several cells from the start | A fault reaches a part of the tenants, and a new version can be tried on one cell first | More to run, before there are tenants who would notice |
| The schedules of a tenant only in some of the shards | A schedule that crashes servers reaches only those that hold these shards | Bad versions and the table still reach everybody, and a busy tenant would have less throughput. |
| A second region | The service survives the loss of a region | Two regions have to agree on who sends an event. That is a design of its own. |
| Large tenants in a cell of their own | A large tenant is isolated | Possible at any time with a second copy |

## Proposed changes

1. Stay with one cell for now.
2. **Give callers an address that can name a cell, before the first tenant arrives.** With one address for everybody, dividing tenants later means that each of them has to change its programs. With an address for each tenant, such as `acme.cron.example.com`, or one for each cell, it is a change in DNS. This costs nothing now and is hard to do later.
3. Replace servers in two steps: one server first, then a pause in which the alerts are watched, then the others. Write it down in the README.

## When to look at this again

- One fault has reached all tenants.
- There are more tenants than the team is willing to affect at once. Somebody has to choose that number.
- The peak load reaches half of L-CEIL-1.

## Sources

- [Reducing the scope of impact with cell-based architecture](https://docs.aws.amazon.com/wellarchitected/latest/reducing-scope-of-impact-with-cell-based-architecture/what-is-a-cell-based-architecture.html), AWS: what cells are
- [Cell sizing](https://docs.aws.amazon.com/wellarchitected/latest/reducing-scope-of-impact-with-cell-based-architecture/cell-sizing.html), AWS: small cells limit a fault, and large ones are less to run
