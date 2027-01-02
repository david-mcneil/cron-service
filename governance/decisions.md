# Decisions

What was chosen and what was left out. An agent does not reopen these on its own. It can propose to, with a reason that is new.

## Records

The tables below have one line for each decision. One that is hard to change, or that tenants notice, can have a record as well. It says what the problem is, what speaks for and against the decision, what was measured, which other approaches there are, and when to look at it again. A record explains, and does not promise anything: what has to hold is in [behavior.md](behavior.md) and [limits.md](limits.md).

| Record | Status | Decisions |
|---|---|---|
| [Delivery slots](decisions/delivery-slots.md) | Proposed | D-ENG-8, D-ENG-9, D-ENG-17, D-AGT-4 |
| [The due index is the queue](decisions/due-index.md) | Proposed | D-AGT-2 |
| [Missed runs, retries and giving up](decisions/giving-up.md) | Proposed | D-AGT-3 |
| [Messages about failures](decisions/failure-messages.md) | Accepted | D-ENG-14, D-GAP-10 |
| [Pausing endpoints that keep failing](decisions/pausing-endpoints.md) | Accepted | D-ENG-15 |
| [At least once](decisions/at-least-once.md) | Proposed | D-AGT-1 |
| [One fleet and one table](decisions/shared-fleet.md) | Proposed | D-GAP-5, D-GAP-6 |
| [Signing secrets](decisions/signing-secrets.md) | Proposed | D-AGT-10, D-GAP-3 |

## Decided by an engineer

| ID | Decision | Consequence |
|---|---|---|
| D-ENG-1 | The API follows a part of EventBridge Scheduler. | Names and formats come from there when there is a choice. |
| D-ENG-2 | Storage goes through an interface that several clouds could provide, with DynamoDB as an optional part of the build. | P-STR-6. No feature that only one store has. |
| D-ENG-3 | Starting a server for development takes one command and no other service. | `cron-service dev`, and a store in memory. |
| D-ENG-4 | Tenants and API keys are in the table. | Adding one needs no restart. |
| D-ENG-5 | Recurring schedules are supported, with time zones. | The rules of all zones are part of the program, and need updates. |
| D-ENG-6 | Schedules are for whole minutes. | Many events are for the same minute, see D-ENG-18. |
| D-ENG-7 | The limit of 10,000 runs per tenant and day is enforced when a schedule is created or updated. | L-API-7. An event that was accepted is never dropped because of it. |
| D-ENG-8 | Deliveries to one host are limited over all tenants together, on each server. | L-DEL-5. A host that is down cannot use all slots. |
| D-ENG-9 | Waiting events are not written to. | P-REL-11, and a backlog in memory. |
| D-ENG-10 | The public interface of the Rust library may change at any time. | Only the HTTP API and the stored form have to stay compatible. |
| D-ENG-11 | The license is MIT. | |
| D-ENG-12 | The number of schedules with work left is limited for each tenant. | L-API-7 does this too, because every schedule counts for at least one run. A tenant cannot fill the table with schedules for later. |
| D-ENG-13 | One process takes calls of the API and sends events, unless it is told to do only one of the two. | B-OPS-10. All that the two have to tell each other goes through the table. |
| D-ENG-14 | A tenant can give one URL, and the service sends messages about failures there. It makes them from the list of failures and does not store them. | B-DEL-10 and B-DEL-11. A tenant need not ask all the time, and thousands of failures make few messages. |
| D-ENG-15 | A server pauses an endpoint when several events in a row have failed there. A pause is for one tenant and one path, and every server decides by itself. | B-DEL-12. A target that is down gets few requests, and its events outlast a longer outage. Another path at the same host may belong to a program that works. |
| D-ENG-16 | A server does not stop or give up its shards because targets fail. Somebody outside compares the servers and replaces one. | P-REL-4. A server cannot tell on which side the trouble is. Several that share a cause, such as a name server, would all step back at once and leave their work to a few. Until a server is replaced, another one makes the next attempt of its events. |
| D-ENG-17 | Slow targets get no limit of their own, beside those for a server, a tenant, a target and a host. | With 10,000 slots and a timeout of 5 seconds, 20% of hanging targets cost the others little. Such a limit would depend on what a server has seen before, and would do nothing in the first minute. |
| D-ENG-18 | The service picks the second at which an event fires. An event that fires later in its minute is not late. | B-TIME-5 and P-REL-8. 240,000 events for one minute are about 8,000 per second, and not all at second 0. The moment is picked once for a schedule and not for each run, so the time between runs stays even, and an overload repeats in a pattern that people can recognize. |
| D-AGT-8 | Rules for hosts are in the table and take effect within about a minute. They are not in the configuration, and not read for each attempt. | Blocking a host needs no restart, and no attempt waits for the table. |
| D-AGT-12 | Hosts that the operator allows need no registration. | Services that show nobody what they receive can be used. Every tenant can use every URL there. |

## Chosen by an agent, to be confirmed

These were made while building, and explained in the documents. An engineer should confirm or change each of them once. Those that were confirmed are in the table above, with the ID they had here.

| ID | Choice | Instead of | Consequence |
|---|---|---|---|
| D-AGT-1 | Events can be delivered twice | Losing some after a crash | Targets have to recognize repeats |
| D-AGT-2 | The due index is the queue | SQS or another queue | One write stores and queues. The index limits throughput, L-CEIL-1. |
| D-AGT-3 | After an outage, only the latest missed run is made up for | Making up for all of them | An outage adds little load, and runs are missing |
| D-AGT-4 | Limits hold for each server | Limits for the whole fleet | No coordination, and totals that depend on the number of servers |
| D-AGT-5 | Every server keeps all API keys in memory | Reading a key for each request | A removed key works for up to about a minute |
| D-AGT-6 | Only HTTPS and public addresses | Leaving this to the network | Internal targets are not possible |
| D-AGT-7 | A schedule with an unknown field is refused | Ignoring the field | P-OPS-1 |
| D-AGT-9 | Every host can be used unless a rule blocks it | Only allowed hosts, which `only_allowed_hosts` turns on | Tenants need no operator to add a target |
| D-AGT-10 | Signatures use a secret for each tenant and origin, calculated from one key | Stored secrets, or a public key | No reads during a delivery. The key in the configuration is a secret of the whole service. |
| D-AGT-11 | A tenant returns a code that was sent to its target | The target answers the code itself | Every target works without a change. Somebody has to look at what it received. |
| D-AGT-13 | Servers add up the runs of a tenant only now and then | A number for each tenant in the table, changed with every schedule that is created, updated or finishes | Most tenants cost nothing extra. The limit is not exact. |
| D-AGT-14 | A server that cannot find out how its table is protected starts, and logs a warning | Refusing to start | Servers can be added while that part of DynamoDB is down. A missing permission shows only in the log. |

## Accepted gaps

| ID | Gap | Risk |
|---|---|---|
| D-GAP-1 | A target is confirmed once, and removing it does not stop schedules. | Events keep going to a URL that somebody else runs by now. |
| D-GAP-3 | A single tenant cannot get a new signing secret. | A leaked secret is good until the key of the service is replaced for everybody. |
| D-GAP-5 | All tenants share all servers, shards and one table. | A fault can reach everybody. There are no cells and no shuffle sharding. |
| D-GAP-6 | The service runs in one region. | It stops if the region is lost. |
| D-GAP-9 | Anybody who can reach a server can hold its connections without an API key, for as long as L-FIX-30 says. | Callers of that server wait once L-API-5 is reached. Events are not affected. Whatever is in front of the service has to prevent it. |
| D-GAP-10 | While all servers are down, nobody is told that events are not sent. | Tenants learn of it when a server runs again. Whoever has to know at once needs a monitor outside of the service. |

"Accepted" means that the gap is known and documented. No engineer has formally accepted these yet. A number that is missing belonged to a gap that was closed: there was no list of blocked hosts, and now there is one, B-SEC-5. Nobody was told when an event failed, and now a tenant can be, B-DEL-10. The numbers of schedules with work left and of finished ones had no limit, and now they have L-API-7 and L-API-8.
