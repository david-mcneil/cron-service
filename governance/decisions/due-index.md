# Decision: the due index is the queue

**Status:** proposed on 2027-01-01 by an agent. No engineer has accepted it yet.

**Statements it concerns:** D-AGT-2, L-CEIL-1, L-FIX-8, L-DEL-6, L-DEL-7, P-REL-3, P-REL-4, P-REL-6, P-REL-11, P-STR-6.

## The problem

A schedule can be up to 366 days in the future. At every moment, the servers have to find those that are due among 500,000, without reading all of them. A schedule that was accepted must never be forgotten, and a schedule that was changed or canceled must not fire as it was before.

Many systems use a queue for this, beside the table that holds the schedules. Then there are two places to keep in agreement, and a crash between the two writes loses an event or sends a wrong one.

## The decision

There is no queue. A schedule is one item in the table, and the attribute `dueAt` says when a server has to look at it next. The index `due` lists the items by shard and by that time. There are 256 shards. Servers share them by means of leases, and ask each one once a second for what is due within the next two seconds.

| Step | What is written | Writes to the table | Writes to the index |
|---|---|---|---|
| Claim an event | `dueAt` moves to the end of the claim | 1 | 2 |
| Store the outcome | `dueAt` moves to the next run, or is removed | 1 | 2, or 1 |

The index needs two writes when `dueAt` changes, because the old entry is deleted and a new one is added. DynamoDB bills a write by the size of the whole item, in steps of 1 KB, so the writes to the table count twice or more for a larger schedule.

## What speaks for it

- **One write stores the schedule and queues it.** There is no moment at which only one of the two has happened.
- **Recovery is the normal path.** After a crash the claim runs out, and the schedule is due again like any other.
- **Changes work at once.** A server reads the item before it claims it, so an old entry in the index does no harm.
- **There is one service to run,** and any store with a sorted index can take its place.

## What speaks against it

- **Every run costs several writes,** so the bill grows with the load. See below.
- **The index limits the whole service.** With the first quota of an AWS account it allows about 10,000 events per second, and about 64,000 with a higher one. More servers do not help.
- **A full index stops more than deliveries.** When an index cannot keep up, DynamoDB refuses writes to the table too. Calls that create schedules then get status 503.
- **Polling costs the same when nothing is due:** 256 queries a second, and the renewal of 256 leases every five seconds.
- **The index is a little behind the table.** Each entry has to be checked with another read.

## Evidence

**Speed, measured** in the [load test](https://david-mcneil.github.io/cron-service/scale.html): 80,000 events that are due at the same moment start within 5.9 seconds on one server. With an index that is limited as on DynamoDB it was 16 seconds with 64 shards, and 6 with 256.

**Writes for a run, counted** on DynamoDB Local. A write costs several times as much as a read, so the writes decide what a run costs:

| Input | Writes | Reads | Writes before inputs had items of their own from 1 KB |
|---|---|---|---|
| Up to 100 bytes | 6 | 1 | 6 |
| 300 bytes | 6 | 2 | 8 |
| 1,000 bytes | 6 | 2 | 8 |
| 2,000 bytes | 6 | 2 | 10 |
| 4,096 bytes | 6 | 3 | 14 |

A typical recurring schedule has about 900 bytes without its input once it has run, and 950 during an attempt. One that runs once has about 700. So an input of 100 to 300 bytes is enough to make every write cost twice as much. A schedule with long names and a long URL passes 1 KB even without an input. Then an input that fits into the same step stays with it.

An event that runs once needs 10 writes with a short input, 4 of them when it is created.

**What the cost depends on, calculated** for recurring schedules. A part of it is the same at any load: about two thirds of that part are for the leases, and the rest is for the polls. At 1 million runs a day it is about half of the total. From about 10 million on, the cost grows nearly in step with the runs. Calls of the API, storage and retries come on top. A retry costs about as much as a run.

**Not checked:** nothing has run on real DynamoDB. DynamoDB Local has no limits on throughput, and its index is never behind. It also bills nothing for a poll that finds nothing. AWS does, and the calculation includes that.

## What tenants and targets notice

| What they see | When |
|---|---|
| Events start late, for all tenants | More is due at one moment than the index allows. At 240,000 events the last one starts after about 24 seconds with the first quota, calculated. |
| A create call gets status 503 | At the same time, because the table refuses writes |

## Other approaches

| Approach | What it would improve | Why it is not chosen |
|---|---|---|
| A claim that leaves `dueAt` as it is | Four writes for a run in place of six, and twice the throughput of the index | **Proposed below.** |
| EventBridge Scheduler for the schedules of our tenants | Nothing to run | It exists only on AWS, and the service has to work on other clouds too (D-ENG-2). It starts with 1,000 events per second, which AWS raises on request. Limits for each tenant, signatures and the check of targets would still be ours. |
| SQS beside the table | A queue that takes any load | A message can wait for at most 15 minutes, so something still has to find what is due in the table. An update or a cancellation leaves old messages in the queue. |
| Our own queue items, sorted by due time, in place of an index | No lag, because a table can be read with its latest data. Four writes for a run, or three if old queue items are left to expire, which costs nothing | An index is such a second, sorted copy, and DynamoDB keeps it in agreement with the schedules. With our own items we would have to. In a transaction a run needs seven writes. Without one, the queue item has to be written first, so that a crash leaves only a queue item that nobody needs. If a server gives that up while another is still about to write the schedule, the event is never sent and nobody notices. A create call would still be refused if its queue item cannot be written. |
| Postgres, where servers lock due rows and skip locked ones | Much cheaper for a small load | A database to run and to fail over. The interface for stores allows it. Nobody has tried it. |

## Ways to lower the cost

Calculated for 10 million runs a day or more, with an input of 1,000 bytes. Each row includes the rows above it, except the last.

| Change | Cost that remains | What it takes |
|---|---|---|
| **Input apart.** An input gets its own item if the schedule costs less to write without it. | About three quarters | **Done.** One more read for each run. |
| **Claim that leaves `dueAt` alone** | A little more than half | A small change. See below. |
| **Provisioned capacity** that follows the load, with 60% of it used on average | Less than a third | A setting and no code, but someone has to tend it. See below. |
| **Claim ahead,** without provisioned capacity | Less than a quarter | A large change. See below. |

**Claim that leaves `dueAt` alone.** The schedule already says until when it is claimed. A server that finds it in the index reads it once and leaves it alone until then. The index then allows 20,000 events per second with the first quota in place of 10,000. Polls also find events that are being delivered, and `cron_oldest_due_seconds` has to leave those out. In a trial, DynamoDB Local counted four writes. All 342 tests of the library passed, with the simulations of faults among them. The trial is not in the repository, and simulations with new seeds have not been run.

**Provisioned capacity.** A write costs much less if all of the capacity is used, so this pays off from a use of about 30%. With 100 million runs a day and the peak of L-LOAD-2, the average is also about 30% of the peak. Capacity that stays at the peak all day would therefore save nothing, and it has to follow the load. AWS raises it only after two minutes of higher use. Most of our load comes in the first seconds of each minute and would depend on the capacity that DynamoDB saves up from the last five minutes, which AWS does not promise. If that is not enough, events start late and create calls get status 503. Only a trial on real DynamoDB can show this. Capacity that is reserved for a year costs less again.

**Claim ahead.** 100 million runs a day of 500,000 schedules mean that each runs every 7 minutes on average. So most of the cost comes from schedules that run often. A server could keep such a schedule in memory, and claim its next run in the same write that stores the outcome of the last one. `dueAt` stays as it is, so a run needs one write. The server still reads the schedule before each run, so that updates and cancellations work at once. Three things make this hard:

- The claim has to end when its server is gone. If it ended at a fixed time, a crash would make the next run of all these schedules late.
- A poll would find all of these schedules every time, which costs more than it saves. It has to skip those that the server knows.
- An event without retries would fail after a crash although it was never sent, because a claim counts as an attempt (B-DEL-4). Those need a claim of their own.

**Leases that depend on the server's entry.** A shard would belong to a server for as long as the server renews its entry in the list of running servers. With three servers that is 3 writes every five seconds in place of 259. It saves the same small amount at any load, so it matters only for small deployments, or with many cells as in [one shared fleet](shared-fleet.md).

**Not worth it:**

- Reads that may be a little old cost half, which saves less than 5%.
- Writing several items in one call is billed like writing each of them.
- The table class for rare access has cheaper storage and more expensive writes, and we hardly store anything.

## Proposed changes

1. Keep the index as the queue.
2. Give an input its own item if the schedule costs less to write without it. **Done on 2027-01-01.** The limit was 4 KB before.
3. Leave `dueAt` as it is in a claim. The attributes stay the same, and a server of the previous release would read a claimed schedule every ten seconds and leave it alone, so this does not have to happen before the first tenant.
4. Run the load test on real DynamoDB, in both billing modes. It is the only way to learn whether the ceilings, the lag and the use of provisioned capacity are as calculated.
5. Decide on claiming ahead at about 10 million runs a day. Below that it saves too little for such a large change.

## When to look at this again

- The peak load reaches half of what the index allows.
- There are 10 million runs a day, or DynamoDB costs more than running the servers does.
- The service has to run on a second cloud.

## Sources

- [Write throttling of global secondary indexes](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/gsi-throttling.html), DynamoDB Developer Guide
- [Read and write units](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/read-write-operations.html), DynamoDB Developer Guide: how items, transactions and empty reads are billed
- [Prices of on-demand](https://aws.amazon.com/dynamodb/pricing/on-demand/) and of [provisioned capacity](https://aws.amazon.com/dynamodb/pricing/provisioned/)
- [Auto scaling](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/AutoScaling.html) and [burst capacity](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/burst-adaptive-capacity.html), DynamoDB Developer Guide
- [Time to live](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/TTL.html), DynamoDB Developer Guide: expired items are deleted without write units
- [Message quotas](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/quotas-messages.html), SQS Developer Guide: a delay of at most 15 minutes
- [Quotas of EventBridge Scheduler](https://docs.aws.amazon.com/scheduler/latest/UserGuide/scheduler-quotas.html)
