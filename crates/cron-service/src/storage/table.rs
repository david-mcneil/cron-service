//! The table that holds everything the service keeps: what kinds of item are in it,
//! and what each attribute is for. This file is the place to look that up, and the
//! place to change it.
//!
//! There is one table, in a key-value store, which finds an item by its partition key
//! and its sort key. The partition key begins with the kind of the item:
//!
//! | Item | Partition key | Sort key | Attributes |
//! |---|---|---|---|
//! | Schedule | `schedule~<tenant>~<name>` | `schedule` | `tenant`, `createdAt`, `state`, `targetHost`, `pathHash`, `dueShard`, `dueAt`, `unfinishedSince`, `runsPerDay`, `failedOrder`, `expiresAt`, `schedule`, `progress`, `inputKey` |
//! | Input | `input~<tenant>~<name>` | `input<schedule id>`, and after an update `input<schedule id>t<time>` | `input`, `expiresAt` |
//! | Shard lease | `servers` | `shard<shard>` | `leaseOwner`, `leaseUntil` |
//! | Running server | `servers` | `server<server id>` | `runningSince`, `leaseUntil` |
//! | API key | `api-keys~<first digit>` | the hash of the key | `keyTenant`, `createdAt` |
//! | Registered target | `targets~<tenant>` | the hash of the URL | `targetUrl`, `createdAt`, `codeHash`, `expiresAt` |
//! | Rule for a host | `hosts` | the hash of the host | `host`, `hostAccess`, `createdAt` |
//! | Message setting | `failure-messages~<tenant>` | `setting` | `targetUrl`, `targetHost`, `pathHash`, `createdAt`, `dueShard`, `dueAt`, `progress` |
//!
//! What an item of each kind is for:
//!
//! - **Schedule.** What a tenant asked for, and how far its delivery has got. Every
//!   step of a delivery writes to it. The store deletes it some days after it has
//!   finished, and nothing else does.
//! - **Input.** The input of one schedule, if the schedule would take more to write
//!   with it. Stores charge for the size of the whole item with each write, and a
//!   schedule is written often.
//! - **Shard lease.** Says which server polls one shard of the `due` index. It ends by
//!   itself, so that another server can take over after a crash.
//! - **Running server.** Lets the servers know of each other, so that they can divide
//!   the shards evenly.
//! - **API key.** Says which tenant a key belongs to. The key itself is not stored.
//! - **Registered target.** A URL that a tenant can send events to, or that waits for
//!   the tenant to return the code that was sent there.
//! - **Rule for a host.** What an operator has decided for all tenants: whether events
//!   can go to a host.
//! - **Message setting.** The URL where a tenant wants to be told when events fail or
//!   runs are missed, up to when it has been told, and when a server has to look again.
//!
//! An index holds the items that have both of the attributes that it is built on, so
//! an item leaves it when one of them is removed:
//!
//! - **`due`** finds the schedules and the message settings that a server has to look at,
//!   in the order of their times. Only those with work left have a `dueAt`.
//! - **`failed`** lists the schedules of a tenant that have failed, and the recurring
//!   ones with a run that failed or was missed.
//! - **`created`** lists all schedules of a tenant, and they are counted in it.
//!   Deliveries do not change what it holds, so they cost no writes to it.
//! - **`unfinished`** holds the schedules of a tenant that have work left, with the runs
//!   that each can have in a day, so that these can be added up. A schedule enters it when
//!   it is created and leaves it when it finishes. In between, only an update that changes
//!   how often it runs costs a write to it.
//!
//! Times are in milliseconds since 1970, unless an attribute says otherwise. The table
//! reference in `architecture.html` adds the types and an example with values.

#![warn(clippy::missing_docs_in_private_items)]

use std::collections::BTreeMap;

use kv::{IndexSchema, TableSchema, ValueType};

/// See the top of this file, as for the other three.
pub const DUE_INDEX: &str = "due";
/// Failed schedules by tenant.
pub const FAILED_INDEX: &str = "failed";
/// All schedules by tenant.
pub const CREATED_INDEX: &str = "created";
/// Schedules with work left by tenant.
pub const UNFINISHED_INDEX: &str = "unfinished";

/// The names of all attributes. One that several kinds of item have means the same in
/// each of them.
pub mod attribute {
    /// What a schedule cannot be delivered or listed without.
    pub const OF_EVERY_SCHEDULE: [&str; 8] = [
        TENANT,
        CREATED_AT,
        STATE,
        TARGET_HOST,
        PATH_HASH,
        DUE_SHARD,
        SCHEDULE,
        PROGRESS,
    ];

    /// Whose schedule it is. The `failed`, `created` and `unfinished` indexes are
    /// divided by it.
    pub const TENANT: &str = "tenant";
    /// Whose API key it is. This has a name of its own because an index lists
    /// what has a `tenant`.
    pub const KEY_TENANT: &str = "keyTenant";
    /// The state of a schedule, for people who look at the table. Nothing reads it.
    pub const STATE: &str = "state";
    /// When the schedule was created, the key added, the target registered, the rule
    /// set or the first URL for messages given. An update of a schedule leaves it as it
    /// is.
    pub const CREATED_AT: &str = "createdAt";
    /// The host that the event or the failure message goes to. The due index carries it, so that a server
    /// can apply the limit for each target before it reads the schedule.
    pub const TARGET_HOST: &str = "targetHost";
    /// A short hash of the path of that URL, without its query. The due index carries it
    /// too, so that a server can leave out the events for an endpoint that it has paused.
    pub const PATH_HASH: &str = "pathHash";
    /// The shard of the due index that the schedule or the message setting is in.
    pub const DUE_SHARD: &str = "dueShard";
    /// When a server has to look at the item next. For a schedule, it stays the same during an
    /// attempt, and `progress` says until when that can go on. Only while there is work
    /// left.
    pub const DUE_AT: &str = "dueAt";
    /// When the schedule was created, for as long as it has work left.
    pub const UNFINISHED_SINCE: &str = "unfinishedSince";
    /// At most how many runs the schedule has in a day, which is 1 if it runs only once.
    pub const RUNS_PER_DAY: &str = "runsPerDay";
    /// When the schedule failed, as a negative number. An index lists its lowest
    /// values first, so this puts the latest failure first. A recurring schedule has it
    /// from its first failure on, and it changes when the tenant should hear of another.
    pub const FAILED_ORDER: &str = "failedOrder";
    /// When the store may delete the item, in seconds. A schedule has it once it has
    /// finished, a target until it is confirmed, and an input always.
    pub const EXPIRES_AT: &str = "expiresAt";
    /// What was accepted, as JSON. Only an update that the caller asked for changes
    /// it.
    pub const SCHEDULE: &str = "schedule";
    /// How far the delivery has got, as JSON: the state, the attempts, the last error,
    /// and for a recurring schedule the current run, the last one and the latest
    /// failure. For a message setting, up to when the tenant has been told of failures,
    /// and how that went.
    pub const PROGRESS: &str = "progress";
    /// The sort key of the input, if it has an item of its own. Otherwise it is in
    /// `schedule`.
    pub const INPUT_KEY: &str = "inputKey";
    /// The text of an input that has an item of its own.
    pub const INPUT: &str = "input";

    /// The URL of a registered target, or the one that failure messages go to.
    pub const TARGET_URL: &str = "targetUrl";
    /// The hash of the code that was sent to a target. A confirmed target has none.
    pub const CODE_HASH: &str = "codeHash";

    /// The host that a rule is for. The key has only its hash.
    pub const HOST: &str = "host";
    /// Whether events can go to the host and all names below it: `allowed` or
    /// `blocked`.
    pub const HOST_ACCESS: &str = "hostAccess";

    /// The server that polls the shard.
    pub const LEASE_OWNER: &str = "leaseOwner";
    /// When a shard lease ends, or when a running server counts as crashed, unless the
    /// server renews it before.
    pub const LEASE_UNTIL: &str = "leaseUntil";
    /// When the server started. Others leave shards to it only after a while, because it
    /// may be one that crashes soon after each start.
    pub const RUNNING_SINCE: &str = "runningSince";
}

/// The table that this service needs.
pub fn table_schema(table_name: &str) -> TableSchema {
    use ValueType::{Integer, String};
    let attributes = [
        (attribute::TENANT, String),
        (attribute::KEY_TENANT, String),
        (attribute::STATE, String),
        (attribute::CREATED_AT, Integer),
        (attribute::TARGET_HOST, String),
        (attribute::PATH_HASH, String),
        (attribute::DUE_SHARD, Integer),
        (attribute::DUE_AT, Integer),
        (attribute::UNFINISHED_SINCE, Integer),
        (attribute::RUNS_PER_DAY, Integer),
        (attribute::FAILED_ORDER, Integer),
        (attribute::EXPIRES_AT, Integer),
        (attribute::SCHEDULE, String),
        (attribute::PROGRESS, String),
        (attribute::INPUT_KEY, String),
        (attribute::INPUT, String),
        (attribute::TARGET_URL, String),
        (attribute::CODE_HASH, String),
        (attribute::HOST, String),
        (attribute::HOST_ACCESS, String),
        (attribute::LEASE_OWNER, String),
        (attribute::LEASE_UNTIL, Integer),
        (attribute::RUNNING_SINCE, Integer),
    ];
    TableSchema {
        name: table_name.to_owned(),
        attributes: BTreeMap::from(attributes.map(|(name, kind)| (name.to_owned(), kind))),
        indexes: vec![
            IndexSchema {
                name: DUE_INDEX.to_owned(),
                partition_attribute: attribute::DUE_SHARD.to_owned(),
                sort_attribute: attribute::DUE_AT.to_owned(),
                included_attributes: vec![
                    attribute::TARGET_HOST.to_owned(),
                    attribute::PATH_HASH.to_owned(),
                ],
            },
            IndexSchema {
                name: FAILED_INDEX.to_owned(),
                partition_attribute: attribute::TENANT.to_owned(),
                sort_attribute: attribute::FAILED_ORDER.to_owned(),
                included_attributes: Vec::new(),
            },
            IndexSchema {
                name: CREATED_INDEX.to_owned(),
                partition_attribute: attribute::TENANT.to_owned(),
                sort_attribute: attribute::CREATED_AT.to_owned(),
                included_attributes: Vec::new(),
            },
            IndexSchema {
                name: UNFINISHED_INDEX.to_owned(),
                partition_attribute: attribute::TENANT.to_owned(),
                sort_attribute: attribute::UNFINISHED_SINCE.to_owned(),
                included_attributes: vec![attribute::RUNS_PER_DAY.to_owned()],
            },
        ],
        expiry_attribute: Some(attribute::EXPIRES_AT.to_owned()),
    }
}
