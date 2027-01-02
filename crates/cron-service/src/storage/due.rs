//! What a poll of the due index returns.
//!
//! An index can be behind the table, so an entry only says that an item is
//! probably due. It does include what a server has to know before it reads the item:
//! the tenant and the host of the target, which have limits, and the path, because one
//! endpoint of a host can be paused while the others are not.

use kv::{Cursor, Key};

use super::keys::{Kind, kind_of};
use crate::domain::{Name, Timestamp};

/// An item that the due index listed. It may have changed since.
/// These sort like the index does: longest due first.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DueItem {
    pub due_at: Timestamp,
    pub key: Key,
    pub target: DueTarget,
    /// Stands for the path of the URL. It tells the endpoints of a target apart.
    pub path_hash: String,
    /// The shard of the due index that lists it.
    pub shard: u32,
}

impl DueItem {
    /// Whether this is not about a schedule but about the tenant's failures, which a
    /// server has to look for.
    pub fn is_for_messages(&self) -> bool {
        kind_of(&self.key) == Some(Kind::MessageSetting)
    }
}

impl DueItem {
    /// The tenant and the name of the schedule, unless this is for messages.
    pub fn schedule(&self) -> Option<(Name, Name)> {
        super::keys::schedule_of(&self.key)
    }
}

/// Where the event of a schedule goes. The same host is another target for
/// another tenant, so that tenants cannot affect each other through it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DueTarget {
    pub tenant: Name,
    /// Empty if the index does not say, as for a schedule that a release from
    /// before this attribute has stored. Those of one tenant count as having
    /// the same target.
    pub host: String,
}

/// Some of the due items in one shard, longest due first.
#[derive(Debug)]
pub struct DuePage {
    pub items: Vec<DueItem>,
    /// Where the next page starts, if more may be due.
    pub next: Option<Cursor>,
}
