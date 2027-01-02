//! What a caller can ask for when it lists schedules, and one page of the
//! result.
//!
//! A tenant can have more schedules than fit in one answer. These types say
//! which part of the list is meant. How the API writes that down, and how the
//! storage finds it, is left to those modules.

use super::{Name, Schedule, Timestamp};

/// Which schedules of a tenant to list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Listed {
    /// All that are kept, oldest first.
    All,
    /// Those that failed at `since` or later, latest failure first. A recurring one
    /// that goes on is there as well, see [`Failure`](super::Failure).
    Failed { since: Option<Timestamp> },
}

/// Some of the schedules in a list.
#[derive(Debug)]
pub struct SchedulePage {
    /// Their inputs are left out, and are empty here.
    pub schedules: Vec<Schedule>,
    /// Where the next page starts, if there may be more. A page can be short,
    /// or even empty, and still have this.
    pub next: Option<ListPosition>,
}

/// A place in a list of a tenant's schedules. It does not say which tenant, so a
/// position that a caller made up only leads to its own schedules.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListPosition {
    /// When the schedule there was created, or when it failed in a list of
    /// those.
    pub time: Timestamp,
    pub name: Name,
}
