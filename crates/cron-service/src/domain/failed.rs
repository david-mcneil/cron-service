use super::{Name, Schedule, Timestamp};

/// Some of the failed schedules of a tenant, latest failure first.
#[derive(Debug)]
pub struct FailedPage {
    /// Their inputs are left out, and are empty here.
    pub schedules: Vec<Schedule>,
    /// Where the next page starts, if there may be more. A page can be short,
    /// or even empty, and still have this.
    pub next: Option<FailedPosition>,
}

/// A place in the list of a tenant's failed schedules. It does not say which
/// tenant, so a position that a caller made up only leads to its own schedules.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailedPosition {
    pub failed_at: Timestamp,
    pub name: Name,
}
