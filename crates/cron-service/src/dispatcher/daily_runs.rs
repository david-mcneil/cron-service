//! Finds the tenants that have more runs in a day than was agreed with them.
//!
//! The service refuses schedules that would have too many. Still, a tenant can go
//! on creating events that run once, because new ones can follow as soon as others
//! have finished. All of them are delivered. The limits on what one tenant can have
//! in progress keep the events of the others on time, but the work still costs
//! money, so an operator has to learn who causes it. Each server counts
//! what it starts itself, in memory. It therefore misses a tenant that goes over
//! the number only on all servers together, and never names one that has not.

use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};

use crate::domain::{Name, Timestamp};

/// How many runs of one tenant in a day were agreed on.
const AGREED_RUNS_PER_DAY: u32 = 10_000;

const DAY_IN_SECONDS: i64 = 24 * 60 * 60;

/// How many runs of each tenant this server has started today, in UTC.
#[derive(Default)]
pub struct DailyRuns(Mutex<Day>);

#[derive(Default)]
struct Day {
    number: i64,
    by_tenant: HashMap<Name, u32>,
}

impl DailyRuns {
    /// Counts a run that starts at `now`. The server calls this once for each
    /// run, whatever becomes of it. The first one beyond the agreed number is
    /// logged, so a tenant is named once a day.
    pub fn count(&self, tenant: &Name, now: Timestamp) {
        if self.add(tenant, now) == AGREED_RUNS_PER_DAY + 1 {
            tracing::warn!(
                %tenant,
                agreed = AGREED_RUNS_PER_DAY,
                "a tenant has more runs today than was agreed"
            );
        }
    }

    /// Returns how many runs the tenant has had today, with this one.
    fn add(&self, tenant: &Name, now: Timestamp) -> u32 {
        let mut day = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let number = now.as_seconds().div_euclid(DAY_IN_SECONDS);
        // The clock may be set back a little at midnight. That is no new day.
        if number > day.number {
            *day = Day {
                number,
                by_tenant: HashMap::new(),
            };
        }
        if let Some(count) = day.by_tenant.get_mut(tenant) {
            *count = count.saturating_add(1);
            return *count;
        }
        day.by_tenant.insert(tenant.clone(), 1);
        1
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{name, seconds};

    #[test]
    fn runs_are_counted_for_each_tenant_and_day() {
        let runs = DailyRuns::default();
        let (acme, other) = (name("acme"), name("other"));
        let midnight = 20_000 * DAY_IN_SECONDS;
        let counts = [
            (&acme, midnight - 2),
            (&acme, midnight - 1),
            (&other, midnight - 1),
            (&acme, midnight),
            // The clock was set back.
            (&acme, midnight - 1),
            (&other, midnight + 1),
        ]
        .map(|(tenant, time)| runs.add(tenant, seconds(time)));
        assert_eq!(counts, [1, 2, 1, 1, 2, 1]);
    }
}
