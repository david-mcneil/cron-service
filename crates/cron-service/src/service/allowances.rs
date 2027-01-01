//! Limits what a tenant has. There is one limit for how many runs its schedules with
//! work left can have in a day. Another is for how many schedules are stored, because
//! a finished one can still be read for some days.
//!
//! Without the first, a tenant could cause any number of deliveries, by mistake or on
//! purpose, and without the second it could fill the table. What a tenant has is
//! counted in the indexes that hold its schedules. No total is stored, because all
//! servers would have to change it for every schedule. They would get in each other's
//! way, and the total would be wrong after a server stopped between writing the
//! schedule and writing the total.
//!
//! Counting for every call would be expensive. A server therefore adds up what it has
//! allowed a tenant itself, and counts once that is a tenth of the limit. Most tenants
//! never get that far and are never counted. In return, a tenant can go over its limit
//! by about a tenth for each server. With calls to several servers at the same moment
//! it can be more, because none of them sees yet what the others allow. Each server
//! can then allow up to the whole limit, and no more.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tokio::time::Instant;

use crate::domain::Name;
use crate::storage::{Counted, ScheduleStorage, StorageError};

/// How long a server waits after a count until the next one for the same tenant, for
/// each schedule that it counted. Otherwise a tenant with many schedules that is close
/// to its limit could cause a long count with every call.
const PAUSE_PER_SCHEDULE: Duration = Duration::from_millis(1);

/// An index has every schedule that was stored longer ago than this, except when the
/// store is in trouble.
const INDEX_DELAY: Duration = Duration::from_secs(2);

pub struct Allowances {
    schedules: Arc<ScheduleStorage>,
    counted: Counted,
    /// How much each tenant can have.
    limit: usize,
    /// Has the tenants that this server has allowed something since it was started.
    /// Only operators can add tenants, so it stays small.
    by_tenant: Mutex<HashMap<Name, Arc<tokio::sync::Mutex<Allowance>>>>,
}

/// What a server knows about a tenant.
struct Allowance {
    /// The result of the last count, with what this server has allowed since.
    total: usize,
    /// The second part of that.
    since_count: usize,
    recent: Recent,
    /// When it may count again.
    next_count: Instant,
}

/// What a server has allowed a tenant lately: all of the last [`INDEX_DELAY`], and
/// nothing from before twice that time.
struct Recent {
    /// When the present period began. Each is as long as the delay.
    since: Instant,
    in_this_period: usize,
    in_the_one_before: usize,
}

impl Recent {
    fn total(&mut self) -> usize {
        let passed = self.since.elapsed();
        if passed >= INDEX_DELAY {
            let is_next = passed < INDEX_DELAY * 2;
            self.in_the_one_before = if is_next { self.in_this_period } else { 0 };
            self.in_this_period = 0;
            self.since = Instant::now();
        }
        self.in_this_period + self.in_the_one_before
    }

    fn add(&mut self, more: usize) {
        self.total();
        self.in_this_period += more;
    }
}

/// Why a tenant cannot have more.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Exceeded {
    /// What it has, as far as the server knows.
    pub total: usize,
    pub more: usize,
    pub limit: usize,
}

impl Allowances {
    pub fn new(schedules: Arc<ScheduleStorage>, counted: Counted, limit: usize) -> Self {
        Self {
            schedules,
            counted,
            limit,
            by_tenant: Mutex::default(),
        }
    }

    /// Allows a tenant to have this much more, or says why not. The service asks
    /// this before it stores a schedule.
    pub async fn take(&self, tenant: &Name, more: usize) -> Result<Option<Exceeded>, StorageError> {
        let allowance = self.of(tenant);
        // Is held while counting, so that many calls at once cause one count.
        let mut allowance = allowance.lock().await;
        let is_little = allowance.since_count.saturating_add(more) <= (self.limit / 10).max(1);
        let fits = |total: usize| total.saturating_add(more) <= self.limit;
        if !(is_little && fits(allowance.total)) && Instant::now() >= allowance.next_count {
            self.count(tenant, &mut allowance).await?;
        }
        if !fits(allowance.total) {
            return Ok(Some(Exceeded {
                total: allowance.total,
                more,
                limit: self.limit,
            }));
        }
        allowance.total += more;
        allowance.since_count += more;
        allowance.recent.add(more);
        Ok(None)
    }

    async fn count(&self, tenant: &Name, allowance: &mut Allowance) -> Result<(), StorageError> {
        let count = self
            .schedules
            .count(tenant, self.counted, self.limit)
            .await?;
        // What was allowed a moment ago may be missing in the index. Without this,
        // many calls at the same time would all be allowed. Older schedules that are
        // missing have finished.
        let most = count.total + allowance.recent.total();
        allowance.total = allowance.total.clamp(count.total, most);
        allowance.since_count = 0;
        let pause = PAUSE_PER_SCHEDULE.saturating_mul(count.schedules as u32);
        allowance.next_count = Instant::now() + pause;
        Ok(())
    }

    fn of(&self, tenant: &Name) -> Arc<tokio::sync::Mutex<Allowance>> {
        let mut by_tenant = self
            .by_tenant
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let allowance = by_tenant.entry(tenant.clone()).or_insert_with(|| {
            Arc::new(tokio::sync::Mutex::new(Allowance {
                total: 0,
                since_count: 0,
                recent: Recent {
                    since: Instant::now(),
                    in_this_period: 0,
                    in_the_one_before: 0,
                },
                next_count: Instant::now(),
            }))
        });
        allowance.clone()
    }
}
