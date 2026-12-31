//! Limits how many schedules a tenant has. There is one limit for the unfinished
//! ones, for which the service still has an event to deliver, now or later. A
//! higher one is for all that are stored, because a finished schedule can still be
//! read for some days.
//!
//! Without this, a tenant could fill the table, by mistake or on purpose. The
//! schedules are counted in the indexes that hold them. No total is stored, because
//! all servers would have to change it for every schedule. They would get in each
//! other's way, and the total would be wrong after a server stopped between writing
//! the schedule and writing the total.
//!
//! Counting for every create call would be expensive. A server therefore lets a
//! tenant create a tenth of the limit before it counts. Most tenants never get
//! that far and are never counted. In return, a tenant can go over its limit by
//! about a tenth for each server.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tokio::time::Instant;

use crate::domain::Name;
use crate::storage::{Counted, ScheduleStorage, StorageError};

/// How long a tenant that has reached its limit is refused before the server
/// counts again. Otherwise every refused call would cost a count.
const RECOUNT_INTERVAL: Duration = Duration::from_secs(10);

pub struct Allowances {
    schedules: Arc<ScheduleStorage>,
    counted: Counted,
    /// How many of these schedules each tenant can have.
    limit: usize,
    /// Has the tenants that have created a schedule on this server since it was
    /// started. Only operators can add tenants, so it stays small.
    by_tenant: Mutex<HashMap<Name, Arc<tokio::sync::Mutex<Allowance>>>>,
}

struct Allowance {
    /// How many schedules the tenant can create before they are counted.
    left: usize,
    /// When to count again, if the tenant was at its limit.
    next_count: Instant,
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

    /// Whether a tenant may create another schedule. The service asks this
    /// before it stores one.
    pub async fn take(&self, tenant: &Name) -> Result<bool, StorageError> {
        let allowance = self.of(tenant);
        // Is held while counting, so that many calls at once cause one count.
        let mut allowance = allowance.lock().await;
        if allowance.left == 0 {
            if Instant::now() < allowance.next_count {
                return Ok(false);
            }
            let count = self
                .schedules
                .count(tenant, self.counted, self.limit)
                .await?;
            if count >= self.limit {
                allowance.next_count = Instant::now() + RECOUNT_INTERVAL;
                return Ok(false);
            }
            allowance.left = self.uncounted();
        }
        allowance.left -= 1;
        Ok(true)
    }

    fn of(&self, tenant: &Name) -> Arc<tokio::sync::Mutex<Allowance>> {
        let mut by_tenant = self
            .by_tenant
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let allowance = by_tenant.entry(tenant.clone()).or_insert_with(|| {
            Arc::new(tokio::sync::Mutex::new(Allowance {
                left: self.uncounted(),
                next_count: Instant::now(),
            }))
        });
        allowance.clone()
    }

    /// How many schedules a tenant can create between two counts.
    fn uncounted(&self) -> usize {
        (self.limit / 10).max(1)
    }
}
