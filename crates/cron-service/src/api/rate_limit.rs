use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};

use tokio::time::Instant;

use crate::domain::Name;

/// A token bucket for each tenant.
///
/// Each server limits on its own, so a tenant's total is this limit times the
/// number of servers. Sharing the count would add a call to every request.
pub struct RateLimits {
    buckets: HashMap<Name, Mutex<TokenBucket>>,
    per_second: f64,
    burst: f64,
}

struct TokenBucket {
    tokens: f64,
    updated: Instant,
}

impl RateLimits {
    /// Tenants are known in advance, so the number of buckets is fixed.
    pub fn new(tenants: impl Iterator<Item = Name>, per_second: f64, burst: u32) -> Self {
        let burst = f64::from(burst);
        let updated = Instant::now();
        let bucket = || {
            Mutex::new(TokenBucket {
                tokens: burst,
                updated,
            })
        };
        Self {
            buckets: tenants.map(|tenant| (tenant, bucket())).collect(),
            per_second,
            burst,
        }
    }

    /// Takes one token from the tenant's bucket, if there is one.
    pub fn try_take(&self, tenant: &Name, now: Instant) -> bool {
        let Some(bucket) = self.buckets.get(tenant) else {
            return false;
        };
        let mut bucket = bucket.lock().unwrap_or_else(PoisonError::into_inner);
        let elapsed = now.saturating_duration_since(bucket.updated);
        bucket.tokens = (bucket.tokens + elapsed.as_secs_f64() * self.per_second).min(self.burst);
        bucket.updated = bucket.updated.max(now);
        if bucket.tokens < 1.0 {
            return false;
        }
        bucket.tokens -= 1.0;
        true
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::test_support::name;

    #[test]
    fn allows_a_burst_and_then_the_steady_rate() {
        let limits = RateLimits::new([name("a"), name("b")].into_iter(), 2.0, 3);
        let start = Instant::now() + Duration::from_secs(1);
        let take = |tenant, after_ms| {
            limits.try_take(&name(tenant), start + Duration::from_millis(after_ms))
        };
        assert_eq!([0; 4].map(|at| take("a", at)), [true, true, true, false]);
        // Another tenant has a bucket of its own.
        assert!(take("b", 0));
        // Two tokens a second means one after half a second.
        assert!(!take("a", 400));
        assert!(take("a", 500));
        assert!(!take("a", 500));
        // However long the wait, no more than one burst collects.
        assert_eq!(
            [60_000; 4].map(|at| take("a", at)),
            [true, true, true, false]
        );
    }

    #[test]
    fn unknown_tenants_get_nothing() {
        let limits = RateLimits::new([].into_iter(), 1.0, 1);
        assert!(!limits.try_take(&name("a"), Instant::now()));
    }
}
