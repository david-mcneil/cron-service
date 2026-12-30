use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};

use tokio::time::Instant;

use crate::domain::Name;

/// A token bucket for each tenant.
///
/// Each server limits on its own, so a tenant's total is this limit times the
/// number of servers. Sharing the count would add a call to every request.
pub struct RateLimits {
    /// Has only tenants with a valid key, which bounds its size.
    buckets: Mutex<HashMap<Name, TokenBucket>>,
    per_second: f64,
    burst: f64,
}

struct TokenBucket {
    tokens: f64,
    updated: Instant,
}

impl RateLimits {
    pub fn new(per_second: f64, burst: u32) -> Self {
        Self {
            buckets: Mutex::default(),
            per_second,
            burst: f64::from(burst),
        }
    }

    /// Takes one token from the tenant's bucket, if there is one. The bucket of
    /// a tenant that has made no request yet is full.
    pub fn try_take(&self, tenant: &Name, now: Instant) -> bool {
        let mut buckets = self.buckets.lock().unwrap_or_else(PoisonError::into_inner);
        let bucket = buckets.entry(tenant.clone()).or_insert(TokenBucket {
            tokens: self.burst,
            updated: now,
        });
        let elapsed = now.saturating_duration_since(bucket.updated);
        bucket.tokens = (bucket.tokens + elapsed.as_secs_f64() * self.per_second).min(self.burst);
        bucket.updated = bucket.updated.max(now);
        if bucket.tokens < 1.0 {
            return false;
        }
        bucket.tokens -= 1.0;
        true
    }

    /// Takes more tokens for a request that was let in and turns out to be a
    /// large one. If there are not enough, later requests have to wait until
    /// they have been made up for. Refusing this one instead would refuse it
    /// for good if it costs more than a full bucket.
    pub fn charge(&self, tenant: &Name, tokens: usize) {
        let mut buckets = self.buckets.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(bucket) = buckets.get_mut(tenant) {
            bucket.tokens -= tokens as f64;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::test_support::name;

    #[test]
    fn allows_a_burst_and_then_the_steady_rate() {
        let limits = RateLimits::new(2.0, 3);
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
    fn a_large_request_makes_later_ones_wait() {
        let limits = RateLimits::new(2.0, 3);
        let start = Instant::now() + Duration::from_secs(1);
        let take = |after_ms| limits.try_take(&name("a"), start + Duration::from_millis(after_ms));
        assert!(take(0));
        // Leaves three less than none.
        limits.charge(&name("a"), 5);
        assert!(!take(1500));
        assert!(take(2000));
        assert!(!take(2000));
    }
}
