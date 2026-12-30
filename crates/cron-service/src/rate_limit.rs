//! Limits how often something happens, for each tenant or each host.

use std::collections::HashMap;
use std::hash::Hash;
use std::sync::{Mutex, PoisonError};

use tokio::time::Instant;

/// With fewer buckets than this, looking for full ones is not worth the time.
const MIN_CLEANUP: usize = 1000;

/// A token bucket for each holder, such as a tenant.
///
/// Each server limits on its own, so the total for a holder is this limit times
/// the number of servers. Sharing the count would add a call to every request.
pub struct RateLimits<K: Hash + Eq> {
    buckets: Mutex<Buckets<K>>,
    per_second: f64,
    burst: f64,
}

struct Buckets<K> {
    by_holder: HashMap<K, TokenBucket>,
    /// How many there have to be before the full ones are removed again.
    next_cleanup: usize,
}

struct TokenBucket {
    tokens: f64,
    updated: Instant,
}

impl<K: Hash + Eq + Clone> RateLimits<K> {
    pub fn new(per_second: f64, burst: u32) -> Self {
        Self {
            buckets: Mutex::new(Buckets {
                by_holder: HashMap::new(),
                next_cleanup: MIN_CLEANUP,
            }),
            per_second,
            burst: f64::from(burst),
        }
    }

    /// Takes one token from the holder's bucket, if there is one. The bucket of
    /// a holder that has not been here yet is full.
    pub fn try_take(&self, holder: &K, now: Instant) -> bool {
        let mut buckets = self.buckets.lock().unwrap_or_else(PoisonError::into_inner);
        // A full bucket says no more than none. Callers can bring any number of
        // hosts, so the full ones must not pile up.
        if buckets.by_holder.len() >= buckets.next_cleanup {
            buckets
                .by_holder
                .retain(|_, bucket| self.tokens_at(bucket, now) < self.burst);
            buckets.next_cleanup = MIN_CLEANUP.max(2 * buckets.by_holder.len());
        }
        let bucket = buckets
            .by_holder
            .entry(holder.clone())
            .or_insert(TokenBucket {
                tokens: self.burst,
                updated: now,
            });
        bucket.tokens = self.tokens_at(bucket, now);
        bucket.updated = bucket.updated.max(now);
        if bucket.tokens < 1.0 {
            return false;
        }
        bucket.tokens -= 1.0;
        true
    }

    fn tokens_at(&self, bucket: &TokenBucket, now: Instant) -> f64 {
        let elapsed = now.saturating_duration_since(bucket.updated);
        (bucket.tokens + elapsed.as_secs_f64() * self.per_second).min(self.burst)
    }

    /// Takes more tokens for a request that was let in and turns out to be a
    /// large one. If there are not enough, later requests have to wait until
    /// they have been made up for. Refusing this one instead would refuse it
    /// for good if it costs more than a full bucket.
    pub fn charge(&self, holder: &K, tokens: usize) {
        let mut buckets = self.buckets.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(bucket) = buckets.by_holder.get_mut(holder) {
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

    #[test]
    fn full_buckets_are_forgotten() {
        let limits = RateLimits::new(1.0, 1);
        let start = Instant::now();
        let after = |seconds| start + Duration::from_secs(seconds);
        for holder in 0..MIN_CLEANUP {
            assert!(limits.try_take(&holder, start));
        }
        // All of them are empty, so none can go.
        assert!(!limits.try_take(&0, start));
        let count = || limits.buckets.lock().unwrap().by_holder.len();
        assert_eq!(count(), MIN_CLEANUP);

        assert!(!limits.try_take(&0, start));
        for holder in MIN_CLEANUP..2 * MIN_CLEANUP {
            assert!(limits.try_take(&holder, after(1)));
        }
        // Finds all that were there first full again, and those after them not.
        assert!(limits.try_take(&0, after(1)));
        assert_eq!(count(), MIN_CLEANUP + 1);
    }
}
