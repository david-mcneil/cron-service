//! What a run found, as one JSON object.

use std::collections::BTreeMap;

use serde_json::{Value, json};

use crate::servers::Usage;
use crate::target::Received;
use crate::{Error, Load};

/// How finely the arrivals are counted.
const STEP_MS: i64 = 100;

const LATENESS: &str = "cron_lateness_seconds_bucket";

pub struct Report(Value);

impl Report {
    /// `minute` is when the events became due, or began to.
    pub fn new(
        load: &Load,
        minute: i64,
        received: &Received,
        usage: &Usage,
    ) -> Result<Self, Error> {
        // Until the minute, the events of the one before it can still arrive.
        let mut first: Vec<_> = received
            .values()
            .filter_map(|times| times.iter().min())
            .map(|time| time - minute)
            .filter(|after| *after >= 0)
            .collect();
        first.sort_unstable();
        if first.is_empty() {
            return Err("no event arrived".into());
        }
        let mut arrivals: BTreeMap<i64, usize> = BTreeMap::new();
        for after in &first {
            *arrivals.entry(after / STEP_MS * STEP_MS).or_default() += 1;
        }
        #[expect(
            clippy::indexing_slicing,
            reason = "it is not empty, and a part is at most 1"
        )]
        let part = |part: f64| first[((first.len() - 1) as f64 * part) as usize];
        let repeated = received.values().filter(|times| times.len() > 1).count();
        // The servers know when each event was due, also within a window.
        let lateness: Vec<_> = usage
            .metrics
            .iter()
            .filter(|(name, _)| name.starts_with(LATENESS))
            .map(|(name, count)| json!([name.split('"').nth(1), count]))
            .collect();
        Ok(Self(json!({
            "tenants": load.tenants,
            "window_minutes": load.window_minutes,
            "answer_ms": load.answer_ms,
            "seconds": load.seconds,
            "servers": load.servers.servers,
            "store_ms": load.servers.store_ms,
            "shard_writes": load.servers.shard_writes,
            "stop_one_after": load.stop_one_after,
            "received": first.len(),
            "repeated": repeated,
            "ms_after_the_minute": {
                "first": part(0.0),
                "p50": part(0.5),
                "p90": part(0.9),
                "p99": part(0.99),
                "last": part(1.0),
            },
            "lateness_buckets": lateness,
            "cpu_seconds": usage.cpu_seconds,
            "peak_memory_mb": usage.peak_memory_mb,
            "arrivals": arrivals.into_iter().collect::<Vec<_>>(),
        })))
    }

    pub fn to_json(&self) -> String {
        self.0.to_string()
    }
}
