use std::time::Duration;

use prometheus::{
    Encoder, Gauge, Histogram, HistogramOpts, IntCounter, IntCounterVec, IntGauge, Opts, Registry,
    TextEncoder,
};

/// The numbers that show whether the service is doing its job. They carry no
/// tenant names, so the number of series stays fixed.
#[derive(Clone)]
pub struct Metrics {
    registry: Registry,
    /// How long after its fire time each event was first attempted, or given
    /// up without an attempt. It says nothing about events that are still
    /// waiting, so alert on `oldest_due` and `polls` as well.
    start_delay: Histogram,
    /// How long the schedule at the front of this worker's shards has been due.
    /// It keeps growing while polls work and nothing can be claimed.
    oldest_due: Gauge,
    /// Attempts by outcome.
    pub attempts: IntCounterVec,
    /// Events put off because their tenant had no capacity left.
    pub postponed: IntCounter,
    pub in_flight: IntGauge,
    pub shards_held: IntGauge,
    /// Polls of a shard, by result. The rate is constant while the service is
    /// healthy, so a drop means that some shards are not being polled.
    pub polls: IntCounterVec,
    /// API requests by status code.
    pub requests: IntCounterVec,
}

impl Metrics {
    pub fn new() -> Result<Self, prometheus::Error> {
        let registry = Registry::new();
        let start_delay = Histogram::with_opts(
            HistogramOpts::new(
                "cron_start_delay_seconds",
                "Time from an event's fire time to its first attempt or its expiry",
            )
            .buckets(vec![
                0.1, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0, 60.0, 300.0, 1800.0,
            ]),
        )?;
        let oldest_due = Gauge::new(
            "cron_oldest_due_seconds",
            "How long the longest waiting schedule has been due, at the last poll",
        )?;
        let attempts = IntCounterVec::new(
            Opts::new("cron_attempts_total", "Delivery attempts by outcome"),
            &["outcome"],
        )?;
        let postponed = IntCounter::new(
            "cron_postponed_total",
            "Events put off because their tenant had no capacity left",
        )?;
        let in_flight = IntGauge::new("cron_in_flight", "Schedules being worked on now")?;
        let shards_held = IntGauge::new("cron_shards_held", "Shards this worker polls")?;
        let polls = IntCounterVec::new(
            Opts::new("cron_shard_polls_total", "Polls of a shard by result"),
            &["result"],
        )?;
        let requests = IntCounterVec::new(
            Opts::new("cron_api_requests_total", "API requests by status code"),
            &["status"],
        )?;
        registry.register(Box::new(start_delay.clone()))?;
        registry.register(Box::new(oldest_due.clone()))?;
        registry.register(Box::new(attempts.clone()))?;
        registry.register(Box::new(postponed.clone()))?;
        registry.register(Box::new(in_flight.clone()))?;
        registry.register(Box::new(shards_held.clone()))?;
        registry.register(Box::new(polls.clone()))?;
        registry.register(Box::new(requests.clone()))?;
        Ok(Self {
            registry,
            start_delay,
            oldest_due,
            attempts,
            postponed,
            in_flight,
            shards_held,
            polls,
            requests,
        })
    }

    pub fn attempt(&self, outcome: &str) {
        self.attempts.with_label_values(&[outcome]).inc();
    }

    pub fn poll(&self, result: &str) {
        self.polls.with_label_values(&[result]).inc();
    }

    pub fn start_delay(&self, delay: Duration) {
        self.start_delay.observe(delay.as_secs_f64());
    }

    pub fn oldest_due(&self, age: Duration) {
        self.oldest_due.set(age.as_secs_f64());
    }

    /// Everything in the Prometheus text format.
    pub fn render(&self) -> Result<String, prometheus::Error> {
        let mut buffer = Vec::new();
        TextEncoder::new().encode(&self.registry.gather(), &mut buffer)?;
        Ok(String::from_utf8_lossy(&buffer).into_owned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_what_was_recorded() {
        let metrics = Metrics::new().unwrap();
        metrics.attempt("delivered");
        metrics.start_delay(Duration::from_secs(1));
        let text = metrics.render().unwrap();
        assert!(text.contains(r#"cron_attempts_total{outcome="delivered"} 1"#));
        assert!(text.contains("cron_start_delay_seconds_count 1"));
    }
}
