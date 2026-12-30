use std::time::Duration;

use prometheus::{
    Encoder, Gauge, Histogram, HistogramOpts, HistogramVec, IntCounter, IntCounterVec, IntGauge,
    Opts, Registry, TextEncoder,
};

use crate::logs;

/// Upper bounds in seconds for how long calls take. The last one is the default
/// time limit of a delivery.
const CALL_BUCKETS: [f64; 10] = [0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0];

/// The numbers that show whether the service is doing its job. They carry no
/// tenant names, so the number of series stays fixed.
#[derive(Clone)]
pub struct Metrics {
    registry: Registry,
    /// How long after its fire time each event was first attempted, or given
    /// up without an attempt. It says nothing about events that are still
    /// waiting, so alert on `oldest_due` and `polls` as well.
    start_delay: Histogram,
    /// How long the schedule that has waited longest in this server's shards
    /// has been due. Waiting does not change when a schedule is due, so this
    /// grows for as long as an event waits, whatever it waits for.
    oldest_due: Gauge,
    /// Attempts by outcome.
    attempts: IntCounterVec,
    /// Runs of recurring schedules that were never attempted, because later ones
    /// had come due as well by the time the service got to them.
    runs_left_out: IntCounter,
    /// How long targets took to answer, or until an attempt was given up.
    deliveries: Histogram,
    /// Events that this server has found and not started: those that are due
    /// and wait for a slot, and those that come due soon.
    pub waiting: IntGauge,
    /// Slots can stay in use after a delivery has ended, see
    /// [`HeldSlots`](crate::delivery::HeldSlots).
    pub slots_in_use: IntGauge,
    /// Added up over all servers, this is at least the number of shards while
    /// the service is healthy. Less means that nobody polls some of them.
    pub shards_held: IntGauge,
    /// Polls of a shard, by result. The rate of one server changes whenever
    /// shards move, and all rates rise while there is a backlog.
    polls: IntCounterVec,
    /// API requests by status code.
    requests: IntCounterVec,
    request_times: Histogram,
    /// Calls to the store by operation and result. A conflict is normal: it
    /// means that somebody else was faster.
    store_calls: HistogramVec,
    /// Lines that were not logged because nobody read the ones before them.
    log_lines_dropped: IntCounter,
}

/// What became of an attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttemptOutcome {
    Delivered,
    /// It failed, and there will be another.
    Retried,
    Failed,
    /// There was no time left for an attempt, so the event was given up.
    Expired,
    /// Writing the claim took so long that the attempt could have outlasted it.
    /// The event is still due.
    Skipped,
}

impl AttemptOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Delivered => "delivered",
            Self::Retried => "retried",
            Self::Failed => "failed",
            Self::Expired => "expired",
            Self::Skipped => "skipped",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PollResult {
    Ok,
    Error,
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
                0.01, 0.05, 0.1, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0, 60.0, 300.0, 1800.0,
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
        let runs_left_out = IntCounter::new(
            "cron_runs_left_out_total",
            "Runs of recurring schedules left out because the service was behind",
        )?;
        let slots_in_use = IntGauge::new("cron_in_flight", "Delivery slots in use now")?;
        let shards_held = IntGauge::new("cron_shards_held", "Shards this server polls")?;
        let polls = IntCounterVec::new(
            Opts::new("cron_shard_polls_total", "Polls of a shard by result"),
            &["result"],
        )?;
        let requests = IntCounterVec::new(
            Opts::new("cron_api_requests_total", "API requests by status code"),
            &["status"],
        )?;
        let deliveries = Histogram::with_opts(
            HistogramOpts::new(
                "cron_delivery_seconds",
                "Time that targets took to answer an attempt",
            )
            .buckets(CALL_BUCKETS.to_vec()),
        )?;
        let waiting = IntGauge::new(
            "cron_waiting",
            "Schedules in memory that are due and wait for a slot, or are due soon",
        )?;
        let request_times = Histogram::with_opts(
            HistogramOpts::new("cron_api_request_seconds", "Time taken by API requests")
                .buckets(CALL_BUCKETS.to_vec()),
        )?;
        let store_calls = HistogramVec::new(
            HistogramOpts::new(
                "cron_store_call_seconds",
                "Time taken by calls to the store, by operation and result",
            )
            .buckets(CALL_BUCKETS.to_vec()),
            &["operation", "result"],
        )?;
        let log_lines_dropped = IntCounter::new(
            "cron_log_lines_dropped_total",
            "Log lines dropped because standard error was not read fast enough",
        )?;
        registry.register(Box::new(log_lines_dropped.clone()))?;
        registry.register(Box::new(deliveries.clone()))?;
        registry.register(Box::new(waiting.clone()))?;
        registry.register(Box::new(request_times.clone()))?;
        registry.register(Box::new(store_calls.clone()))?;
        registry.register(Box::new(start_delay.clone()))?;
        registry.register(Box::new(oldest_due.clone()))?;
        registry.register(Box::new(attempts.clone()))?;
        registry.register(Box::new(runs_left_out.clone()))?;
        registry.register(Box::new(slots_in_use.clone()))?;
        registry.register(Box::new(shards_held.clone()))?;
        registry.register(Box::new(polls.clone()))?;
        registry.register(Box::new(requests.clone()))?;
        Ok(Self {
            registry,
            start_delay,
            oldest_due,
            attempts,
            runs_left_out,
            slots_in_use,
            shards_held,
            polls,
            requests,
            deliveries,
            waiting,
            request_times,
            store_calls,
            log_lines_dropped,
        })
    }

    pub fn attempt(&self, outcome: AttemptOutcome) {
        self.attempts.with_label_values(&[outcome.as_str()]).inc();
    }

    pub fn runs_left_out(&self, count: usize) {
        self.runs_left_out.inc_by(count as u64);
    }

    pub fn poll(&self, result: PollResult) {
        let label = match result {
            PollResult::Ok => "ok",
            PollResult::Error => "error",
        };
        self.polls.with_label_values(&[label]).inc();
    }

    pub fn delivery(&self, took: Duration) {
        self.deliveries.observe(took.as_secs_f64());
    }

    pub fn store_call(&self, operation: &str, result: &str, took: Duration) {
        self.store_calls
            .with_label_values(&[operation, result])
            .observe(took.as_secs_f64());
    }

    pub fn request(&self, status: u16, took: Duration) {
        self.request_times.observe(took.as_secs_f64());
        self.requests
            .with_label_values(&[&status.to_string()])
            .inc();
    }

    pub fn start_delay(&self, delay: Duration) {
        self.start_delay.observe(delay.as_secs_f64());
    }

    pub fn oldest_due(&self, age: Duration) {
        self.oldest_due.set(age.as_secs_f64());
    }

    /// Everything in the Prometheus text format.
    pub fn render(&self) -> Result<String, prometheus::Error> {
        self.log_lines_dropped.inc_by(logs::newly_dropped() as u64);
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
        metrics.attempt(AttemptOutcome::Delivered);
        metrics.start_delay(Duration::from_secs(1));
        let text = metrics.render().unwrap();
        assert!(text.contains(r#"cron_attempts_total{outcome="delivered"} 1"#));
        assert!(text.contains("cron_start_delay_seconds_count 1"));
    }
}
