//! The metrics of a server, in the format of Prometheus, for the dashboards and
//! alerts of its operators.
//!
//! All metrics are defined here, so this file shows what there is to watch.
//! None of them names a tenant. There can be many thousands of tenants, and a
//! monitoring system would have to keep separate numbers for each.

use std::time::Duration;

use prometheus::core::Collector;
use prometheus::{
    Encoder, Gauge, Histogram, HistogramOpts, HistogramVec, IntCounter, IntCounterVec, IntGauge,
    Opts, Registry, TextEncoder,
};

#[cfg(feature = "server")]
use crate::logs;

/// Upper bounds in seconds for how long calls take. The last one is the default
/// time limit of a delivery.
const CALL_BUCKETS: [f64; 10] = [0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0];

const LATENESS_BUCKETS: [f64; 12] = [
    0.01, 0.05, 0.1, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0, 60.0, 300.0, 1800.0,
];

/// The numbers that show whether the service is doing its job. They carry no
/// tenant names, so the number of series stays fixed.
#[derive(Clone)]
pub struct Metrics {
    registry: Registry,
    /// How long after its fire time each event was first attempted, or given
    /// up without an attempt. It says nothing about events that are still
    /// waiting, so alert on `oldest_due` and `polls` as well.
    lateness: Histogram,
    /// How long the schedule that has waited longest in this server's shards
    /// has been due. Waiting does not change when a schedule is due, so this
    /// grows for as long as an event waits, whatever it waits for.
    oldest_due: Gauge,
    /// Attempts by outcome.
    attempts: IntCounterVec,
    /// Runs of recurring schedules whose time came and that were never
    /// attempted, by reason.
    runs_left_out: IntCounterVec,
    /// Messages that tell tenants of their failures, by outcome.
    failure_messages: IntCounterVec,
    /// How long targets took to answer, or until an attempt was given up.
    deliveries: Histogram,
    /// Events that this server has found and not started: those that are due
    /// and wait for a slot, and those that come due soon.
    pub waiting: IntGauge,
    /// Events for these wait on purpose, so they count neither as late nor as the oldest
    /// that is due.
    pub paused_endpoints: IntGauge,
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
    #[cfg_attr(
        not(feature = "server"),
        expect(dead_code, reason = "only `logs` drops lines")
    )]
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

/// Why a run was left out.
#[derive(Debug, Clone, Copy)]
pub enum LeftOut {
    /// Later runs had come due as well by the time the service got to it.
    Behind,
    /// The same, and it had to wait because its endpoint was paused.
    Paused,
    /// The caller gave the schedule other times first.
    Update,
}

impl LeftOut {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Behind => "behind",
            Self::Paused => "paused",
            Self::Update => "update",
        }
    }
}

impl Metrics {
    pub fn new() -> Result<Self, prometheus::Error> {
        let registry = Registry::new();
        Ok(Self {
            lateness: register(
                &registry,
                Histogram::with_opts(
                    HistogramOpts::new(
                        "cron_lateness_seconds",
                        "Time from an event's fire time to its first attempt or its expiry",
                    )
                    .buckets(LATENESS_BUCKETS.to_vec()),
                ),
            )?,
            oldest_due: register(
                &registry,
                Gauge::new(
                    "cron_oldest_due_seconds",
                    "How long the longest waiting schedule has been due, at the last poll",
                ),
            )?,
            attempts: register(
                &registry,
                IntCounterVec::new(
                    Opts::new("cron_attempts_total", "Delivery attempts by outcome"),
                    &["outcome"],
                ),
            )?,
            runs_left_out: register(
                &registry,
                IntCounterVec::new(
                    Opts::new(
                        "cron_runs_left_out_total",
                        "Runs of recurring schedules that were never attempted, by reason",
                    ),
                    &["reason"],
                ),
            )?,
            failure_messages: register(
                &registry,
                IntCounterVec::new(
                    Opts::new(
                        "cron_failure_messages_total",
                        "Messages that tell tenants of their failures, by outcome",
                    ),
                    &["outcome"],
                ),
            )?,
            deliveries: register(
                &registry,
                Histogram::with_opts(
                    HistogramOpts::new(
                        "cron_delivery_seconds",
                        "Time that targets took to answer an attempt",
                    )
                    .buckets(CALL_BUCKETS.to_vec()),
                ),
            )?,
            waiting: register(
                &registry,
                IntGauge::new(
                    "cron_waiting",
                    "Schedules in memory that are due and wait for a slot, or are due soon",
                ),
            )?,
            paused_endpoints: register(
                &registry,
                IntGauge::new(
                    "cron_paused_endpoints",
                    "Endpoints that get only one event now and then, because they keep failing",
                ),
            )?,
            slots_in_use: register(
                &registry,
                IntGauge::new("cron_delivery_slots_in_use", "Delivery slots in use now"),
            )?,
            shards_held: register(
                &registry,
                IntGauge::new("cron_shards_held", "Shards this server polls"),
            )?,
            polls: register(
                &registry,
                IntCounterVec::new(
                    Opts::new("cron_shard_polls_total", "Polls of a shard by result"),
                    &["result"],
                ),
            )?,
            requests: register(
                &registry,
                IntCounterVec::new(
                    Opts::new("cron_api_requests_total", "API requests by status code"),
                    &["status"],
                ),
            )?,
            request_times: register(
                &registry,
                Histogram::with_opts(
                    HistogramOpts::new("cron_api_request_seconds", "Time taken by API requests")
                        .buckets(CALL_BUCKETS.to_vec()),
                ),
            )?,
            store_calls: register(
                &registry,
                HistogramVec::new(
                    HistogramOpts::new(
                        "cron_store_call_seconds",
                        "Time taken by calls to the store, by operation and result",
                    )
                    .buckets(CALL_BUCKETS.to_vec()),
                    &["operation", "result"],
                ),
            )?,
            log_lines_dropped: register(
                &registry,
                IntCounter::new(
                    "cron_log_lines_dropped_total",
                    "Log lines dropped because standard error was not read fast enough",
                ),
            )?,
            registry,
        })
    }

    /// Counts an attempt by what became of it.
    pub fn attempt(&self, outcome: AttemptOutcome) {
        self.attempts.with_label_values(&[outcome.as_str()]).inc();
    }

    /// Counts a message to a tenant by what became of it. One that was not accepted is
    /// always sent again.
    pub fn failure_message(&self, outcome: AttemptOutcome) {
        let messages = &self.failure_messages;
        messages.with_label_values(&[outcome.as_str()]).inc();
    }

    /// Counts runs that never get an attempt.
    pub fn runs_left_out(&self, reason: LeftOut, count: usize) {
        let runs = self.runs_left_out.with_label_values(&[reason.as_str()]);
        runs.inc_by(count as u64);
    }

    /// Counts a poll of a shard. While polls fail, due events are not found.
    pub fn poll(&self, result: PollResult) {
        let label = match result {
            PollResult::Ok => "ok",
            PollResult::Error => "error",
        };
        self.polls.with_label_values(&[label]).inc();
    }

    /// Records how long a target took to answer an attempt.
    pub fn delivery(&self, took: Duration) {
        self.deliveries.observe(took.as_secs_f64());
    }

    /// Records a call to the store.
    /// [`MeteredStore`](crate::metered_store::MeteredStore) does this for all
    /// of them.
    pub fn store_call(&self, operation: &str, result: &str, took: Duration) {
        self.store_calls
            .with_label_values(&[operation, result])
            .observe(took.as_secs_f64());
    }

    /// Records an answer of the API, also one that refuses the call.
    pub fn request(&self, status: u16, took: Duration) {
        self.request_times.observe(took.as_secs_f64());
        self.requests
            .with_label_values(&[&status.to_string()])
            .inc();
    }

    /// Records how late an event got its first attempt, or was given up without
    /// one.
    pub fn lateness(&self, delay: Duration) {
        self.lateness.observe(delay.as_secs_f64());
    }

    /// Shows how long the schedule that has waited longest has been due. This
    /// also grows when nothing is attempted, which the lateness does not show.
    pub fn oldest_due(&self, age: Duration) {
        self.oldest_due.set(age.as_secs_f64());
    }

    /// Everything in the Prometheus text format.
    pub fn render(&self) -> Result<String, prometheus::Error> {
        #[cfg(feature = "server")]
        self.log_lines_dropped.inc_by(logs::newly_dropped() as u64);
        let mut buffer = Vec::new();
        TextEncoder::new().encode(&self.registry.gather(), &mut buffer)?;
        Ok(String::from_utf8_lossy(&buffer).into_owned())
    }
}

/// Makes a new metric part of what `registry` shows. Every metric is created
/// through this, so none can be missing there.
fn register<M: Collector + Clone + 'static>(
    registry: &Registry,
    metric: Result<M, prometheus::Error>,
) -> Result<M, prometheus::Error> {
    let metric = metric?;
    registry.register(Box::new(metric.clone()))?;
    Ok(metric)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_what_was_recorded() {
        let metrics = Metrics::new().unwrap();
        metrics.attempt(AttemptOutcome::Delivered);
        metrics.lateness(Duration::from_secs(1));
        let text = metrics.render().unwrap();
        assert!(text.contains(r#"cron_attempts_total{outcome="delivered"} 1"#));
        assert!(text.contains("cron_lateness_seconds_count 1"));
    }
}
