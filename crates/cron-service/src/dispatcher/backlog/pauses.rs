//! Remembers which endpoints keep failing, so that only one event at a time tries them.
//!
//! Every event has its own retries, and learns nothing from the others. While an endpoint
//! is down, a hundred events would each find that out again, with every attempt that they
//! have. Here the server draws the conclusion for all of them: it pauses the endpoint.
//! The events then wait without using up their attempts, and from time to time one of
//! them tries whether the endpoint works again.
//!
//! An endpoint is one path of a target. Others at the same host may belong to another
//! program, and work while this one is down.
//!
//! Each server finds this out for itself and forgets it when it stops. That costs a few
//! more requests, and no writes to the store. A server can also be wrong: if its own
//! network is broken, every endpoint seems to be down. An event that has failed goes to
//! another server most of the time. If that one could deliver it, the endpoint works, and
//! this server must not hold back the others.

use std::collections::{BTreeMap, VecDeque};
use std::time::Duration;

use tokio::time::Instant;

use crate::domain::{EventId, Timestamp};
use crate::storage::{DueItem, DueTarget};

/// How many events have to fail in a row before their endpoint is paused. They have to be
/// different ones, because an event that fails by itself may be the cause, and already
/// waits longer after each attempt.
const FAILURES_BEFORE_PAUSE: usize = 5;

/// How long an endpoint is left alone before the first event tries it. Each one that
/// fails doubles this, up to the longest.
const FIRST_PAUSE: Duration = Duration::from_secs(5);
const LONGEST_PAUSE: Duration = Duration::from_secs(60);

/// How long an endpoint is remembered after its last failure. Nothing has been sent to it
/// since then, so what was true at that time says little.
const REMEMBERED: Duration = Duration::from_secs(10 * 60);

/// How long an endpoint is not paused again after another server could reach it. The
/// events that have waited here get their attempt in this time, and then go to the others.
const NO_PAUSE: Duration = Duration::from_secs(60);

/// Bounds the memory used for endpoints. What fails beyond that is not paused.
const MOST_ENDPOINTS: usize = 50_000;

/// The endpoints whose last event failed.
#[derive(Default)]
pub struct Pauses {
    targets: BTreeMap<DueTarget, Endpoints>,
    /// The number of endpoints of all targets together, and how many of them are paused.
    len: usize,
    paused: usize,
}

/// Those of one target. There can be thousands, if each event has a path of its own.
#[derive(Default)]
struct Endpoints {
    by_path: BTreeMap<String, Trouble>,
    /// How many of them are paused.
    paused: usize,
}

struct Trouble {
    last_failure: Instant,
    /// The last events that have failed since the endpoint answered one. There are at most
    /// as many as it takes for a pause to begin.
    failed: VecDeque<FailedEvent>,
    pause: Option<Pause>,
    no_pause_before: Option<Instant>,
    /// When the last pause ended. Events that start soon after it have waited for that.
    worked_again_at: Option<Timestamp>,
}

/// An event that has failed here, and that another server may have delivered since.
#[derive(Debug, Clone)]
pub struct FailedEvent {
    pub due: DueItem,
    pub event: EventId,
}

struct Pause {
    /// How many events have tried the endpoint since it was paused, and failed.
    tries: u32,
    next_try: Timestamp,
    is_being_tried: bool,
}

impl Pauses {
    /// An event has failed in a way that another attempt could change. `is_try` says
    /// whether it tried an endpoint that was paused. `vary` keeps servers from trying at
    /// the same moment.
    pub fn failed(
        &mut self,
        due: &DueItem,
        event: EventId,
        is_try: bool,
        now: Timestamp,
        vary: impl Fn(Duration) -> Duration,
    ) {
        if self.len >= MOST_ENDPOINTS && self.trouble_of(due).is_none() {
            return;
        }
        let endpoints = self.targets.entry(due.target.clone()).or_default();
        let trouble = endpoints
            .by_path
            .entry(due.path_hash.clone())
            .or_insert_with(|| {
                self.len += 1;
                Trouble {
                    last_failure: Instant::now(),
                    failed: VecDeque::new(),
                    pause: None,
                    no_pause_before: None,
                    worked_again_at: None,
                }
            });
        trouble.last_failure = Instant::now();
        if !trouble.failed.iter().any(|failed| failed.event == event) {
            let due = due.clone();
            trouble.failed.push_back(FailedEvent { due, event });
        }
        if trouble.failed.len() > FAILURES_BEFORE_PAUSE {
            trouble.failed.pop_front();
        }
        if let Some(pause) = &mut trouble.pause {
            // An attempt that had begun before the pause says nothing new.
            if is_try {
                pause.tries = pause.tries.saturating_add(1);
                let wait = FIRST_PAUSE * 2u32.pow(pause.tries.min(16));
                pause.next_try = now.plus(vary(wait.min(LONGEST_PAUSE)));
            }
            return;
        }
        let may_pause = trouble
            .no_pause_before
            .is_none_or(|time| time <= Instant::now());
        if may_pause && trouble.failed.len() == FAILURES_BEFORE_PAUSE {
            endpoints.paused += 1;
            self.paused += 1;
            trouble.pause = Some(Pause {
                tries: 0,
                next_try: now.plus(vary(FIRST_PAUSE)),
                is_being_tried: false,
            });
            tracing::warn!(
                tenant = %due.target.tenant,
                host = due.target.host,
                schedule = due.schedule().map(|(_, name)| name.to_string()),
                "paused an endpoint that keeps failing"
            );
        }
    }

    /// The endpoint has accepted an event, or refused one for good. Either way it works.
    pub fn answered(&mut self, due: &DueItem, now: Timestamp) {
        let was_paused = self.end_pause(due);
        let Some(trouble) = self.trouble_mut(due) else {
            return;
        };
        if was_paused {
            trouble.worked_again_at = Some(now);
            tracing::info!(
                tenant = %due.target.tenant,
                host = due.target.host,
                schedule = due.schedule().map(|(_, name)| name.to_string()),
                "an endpoint that was paused works again"
            );
        }
        if trouble.worked_again_at.is_some() {
            trouble.failed.clear();
            trouble.no_pause_before = None;
            return;
        }
        let Some(endpoints) = self.targets.get_mut(&due.target) else {
            return;
        };
        self.len -= usize::from(endpoints.by_path.remove(&due.path_hash).is_some());
        if endpoints.by_path.is_empty() {
            self.targets.remove(&due.target);
        }
    }

    /// Another server could reach the endpoint, so the trouble is on this side.
    pub fn works_elsewhere(&mut self, due: &DueItem) {
        self.end_pause(due);
        if let Some(trouble) = self.trouble_mut(due) {
            trouble.failed.clear();
            trouble.no_pause_before = Some(Instant::now() + NO_PAUSE);
            tracing::warn!(
                tenant = %due.target.tenant,
                host = due.target.host,
                schedule = due.schedule().map(|(_, name)| name.to_string()),
                "another server can reach an endpoint that fails here"
            );
        }
    }

    /// Returns whether the endpoint was paused.
    fn end_pause(&mut self, due: &DueItem) -> bool {
        let Some(endpoints) = self.targets.get_mut(&due.target) else {
            return false;
        };
        let trouble = endpoints.by_path.get_mut(&due.path_hash);
        let pause = trouble.and_then(|trouble| trouble.pause.take());
        let was_paused = pause.is_some();
        endpoints.paused -= usize::from(was_paused);
        self.paused -= usize::from(was_paused);
        was_paused
    }

    /// The number of endpoints that are paused.
    pub fn paused(&self) -> usize {
        self.paused
    }

    /// An event is about to start. If it tries an endpoint that is paused, this returns
    /// the last ones that have failed there, and the caller has to call
    /// [`end_try`](Self::end_try) when its work has ended.
    pub fn begin_try(&mut self, due: &DueItem) -> Option<Vec<FailedEvent>> {
        let trouble = self.trouble_mut(due)?;
        trouble.pause.as_mut()?.is_being_tried = true;
        Some(trouble.failed.iter().cloned().collect())
    }

    /// The work on an event that tried an endpoint has ended. If it did not get as far as
    /// a request, for example because the event was too old, the next one can try at once.
    pub fn end_try(&mut self, due: &DueItem) {
        let trouble = self.trouble_mut(due);
        if let Some(pause) = trouble.and_then(|trouble| trouble.pause.as_mut()) {
            pause.is_being_tried = false;
        }
    }

    /// Whether the last event for an endpoint has failed, or it was paused lately.
    pub fn has_trouble(&self, due: &DueItem) -> bool {
        self.trouble_of(due).is_some()
    }

    /// Whether any endpoint of a target is paused.
    pub fn has_paused(&self, target: &DueTarget) -> bool {
        let endpoints = self.targets.get(target);
        endpoints.is_some_and(|endpoints| endpoints.paused > 0)
    }

    pub fn is_paused(&self, due: &DueItem) -> bool {
        self.trouble_of(due)
            .is_some_and(|trouble| trouble.pause.is_some())
    }

    /// When an event can start: once it is due, and not before the next try if its
    /// endpoint is paused. `None` while another event tries the endpoint.
    pub fn start_of(&self, due: &DueItem) -> Option<Timestamp> {
        match self
            .trouble_of(due)
            .and_then(|trouble| trouble.pause.as_ref())
        {
            Some(pause) if pause.is_being_tried => None,
            Some(pause) => Some(pause.next_try.max(due.due_at)),
            None => Some(due.due_at),
        }
    }

    /// The targets that have a paused endpoint.
    #[cfg(feature = "try-it")]
    pub fn targets(&self) -> impl Iterator<Item = &DueTarget> {
        let paused = self.targets.iter().filter(|(_, paths)| paths.paused > 0);
        paused.map(|(target, _)| target)
    }

    /// Until when an event could not start because of the last pause of its endpoint, as
    /// long as that is remembered.
    pub fn held_until(&self, due: &DueItem) -> Option<Timestamp> {
        let trouble = self.trouble_of(due)?;
        let next_try = trouble.pause.as_ref().map(|pause| pause.next_try);
        next_try.or(trouble.worked_again_at)
    }

    fn trouble_of(&self, due: &DueItem) -> Option<&Trouble> {
        self.targets.get(&due.target)?.by_path.get(&due.path_hash)
    }

    fn trouble_mut(&mut self, due: &DueItem) -> Option<&mut Trouble> {
        let endpoints = self.targets.get_mut(&due.target)?;
        endpoints.by_path.get_mut(&due.path_hash)
    }

    /// Frees the memory of the endpoints that have had no failure for a while.
    pub fn forget_old(&mut self, now: Instant) {
        (self.len, self.paused) = (0, 0);
        self.targets.retain(|_, endpoints| {
            endpoints.by_path.retain(|_, trouble| {
                let pause = trouble.pause.as_ref();
                let is_being_tried = pause.is_some_and(|pause| pause.is_being_tried);
                is_being_tried || now < trouble.last_failure + REMEMBERED
            });
            let troubles = endpoints.by_path.values();
            endpoints.paused = troubles.filter(|trouble| trouble.pause.is_some()).count();
            self.len += endpoints.by_path.len();
            self.paused += endpoints.paused;
            !endpoints.by_path.is_empty()
        });
    }
}

#[cfg(test)]
mod tests {
    use kv::Key;

    use super::*;
    use crate::test_support::{name, seconds};

    fn due(path: &str) -> DueItem {
        DueItem {
            due_at: seconds(90),
            key: Key::new("schedule~acme~a", "schedule"),
            target: DueTarget {
                tenant: name("acme"),
                host: "shop.example".to_owned(),
            },
            path_hash: path.to_owned(),
            shard: 0,
        }
    }

    fn event(number: usize) -> EventId {
        format!("event-{number}").into()
    }

    /// The pauses after `count` different events for `/a` have failed at second 100.
    fn after_failures(count: usize) -> Pauses {
        let mut pauses = Pauses::default();
        for number in 0..count {
            pauses.failed(&due("a"), event(number), false, seconds(100), |wait| wait);
        }
        pauses
    }

    #[tokio::test]
    async fn an_endpoint_is_paused_after_several_different_events_have_failed() {
        let pauses = after_failures(FAILURES_BEFORE_PAUSE);
        assert!(pauses.is_paused(&due("a")));
        assert_eq!(pauses.start_of(&due("a")), Some(seconds(105)));
        // Another path of the same host goes on.
        assert!(!pauses.is_paused(&due("b")));
        assert_eq!(pauses.start_of(&due("b")), Some(seconds(90)));

        let pauses = after_failures(FAILURES_BEFORE_PAUSE - 1);
        assert!(!pauses.is_paused(&due("a")));
    }

    #[tokio::test]
    async fn one_event_that_keeps_failing_pauses_nothing() {
        let mut pauses = Pauses::default();
        for _ in 0..20 {
            pauses.failed(&due("a"), event(1), false, seconds(100), |wait| wait);
        }
        assert!(!pauses.is_paused(&due("a")));
    }

    #[tokio::test]
    async fn an_answer_ends_a_pause_and_starts_the_count_anew() {
        for count in [FAILURES_BEFORE_PAUSE - 1, FAILURES_BEFORE_PAUSE] {
            let mut pauses = after_failures(count);
            pauses.answered(&due("a"), seconds(150));
            assert_eq!(pauses.paused(), 0);
            pauses.failed(&due("a"), event(9), false, seconds(200), |wait| wait);
            assert!(!pauses.is_paused(&due("a")));
        }
    }

    #[tokio::test]
    async fn tries_get_rarer_until_there_is_one_a_minute() {
        let mut pauses = after_failures(FAILURES_BEFORE_PAUSE);
        let mut now = seconds(105);
        let mut waits = Vec::new();
        for _ in 0..6 {
            let failed = pauses.begin_try(&due("a")).unwrap();
            assert_eq!(failed.len(), FAILURES_BEFORE_PAUSE);
            assert_eq!(pauses.start_of(&due("a")), None);
            pauses.failed(&due("a"), event(1), true, now, |wait| wait);
            pauses.end_try(&due("a"));
            let next = pauses.start_of(&due("a")).unwrap();
            waits.push(next.since(now).as_secs());
            now = next;
        }
        assert_eq!(waits, [10, 20, 40, 60, 60, 60]);
    }

    #[tokio::test]
    async fn a_try_that_sent_nothing_changes_nothing() {
        let mut pauses = after_failures(FAILURES_BEFORE_PAUSE);
        assert!(pauses.begin_try(&due("a")).is_some());
        pauses.end_try(&due("a"));
        assert_eq!(pauses.start_of(&due("a")), Some(seconds(105)));
        assert!(pauses.begin_try(&due("b")).is_none());
    }

    /// They all began before the first five had failed.
    #[tokio::test]
    async fn attempts_from_before_the_pause_do_not_prolong_it() {
        let mut pauses = after_failures(FAILURES_BEFORE_PAUSE);
        pauses.failed(&due("a"), event(7), false, seconds(104), |wait| wait);
        assert_eq!(pauses.start_of(&due("a")), Some(seconds(105)));
    }

    #[tokio::test(start_paused = true)]
    async fn an_endpoint_that_works_elsewhere_is_not_paused_for_a_while() {
        let mut pauses = after_failures(FAILURES_BEFORE_PAUSE);
        pauses.works_elsewhere(&due("a"));
        let fail = |pauses: &mut Pauses| {
            for number in 10..20 {
                pauses.failed(&due("a"), event(number), false, seconds(110), |wait| wait);
            }
            pauses.is_paused(&due("a"))
        };
        assert!(!fail(&mut pauses));
        // By then the endpoint may be down for everybody.
        tokio::time::advance(NO_PAUSE).await;
        assert!(fail(&mut pauses));
    }

    /// The backlog asks this for every event that it starts.
    #[tokio::test]
    async fn a_target_has_a_pause_as_long_as_one_of_its_endpoints_has() {
        let mut pauses = after_failures(FAILURES_BEFORE_PAUSE);
        for number in 0..FAILURES_BEFORE_PAUSE {
            pauses.failed(&due("b"), event(number), false, seconds(100), |wait| wait);
        }
        pauses.failed(&due("c"), event(1), false, seconds(100), |wait| wait);
        let target = due("a").target;
        assert_eq!((pauses.paused(), pauses.has_paused(&target)), (2, true));
        pauses.answered(&due("a"), seconds(150));
        pauses.forget_old(Instant::now());
        assert_eq!((pauses.paused(), pauses.has_paused(&target)), (1, true));
        pauses.works_elsewhere(&due("b"));
        assert_eq!((pauses.paused(), pauses.has_paused(&target)), (0, false));
    }

    /// An endpoint that was never paused needs no memory once it has answered. One that
    /// was paused tells for a while how long its events had to wait.
    #[tokio::test]
    async fn the_end_of_a_pause_is_remembered() {
        let mut pauses = after_failures(FAILURES_BEFORE_PAUSE - 1);
        assert_eq!(pauses.held_until(&due("a")), None);
        pauses.answered(&due("a"), seconds(150));
        assert!(pauses.targets.is_empty());
        assert_eq!(pauses.len, 0);

        let mut pauses = after_failures(FAILURES_BEFORE_PAUSE);
        assert_eq!(pauses.held_until(&due("a")), Some(seconds(105)));
        pauses.answered(&due("a"), seconds(150));
        assert_eq!(pauses.held_until(&due("a")), Some(seconds(150)));
        assert_eq!(pauses.start_of(&due("a")), Some(seconds(90)));
        // What is wrong with this server alone is no reason for an event to be late.
        let mut pauses = after_failures(FAILURES_BEFORE_PAUSE);
        pauses.works_elsewhere(&due("a"));
        assert_eq!(pauses.held_until(&due("a")), None);
    }

    #[tokio::test]
    async fn no_more_endpoints_are_remembered_than_the_limit_allows() {
        let mut pauses = after_failures(FAILURES_BEFORE_PAUSE);
        for path in 0..MOST_ENDPOINTS {
            let due = due(&format!("path-{path}"));
            pauses.failed(&due, event(1), false, seconds(100), |wait| wait);
        }
        assert_eq!(pauses.len, MOST_ENDPOINTS);
        // Those that are known keep their pause.
        assert!(pauses.is_paused(&due("a")));
    }

    #[tokio::test(start_paused = true)]
    async fn an_endpoint_is_forgotten_if_nothing_is_sent_to_it() {
        let mut pauses = after_failures(FAILURES_BEFORE_PAUSE);
        pauses.forget_old(Instant::now());
        assert!(pauses.is_paused(&due("a")));
        tokio::time::advance(REMEMBERED).await;
        pauses.forget_old(Instant::now());
        assert!(pauses.targets.is_empty());
        assert_eq!((pauses.len, pauses.paused()), (0, 0));
    }
}
