//! What callers can do with their schedules: create, update, read, list and
//! cancel them.
//!
//! Every rule about these calls is applied here, so that it holds whoever makes
//! them. This is also where their difficult cases are decided. A caller that
//! got no answer repeats its call, and has to get the result of the first one.
//! A server may also be delivering the event of a schedule at the moment when
//! the caller changes it. HTTP and the layout of the table are left to other
//! modules.

mod allowances;

use std::sync::Arc;
use std::time::Duration;

use futures_util::future::join_all;
use thiserror::Error;

use self::allowances::Allowances;
pub use self::allowances::Exceeded;
use crate::api_keys::ApiKeys;
use crate::clock::Clock;
use crate::domain::{
    ClientToken, FirstRun, ListPosition, Listed, Name, Progress, Refusal, Request, RequestError,
    Schedule, SchedulePage, State, Timestamp, Timing, Transition, WindowError,
};
use crate::metrics::{LeftOut, Metrics};
use crate::random::Random;
use crate::storage::{Counted, CreateOutcome, ScheduleStorage, StorageError};
use crate::targets::{TargetProblem, Targets};

/// How often a change is tried again when something else changes the schedule at
/// the same moment.
const CHANGE_ATTEMPTS: u32 = 3;

/// How many schedules one call stops at most, so that it ends in time.
const STOPPED_PER_CALL: usize = 100;

/// How many of them it stops at the same time.
const STOPS_AT_ONCE: usize = 10;

pub struct ScheduleService {
    schedules: Arc<ScheduleStorage>,
    runs_per_day: Allowances,
    stored: Allowances,
    targets: Arc<Targets>,
    clock: Arc<dyn Clock>,
    random: Arc<Random>,
    metrics: Metrics,
}

#[derive(Debug, PartialEq, Eq, Error)]
pub enum ServiceError {
    #[error(transparent)]
    Request(#[from] RequestError),
    #[error(transparent)]
    Window(#[from] WindowError),
    #[error(transparent)]
    Target(TargetProblem),
    #[error("a schedule with this name already exists")]
    NameTaken,
    #[error(
        "the schedules of the tenant that have not finished can have about {} runs a day, this \
         would add {}, and the limit is {}",
        .0.total, .0.more, .0.limit
    )]
    TooManyRuns(Exceeded),
    #[error(
        "the tenant has as many schedules as can be stored for it, including those that have \
         finished; these are deleted some days after they finished"
    )]
    TooManyStored,
    #[error("the client token was already used with different details")]
    TokenReused,
    #[error("there is no schedule with this name")]
    NotFound,
    #[error("the schedule cannot be canceled: {0}")]
    CannotCancel(Refusal),
    #[error("the schedule cannot be updated: {0}")]
    CannotUpdate(Refusal),
    #[error(
        "the tenant still has an API key, with which it could create new schedules; remove its \
         keys first, which each server notices within about a minute"
    )]
    TenantHasKeys,
    /// The operation may or may not have happened.
    #[error("the operation could not be completed; it is safe to repeat")]
    Unavailable(#[source] StorageError),
    #[error("internal error")]
    Internal(#[source] StorageError),
}

impl From<StorageError> for ServiceError {
    fn from(error: StorageError) -> Self {
        match error {
            StorageError::Unavailable(_) | StorageError::Conflict => Self::Unavailable(error),
            StorageError::Invalid(_) | StorageError::Unreadable { .. } => Self::Internal(error),
        }
    }
}

/// What a call to stop a tenant's schedules did.
#[derive(Debug, PartialEq, Eq)]
pub struct Stopped {
    pub count: usize,
    /// Where to go on, if there may be more.
    pub next: Option<ListPosition>,
}

/// What a call does to a schedule that it has read.
enum Change {
    Nothing,
    Progress(Box<Progress>),
    Everything(Box<Schedule>),
}

impl ScheduleService {
    /// The schedules of a tenant that still have something to deliver can have up
    /// to about `max_runs_per_day`. With the finished ones, there can be about
    /// `max_stored` of them.
    pub fn new(
        schedules: Arc<ScheduleStorage>,
        max_runs_per_day: usize,
        max_stored: usize,
        targets: Arc<Targets>,
        clock: Arc<dyn Clock>,
        random: Arc<Random>,
        metrics: Metrics,
    ) -> Self {
        Self {
            runs_per_day: Allowances::new(schedules.clone(), Counted::RunsPerDay, max_runs_per_day),
            stored: Allowances::new(schedules.clone(), Counted::Stored, max_stored),
            schedules,
            targets,
            clock,
            random,
            metrics,
        }
    }

    /// Creates a schedule. Repeating a call with the same client token returns
    /// the schedule that the first call created.
    pub async fn create(
        &self,
        tenant: Name,
        name: Name,
        request: Request,
        client_token: Option<ClientToken>,
    ) -> Result<Schedule, ServiceError> {
        request.check_limits()?;
        let url = &request.target.url;
        if let Some(problem) = self.targets.problem_with(&tenant, url).await? {
            // The target may have been removed, or its host blocked, since the
            // call that this one repeats.
            let token = client_token.as_ref();
            let repeated = self.find_repeated(&tenant, &name, &request, token).await?;
            return repeated.ok_or(ServiceError::Target(problem));
        }
        let now = self.clock.now();
        let first = match self.first_run(&request, now) {
            Ok(first) => first,
            // This may be a repeat of a call that arrived in time. Its caller
            // has to learn that the schedule exists.
            Err(closed) => {
                let token = client_token.as_ref();
                let refused = self.refuse_new(&tenant, &name, &request, token, closed.into());
                return refused.await;
            }
        };
        if let Some(too_many) = self.too_many_of(&tenant, &request).await? {
            let token = client_token.as_ref();
            let refused = self.refuse_new(&tenant, &name, &request, token, too_many);
            return refused.await;
        }
        let id = self.random.id();
        let schedule = Schedule::new(tenant, name, request, client_token, id, &first, now);
        match self.schedules.create(&schedule, now).await? {
            CreateOutcome::Created => Ok(schedule),
            CreateOutcome::Exists(existing) => {
                match_repeat(*existing, &schedule.request, schedule.client_token.as_ref())
            }
        }
    }

    /// Which limit keeps a tenant from having this schedule as well, if any.
    async fn too_many_of(
        &self,
        tenant: &Name,
        request: &Request,
    ) -> Result<Option<ServiceError>, StorageError> {
        let runs = request.timing.runs_per_day();
        if let Some(exceeded) = self.runs_per_day.take(tenant, runs).await? {
            return Ok(Some(ServiceError::TooManyRuns(exceeded)));
        }
        let exceeded = self.stored.take(tenant, 1).await?;
        Ok(exceeded.map(|_| ServiceError::TooManyStored))
    }

    /// Answers a create call that cannot have a new schedule, for the reason
    /// `refusal`. If the name is taken, the call would not have created one anyway,
    /// so it is answered like any other for that name.
    async fn refuse_new(
        &self,
        tenant: &Name,
        name: &Name,
        request: &Request,
        token: Option<&ClientToken>,
        refusal: ServiceError,
    ) -> Result<Schedule, ServiceError> {
        match self.schedules.get(tenant, name, self.clock.now()).await? {
            Some(stored) => match_repeat(stored.schedule, request, token),
            None => Err(refusal),
        }
    }

    /// The schedule that a create call would get if it repeats an earlier one.
    /// A repeated call is answered like the first, also if the service would
    /// refuse a new one now.
    async fn find_repeated(
        &self,
        tenant: &Name,
        name: &Name,
        request: &Request,
        token: Option<&ClientToken>,
    ) -> Result<Option<Schedule>, StorageError> {
        let stored = self.schedules.get(tenant, name, self.clock.now()).await?;
        Ok(stored.and_then(|stored| match_repeat(stored.schedule, request, token).ok()))
    }

    /// Picks the moment in the window, or in the minute, at which the first event fires.
    fn first_run(&self, request: &Request, now: Timestamp) -> Result<FirstRun, WindowError> {
        let fraction = self.random.fraction();
        match &request.timing {
            Timing::Once(window) => {
                window.check_open(now)?;
                Ok(FirstRun {
                    fire_at: window.fire_time(now, fraction),
                    delay: Duration::ZERO,
                    time: None,
                })
            }
            Timing::Recurring(recurrence) => recurrence.first_run(now, &request.zone, fraction),
        }
    }

    /// Shows a tenant one of its schedules, and how far the service has got
    /// with it.
    pub async fn get(&self, tenant: &Name, name: &Name) -> Result<Schedule, ServiceError> {
        self.schedules
            .get(tenant, name, self.clock.now())
            .await?
            .map(|stored| stored.schedule)
            .ok_or(ServiceError::NotFound)
    }

    /// Gives a schedule another request, which replaces all of the old one.
    /// Repeating the call changes nothing further.
    ///
    /// If the timing stays the same, except perhaps for its end, the present run
    /// goes on, and its retries follow the new request. Otherwise the new timing
    /// starts at once.
    pub async fn update(
        &self,
        tenant: &Name,
        name: &Name,
        request: Request,
    ) -> Result<Schedule, ServiceError> {
        request.check_limits()?;
        let url = &request.target.url;
        if let Some(problem) = self.targets.problem_with(tenant, url).await? {
            // As for a create call.
            let stored = self.schedules.get(tenant, name, self.clock.now()).await?;
            return stored
                .map(|stored| stored.schedule)
                .filter(|schedule| is_repeated_update(schedule, &request))
                .ok_or(ServiceError::Target(problem));
        }
        self.change(tenant, name, |current, now| {
            if is_repeated_update(current, &request) {
                return Ok(Change::Nothing);
            }
            current.check_update().map_err(ServiceError::CannotUpdate)?;
            let updated = if current.has_timing_of(&request) {
                current.with_request(request.clone())?
            } else {
                let first = self.first_run(&request, now)?;
                current.with_timing(request.clone(), &first, now)
            };
            Ok(Change::Everything(Box::new(updated)))
        })
        .await
    }

    /// Lists schedules of a tenant without their inputs. Those that have
    /// finished are listed for as long as they are kept.
    pub async fn list(
        &self,
        tenant: &Name,
        listed: &Listed,
        limit: usize,
        after: Option<&ListPosition>,
    ) -> Result<SchedulePage, ServiceError> {
        let now = self.clock.now();
        let page = self.schedules.list(tenant, now, listed, limit, after);
        Ok(page.await?)
    }

    /// Cancels a schedule. If this succeeds, no attempt starts afterward.
    ///
    /// One that runs once cannot be canceled while it is being delivered. A
    /// recurring one can, and then the attempt in progress is its last.
    pub async fn cancel(&self, tenant: &Name, name: &Name) -> Result<Schedule, ServiceError> {
        self.end(tenant, name, Transition::Cancel).await
    }

    /// Stops some of the schedules of a tenant, whatever they are doing: those
    /// after the position `after`. Attempts in progress may still arrive.
    ///
    /// The tenant must have none of the `keys` any more. Otherwise a program of it
    /// that goes on would undo this, and the operator might not notice.
    pub async fn stop_some(
        &self,
        keys: &ApiKeys,
        tenant: &Name,
        after: Option<&ListPosition>,
    ) -> Result<Stopped, ServiceError> {
        if keys.has_any(tenant) {
            return Err(ServiceError::TenantHasKeys);
        }
        let page = self
            .list(tenant, &Listed::All, STOPPED_PER_CALL, after)
            .await?;
        let mut unfinished = page.schedules;
        unfinished.retain(|schedule| schedule.progress.finished_at().is_none());
        let mut count = 0;
        for schedules in unfinished.chunks(STOPS_AT_ONCE) {
            let stops = schedules
                .iter()
                .map(|schedule| self.end(tenant, &schedule.name, Transition::Stop));
            for stopped in join_all(stops).await {
                match stopped {
                    Ok(_) => count += 1,
                    // It has ended by itself since it was listed.
                    Err(ServiceError::CannotCancel(_) | ServiceError::NotFound) => {}
                    // Returning this would keep all later ones from being
                    // stopped. No server can deliver this one either.
                    Err(ServiceError::Internal(error)) => {
                        tracing::error!(%error, "could not stop a schedule");
                    }
                    Err(error) => return Err(error),
                }
            }
        }
        Ok(Stopped {
            count,
            next: page.next,
        })
    }

    /// What canceling by a tenant and stopping by an operator have in common.
    async fn end(
        &self,
        tenant: &Name,
        name: &Name,
        transition: Transition,
    ) -> Result<Schedule, ServiceError> {
        self.change(tenant, name, |current, now| {
            let ended = current
                .apply(transition.clone(), now)
                .map_err(ServiceError::CannotCancel)?
                .progress;
            Ok(if ended == current.progress {
                Change::Nothing
            } else {
                Change::Progress(Box::new(ended))
            })
        })
        .await
    }

    /// Reads a schedule, asks `decide` what to change, and stores that. Starts
    /// again if something else changes the schedule in between.
    async fn change(
        &self,
        tenant: &Name,
        name: &Name,
        decide: impl Fn(&Schedule, Timestamp) -> Result<Change, ServiceError>,
    ) -> Result<Schedule, ServiceError> {
        let mut allowed = 0;
        for _ in 0..CHANGE_ATTEMPTS {
            let stored = self
                .schedules
                .get(tenant, name, self.clock.now())
                .await?
                .ok_or(ServiceError::NotFound)?;
            // The time is taken after the read, which may have been slow.
            // Otherwise the schedule could seem to have been canceled before
            // an attempt that the read already shows.
            let now = self.clock.now();
            let result = match decide(&stored.schedule, now)? {
                Change::Nothing => return Ok(stored.schedule),
                Change::Progress(progress) => {
                    let updated = self.schedules.update(&stored, *progress).await;
                    updated.map(|updated| updated.schedule)
                }
                Change::Everything(updated) => {
                    let before = stored.schedule.request.timing.runs_per_day();
                    let more = updated.request.timing.runs_per_day().saturating_sub(before);
                    if more > allowed {
                        let exceeded = self.runs_per_day.take(tenant, more - allowed).await?;
                        if let Some(exceeded) = exceeded {
                            return Err(ServiceError::TooManyRuns(exceeded));
                        }
                        allowed = more;
                    }
                    let replaced = self.schedules.replace(&stored, &updated, now).await;
                    // Without an answer, the update may have been stored all the
                    // same. A repeat of the call would then have nothing to
                    // report. If it was not stored, a run can be counted twice.
                    if matches!(replaced, Ok(()) | Err(StorageError::Unavailable(_))) {
                        self.report_left_out(&stored.schedule, &updated, now);
                    }
                    replaced.map(|()| *updated)
                }
            };
            match result {
                Err(StorageError::Conflict) => {}
                result => return Ok(result?),
            }
        }
        Err(StorageError::Conflict.into())
    }

    /// Without this, nobody could tell later why a run did not take place.
    fn report_left_out(&self, before: &Schedule, updated: &Schedule, now: Timestamp) {
        let count = before.left_out_by_update(updated, now);
        if count > 0 {
            self.metrics.runs_left_out(LeftOut::Update, count);
            tracing::info!(
                tenant = %before.tenant,
                schedule = %before.name,
                count,
                "an update left out runs that had not started"
            );
        }
    }
}

/// Whether an update may be a repeat of one that did succeed. The event may have
/// been delivered since. A canceled one will never be.
fn is_repeated_update(current: &Schedule, request: &Request) -> bool {
    let is_canceled = matches!(current.progress.state, State::Canceled { .. });
    current.request == *request && !is_canceled
}

/// Decides whether a create call for an existing schedule is a repeat of the
/// call that created it.
fn match_repeat(
    existing: Schedule,
    request: &Request,
    client_token: Option<&ClientToken>,
) -> Result<Schedule, ServiceError> {
    if client_token.is_none() || existing.client_token.as_ref() != client_token {
        Err(ServiceError::NameTaken)
    } else if existing.request != *request {
        Err(ServiceError::TokenReused)
    } else {
        Ok(existing)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::time::UNIX_EPOCH;

    use kv::MemoryStore;

    use super::*;
    use crate::delivery::{AllowedAddresses, TargetNotAllowed, TargetPolicy};
    use crate::domain::{
        Claim, HostAccess, KeyHash, MAX_AGE_SECONDS, MAX_INPUT_BYTES, MAX_RETRIES, MAX_URL_LENGTH,
        Recurrence, RegisteredTarget, Registration, State,
    };
    use crate::host_rules::HostRules;
    use crate::storage::{
        ApiKeyStorage, HostRuleStorage, TargetStorage, Trouble, TroubledStore, table_schema,
    };
    use crate::test_support::{name, name as test_name, seconds, test_request, test_targets_with};

    struct ManualClock(Mutex<Timestamp>);

    impl ManualClock {
        fn set(&self, now: Timestamp) {
            *self.0.lock().unwrap() = now;
        }
    }

    impl Clock for ManualClock {
        fn now(&self) -> Timestamp {
            *self.0.lock().unwrap()
        }
    }

    /// Few enough to reach, and enough for a server not to count every time.
    const MAX_RUNS_PER_DAY: usize = 320;
    const MAX_STORED: usize = 400;

    struct Fixture {
        clock: Arc<ManualClock>,
        store: Arc<TroubledStore>,
        schedules: Arc<ScheduleStorage>,
        metrics: Metrics,
        service: ScheduleService,
    }

    impl Fixture {
        /// Events can go to any target.
        fn new() -> Self {
            Self::with_targets_required(false)
        }

        fn with_targets_required(is_required: bool) -> Self {
            Self::with(TargetPolicy::with(AllowedAddresses::Any), is_required)
        }

        fn with(policy: Arc<TargetPolicy>, is_required: bool) -> Self {
            let clock = Arc::new(ManualClock(Mutex::new(seconds(0))));
            let store = MemoryStore::new(table_schema("test")).with_clock(|| UNIX_EPOCH);
            let store = Arc::new(TroubledStore::new(store));
            let retention = Duration::from_secs(1000);
            let schedules = Arc::new(ScheduleStorage::new(store.clone(), retention));
            let random = Arc::new(Random::from_seed(1));
            let metrics = Metrics::new().unwrap();
            let targets = Arc::new(test_targets_with(policy, store.clone(), is_required));
            let service = ScheduleService::new(
                schedules.clone(),
                MAX_RUNS_PER_DAY,
                MAX_STORED,
                targets,
                clock.clone(),
                random,
                metrics.clone(),
            );
            Self {
                clock,
                store,
                schedules,
                metrics,
                service,
            }
        }

        async fn create(&self, start: i64, token: Option<&str>) -> Result<Schedule, ServiceError> {
            let request = test_request(seconds(start));
            let token = token.map(|token| token.to_owned().try_into().unwrap());
            self.service
                .create(name("acme"), name("a"), request, token)
                .await
        }

        async fn cancel(&self) -> Result<Schedule, ServiceError> {
            self.service.cancel(&name("acme"), &name("a")).await
        }

        async fn apply(&self, transition: Transition) {
            let now = self.clock.now();
            let stored = self
                .schedules
                .get(&name("acme"), &name("a"), now)
                .await
                .unwrap()
                .unwrap();
            let next = stored.schedule.apply(transition, now).unwrap();
            self.schedules.update(&stored, next.progress).await.unwrap();
        }
    }

    #[tokio::test]
    async fn creates_a_schedule_that_fires_in_its_window() {
        let fixture = Fixture::new();
        let created = fixture.create(1000, None).await.unwrap();
        assert!((seconds(1000)..=seconds(1060)).contains(&created.first_fire_at));
        assert_eq!(created.progress.due_at(), Some(created.first_fire_at));
        let found = fixture.service.get(&name("acme"), &name("a")).await;
        assert_eq!(found, Ok(created));
    }

    /// The service refuses it by itself, whoever calls.
    #[tokio::test]
    async fn a_request_beyond_a_limit_is_refused() {
        let fixture = Fixture::new();
        let (tenant, a, b) = (name("acme"), name("a"), name("b"));
        let create = async |name: &Name, request: &Request| {
            let create =
                fixture
                    .service
                    .create(tenant.clone(), name.clone(), request.clone(), None);
            create.await
        };
        let update = async |request: &Request| {
            let update = fixture.service.update(&tenant, &a, request.clone());
            update.await
        };
        let with_url_length = |request: &mut Request, length| {
            let mut url = "https://example.com/".to_owned();
            url.push_str(&"x".repeat(length - url.len()));
            request.target.url = url.parse().unwrap();
        };
        let (shortest, longest) = MAX_AGE_SECONDS.into_inner();

        let mut largest = test_request(seconds(1000));
        largest.retry.max_retries = MAX_RETRIES;
        largest.retry.max_age_seconds = longest;
        largest.target.input = "x".repeat(MAX_INPUT_BYTES);
        with_url_length(&mut largest, MAX_URL_LENGTH);
        create(&a, &largest).await.unwrap();
        let mut accepted = largest.clone();
        accepted.retry.max_age_seconds = shortest;
        update(&accepted).await.unwrap();

        let refuse = async |change: &dyn Fn(&mut Request), error| {
            let mut request = largest.clone();
            change(&mut request);
            let refused = Err(ServiceError::Request(error));
            assert_eq!(create(&b, &request).await, refused);
            assert_eq!(update(&request).await, refused);
        };
        let age = RequestError::AgeOutOfRange;
        refuse(&|r| r.retry.max_retries += 1, RequestError::TooManyRetries).await;
        refuse(&|r| r.retry.max_age_seconds = longest + 1, age).await;
        refuse(&|r| r.retry.max_age_seconds = shortest - 1, age).await;
        refuse(&|r| r.target.input.push('x'), RequestError::InputTooLong).await;
        let long_url = |r: &mut Request| with_url_length(r, MAX_URL_LENGTH + 1);
        refuse(&long_url, RequestError::UrlTooLong).await;

        let found = fixture.service.get(&tenant, &b).await;
        assert_eq!(found, Err(ServiceError::NotFound));
        let kept = fixture.service.get(&tenant, &a).await.unwrap();
        assert_eq!(kept.request, accepted);
    }

    /// Here, too, no other code has to check it first.
    #[tokio::test]
    async fn a_schedule_needs_a_target_that_the_tenant_has_confirmed() {
        let fixture = Fixture::with_targets_required(true);
        let (tenant, a) = (name("acme"), name("a"));
        let refused = Err(ServiceError::Target(TargetProblem::NotRegistered));
        assert_eq!(fixture.create(1000, Some("t")).await, refused);
        let found = fixture.service.get(&tenant, &a).await;
        assert_eq!(found, Err(ServiceError::NotFound));

        let targets = TargetStorage::new(fixture.store.clone());
        let confirmed = RegisteredTarget {
            url: test_request(seconds(0)).target.url,
            created_at: seconds(0),
            state: Registration::Confirmed,
        };
        let put = targets.put_unless_confirmed(&tenant, &confirmed);
        put.await.unwrap();
        let created = fixture.create(1000, Some("t")).await.unwrap();

        let mut elsewhere = test_request(seconds(1000));
        elsewhere.target.url = "https://example.com/other".parse().unwrap();
        let update = async |request: &Request| {
            let update = fixture.service.update(&tenant, &a, request.clone());
            update.await
        };
        assert_eq!(update(&elsewhere).await, refused);
        assert_eq!(fixture.service.get(&tenant, &a).await, Ok(created.clone()));

        // Without the target, calls that were accepted can only be repeated.
        targets.remove(&tenant, &confirmed.url).await.unwrap();
        assert_eq!(fixture.create(1000, Some("t")).await, Ok(created.clone()));
        assert_eq!(fixture.create(1000, None).await, refused);
        assert_eq!(update(&test_request(seconds(1000))).await, Ok(created));
        assert_eq!(update(&test_request(seconds(2000))).await, refused);
    }

    /// The rules for URLs and the rules of the operator hold here, whoever calls.
    #[tokio::test]
    async fn a_schedule_needs_a_url_that_events_can_go_to() {
        let store = Arc::new(MemoryStore::new(table_schema("test")));
        let clock = Arc::new(ManualClock(Mutex::new(seconds(0))));
        let random = Arc::new(Random::from_seed(1));
        let rules = HostRules::load(HostRuleStorage::new(store), clock, random).await;
        let rules = rules.unwrap();
        let policy = TargetPolicy {
            addresses: AllowedAddresses::Public,
            blocked_addresses: Vec::new(),
            hosts: rules.known(),
            only_allowed_hosts: false,
        };
        let fixture = Fixture::with(Arc::new(policy), false);
        let (tenant, a) = (name("acme"), name("a"));
        let created = fixture.create(1000, Some("t")).await.unwrap();
        let refused = |reason| Err(ServiceError::Target(TargetProblem::NotAllowed(reason)));
        let update = async |request: Request| fixture.service.update(&tenant, &a, request).await;

        for (url, reason) in [
            ("http://example.com/", TargetNotAllowed::Scheme),
            ("https://user@example.com/", TargetNotAllowed::Credentials),
            ("https://*.example.com/", TargetNotAllowed::InvalidHost),
            ("https://10.0.0.1/", TargetNotAllowed::Address),
        ] {
            let mut request = test_request(seconds(1000));
            request.target.url = url.parse().unwrap();
            assert_eq!(update(request.clone()).await, refused(reason.clone()));
            let create = fixture
                .service
                .create(tenant.clone(), name("b"), request, None);
            assert_eq!(create.await, refused(reason));
        }

        let host = "example.com".try_into().unwrap();
        rules.set(host, HostAccess::Blocked).await.unwrap();
        // Calls that were accepted before can only be repeated.
        assert_eq!(fixture.create(1000, Some("t")).await, Ok(created.clone()));
        let blocked = refused(TargetNotAllowed::Host);
        assert_eq!(fixture.create(1000, None).await, blocked);
        assert_eq!(update(test_request(seconds(1000))).await, Ok(created));
        assert_eq!(update(test_request(seconds(2000))).await, blocked);
        let found = fixture.service.get(&tenant, &name("b")).await;
        assert_eq!(found, Err(ServiceError::NotFound));
    }

    #[tokio::test]
    async fn repeating_a_create_call_returns_the_first_result() {
        let fixture = Fixture::new();
        let first = fixture.create(1000, Some("t")).await.unwrap();
        assert_eq!(fixture.create(1000, Some("t")).await, Ok(first));
    }

    #[tokio::test]
    async fn a_repeat_is_recognized_after_the_window_has_closed() {
        let fixture = Fixture::new();
        let first = fixture.create(1000, Some("t")).await.unwrap();
        fixture.clock.set(seconds(5000));
        assert_eq!(fixture.create(1000, Some("t")).await, Ok(first));
    }

    #[tokio::test]
    async fn a_repeat_does_not_revive_a_canceled_schedule() {
        let fixture = Fixture::new();
        fixture.create(1000, Some("t")).await.unwrap();
        let canceled = fixture.cancel().await.unwrap();
        assert_eq!(fixture.create(1000, Some("t")).await, Ok(canceled));
    }

    #[tokio::test]
    async fn a_token_cannot_be_reused_for_something_else() {
        let fixture = Fixture::new();
        fixture.create(1000, Some("t")).await.unwrap();
        assert_eq!(
            fixture.create(2000, Some("t")).await,
            Err(ServiceError::TokenReused)
        );
    }

    #[tokio::test]
    async fn a_name_is_taken_for_other_callers() {
        let fixture = Fixture::new();
        fixture.create(1000, None).await.unwrap();
        for token in [None, Some("t")] {
            assert_eq!(
                fixture.create(1000, token).await,
                Err(ServiceError::NameTaken)
            );
        }
    }

    #[tokio::test]
    async fn a_closed_window_is_an_error() {
        let fixture = Fixture::new();
        fixture.clock.set(seconds(5000));
        assert_eq!(
            fixture.create(1000, None).await,
            Err(ServiceError::Window(WindowError::Closed))
        );
    }

    #[tokio::test]
    async fn canceling_twice_gives_the_same_answer() {
        let fixture = Fixture::new();
        fixture.create(1000, None).await.unwrap();
        let first = fixture.cancel().await.unwrap();
        assert_eq!(first.progress.state, State::Canceled { at: seconds(0) });
        fixture.clock.set(seconds(10));
        assert_eq!(fixture.cancel().await, Ok(first));
    }

    #[tokio::test]
    async fn a_schedule_being_delivered_cannot_be_canceled() {
        let fixture = Fixture::new();
        fixture.create(1000, None).await.unwrap();
        fixture.clock.set(seconds(1100));
        let until = seconds(1200);
        fixture
            .apply(Transition::Claim(Claim {
                until,
                claim_id: "claim".to_owned().into(),
                was_paused: false,
            }))
            .await;
        assert_eq!(
            fixture.cancel().await,
            Err(ServiceError::CannotCancel(Refusal::DeliveryInProgress))
        );
    }

    #[tokio::test]
    async fn a_missing_schedule_is_not_found() {
        let fixture = Fixture::new();
        assert_eq!(fixture.cancel().await, Err(ServiceError::NotFound));
        let found = fixture.service.get(&name("acme"), &name("a")).await;
        assert_eq!(found, Err(ServiceError::NotFound));
    }

    /// The first run depends on when a call arrives, and that must not make a
    /// repeat look like another request.
    #[tokio::test]
    async fn repeating_a_call_for_a_recurring_schedule_returns_the_first_result() {
        let fixture = Fixture::new();
        let create = async |rule: &str, name: &str| {
            let mut request = test_request(seconds(0));
            request.timing = Timing::Recurring(Recurrence {
                rule: rule.to_owned().try_into().unwrap(),
                start: None,
                end: None,
                window_minutes: 0,
            });
            let (tenant, name) = (test_name("acme"), test_name(name));
            let token = Some("t".to_owned().try_into().unwrap());
            fixture.service.create(tenant, name, request, token).await
        };
        fixture.clock.set(seconds(30));
        let rate = create("rate(5 minutes)", "rate").await.unwrap();
        let cron = create("cron(0 * * * ? *)", "cron").await.unwrap();
        assert_eq!(rate.first_fire_at, seconds(30));
        assert!((seconds(3600)..=seconds(3630)).contains(&cron.first_fire_at));
        fixture.clock.set(seconds(5000));
        assert_eq!(create("rate(5 minutes)", "rate").await, Ok(rate));
        assert_eq!(create("cron(0 * * * ? *)", "cron").await, Ok(cron));
        let never = create("cron(0 0 30 2 ? *)", "never").await;
        assert_eq!(never, Err(ServiceError::Window(WindowError::NeverRuns)));
    }

    impl Fixture {
        async fn update(&self, change: impl Fn(&mut Request)) -> Result<Schedule, ServiceError> {
            let mut request = test_request(seconds(1000));
            change(&mut request);
            self.service
                .update(&name("acme"), &name("a"), request)
                .await
        }

        async fn get(&self) -> Schedule {
            let found = self.service.get(&name("acme"), &name("a")).await;
            found.unwrap()
        }
    }

    fn claim(until: i64) -> Transition {
        Transition::Claim(Claim {
            until: seconds(until),
            claim_id: "claim".to_owned().into(),
            was_paused: false,
        })
    }

    #[tokio::test]
    async fn an_update_replaces_the_request() {
        let fixture = Fixture::new();
        let created = fixture.create(1000, Some("t")).await.unwrap();
        fixture.clock.set(seconds(10));
        for input in ["small", &"large".repeat(2000), "small again"] {
            let change = |request: &mut Request| request.target.input = input.to_owned();
            let updated = fixture.update(change).await.unwrap();
            assert_eq!(updated.request.target.input, input);
            assert_eq!(updated.progress, created.progress);
            assert_eq!(updated.first_fire_at, created.first_fire_at);
            assert_eq!(updated.id, created.id);
            assert_eq!(fixture.get().await, updated);
            // As if the answer was lost.
            assert_eq!(fixture.update(change).await, Ok(updated));
        }
        // The schedule is not what this call asked for any more.
        let late = fixture.create(1000, Some("t")).await;
        assert_eq!(late, Err(ServiceError::NameTaken));
    }

    #[tokio::test]
    async fn an_update_can_move_an_event() {
        let fixture = Fixture::new();
        let created = fixture.create(1000, None).await.unwrap();
        fixture.clock.set(seconds(10));
        let timing = test_request(seconds(2000)).timing;
        let updated = fixture
            .update(|request| request.timing = timing.clone())
            .await
            .unwrap();
        assert!(updated.first_fire_at >= seconds(2000));
        assert_eq!(updated.progress.due_at(), Some(updated.first_fire_at));
        assert_eq!(updated.created_at, created.created_at);
        assert_eq!(fixture.get().await, updated);

        fixture.clock.set(seconds(1500));
        let too_late = fixture.update(|_| {}).await;
        assert_eq!(too_late, Err(ServiceError::Window(WindowError::Closed)));
    }

    /// The window is long, so the time of the run has come and it has not started.
    #[tokio::test]
    async fn only_an_update_of_other_times_than_the_end_leaves_out_a_run() {
        let request = |rule: &str, end: Option<i64>| {
            let mut request = test_request(seconds(0));
            request.timing = Timing::Recurring(Recurrence {
                rule: rule.to_owned().try_into().unwrap(),
                start: None,
                end: end.map(seconds),
                window_minutes: 50,
            });
            request
        };
        for rule in ["cron(0 * * * ? *)", "rate(1 hour)"] {
            let fixture = Fixture::new();
            let update = async |request| {
                let (tenant, name) = (test_name("acme"), test_name("a"));
                fixture.service.update(&tenant, &name, request).await
            };
            let (tenant, name) = (test_name("acme"), test_name("a"));
            let created = fixture
                .service
                .create(tenant, name, request(rule, None), None);
            let created = created.await.unwrap();
            fixture.clock.set(seconds(1));
            for end in [Some(100_000), Some(0), None] {
                let updated = update(request(rule, end)).await.unwrap();
                assert_eq!(updated.progress, created.progress);
                assert_eq!(updated.first_fire_at, created.first_fire_at);
                assert_eq!(updated.timing_since, created.timing_since);
            }
            let too_early = update(request(rule, Some(-1))).await;
            assert_eq!(too_early, Err(ServiceError::Window(WindowError::NeverRuns)));
            assert!(!fixture.metrics.render().unwrap().contains("left_out"));

            let updated = update(request("cron(30 * * * ? *)", None)).await.unwrap();
            assert_eq!(updated.time(), seconds(1800));
            let text = fixture.metrics.render().unwrap();
            assert!(text.contains(r#"cron_runs_left_out_total{reason="update"} 1"#));
        }
    }

    #[tokio::test]
    async fn a_run_that_an_update_leaves_out_is_counted_even_if_the_answer_is_lost() {
        let fixture = Fixture::new();
        let request = |minute: u32| {
            let mut request = test_request(seconds(0));
            request.timing = Timing::Recurring(Recurrence {
                rule: format!("cron({minute} * * * ? *)").try_into().unwrap(),
                start: None,
                end: None,
                window_minutes: 50,
            });
            request
        };
        let (tenant, name) = (test_name("acme"), test_name("a"));
        let created = fixture
            .service
            .create(tenant.clone(), name.clone(), request(0), None);
        created.await.unwrap();
        fixture.clock.set(seconds(1));
        let update = async || {
            let updated = fixture.service.update(&tenant, &name, request(30));
            updated.await.map(|schedule| schedule.time())
        };
        fixture.store.set(Trouble::UpdatesLoseTheirAnswers);
        assert!(matches!(update().await, Err(ServiceError::Unavailable(_))));
        fixture.store.set(Trouble::None);
        assert_eq!(update().await, Ok(seconds(1800)));
        let text = fixture.metrics.render().unwrap();
        assert!(text.contains(r#"cron_runs_left_out_total{reason="update"} 1"#));
    }

    #[tokio::test]
    async fn what_has_started_or_finished_cannot_be_updated() {
        let fixture = Fixture::new();
        let change = |request: &mut Request| request.target.input = "new".to_owned();
        assert_eq!(fixture.update(change).await, Err(ServiceError::NotFound));
        fixture.create(1000, None).await.unwrap();
        fixture.clock.set(seconds(1100));
        fixture.apply(claim(1200)).await;
        let refused = |refusal| Err(ServiceError::CannotUpdate(refusal));
        let update = fixture.update(change).await;
        assert_eq!(update, refused(Refusal::DeliveryInProgress));

        fixture.apply(Transition::Accept).await;
        assert_eq!(fixture.update(change).await, refused(Refusal::Finished));
        // A repeat of an update whose event was delivered in the meantime.
        assert_eq!(fixture.update(|_| {}).await, Ok(fixture.get().await));
    }

    #[tokio::test]
    async fn a_canceled_schedule_cannot_be_updated_even_to_what_it_was() {
        let fixture = Fixture::new();
        fixture.create(1000, None).await.unwrap();
        fixture.cancel().await.unwrap();
        let update = fixture.update(|_| {}).await;
        assert_eq!(update, Err(ServiceError::CannotUpdate(Refusal::Finished)));
    }

    #[tokio::test]
    async fn stopping_ends_every_schedule_of_the_tenant_and_no_other() {
        let (fixture, acme) = (Fixture::new(), name("acme"));
        let keys = fixture.keys().await;
        // Those of other tenants do not matter.
        let others = keys.add(KeyHash::of("globex"), name("globex")).await;
        assert!(others.is_ok());
        let create = async |tenant: &str, schedule: &str| {
            let request = test_request(seconds(1000));
            let (tenant, schedule) = (name(tenant), name(schedule));
            let created = fixture.service.create(tenant, schedule, request, None);
            created.await.unwrap();
        };
        create("globex", "a").await;
        create("acme", "a").await;
        for index in 0..STOPPED_PER_CALL + 20 {
            create("acme", &format!("s{index}")).await;
        }
        fixture.clock.set(seconds(1100));
        // An event that is being delivered. Canceling it would be refused.
        fixture.apply(claim(1200)).await;
        fixture.service.cancel(&acme, &name("s3")).await.unwrap();

        let (mut count, mut calls, mut next) = (0, 0, None);
        loop {
            let stopped = fixture.service.stop_some(&keys, &acme, next.as_ref());
            let stopped = stopped.await.unwrap();
            (count, calls, next) = (count + stopped.count, calls + 1, stopped.next);
            if next.is_none() {
                break;
            }
        }
        assert_eq!(count, STOPPED_PER_CALL + 20);
        assert!(calls <= 3, "{calls}");
        let page = fixture.service.list(&acme, &Listed::All, 500, None);
        for schedule in page.await.unwrap().schedules {
            let state = &schedule.progress.state;
            assert!(matches!(state, State::Canceled { .. }), "{schedule:?}");
        }
        let again = fixture.service.stop_some(&keys, &acme, None).await;
        assert_eq!(again.unwrap().count, 0);
        let other = fixture.service.get(&name("globex"), &name("a")).await;
        assert!(other.unwrap().progress.due_at().is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn the_schedules_of_a_tenant_cannot_have_more_runs_than_its_limit() {
        let fixture = Fixture::new();
        let create = async |tenant: &str, index: usize| {
            let schedule = name(&format!("s{index}"));
            let token = format!("t{index}").try_into().ok();
            let request = test_request(seconds(1000));
            let created = fixture
                .service
                .create(name(tenant), schedule, request, token);
            created.await.map(|schedule| schedule.id)
        };
        let mut ids = Vec::new();
        for index in 0..MAX_RUNS_PER_DAY {
            ids.push(create("acme", index).await.unwrap());
        }
        let refused = Err(ServiceError::TooManyRuns(Exceeded {
            total: MAX_RUNS_PER_DAY,
            more: 1,
            limit: MAX_RUNS_PER_DAY,
        }));
        assert_eq!(create("acme", MAX_RUNS_PER_DAY).await, refused);
        // A repeated call creates nothing, so it gets its answer.
        assert_eq!(create("acme", 3).await, Ok(ids[3].clone()));
        assert!(create("other", 100).await.is_ok());

        let canceled = fixture.service.cancel(&name("acme"), &name("s3")).await;
        assert!(canceled.is_ok());
        // The server does not count again for every call that it refuses.
        assert_eq!(create("acme", MAX_RUNS_PER_DAY).await, refused);
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert!(create("acme", MAX_RUNS_PER_DAY).await.is_ok());
    }

    /// A program of the tenant could go on creating schedules.
    #[tokio::test]
    async fn a_tenant_with_an_api_key_cannot_be_stopped() {
        let fixture = Fixture::new();
        let keys = fixture.keys().await;
        fixture.create(1000, None).await.unwrap();
        let (acme, hash) = (name("acme"), KeyHash::of("key"));
        keys.add(hash, acme.clone()).await.unwrap();
        let stopped = fixture.service.stop_some(&keys, &acme, None).await;
        assert_eq!(stopped, Err(ServiceError::TenantHasKeys));
        let schedule = fixture.service.get(&acme, &name("a")).await.unwrap();
        assert!(schedule.progress.finished_at().is_none());

        keys.remove(&hash).await.unwrap();
        let stopped = fixture.service.stop_some(&keys, &acme, None).await;
        assert_eq!(stopped.unwrap().count, 1);
    }

    impl Fixture {
        /// The API keys in the same store.
        async fn keys(&self) -> ApiKeys {
            let storage = ApiKeyStorage::new(self.store.clone());
            let random = Arc::new(Random::from_seed(1));
            ApiKeys::load(storage, self.clock.clone(), random)
                .await
                .unwrap()
        }

        /// Creates a schedule of the tenant `acme` that runs every so many minutes.
        async fn create_every(&self, minutes: usize, text: &str) -> Result<(), ServiceError> {
            let request = every(minutes);
            let created = self
                .service
                .create(name("acme"), name(text), request, None)
                .await;
            created.map(|_| ())
        }
    }

    fn every(minutes: usize) -> Request {
        let mut request = test_request(seconds(1000));
        request.timing = Timing::Recurring(Recurrence {
            rule: format!("rate({minutes} minutes)").try_into().unwrap(),
            start: None,
            end: None,
            window_minutes: 0,
        });
        request
    }

    fn too_many_runs(total: usize, more: usize) -> ServiceError {
        ServiceError::TooManyRuns(Exceeded {
            total,
            more,
            limit: MAX_RUNS_PER_DAY,
        })
    }

    /// The limit is 320 runs a day.
    #[tokio::test(start_paused = true)]
    async fn a_frequent_schedule_counts_for_all_runs_of_a_day() {
        let fixture = Fixture::new();
        assert_eq!(fixture.create_every(10, "a").await, Ok(()));
        assert_eq!(fixture.create_every(10, "b").await, Ok(()));
        let refused = Err(too_many_runs(288, 144));
        assert_eq!(fixture.create_every(10, "c").await, refused);
        // What is refused does not count, and there is room for something smaller.
        assert_eq!(fixture.create_every(45, "d").await, Ok(()));
        let refused = Err(too_many_runs(320, 1));
        assert_eq!(fixture.create_every(24 * 60, "e").await, refused);
        // A name that is taken is the better reason.
        let refused = Err(ServiceError::NameTaken);
        assert_eq!(fixture.create_every(24 * 60, "a").await, refused);
    }

    #[tokio::test(start_paused = true)]
    async fn an_update_cannot_add_more_runs_than_the_limit() {
        let fixture = Fixture::new();
        fixture.create_every(10, "a").await.unwrap();
        fixture.create_every(60, "b").await.unwrap();
        let update = async |minutes: usize| {
            let (acme, b) = (name("acme"), name("b"));
            let updated = fixture.service.update(&acme, &b, every(minutes)).await;
            updated.map(|_| ())
        };
        assert_eq!(update(5).await, Err(too_many_runs(168, 264)));
        let b = fixture.service.get(&name("acme"), &name("b")).await;
        assert_eq!(b.unwrap().request, every(60));

        // Only what comes on top has to fit, and repeating the call adds nothing.
        for _ in 0..10 {
            assert_eq!(update(30).await, Ok(()));
        }
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(update(24 * 60).await, Ok(()));
        assert_eq!(fixture.create_every(10, "c").await, Ok(()));
    }

    /// Callers reach any of the servers.
    #[tokio::test(start_paused = true)]
    async fn servers_see_the_runs_that_others_have_allowed() {
        let servers = [Fixture::new(), Fixture::new()];
        let [first, second] = servers;
        let second = ScheduleService {
            schedules: first.schedules.clone(),
            runs_per_day: Allowances::new(
                first.schedules.clone(),
                Counted::RunsPerDay,
                MAX_RUNS_PER_DAY,
            ),
            ..second.service
        };
        first.create_every(5, "a").await.unwrap();
        let created = second.create(name("acme"), name("b"), every(10), None);
        assert_eq!(created.await, Err(too_many_runs(288, 144)));
    }

    /// An index shows a new schedule only after a moment. Until then, the server has
    /// to go by what it has allowed itself.
    #[tokio::test(start_paused = true)]
    async fn many_calls_at_once_cannot_go_over_the_limit() {
        let fixture = Fixture::new();
        fixture.store.set(Trouble::IndexesAreBehind);
        let names: Vec<_> = (0..50).map(|index| format!("s{index}")).collect();
        let calls = names.iter().map(|name| fixture.create_every(30, name));
        let results = join_all(calls).await;
        let created = results.iter().filter(|result| result.is_ok()).count();
        assert_eq!(created, 6);
    }

    /// Finished schedules take up room too, and nothing else would limit them.
    #[tokio::test(start_paused = true)]
    async fn a_tenant_cannot_fill_the_store_with_finished_schedules() {
        let fixture = Fixture::new();
        let (acme, request) = (name("acme"), test_request(seconds(1000)));
        let create = async |index: usize| {
            let schedule = name(&format!("s{index}"));
            let token = format!("t{index}").try_into().ok();
            let created = fixture
                .service
                .create(acme.clone(), schedule, request.clone(), token);
            created.await.map(|schedule| schedule.name)
        };
        for index in 0..MAX_STORED {
            let created = create(index).await.unwrap();
            let canceled = fixture.service.cancel(&acme, &created).await;
            assert!(canceled.is_ok(), "{index}");
            // The server notices a little later that there is room for more runs.
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        assert_eq!(create(MAX_STORED).await, Err(ServiceError::TooManyStored));
        // A repeated call creates nothing.
        assert!(create(3).await.is_ok());
    }

    /// Most tenants have a few schedules, and their calls should not get slower.
    #[tokio::test]
    async fn the_first_schedules_of_a_tenant_are_not_counted() {
        let fixture = Fixture::new();
        fixture.store.set(Trouble::IndexQueriesFail);
        for index in 0..=MAX_RUNS_PER_DAY / 10 {
            let schedule = name(&format!("s{index}"));
            let request = test_request(seconds(1000));
            let created = fixture
                .service
                .create(name("acme"), schedule, request, None);
            let needs_a_count = index == MAX_RUNS_PER_DAY / 10;
            assert_eq!(created.await.is_err(), needs_a_count, "{index}");
        }
    }
}
