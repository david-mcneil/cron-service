//! The operations that callers can perform on schedules.

use std::sync::Arc;
use std::time::Duration;

use kv::KvError;
use thiserror::Error;

use crate::clock::Clock;
use crate::domain::{
    Event, FailedPage, FailedPosition, FirstRun, Name, Progress, Refusal, Request, Run, Schedule,
    Timestamp, Timing, WindowError,
};
use crate::random::Random;
use crate::repository::{CreateOutcome, RepositoryError, ScheduleRepository};

/// How often a cancellation is tried again when something else changes the
/// schedule at the same moment.
const CANCEL_ATTEMPTS: u32 = 3;

pub struct ScheduleService {
    repository: Arc<ScheduleRepository>,
    clock: Arc<dyn Clock>,
    random: Arc<Random>,
}

#[derive(Debug, PartialEq, Eq, Error)]
pub enum ServiceError {
    #[error(transparent)]
    Window(#[from] WindowError),
    #[error("a schedule with this name already exists")]
    NameTaken,
    #[error("the client token was already used with different details")]
    TokenReused,
    #[error("there is no schedule with this name")]
    NotFound,
    #[error("the schedule cannot be cancelled: {0}")]
    CannotCancel(Refusal),
    /// The operation may or may not have happened.
    #[error("the operation could not be completed; it is safe to repeat")]
    Unavailable(#[source] RepositoryError),
    #[error("internal error")]
    Internal(#[source] RepositoryError),
}

impl From<RepositoryError> for ServiceError {
    fn from(error: RepositoryError) -> Self {
        match error {
            RepositoryError::Store(KvError::Unavailable(_) | KvError::Conflict) => {
                Self::Unavailable(error)
            }
            RepositoryError::Store(KvError::Invalid(_)) | RepositoryError::Unreadable { .. } => {
                Self::Internal(error)
            }
        }
    }
}

/// How a new schedule starts.
struct First {
    fire_at: Timestamp,
    run_delay: Duration,
    run: Option<Run>,
}

impl ScheduleService {
    pub fn new(
        repository: Arc<ScheduleRepository>,
        clock: Arc<dyn Clock>,
        random: Arc<Random>,
    ) -> Self {
        Self {
            repository,
            clock,
            random,
        }
    }

    /// Creates a schedule. Repeating a call with the same client token returns
    /// the schedule that the first call created.
    pub async fn create(
        &self,
        tenant: Name,
        name: Name,
        request: Request,
        client_token: Option<String>,
    ) -> Result<Schedule, ServiceError> {
        let now = self.clock.now();
        let first = match self.first_run(&request, now) {
            Ok(first) => first,
            // This may be a repeat of a call that arrived in time. Its caller
            // has to learn that the schedule exists.
            Err(closed) => {
                return match self.repository.get(&tenant, &name, now).await? {
                    Some(stored) => {
                        match_repeat(stored.schedule, &request, client_token.as_deref())
                    }
                    None => Err(closed.into()),
                };
            }
        };
        let schedule = Schedule {
            tenant,
            name,
            request,
            client_token,
            event_id: self.random.id(),
            created_at: now,
            first_fire_at: first.fire_at,
            run_delay: first.run_delay,
            progress: Progress {
                run: first.run,
                // Not earlier than now, so that a late call does not look
                // like an event that has been waiting.
                ..Progress::waiting_until(first.fire_at.max(now))
            },
        };
        match self.repository.create(&schedule, now).await? {
            CreateOutcome::Created => Ok(schedule),
            CreateOutcome::Exists(existing) => match_repeat(
                *existing,
                &schedule.request,
                schedule.client_token.as_deref(),
            ),
        }
    }

    fn first_run(&self, request: &Request, now: Timestamp) -> Result<First, WindowError> {
        let fraction = self.random.fraction();
        match &request.timing {
            Timing::Once(window) => {
                window.check_open(now)?;
                Ok(First {
                    fire_at: window.fire_time(now, fraction),
                    run_delay: Duration::ZERO,
                    run: None,
                })
            }
            Timing::Recurring(recurrence) => {
                let FirstRun { time, delay } = recurrence.first_run(now, request.zone, fraction)?;
                Ok(First {
                    fire_at: time.plus(delay),
                    run_delay: delay,
                    run: Some(Run { time, last: None }),
                })
            }
        }
    }

    pub async fn get(&self, tenant: &Name, name: &Name) -> Result<Schedule, ServiceError> {
        self.repository
            .get(tenant, name, self.clock.now())
            .await?
            .map(|stored| stored.schedule)
            .ok_or(ServiceError::NotFound)
    }

    /// Lists the schedules of a tenant that have failed, latest first and
    /// without their inputs, for as long as they are kept.
    pub async fn list_failed(
        &self,
        tenant: &Name,
        since: Option<Timestamp>,
        limit: usize,
        after: Option<&FailedPosition>,
    ) -> Result<FailedPage, ServiceError> {
        let now = self.clock.now();
        let page = self
            .repository
            .list_failed(tenant, now, since, limit, after);
        Ok(page.await?)
    }

    /// Cancels a schedule. If this succeeds, no attempt starts afterwards.
    ///
    /// One that runs once cannot be cancelled while it is being delivered. A
    /// recurring one can, and then the attempt in progress is its last.
    pub async fn cancel(&self, tenant: &Name, name: &Name) -> Result<Schedule, ServiceError> {
        let mut conflict = RepositoryError::Store(KvError::Conflict);
        for _ in 0..CANCEL_ATTEMPTS {
            let stored = self
                .repository
                .get(tenant, name, self.clock.now())
                .await?
                .ok_or(ServiceError::NotFound)?;
            // The time is taken after the read, which may have been slow.
            // Otherwise the schedule could seem to have been cancelled before
            // an attempt that the read already shows.
            let cancelled = stored
                .schedule
                .apply(Event::Cancel, self.clock.now())
                .map_err(ServiceError::CannotCancel)?;
            if cancelled == stored.schedule.progress {
                return Ok(stored.schedule);
            }
            match self.repository.update(&stored, cancelled).await {
                Ok(updated) => return Ok(updated.schedule),
                Err(error @ RepositoryError::Store(KvError::Conflict)) => conflict = error,
                Err(error) => return Err(error.into()),
            }
        }
        Err(conflict.into())
    }
}

/// Decides whether a create call for an existing schedule is a repeat of the
/// call that created it.
fn match_repeat(
    existing: Schedule,
    request: &Request,
    client_token: Option<&str>,
) -> Result<Schedule, ServiceError> {
    if client_token.is_none() || existing.client_token.as_deref() != client_token {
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
    use crate::domain::{Recurrence, State};
    use crate::repository::table_schema;
    use crate::test_support::{name, name as test_name, seconds, test_request};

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

    struct Fixture {
        clock: Arc<ManualClock>,
        repository: Arc<ScheduleRepository>,
        service: ScheduleService,
    }

    impl Fixture {
        fn new() -> Self {
            let clock = Arc::new(ManualClock(Mutex::new(seconds(0))));
            let store = Arc::new(MemoryStore::new(table_schema("test")).with_clock(|| UNIX_EPOCH));
            let repository = Arc::new(ScheduleRepository::new(store, Duration::from_secs(1000)));
            let random = Arc::new(Random::from_seed(1));
            let service = ScheduleService::new(repository.clone(), clock.clone(), random);
            Self {
                clock,
                repository,
                service,
            }
        }

        async fn create(&self, start: i64, token: Option<&str>) -> Result<Schedule, ServiceError> {
            let request = test_request(seconds(start));
            let token = token.map(str::to_owned);
            self.service
                .create(name("acme"), name("a"), request, token)
                .await
        }

        async fn cancel(&self) -> Result<Schedule, ServiceError> {
            self.service.cancel(&name("acme"), &name("a")).await
        }

        async fn apply(&self, event: Event) {
            let now = self.clock.now();
            let stored = self
                .repository
                .get(&name("acme"), &name("a"), now)
                .await
                .unwrap()
                .unwrap();
            let next = stored.schedule.apply(event, now).unwrap();
            self.repository.update(&stored, next).await.unwrap();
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

    #[tokio::test]
    async fn repeating_a_create_call_returns_the_first_result() {
        let fixture = Fixture::new();
        let first = fixture.create(1000, Some("t")).await.unwrap();
        assert_eq!(fixture.create(1000, Some("t")).await, Ok(first));
    }

    #[tokio::test]
    async fn a_repeat_is_recognised_after_the_window_has_closed() {
        let fixture = Fixture::new();
        let first = fixture.create(1000, Some("t")).await.unwrap();
        fixture.clock.set(seconds(5000));
        assert_eq!(fixture.create(1000, Some("t")).await, Ok(first));
    }

    #[tokio::test]
    async fn a_repeat_does_not_revive_a_cancelled_schedule() {
        let fixture = Fixture::new();
        fixture.create(1000, Some("t")).await.unwrap();
        let cancelled = fixture.cancel().await.unwrap();
        assert_eq!(fixture.create(1000, Some("t")).await, Ok(cancelled));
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
    async fn cancelling_twice_gives_the_same_answer() {
        let fixture = Fixture::new();
        fixture.create(1000, None).await.unwrap();
        let first = fixture.cancel().await.unwrap();
        assert_eq!(first.progress.state, State::Cancelled { at: seconds(0) });
        fixture.clock.set(seconds(10));
        assert_eq!(fixture.cancel().await, Ok(first));
    }

    #[tokio::test]
    async fn a_schedule_being_delivered_cannot_be_cancelled() {
        let fixture = Fixture::new();
        fixture.create(1000, None).await.unwrap();
        fixture.clock.set(seconds(1100));
        let until = seconds(1200);
        fixture
            .apply(Event::Claim {
                until,
                claim_id: "claim".to_owned().into(),
            })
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
            let token = Some("t".to_owned());
            fixture.service.create(tenant, name, request, token).await
        };
        fixture.clock.set(seconds(30));
        let rate = create("rate(5 minutes)", "rate").await.unwrap();
        let cron = create("cron(0 * * * ? *)", "cron").await.unwrap();
        assert_eq!(rate.first_fire_at, seconds(30));
        assert_eq!(cron.first_fire_at, seconds(3600));
        fixture.clock.set(seconds(5000));
        assert_eq!(create("rate(5 minutes)", "rate").await, Ok(rate));
        assert_eq!(create("cron(0 * * * ? *)", "cron").await, Ok(cron));
        let never = create("cron(0 0 30 2 ? *)", "never").await;
        assert_eq!(never, Err(ServiceError::Window(WindowError::NeverRuns)));
    }
}
