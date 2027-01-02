//! Plans the messages to tenants about their failures, and sends them.
//!
//! The dispatcher calls this at two moments: before it stores a failure, and when the
//! due index says that a tenant's check is due. When checks happen is decided by
//! [`MessageSetting`].

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tokio::time::Instant;

use super::body::MessageBody;
use crate::clock::Clock;
use crate::delivery::{Deliver, DeliveryError, HeldSlots};
use crate::domain::{
    CheckOutcome, Failure, FailureReport, ListPosition, Listed, MessageSetting, Name,
    REMEMBERED_ABSENCE, Target, Timestamp, retry_delay,
};
use crate::metrics::{AttemptOutcome, Metrics};
use crate::random::Random;
use crate::storage::{
    MessageSettingStorage, ScheduleStorage, StorageError, StoredMessageSetting, pick_shard,
};

/// The most failures that one message names. The others are in the list of failures.
const MAX_NAMED: usize = 20;

/// How often a change is tried again when something else changes the setting at the
/// same moment, or the store does not answer.
const CHANGE_ATTEMPTS: u32 = 3;

/// How many tenants a server remembers before it removes those that are out of date.
const REMEMBERED_TENANTS: usize = 10_000;

/// Sends the messages.
pub struct FailureMessages {
    pub settings: MessageSettingStorage,
    pub schedules: Arc<ScheduleStorage>,
    pub target: Arc<dyn Deliver>,
    /// How long `target` may take for one message.
    pub delivery_timeout: Duration,
    /// How long other servers leave a check to the one that has started it.
    pub claim_length: Duration,
    pub clock: Arc<dyn Clock>,
    pub random: Arc<Random>,
    pub metrics: Metrics,
    pub covered: Covered,
}

/// What a server knows about the setting of each tenant that has had a failure. It
/// learns this with one of them, and can store thousands more without another look.
#[derive(Default)]
pub struct Covered(Mutex<HashMap<Name, Arc<tokio::sync::Mutex<Known>>>>);

/// Whoever finds this out holds the lock meanwhile, so that of many failures at once
/// only the first one reads the setting.
struct Known {
    /// Failures up to then need no change of the setting.
    until: Timestamp,
    /// Why the last look did not work, and when. Those who waited for it share the error.
    /// If they all tried again, one after the other, their claims would run out.
    error: Option<(Instant, StorageError)>,
}

impl Covered {
    fn of(&self, tenant: &Name, now: Timestamp) -> Arc<tokio::sync::Mutex<Known>> {
        let mut all = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(covered) = all.get(tenant) {
            return covered.clone();
        }
        if all.len() >= REMEMBERED_TENANTS {
            // One that is locked is in use.
            all.retain(|_, known| known.try_lock().map_or(true, |known| now <= known.until));
        }
        let covered = Arc::new(tokio::sync::Mutex::new(Known {
            until: Timestamp::from_millis(i64::MIN),
            error: None,
        }));
        all.insert(tenant.clone(), covered.clone());
        covered
    }
}

impl FailureMessages {
    /// Makes sure that the tenant will be told of a failure that the caller is about to
    /// store. Until this has returned, the failure must not be stored, or nobody might
    /// look for it.
    pub async fn expect_failure(&self, tenant: &Name) -> Result<(), StorageError> {
        let asked_at = Instant::now();
        let known = self.covered.of(tenant, self.clock.now());
        let mut known = known.lock().await;
        if let Some((failed_at, error)) = &known.error
            && *failed_at >= asked_at
        {
            return Err(error.clone());
        }
        // The time is taken once it is this failure's turn.
        if self.clock.now() > known.until {
            match self.plan_check(tenant).await {
                Ok(until) => known.until = until,
                Err(error) => {
                    known.error = Some((Instant::now(), error.clone()));
                    return Err(error);
                }
            }
        }
        Ok(())
    }

    /// Changes the setting of a tenant so that a check follows a failure of now. Returns
    /// up to when the same is true of later failures.
    async fn plan_check(&self, tenant: &Name) -> Result<Timestamp, StorageError> {
        for _ in 0..CHANGE_ATTEMPTS {
            let now = self.clock.now();
            let stored = match self.settings.get(tenant).await {
                Ok(Some(stored)) => stored,
                Ok(None) => return Ok(now.plus(REMEMBERED_ABSENCE)),
                // The schedules of the tenant have to go on without messages.
                Err(error @ StorageError::Unreadable { .. }) => {
                    tracing::error!(%tenant, %error, "could not plan a failure message");
                    return Ok(now.plus(REMEMBERED_ABSENCE));
                }
                Err(error) => return Err(error),
            };
            let changed = stored
                .setting
                .expecting_failure(now, self.random.fraction());
            let setting = match changed {
                None => stored.setting,
                Some(changed) => match self.put(tenant, changed, &stored).await {
                    Err(StorageError::Conflict) => continue,
                    written => written?.setting,
                },
            };
            return Ok(setting.covers_until().unwrap_or(now));
        }
        let reason = "the message setting of the tenant keeps changing".to_owned();
        Err(StorageError::Unavailable(reason))
    }

    /// Looks for failures that the tenant has not been told of, and sends a message about
    /// them. Returns what came of it. The due index has said that this is due, and may be
    /// out of date.
    pub async fn check(
        &self,
        tenant: &Name,
        slots: &HeldSlots,
    ) -> Result<CheckOutcome, StorageError> {
        let Some(found) = self.settings.get(tenant).await? else {
            return Ok(CheckOutcome::NothingToTell);
        };
        let checked_at = self.clock.now();
        let Some(claimed) = found.setting.claimed(checked_at, self.claim_length) else {
            return Ok(CheckOutcome::NothingToTell);
        };
        let claimed = self.put(tenant, claimed, &found).await?;
        let report = self.untold(tenant, &claimed.setting, checked_at).await?;
        let outcome = if report.failures.is_empty() {
            CheckOutcome::NothingToTell
        } else {
            self.send(tenant, &claimed.setting, report, slots).await
        };
        self.store_end(tenant, claimed, checked_at, &outcome)
            .await?;
        Ok(outcome)
    }

    /// The failures that a check at `checked_at` has to tell of.
    async fn untold(
        &self,
        tenant: &Name,
        setting: &MessageSetting,
        checked_at: Timestamp,
    ) -> Result<FailureReport, StorageError> {
        let (after, until) = (
            setting.progress.told_until,
            MessageSetting::tells_until(checked_at),
        );
        let (mut failures, mut has_more) = (Vec::new(), false);
        let listed = Listed::Failed {
            since: Some(after.plus(Duration::from_millis(1))),
        };
        // The list starts with the latest, which may be too late for this check. At this
        // position it does not matter which name comes first.
        let mut position = Some(ListPosition {
            time: until.plus(Duration::from_millis(1)),
            name: tenant.clone(),
        });
        while let Some(start) = position
            && !has_more
        {
            let page = self
                .schedules
                .list(tenant, checked_at, &listed, MAX_NAMED + 1, Some(&start))
                .await?;
            for schedule in page.schedules {
                let failure = schedule.latest_failure();
                failures.extend(failure.map(|failure| (schedule.name, failure)));
            }
            failures.retain(|(_, failure): &(Name, Failure)| {
                after < failure.listed_at && failure.listed_at <= until
            });
            has_more = failures.len() > MAX_NAMED;
            position = page.next;
        }
        failures.truncate(MAX_NAMED);
        Ok(FailureReport { failures, has_more })
    }

    async fn send(
        &self,
        tenant: &Name,
        setting: &MessageSetting,
        report: FailureReport,
        slots: &HeldSlots,
    ) -> CheckOutcome {
        let (count, has_more) = (report.failures.len(), report.has_more);
        let message = match serde_json::to_string(&MessageBody::from(report)) {
            Ok(body) => Target {
                url: setting.url.clone(),
                input: body,
            },
            Err(error) => {
                let error = error.to_string();
                return CheckOutcome::NotAccepted { error };
            }
        };
        let id: String = self.random.id();
        let sending = self.target.tell(tenant, &message, &id, slots.clone());
        let sent = tokio::time::timeout(self.delivery_timeout, sending).await;
        let sent = sent.unwrap_or_else(|_| Err(DeliveryError::no_answer()));
        let outcome = match &sent {
            Ok(()) => AttemptOutcome::Delivered,
            Err(_) => AttemptOutcome::Retried,
        };
        self.metrics.failure_message(outcome);
        let error = sent.err().map(|error| error.to_string());
        tracing::info!(
            %tenant,
            host = message.host(),
            failures = count,
            has_more,
            outcome = outcome.as_str(),
            error,
            "sent a failure message"
        );
        error.map_or(CheckOutcome::Accepted, |error| CheckOutcome::NotAccepted {
            error,
        })
    }

    /// Stores how a check went. If that fails, the check is made again once its claim has
    /// run out, and the tenant gets the message twice.
    async fn store_end(
        &self,
        tenant: &Name,
        claimed: StoredMessageSetting,
        checked_at: Timestamp,
        outcome: &CheckOutcome,
    ) -> Result<(), StorageError> {
        let url = claimed.setting.url.clone();
        let mut current = claimed;
        let mut attempt = 1;
        loop {
            let ended = current
                .setting
                .after_check(checked_at, outcome, self.clock.now());
            let Err(error) = self.put(tenant, ended, &current).await else {
                return Ok(());
            };
            if attempt >= CHANGE_ATTEMPTS {
                return Err(error);
            }
            tokio::time::sleep(retry_delay(attempt, self.random.fraction())).await;
            attempt += 1;
            // Another failure may have been planned for, or the tenant may have chosen
            // another URL or none. What the old one did not accept goes to the new one,
            // which has a check of its own.
            let is_accepted = *outcome == CheckOutcome::Accepted;
            match self.settings.get(tenant).await? {
                Some(stored) if stored.setting.url == url || is_accepted => current = stored,
                _ => return Ok(()),
            }
        }
    }

    /// Stores a setting. Each change can move it to another shard, so that a server
    /// without a network does not make all the checks of a tenant.
    async fn put(
        &self,
        tenant: &Name,
        setting: MessageSetting,
        current: &StoredMessageSetting,
    ) -> Result<StoredMessageSetting, StorageError> {
        let shard = pick_shard(self.random.fraction());
        self.settings
            .put(tenant, setting, Some(current), shard)
            .await
    }
}

#[cfg(test)]
mod tests {
    use async_trait::async_trait;
    use futures_util::future::join_all;
    use kv::MemoryStore;

    use super::*;
    use crate::clock::TokioClock;
    use crate::domain::Schedule;
    use crate::storage::{Trouble, TroubledStore, table_schema};
    use crate::test_support::{name, seconds};

    /// For tests that send nothing.
    struct NoTarget;

    #[async_trait]
    impl Deliver for NoTarget {
        async fn deliver(&self, _: &Schedule, _: HeldSlots) -> Result<(), DeliveryError> {
            panic!("there is no event")
        }

        async fn tell(
            &self,
            _: &Name,
            _: &Target,
            _: &str,
            _: HeldSlots,
        ) -> Result<(), DeliveryError> {
            panic!("there is no message")
        }
    }

    fn messages(store: Arc<TroubledStore>) -> FailureMessages {
        let schedules = ScheduleStorage::new(store.clone(), Duration::from_secs(1000));
        FailureMessages {
            settings: MessageSettingStorage::new(store),
            schedules: Arc::new(schedules),
            target: Arc::new(NoTarget),
            delivery_timeout: Duration::from_secs(5),
            claim_length: Duration::from_secs(30),
            clock: Arc::new(TokioClock::starting_at(seconds(1000))),
            random: Arc::new(Random::from_seed(1)),
            metrics: Metrics::new().unwrap(),
            covered: Covered::default(),
        }
    }

    /// One after the other, they would take so long that their claims run out.
    #[tokio::test(start_paused = true)]
    async fn failures_at_the_same_moment_do_not_wait_for_each_other_when_the_store_hangs() {
        let store = Arc::new(TroubledStore::new(MemoryStore::new(table_schema("test"))));
        let messages = messages(store.clone());
        let acme = name("acme");
        store.set(Trouble::GetsTimeOut);
        let started = Instant::now();
        let results = join_all((0..50).map(|_| messages.expect_failure(&acme))).await;
        assert!(results.iter().all(Result::is_err), "{results:?}");
        assert!(
            started.elapsed() <= Duration::from_secs(4),
            "{:?}",
            started.elapsed()
        );

        // The next one looks again.
        store.set(Trouble::None);
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(messages.expect_failure(&acme).await, Ok(()));
    }

    #[test]
    fn a_server_forgets_tenants_whose_failures_are_long_ago() {
        let covered = Covered::default();
        for index in 0..2 * REMEMBERED_TENANTS {
            let known = covered.of(&name(&format!("t{index}")), seconds(1000));
            known.try_lock().unwrap().until = seconds(if index < 10 { 2000 } else { 10 });
        }
        let all = covered.0.lock().unwrap();
        assert!(all.len() <= REMEMBERED_TENANTS, "{}", all.len());
        assert!(all.contains_key(&name("t5")));
    }
}
