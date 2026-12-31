//! Lets a tenant show that a target is theirs before events can go there.
//!
//! The service sends a random code to the URL. Whoever can read what arrives
//! there returns the code through the API. Nothing about the target has to
//! change for this, as long as its owner can see what it receives.

use std::sync::Arc;
use std::time::Duration;

use futures_util::future::join;
use thiserror::Error;
use tokio::sync::Semaphore;
use tokio::time::Instant;
use url::Url;

use crate::clock::Clock;
use crate::delivery::{DeliveryError, HttpDelivery, TargetNotAllowed, TargetPolicy};
use crate::domain::{Host, HostAccess, KeyHash, Name, RegisteredTarget, Registration, Target};
use crate::random::Random;
use crate::rate_limit::RateLimits;
use crate::signing::SigningSecret;
use crate::slots::{Slot, Slots};
use crate::storage::{StorageError, TargetStorage};

/// How long a code can be returned.
pub const CODE_LIFETIME: Duration = Duration::from_secs(60 * 60);

/// Every new schedule reads all targets of its tenant.
pub const MAX_TARGETS: usize = 100;

/// How long a target may take to accept a code. The caller is waiting, and its
/// own request has a time limit.
const CODE_TIMEOUT: Duration = Duration::from_secs(4);

/// Codes that are being sent at once, for all tenants and for one. Each can need
/// a thread to look up the host.
pub const CODES_AT_ONCE: usize = 50;
const CODES_AT_ONCE_PER_TENANT: usize = 5;
/// So that a few hosts that are slow leave room for others.
const CODES_AT_ONCE_PER_HOST: usize = 10;

/// How often a server sends codes to one host. Whoever runs it may not want them.
/// The second pair is for each tenant. It is lower, so that one tenant alone
/// cannot keep the others from registering targets there. The third pair is for
/// all hosts of a tenant, because any number of names can lead to one place.
const CODES_PER_HOST_BURST: u32 = 20;
const CODES_PER_HOST_AND_MINUTE: f64 = 12.0;
const CODES_PER_HOST_OF_TENANT_BURST: u32 = 5;
const CODES_PER_HOST_OF_TENANT_AND_MINUTE: f64 = 1.0;
const CODES_PER_TENANT_BURST: u32 = 20;
const CODES_PER_TENANT_AND_MINUTE: f64 = 6.0;

pub struct Targets {
    storage: TargetStorage,
    delivery: Arc<HttpDelivery>,
    policy: Arc<TargetPolicy>,
    /// Whether events can go only to registered targets.
    is_required: bool,
    slots: Arc<Semaphore>,
    tenant_slots: Slots<Name>,
    host_slots: Slots<Host>,
    host_rates: RateLimits<Host>,
    tenant_host_rates: RateLimits<(Name, Host)>,
    tenant_rates: RateLimits<Name>,
    clock: Arc<dyn Clock>,
    random: Arc<Random>,
}

/// Why a tenant may not send events to a URL.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum TargetProblem {
    /// No tenant may.
    #[error(transparent)]
    NotAllowed(#[from] TargetNotAllowed),
    #[error("the target is not registered")]
    NotRegistered,
}

#[derive(Debug, Error)]
pub enum TargetError {
    #[error(transparent)]
    NotAllowed(#[from] TargetNotAllowed),
    /// Many targets refuse what they do not know. The code may be in their logs
    /// all the same.
    #[error(
        "the target did not accept the code: {0}; if the code arrived all the same, it can still \
         be returned"
    )]
    NotAccepted(DeliveryError),
    #[error("the code is wrong or has run out")]
    WrongCode,
    #[error("a tenant can have at most {MAX_TARGETS} targets")]
    TooMany,
    #[error("too many codes are being sent for the tenant at the moment")]
    TenantBusy,
    #[error("too many codes are being sent at the moment")]
    ServerBusy,
    #[error("too many codes have been sent to this host; try again in a minute")]
    HostBusy,
    #[error("the tenant has asked for too many codes; try again in a minute")]
    TooManyCodes,
    #[error(transparent)]
    Storage(#[from] StorageError),
}

impl Targets {
    pub fn new(
        storage: TargetStorage,
        delivery: Arc<HttpDelivery>,
        policy: Arc<TargetPolicy>,
        is_required: bool,
        clock: Arc<dyn Clock>,
        random: Arc<Random>,
    ) -> Self {
        Self {
            storage,
            delivery,
            policy,
            is_required,
            slots: Arc::new(Semaphore::new(CODES_AT_ONCE)),
            tenant_slots: Slots::new(CODES_AT_ONCE_PER_TENANT),
            host_slots: Slots::new(CODES_AT_ONCE_PER_HOST),
            host_rates: RateLimits::new(CODES_PER_HOST_AND_MINUTE / 60.0, CODES_PER_HOST_BURST),
            tenant_host_rates: RateLimits::new(
                CODES_PER_HOST_OF_TENANT_AND_MINUTE / 60.0,
                CODES_PER_HOST_OF_TENANT_BURST,
            ),
            tenant_rates: RateLimits::new(
                CODES_PER_TENANT_AND_MINUTE / 60.0,
                CODES_PER_TENANT_BURST,
            ),
            clock,
            random,
        }
    }

    /// Why the tenant may not send events to a URL, or `None` if it may. A host
    /// that the operator has allowed needs no proof. It can belong to a service
    /// that shows its users nothing of what it receives.
    pub async fn problem_with(
        &self,
        tenant: &Name,
        url: &Url,
    ) -> Result<Option<TargetProblem>, StorageError> {
        if let Err(error) = self.policy.check_url(url) {
            return Ok(Some(error.into()));
        }
        if !self.is_required || self.policy.hosts.access_to(url) == Some(HostAccess::Allowed) {
            return Ok(None);
        }
        let targets = self.list(tenant).await?;
        let is_covered = |target: &RegisteredTarget| target.is_confirmed() && target.covers(url);
        let is_registered = targets.iter().any(is_covered);
        Ok((!is_registered).then_some(TargetProblem::NotRegistered))
    }

    /// The secrets with which the target at `url` can check that an event is
    /// genuine.
    pub fn signing_secrets(
        &self,
        tenant: &Name,
        url: &Url,
    ) -> Result<Vec<SigningSecret>, TargetProblem> {
        self.policy.check_url(url)?;
        Ok(self.delivery.secrets(tenant, url))
    }

    /// Sends a code to a URL, unless it is confirmed already. The message says to
    /// return the code with `confirm_call`.
    pub async fn register(
        &self,
        tenant: &Name,
        mut url: Url,
        confirm_call: &str,
    ) -> Result<RegisteredTarget, TargetError> {
        self.policy.check_url(&url)?;
        // It is never sent, so it would only make the same URL look different.
        url.set_fragment(None);
        let tenant_slot = self.tenant_slots.try_take(tenant);
        let tenant_slot = tenant_slot.ok_or(TargetError::TenantBusy)?;
        let slot = self.slots.clone().try_acquire_owned();
        let slot = slot.map_err(|_| TargetError::ServerBusy)?;

        let targets = self.storage.list_with_expired(tenant, self.clock.now());
        let (targets, expired) = targets.await?;
        let existing = targets.iter().find(|target| target.url == url);
        if let Some(confirmed) = existing.filter(|target| target.is_confirmed()) {
            return Ok(confirmed.clone());
        }
        // Several calls at once can get a few more past this, which is harmless.
        if existing.is_none() && targets.len() >= MAX_TARGETS {
            return Err(TargetError::TooMany);
        }
        let host_slot = self.admit_code(tenant, &url)?;
        let now = self.clock.now();
        let code: String = self.random.id();
        let target = RegisteredTarget {
            url: url.clone(),
            created_at: now,
            state: Registration::Pending {
                code_hash: KeyHash::of(&code).to_string(),
                expires_at: now.plus(CODE_LIFETIME),
            },
        };
        // Stored first, so that a code which arrives always works.
        let confirmed = self.storage.put_unless_confirmed(tenant, &target).await?;
        if let Some(confirmed) = confirmed {
            // The tenant has returned an earlier code since the list was read.
            return Ok(confirmed);
        }
        let message = Target {
            input: message(&url, &code, confirm_call),
            url,
        };
        let id: String = self.random.id();
        let slots = Arc::new((slot, tenant_slot, host_slot));
        let sending = self
            .delivery
            .send(tenant, &message, &id, Default::default(), slots);
        let sending = tokio::time::timeout(CODE_TIMEOUT, sending);
        // Whoever adds targets also clears up, so they cannot pile up. The code
        // does not wait for that, because the caller has little time.
        let clearing_up = self.storage.delete_expired(tenant, &expired);
        let (sent, ()) = join(sending, clearing_up).await;
        let no_answer = || DeliveryError::Temporary("the target did not answer in time".to_owned());
        let sent = sent.unwrap_or_else(|_| Err(no_answer()));
        let host = message.host();
        match &sent {
            Ok(()) => tracing::info!(%tenant, host, "a target accepted a code"),
            Err(error) => tracing::info!(%tenant, host, %error, "a target did not accept a code"),
        }
        sent.map_err(TargetError::NotAccepted)?;
        Ok(target)
    }

    /// Counts a code that is about to be sent to the host of `url`, unless there
    /// have been too many.
    fn admit_code(&self, tenant: &Name, url: &Url) -> Result<Slot<Host>, TargetError> {
        // Every URL that the policy lets through has a host.
        let host = Host::of(url).ok_or(TargetError::HostBusy)?;
        let slot = self.host_slots.try_take(&host);
        let slot = slot.ok_or(TargetError::HostBusy)?;
        // Tenants can then send events to any host, so this would protect nobody.
        if !self.is_required {
            return Ok(slot);
        }
        let now = Instant::now();
        let tenant_and_host = (tenant.clone(), host.clone());
        if !self.tenant_host_rates.try_take(&tenant_and_host, now) {
            return Err(TargetError::HostBusy);
        }
        if !self.tenant_rates.try_take(tenant, now) {
            return Err(TargetError::TooManyCodes);
        }
        // Comes last, because what the tenant may not send must not count here.
        if !self.host_rates.try_take(&host, now) {
            return Err(TargetError::HostBusy);
        }
        Ok(slot)
    }

    /// Confirms a target with the code that arrived there. Repeating the call
    /// changes nothing.
    pub async fn confirm(
        &self,
        tenant: &Name,
        mut url: Url,
        code: &str,
    ) -> Result<RegisteredTarget, TargetError> {
        self.policy.check_url(&url)?;
        url.set_fragment(None);
        let stored = self.storage.get(tenant, &url, self.clock.now()).await?;
        let stored = stored.ok_or(TargetError::WrongCode)?;
        match &stored.target.state {
            Registration::Confirmed => return Ok(stored.target),
            // The hashes are compared, so the time that this takes says nothing
            // about the code.
            Registration::Pending { code_hash, .. } => {
                if *code_hash != KeyHash::of(code).to_string() {
                    return Err(TargetError::WrongCode);
                }
            }
        }
        let confirmed = RegisteredTarget {
            state: Registration::Confirmed,
            ..stored.target.clone()
        };
        self.storage.replace(tenant, &stored, &confirmed).await?;
        Ok(confirmed)
    }

    /// The targets of a tenant, both confirmed ones and those that wait for
    /// their code.
    pub async fn list(&self, tenant: &Name) -> Result<Vec<RegisteredTarget>, StorageError> {
        self.storage.list(tenant, self.clock.now()).await
    }

    /// Later schedules cannot use the target. Those that exist go on. A target can
    /// be removed even if its host has been blocked since.
    pub async fn remove(&self, tenant: &Name, mut url: Url) -> Result<(), StorageError> {
        url.set_fragment(None);
        self.storage.remove(tenant, &url).await
    }
}

/// Says what this is about, because somebody who knows nothing of it may read
/// it.
fn message(url: &Url, code: &str, confirm_call: &str) -> String {
    let message = format!(
        "Somebody wants to send scheduled events to this URL. To allow it, return the code with \
         {confirm_call}. If you do not know what this is about, ignore it, and nothing more will \
         be sent."
    );
    serde_json::json!({
        "Type": "TargetConfirmation",
        "Url": url.as_str(),
        "Code": code,
        "Message": message,
    })
    .to_string()
}

#[cfg(test)]
mod tests {
    use kv::MemoryStore;
    use tokio::net::TcpListener;

    use super::*;
    use crate::delivery::AllowedAddresses;
    use crate::storage::{Trouble, TroubledStore, table_schema};
    use crate::test_support::{name, seconds, test_targets, test_targets_with};

    const CONFIRM_CALL: &str = "a call";

    fn new_targets() -> Targets {
        new_targets_with(true)
    }

    fn new_targets_with(is_required: bool) -> Targets {
        // The store deletes what has expired by its own clock.
        let store = MemoryStore::new(table_schema("test"));
        let store = store.with_clock(|| std::time::UNIX_EPOCH);
        test_targets(Arc::new(store), is_required)
    }

    /// A URL that refuses every connection.
    fn closed(path: &str) -> Url {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        format!("http://{address}/{path}").parse().unwrap()
    }

    /// No other code has to check it first.
    #[tokio::test]
    async fn a_url_that_events_cannot_go_to_is_no_target() {
        let store = Arc::new(MemoryStore::new(table_schema("test")));
        let policy = TargetPolicy::with(AllowedAddresses::Public);
        let (targets, tenant) = (test_targets_with(policy, store, true), name("a"));
        for url in ["http://example.com/", "https://10.0.0.1/"] {
            let url: Url = url.parse().unwrap();
            let registered = targets.register(&tenant, url.clone(), CONFIRM_CALL).await;
            assert!(matches!(registered, Err(TargetError::NotAllowed(_))));
            let confirmed = targets.confirm(&tenant, url.clone(), "code").await;
            assert!(matches!(confirmed, Err(TargetError::NotAllowed(_))));
            assert!(targets.signing_secrets(&tenant, &url).is_err());
            targets.remove(&tenant, url).await.unwrap();
        }
        assert_eq!(targets.list(&tenant).await, Ok(vec![]));
    }

    #[tokio::test]
    async fn a_tenant_has_a_limited_number_of_targets() {
        let (targets, tenant) = (new_targets(), name("a"));
        let url = closed("0");
        for number in 0..MAX_TARGETS {
            let target = RegisteredTarget {
                url: url.join(&number.to_string()).unwrap(),
                created_at: seconds(0),
                state: Registration::Pending {
                    code_hash: String::new(),
                    expires_at: seconds(2000),
                },
            };
            let put = targets.storage.put_unless_confirmed(&tenant, &target);
            put.await.unwrap();
        }
        let another = targets
            .register(&tenant, url.join("100").unwrap(), CONFIRM_CALL)
            .await;
        assert!(matches!(another, Err(TargetError::TooMany)));
        // A new code for one that exists.
        let again = targets.register(&tenant, url, CONFIRM_CALL).await;
        assert!(matches!(again, Err(TargetError::NotAccepted(_))));
    }

    #[tokio::test]
    async fn registering_a_target_deletes_those_that_nobody_confirmed() {
        let (targets, tenant) = (new_targets(), name("a"));
        let url = closed("0");
        for path in ["0", "1", "2"] {
            let target = RegisteredTarget {
                url: url.join(path).unwrap(),
                created_at: seconds(0),
                state: Registration::Pending {
                    code_hash: String::new(),
                    expires_at: seconds(1000),
                },
            };
            let put = targets.storage.put_unless_confirmed(&tenant, &target);
            put.await.unwrap();
        }
        // One of them gets a new code, and stays.
        let again = targets.register(&tenant, url.clone(), CONFIRM_CALL).await;
        assert!(matches!(again, Err(TargetError::NotAccepted(_))));
        let left = targets.storage.list_with_expired(&tenant, seconds(1001));
        let (valid, expired) = left.await.unwrap();
        assert_eq!(expired, vec![]);
        assert_eq!(valid.len(), 1);
        assert_eq!(valid[0].url, url);
    }

    #[tokio::test]
    async fn a_code_does_not_wait_for_the_deletion_of_expired_targets() {
        let store = MemoryStore::new(table_schema("test"));
        let store = TroubledStore::new(store.with_clock(|| std::time::UNIX_EPOCH));
        store.set(Trouble::DeletesHang);
        let (targets, tenant) = (test_targets(Arc::new(store), true), name("a"));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let url: Url = format!("http://{address}/new").parse().unwrap();
        let expired = RegisteredTarget {
            url: url.join("old").unwrap(),
            created_at: seconds(0),
            state: Registration::Pending {
                code_hash: String::new(),
                expires_at: seconds(1000),
            },
        };
        let put = targets.storage.put_unless_confirmed(&tenant, &expired);
        put.await.unwrap();
        let arrival = tokio::time::timeout(Duration::from_secs(10), listener.accept());
        tokio::select! {
            arrived = arrival => assert!(arrived.is_ok(), "no code was sent"),
            ended = targets.register(&tenant, url, CONFIRM_CALL) => panic!("{ended:?}"),
        }
    }

    /// Other paths and ports of the host make no difference, and neither do other
    /// tenants.
    #[tokio::test]
    async fn a_host_gets_few_codes_however_many_are_asked_for() {
        let targets = new_targets();
        let started = Instant::now();
        let mut sent = Vec::new();
        for tenant in ["a", "b", "c", "d", "e", "f"] {
            let mut sent_for_tenant = 0;
            for number in 0..7 {
                let url = closed(&number.to_string());
                match targets.register(&name(tenant), url, CONFIRM_CALL).await {
                    Err(TargetError::NotAccepted(_)) => sent_for_tenant += 1,
                    Err(TargetError::HostBusy) => {}
                    other => panic!("{other:?}"),
                }
            }
            sent.push(sent_for_tenant);
        }
        // Normally this takes no time, and nothing is added while it runs.
        let minutes = started.elapsed().as_secs_f64() / 60.0;
        let most = |burst, rate: f64| burst + (rate * minutes) as u32;
        let most_of_tenant = most(5, CODES_PER_HOST_OF_TENANT_AND_MINUTE);
        assert!(sent.iter().all(|sent| *sent <= most_of_tenant), "{sent:?}");
        assert_eq!(sent[..4], [5; 4]);
        let total = sent.iter().sum::<u32>();
        assert!(total <= most(20, CODES_PER_HOST_AND_MINUTE), "{sent:?}");
    }

    /// A domain can accept every name below it, and all of them can lead to one
    /// place.
    #[tokio::test]
    async fn a_tenant_gets_few_codes_whatever_the_hosts_are() {
        let ask = |targets: &Targets, tenant: &str| {
            let admit = |number: &u32| {
                let url = format!("https://x{number}.example.com/").parse().unwrap();
                match targets.admit_code(&name(tenant), &url) {
                    Ok(_) => true,
                    Err(TargetError::TooManyCodes) => false,
                    Err(error) => panic!("{error}"),
                }
            };
            (0..100).filter(admit).count()
        };
        let targets = new_targets();
        assert_eq!(ask(&targets, "a"), 20);
        assert_eq!(ask(&targets, "b"), 20);
        // Where events can go anywhere, there is nothing to protect.
        assert_eq!(ask(&new_targets_with(false), "a"), 100);
    }

    #[tokio::test]
    async fn an_error_says_who_has_too_many_codes_in_progress() {
        let (targets, tenant) = (new_targets(), name("a"));
        let url = closed("");
        let register = async || targets.register(&tenant, url.clone(), CONFIRM_CALL).await;

        let all = targets.slots.clone();
        let taken = all.try_acquire_many_owned(CODES_AT_ONCE as u32).unwrap();
        assert!(matches!(register().await, Err(TargetError::ServerBusy)));
        drop(taken);

        let host = Host::of(&url).unwrap();
        let taken = [(); CODES_AT_ONCE_PER_HOST].map(|()| targets.host_slots.try_take(&host));
        assert!(matches!(register().await, Err(TargetError::HostBusy)));
        drop(taken);

        let taken = [(); CODES_AT_ONCE_PER_TENANT].map(|()| targets.tenant_slots.try_take(&tenant));
        assert!(matches!(register().await, Err(TargetError::TenantBusy)));
        drop(taken);
        assert!(matches!(register().await, Err(TargetError::NotAccepted(_))));
    }
}
