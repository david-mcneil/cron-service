//! Lets a tenant show that a target is theirs before events can go there.
//!
//! The service sends a random code to the URL. Whoever can read what arrives
//! there returns the code through the API. Nothing about the target has to
//! change for this, as long as its owner can see what it receives.

use std::sync::Arc;
use std::time::Duration;

use thiserror::Error;
use tokio::sync::Semaphore;
use url::Url;

use crate::clock::Clock;
use crate::delivery::{DeliveryError, HttpDelivery, TargetPolicy};
use crate::domain::{HostAccess, KeyHash, Name, RegisteredTarget, Registration, Target};
use crate::random::Random;
use crate::slots::Slots;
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

pub struct Targets {
    storage: TargetStorage,
    delivery: Arc<HttpDelivery>,
    policy: Arc<TargetPolicy>,
    /// Whether events can go only to registered targets.
    is_required: bool,
    slots: Arc<Semaphore>,
    tenant_slots: Slots<Name>,
    clock: Arc<dyn Clock>,
    random: Arc<Random>,
}

#[derive(Debug, Error)]
pub enum TargetError {
    #[error(
        "the target is not registered; register its URL or one above it with POST /targets, \
         and confirm it with the code that is sent there"
    )]
    NotRegistered,
    #[error("the code could not be sent: {0}")]
    NotSent(DeliveryError),
    #[error("the code is wrong or has run out; POST /targets sends a new one")]
    WrongCode,
    #[error("a tenant can have at most {MAX_TARGETS} targets")]
    TooMany,
    #[error("too many codes are being sent at the moment")]
    Busy,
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
            clock,
            random,
        }
    }

    /// Whether the tenant may send events to a URL. A host that the operator has
    /// allowed needs no proof. It can belong to a service that shows its users
    /// nothing of what it receives.
    pub async fn check(&self, tenant: &Name, url: &Url) -> Result<(), TargetError> {
        if !self.is_required || self.policy.hosts.access_to(url) == Some(HostAccess::Allowed) {
            return Ok(());
        }
        let targets = self.list(tenant).await?;
        let is_covered = |target: &RegisteredTarget| target.is_confirmed() && target.covers(url);
        if targets.iter().any(is_covered) {
            Ok(())
        } else {
            Err(TargetError::NotRegistered)
        }
    }

    /// Sends a code to a URL, unless it is confirmed already.
    pub async fn register(
        &self,
        tenant: &Name,
        mut url: Url,
    ) -> Result<RegisteredTarget, TargetError> {
        // It is never sent, so it would only make the same URL look different.
        url.set_fragment(None);
        let tenant_slot = self.tenant_slots.try_take(tenant);
        let tenant_slot = tenant_slot.ok_or(TargetError::Busy)?;
        let slot = self.slots.clone().try_acquire_owned();
        let slot = slot.map_err(|_| TargetError::Busy)?;

        let targets = self.list(tenant).await?;
        let existing = targets.iter().find(|target| target.url == url);
        if let Some(confirmed) = existing.filter(|target| target.is_confirmed()) {
            return Ok(confirmed.clone());
        }
        // Several calls at once can get a few more past this, which is harmless.
        if existing.is_none() && targets.len() >= MAX_TARGETS {
            return Err(TargetError::TooMany);
        }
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
        self.storage.put(tenant, &target).await?;
        let message = Target {
            input: message(&url, &code),
            url,
        };
        let id: String = self.random.id();
        let slots = Arc::new((slot, tenant_slot));
        let sending = self
            .delivery
            .send(tenant, &message, &id, Default::default(), slots);
        let sent = tokio::time::timeout(CODE_TIMEOUT, sending).await;
        let no_answer = || DeliveryError::Temporary("the target did not answer in time".to_owned());
        let sent = sent.unwrap_or_else(|_| Err(no_answer()));
        tracing::info!(
            %tenant,
            host = message.host(),
            error = sent.as_ref().err().map(ToString::to_string),
            "sent a code to a target"
        );
        sent.map_err(TargetError::NotSent)?;
        Ok(target)
    }

    /// Confirms a target with the code that arrived there. Repeating the call
    /// changes nothing.
    pub async fn confirm(
        &self,
        tenant: &Name,
        mut url: Url,
        code: &str,
    ) -> Result<RegisteredTarget, TargetError> {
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

    pub async fn list(&self, tenant: &Name) -> Result<Vec<RegisteredTarget>, StorageError> {
        self.storage.list(tenant, self.clock.now()).await
    }

    /// Later schedules cannot use the target. Those that exist go on.
    pub async fn remove(&self, tenant: &Name, mut url: Url) -> Result<(), StorageError> {
        url.set_fragment(None);
        self.storage.remove(tenant, &url).await
    }
}

/// Says what this is about, because somebody who knows nothing of it may read
/// it.
fn message(url: &Url, code: &str) -> String {
    let message = "Somebody wants to send scheduled events to this URL. To allow it, return the \
                   code with POST /targets/confirm. If you do not know what this is about, ignore \
                   it, and nothing more will be sent.";
    serde_json::json!({
        "Type": "TargetConfirmation",
        "Url": url.as_str(),
        "Code": code,
        "Message": message,
    })
    .to_string()
}
