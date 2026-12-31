//! Keeps large inputs apart from their schedules. The input is the text that is
//! sent to the target, and can be up to 64 KB.
//!
//! A schedule is written several times for each event, and stores charge for
//! the size of the whole item each time. A large input therefore gets an item
//! of its own, which is seldom written. This file also makes sure that the
//! input is not deleted while its schedule still needs it. A schedule has one
//! input at a time: an update that brings another one deletes the old one, or a
//! tenant could fill the table by updating a single schedule.

use std::sync::Arc;
use std::time::Duration;

use kv::{Changes, Condition, Key, KvError, KvStore, Version};

use super::encoding::{text, unreadable};
use super::keys::input_key;
use super::{StorageError, attribute, to_attributes};
use crate::domain::{Schedule, Timestamp};

/// Inputs longer than this many bytes get an item of their own. Stores charge
/// for the size of the whole item even if an update changes little of it.
pub const LARGE_INPUT: usize = 4 * 1024;

/// How much longer an input is kept than the schedule should need it. Half of
/// this is for the case that the service is down for a while and the schedule
/// finishes late. While a schedule goes on, its input is given more time
/// whenever less than that half is left, so about every 15 days.
const INPUT_MARGIN: Duration = Duration::from_secs(30 * 24 * 60 * 60);

/// The inputs that have an item of their own.
pub struct Inputs {
    store: Arc<dyn KvStore>,
    /// How long a finished schedule is kept, and its input with it.
    retention: Duration,
}

/// Such an item, as it was last read or written.
#[derive(Debug, Clone)]
pub struct StoredInput {
    pub key: Key,
    pub version: Version,
    expires_at: i64,
}

impl Inputs {
    pub fn new(store: Arc<dyn KvStore>, retention: Duration) -> Self {
        Self { store, retention }
    }

    /// Stores the input in an item of its own if it is large. That item is
    /// written first, so a schedule never refers to an input that is missing.
    /// Its key contains the ID of the schedule, so another call for the same name
    /// cannot replace it. `updated_at` is for an input that comes with an update.
    pub async fn store_if_large(
        &self,
        schedule: &Schedule,
        updated_at: Option<Timestamp>,
    ) -> Result<Option<StoredInput>, StorageError> {
        let input = &schedule.request.target.input;
        if input.len() <= LARGE_INPUT {
            return Ok(None);
        }
        let key = input_key(&schedule.tenant, &schedule.name, &schedule.id, updated_at);
        let expires_at = schedule.deadline().plus(self.retention).plus(INPUT_MARGIN);
        let expires_at = expires_at.as_seconds();
        let attributes = to_attributes([
            (attribute::INPUT, input.as_str().into()),
            (attribute::EXPIRES_AT, expires_at.into()),
        ]);
        let version = self.store.put(&key, attributes, Condition::Absent).await?;
        Ok(Some(StoredInput {
            key,
            version,
            expires_at,
        }))
    }

    /// Makes sure that an input outlasts a schedule that is due at `due_at`.
    ///
    /// Fails with [`StorageError::Conflict`] only if the input is gone. An update
    /// has then replaced it, so the schedule has changed as well. If the input is
    /// there and has changed, it was given more time: by an earlier try of the
    /// same change, or by another server. Whether the schedule has changed is
    /// found out when it is written.
    pub async fn keep(
        &self,
        input: &StoredInput,
        due_at: Timestamp,
    ) -> Result<StoredInput, StorageError> {
        let needed_until = due_at.plus(self.retention);
        let is_enough = |input: &StoredInput| {
            input.expires_at >= needed_until.plus(INPUT_MARGIN / 2).as_seconds()
        };
        if is_enough(input) {
            return Ok(input.clone());
        }
        let expires_at = needed_until.plus(INPUT_MARGIN).as_seconds();
        let changes = Changes::from([(attribute::EXPIRES_AT.to_owned(), Some(expires_at.into()))]);
        match self.store.update(&input.key, changes, &input.version).await {
            Ok(version) => Ok(StoredInput {
                key: input.key.clone(),
                version,
                expires_at,
            }),
            Err(KvError::Conflict) => {
                let (_, current) = self.load(&input.key).await?.ok_or(StorageError::Conflict)?;
                if is_enough(&current) {
                    Ok(current)
                } else {
                    let reason = "its input was changed at the same time".to_owned();
                    Err(StorageError::Unavailable(reason))
                }
            }
            Err(error) => Err(error.into()),
        }
    }

    /// The text of an input, and what is needed to change its item. Returns
    /// `None` if there is no such item.
    pub async fn load(&self, key: &Key) -> Result<Option<(String, StoredInput)>, StorageError> {
        let Some(item) = self.store.get(key).await? else {
            return Ok(None);
        };
        let text = text(&item, attribute::INPUT)?.to_owned();
        let expires_at = item
            .attributes
            .get(attribute::EXPIRES_AT)
            .and_then(|time| time.as_integer())
            .ok_or_else(|| unreadable(&item, "it does not say when it expires".to_owned()))?;
        let input = StoredInput {
            key: item.key,
            expires_at,
            version: item.version,
        };
        Ok(Some((text, input)))
    }

    /// Deletes an input that no schedule refers to. If that fails, it expires.
    pub async fn delete_unused(&self, input: &StoredInput) {
        if let Err(error) = self.store.delete(&input.key, &input.version).await {
            tracing::debug!(%error, "could not delete an unused input; it will expire");
        }
    }
}
