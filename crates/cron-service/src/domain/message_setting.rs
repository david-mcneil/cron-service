//! Where a tenant wants to be told of its failures.

use url::Url;

use super::Timestamp;

/// Where the failure messages of a tenant go. A tenant has one of these or none.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MessageSetting {
    pub url: Url,
    /// When the tenant first gave a URL. Nothing that failed before is told.
    pub created_at: Timestamp,
}

impl MessageSetting {
    /// The setting of a tenant that has asked for messages at `now`.
    pub fn new(url: Url, now: Timestamp) -> Self {
        Self {
            url,
            created_at: now,
        }
    }

    /// The same setting with another URL.
    pub fn with_url(&self, url: Url) -> Self {
        Self {
            url,
            ..self.clone()
        }
    }
}
