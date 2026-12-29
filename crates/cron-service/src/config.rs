use std::collections::HashSet;
use std::net::SocketAddr;
use std::time::Duration;

use serde::Deserialize;
use thiserror::Error;

use crate::api::ApiKey;
use crate::delivery::TargetPolicy;
use crate::dispatcher;
use crate::domain::{END_MARGIN, Name};

/// The settings of a server, as read from a TOML file. `config.example.toml`
/// lists them all.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub(crate) listen: SocketAddr,
    /// Has no default. A server that kept everything in memory because this
    /// was forgotten would look healthy until its next restart.
    pub(crate) store: StoreConfig,
    pub(crate) api_keys: Vec<ApiKeyConfig>,
    #[serde(default)]
    pub(crate) api: ApiConfig,
    #[serde(default)]
    pub(crate) delivery: DeliveryConfig,
    #[serde(default)]
    pub(crate) dispatcher: DispatcherConfig,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase", deny_unknown_fields)]
pub enum StoreConfig {
    /// Keeps everything in this process and loses it on exit.
    Memory {},
    #[serde(rename = "dynamodb")]
    DynamoDb {
        table: String,
        /// Replaces the AWS endpoint, for DynamoDB Local.
        endpoint: Option<String>,
        #[serde(default)]
        create_table: bool,
        #[serde(default = "default_call_timeout_ms")]
        call_timeout_ms: u64,
    },
}

fn default_call_timeout_ms() -> u64 {
    2_000
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApiKeyConfig {
    pub tenant: Name,
    /// The SHA-256 hash of the key in hexadecimal, so that somebody who reads
    /// the file cannot use the key.
    pub sha256: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ApiConfig {
    pub request_timeout_ms: u64,
    /// Requests beyond this many at once are turned away.
    pub max_concurrent_requests: usize,
    /// Connections beyond this many wait to be accepted.
    pub max_connections: usize,
    /// The steady rate each tenant may use on this server.
    pub requests_per_second: f64,
    /// How many requests a tenant that has been idle can make at once.
    pub burst: u32,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DeliveryConfig {
    pub timeout_ms: u64,
    /// Allows plain HTTP and private addresses. For development only.
    pub allow_any_address: bool,
    pub retention_days: u32,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DispatcherConfig {
    pub poll_interval_ms: u64,
    pub poll_limit: usize,
    pub max_in_flight: usize,
    pub max_in_flight_per_tenant: usize,
    pub claim_ms: u64,
    pub max_shards: usize,
    pub lease_ms: u64,
    pub drain_timeout_ms: u64,
}

impl Default for ApiConfig {
    fn default() -> Self {
        Self {
            request_timeout_ms: 5_000,
            max_concurrent_requests: 500,
            max_connections: 2_000,
            requests_per_second: 50.0,
            burst: 100,
        }
    }
}

impl Default for DeliveryConfig {
    fn default() -> Self {
        Self {
            timeout_ms: 10_000,
            allow_any_address: false,
            retention_days: 7,
        }
    }
}

impl Default for DispatcherConfig {
    fn default() -> Self {
        Self {
            poll_interval_ms: 1_000,
            poll_limit: 500,
            max_in_flight: 200,
            max_in_flight_per_tenant: 50,
            claim_ms: 30_000,
            max_shards: 16,
            lease_ms: 15_000,
            drain_timeout_ms: 15_000,
        }
    }
}

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error(transparent)]
    Syntax(#[from] toml::de::Error),
    #[error("{0}")]
    Invalid(String),
}

impl Config {
    pub fn parse(text: &str) -> Result<Self, ConfigError> {
        let config: Self = toml::from_str(text)?;
        config.validate()?;
        Ok(config)
    }

    /// Checks the rules between settings that the dispatcher relies on, so
    /// that a mistake stops the server at startup and not during an incident.
    pub fn validate(&self) -> Result<(), ConfigError> {
        let (api, delivery, dispatcher) = (&self.api, &self.delivery, &self.dispatcher);
        let positive = [
            ("api.request_timeout_ms", api.request_timeout_ms > 0),
            (
                "api.max_concurrent_requests",
                api.max_concurrent_requests > 0,
            ),
            ("api.max_connections", api.max_connections > 0),
            (
                "api.requests_per_second",
                api.requests_per_second > 0.0 && api.requests_per_second.is_finite(),
            ),
            ("api.burst", api.burst > 0),
            ("delivery.timeout_ms", delivery.timeout_ms > 0),
            ("delivery.retention_days", delivery.retention_days > 0),
            (
                "dispatcher.poll_interval_ms",
                dispatcher.poll_interval_ms > 0,
            ),
            ("dispatcher.max_in_flight", dispatcher.max_in_flight > 0),
            (
                "dispatcher.max_in_flight_per_tenant",
                dispatcher.max_in_flight_per_tenant > 0,
            ),
            ("dispatcher.max_shards", dispatcher.max_shards > 0),
        ];
        for (name, is_valid) in positive {
            require(is_valid, || format!("{name} must be greater than 0"))?;
        }
        require((1..=1000).contains(&dispatcher.poll_limit), || {
            "dispatcher.poll_limit must be between 1 and 1000".to_owned()
        })?;

        // Otherwise one tenant with a slow target could take every slot, and
        // hold up all the others.
        let leaves_room = dispatcher.max_in_flight_per_tenant < dispatcher.max_in_flight;
        require(leaves_room, || {
            "dispatcher.max_in_flight_per_tenant must be less than \
             dispatcher.max_in_flight, so that one tenant cannot use all of it"
                .to_owned()
        })?;

        let call_timeout = match &self.store {
            StoreConfig::Memory {} => 0,
            StoreConfig::DynamoDb {
                call_timeout_ms, ..
            } => {
                require(*call_timeout_ms > 0, || {
                    "store.call_timeout_ms must be greater than 0".to_owned()
                })?;
                *call_timeout_ms
            }
        };
        // One write claims the schedule and another records the outcome. If the
        // claim gets no answer, up to two reads find out whether it worked.
        let needed = delivery
            .timeout_ms
            .saturating_add(call_timeout.saturating_mul(4));
        require(dispatcher.claim_ms > needed, || {
            format!(
                "dispatcher.claim_ms must be greater than {needed}, which is \
                 delivery.timeout_ms plus four store calls; otherwise a second \
                 worker could deliver an event while the first still is"
            )
        })?;
        // Leases are renewed every third of their length, after a poll.
        let slowest_renewal = dispatcher.poll_interval_ms.saturating_add(call_timeout);
        require(dispatcher.lease_ms / 3 >= slowest_renewal, || {
            "dispatcher.lease_ms must be at least three times \
             dispatcher.poll_interval_ms plus store.call_timeout_ms"
                .to_owned()
        })?;

        // After a crash, another worker notices at its next renewal that the
        // leases have run out, and then polls. The 10% are for random timing.
        let takeover =
            (dispatcher.lease_ms as f64 * 4.0 / 3.0 + dispatcher.poll_interval_ms as f64) * 1.1;
        require(takeover <= END_MARGIN.as_millis() as f64, || {
            format!(
                "dispatcher.lease_ms and dispatcher.poll_interval_ms are too long: another \
                 worker has to take over within the {} seconds that are kept free at the \
                 end of a time window",
                END_MARGIN.as_secs()
            )
        })?;

        require(!self.api_keys.is_empty(), || {
            "at least one entry in api_keys is needed".to_owned()
        })?;
        let mut seen = HashSet::new();
        for key in self.parsed_api_keys()? {
            require(seen.insert(key.hash), || {
                format!("the API key of tenant {} is used twice", key.tenant)
            })?;
        }
        Ok(())
    }

    pub(crate) fn parsed_api_keys(&self) -> Result<Vec<ApiKey>, ConfigError> {
        self.api_keys
            .iter()
            .map(|key| {
                let hash = parse_sha256(&key.sha256).ok_or_else(|| {
                    ConfigError::Invalid(format!(
                        "the sha256 of tenant {} must be 64 hexadecimal digits",
                        key.tenant
                    ))
                })?;
                Ok(ApiKey {
                    tenant: key.tenant.clone(),
                    hash,
                })
            })
            .collect()
    }

    pub(crate) fn target_policy(&self) -> TargetPolicy {
        if self.delivery.allow_any_address {
            TargetPolicy::Any
        } else {
            TargetPolicy::Public
        }
    }

    pub(crate) fn retention(&self) -> Duration {
        Duration::from_secs(u64::from(self.delivery.retention_days) * 24 * 60 * 60)
    }

    pub(crate) fn dispatcher_settings(&self) -> dispatcher::Settings {
        let dispatcher = &self.dispatcher;
        dispatcher::Settings {
            poll_interval: Duration::from_millis(dispatcher.poll_interval_ms),
            poll_limit: dispatcher.poll_limit,
            max_in_flight: dispatcher.max_in_flight,
            max_in_flight_per_tenant: dispatcher.max_in_flight_per_tenant,
            delivery_timeout: Duration::from_millis(self.delivery.timeout_ms),
            claim_length: Duration::from_millis(dispatcher.claim_ms),
            max_shards: dispatcher.max_shards,
            lease_length: Duration::from_millis(dispatcher.lease_ms),
            drain_timeout: Duration::from_millis(dispatcher.drain_timeout_ms),
        }
    }
}

fn require(condition: bool, message: impl FnOnce() -> String) -> Result<(), ConfigError> {
    if condition {
        Ok(())
    } else {
        Err(ConfigError::Invalid(message()))
    }
}

fn parse_sha256(text: &str) -> Option<[u8; 32]> {
    if text.len() != 64 || !text.is_ascii() {
        return None;
    }
    let mut hash = [0; 32];
    for (index, byte) in hash.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[index * 2..index * 2 + 2], 16).ok()?;
    }
    Some(hash)
}

#[cfg(test)]
mod tests {
    use super::*;

    const EXAMPLE: &str = include_str!("../../../config.example.toml");

    /// The example with a hash in the place that it leaves open.
    fn example_text() -> String {
        EXAMPLE.replace("REPLACE-WITH-A-HASH", &"ab".repeat(32))
    }

    fn example() -> Config {
        Config::parse(&example_text()).unwrap()
    }

    /// Whoever copies the file must not end up with a key that is public.
    #[test]
    fn the_example_has_no_key_that_works() {
        let error = Config::parse(EXAMPLE).unwrap_err().to_string();
        assert!(error.contains("sha256 of tenant acme"), "{error}");
    }

    #[test]
    fn one_tenant_cannot_have_every_slot() {
        let message = error_after(|config| config.dispatcher.max_in_flight = 50);
        assert!(message.contains("max_in_flight_per_tenant"), "{message}");
    }

    fn error_after(change: impl FnOnce(&mut Config)) -> String {
        let mut config = example();
        change(&mut config);
        config.validate().unwrap_err().to_string()
    }

    /// The example shows every default, so its values have to match.
    #[test]
    fn the_example_file_is_valid_and_shows_the_defaults() {
        let example = example();
        assert!(matches!(example.store, StoreConfig::DynamoDb { .. }));
        let debug = |value: &dyn std::fmt::Debug| format!("{value:?}");
        assert_eq!(debug(&example.api), debug(&ApiConfig::default()));
        assert_eq!(debug(&example.delivery), debug(&DeliveryConfig::default()));
        assert_eq!(
            debug(&example.dispatcher),
            debug(&DispatcherConfig::default())
        );
    }

    #[test]
    fn unknown_settings_are_errors() {
        let text = example_text().replace("burst", "bursts");
        assert!(Config::parse(&text).is_err());
    }

    #[test]
    fn the_store_has_to_be_chosen() {
        let example = example_text();
        let start = example.find("\n[store]").unwrap();
        let end = example.find("\n[api]").unwrap();
        let with_store = |store: &str| {
            let text = format!("{}\n{store}{}", &example[..start], &example[end..]);
            Config::parse(&text)
        };
        assert!(with_store("").is_err());
        assert!(with_store("[store]\nkind = \"memory\"\n").is_ok());
        assert!(with_store("[store]\nkind = \"memory\"\ntable = \"t\"\n").is_err());
    }

    #[test]
    fn a_claim_has_to_outlast_a_delivery() {
        let message = error_after(|config| config.dispatcher.claim_ms = 14_000);
        assert!(message.contains("claim_ms"), "{message}");
    }

    #[test]
    fn a_lease_has_to_outlast_a_few_polls() {
        let message = error_after(|config| config.dispatcher.lease_ms = 8_000);
        assert!(message.contains("lease_ms"), "{message}");
    }

    #[test]
    fn a_takeover_has_to_fit_in_the_margin_of_a_window() {
        let message = error_after(|config| config.dispatcher.lease_ms = 25_000);
        assert!(message.contains("take over"), "{message}");
    }

    #[test]
    fn zero_limits_are_errors() {
        let message = error_after(|config| config.dispatcher.max_in_flight = 0);
        assert!(message.contains("max_in_flight"), "{message}");
        let message = error_after(|config| config.api.requests_per_second = f64::NAN);
        assert!(message.contains("requests_per_second"), "{message}");
    }

    #[test]
    fn api_keys_are_checked() {
        assert!(error_after(|config| config.api_keys.clear()).contains("api_keys"));
        let message = error_after(|config| config.api_keys[0].sha256 = "xyz".to_owned());
        assert!(message.contains("hexadecimal"), "{message}");
        let message = error_after(|config| config.api_keys.push(config.api_keys[0].clone()));
        assert!(message.contains("twice"), "{message}");
    }
}
