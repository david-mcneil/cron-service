use std::collections::HashSet;
use std::net::SocketAddr;
use std::time::Duration;

use serde::{Deserialize, Deserializer};
use thiserror::Error;

use crate::api;
use crate::delivery::TargetPolicy;
use crate::dispatcher;
use crate::domain::{END_MARGIN, KeyHash};

/// Each delivery may need a thread, see [`Config::blocking_threads`].
const MOST_IN_FLIGHT: usize = 10_000;

/// More than a process can have files open.
const MOST_REQUESTS: usize = 1_000_000;

/// For the lookups that the store's client makes, and for reading files.
const OTHER_BLOCKING_THREADS: usize = 50;

const DAY: Duration = Duration::from_secs(24 * 60 * 60);

/// The settings of a server. A value of this type has passed all checks.
#[derive(Debug, Clone)]
pub struct Config {
    pub(crate) listen: SocketAddr,
    pub(crate) store: StoreConfig,
    pub(crate) max_connections: usize,
    pub(crate) api: api::Settings,
    pub(crate) dispatcher: dispatcher::Settings,
    pub(crate) retention: Duration,
}

/// The configuration file as it is written, before any check that involves
/// more than one setting. `config.example.toml` lists everything in it.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfigFile {
    listen: SocketAddr,
    /// Has no default. A server that kept everything in memory because this
    /// was forgotten would look healthy until its next restart.
    store: StoreConfig,
    /// The SHA-256 hashes of the keys that can manage the tenants' API keys.
    admin_keys: Vec<String>,
    #[serde(default)]
    api: ApiSection,
    #[serde(default)]
    delivery: DeliverySection,
    #[serde(default)]
    dispatcher: DispatcherSection,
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
        #[serde(
            rename = "call_timeout_ms",
            default = "default_call_timeout",
            deserialize_with = "milliseconds"
        )]
        call_timeout: Duration,
    },
}

fn default_call_timeout() -> Duration {
    Duration::from_secs(2)
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct ApiSection {
    #[serde(rename = "request_timeout_ms", deserialize_with = "milliseconds")]
    request_timeout: Duration,
    /// Requests beyond this many at once are turned away.
    max_concurrent_requests: usize,
    /// Of these, how many one tenant can have. Otherwise a few tenants that send
    /// their requests slowly could keep everybody else out.
    max_concurrent_requests_per_tenant: usize,
    /// Connections beyond this many wait to be accepted.
    max_connections: usize,
    /// The steady rate each tenant may use on this server.
    requests_per_second: f64,
    /// How many requests a tenant that has been idle can make at once.
    burst: u32,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct DeliverySection {
    #[serde(rename = "timeout_ms", deserialize_with = "milliseconds")]
    timeout: Duration,
    /// Allows plain HTTP and private addresses. For development only.
    allow_any_address: bool,
    #[serde(rename = "retention_days", deserialize_with = "days")]
    retention: Duration,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct DispatcherSection {
    #[serde(rename = "poll_interval_ms", deserialize_with = "milliseconds")]
    poll_interval: Duration,
    poll_limit: usize,
    max_in_flight: usize,
    max_in_flight_per_tenant: usize,
    max_in_flight_per_target: usize,
    max_in_flight_per_host: usize,
    #[serde(rename = "claim_ms", deserialize_with = "milliseconds")]
    claim: Duration,
    #[serde(rename = "lease_ms", deserialize_with = "milliseconds")]
    lease: Duration,
    #[serde(rename = "drain_timeout_ms", deserialize_with = "milliseconds")]
    drain_timeout: Duration,
}

impl Default for ApiSection {
    fn default() -> Self {
        Self {
            request_timeout: Duration::from_secs(5),
            max_concurrent_requests: 500,
            max_concurrent_requests_per_tenant: 100,
            max_connections: 2_000,
            requests_per_second: 50.0,
            burst: 100,
        }
    }
}

impl Default for DeliverySection {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(10),
            allow_any_address: false,
            retention: 7 * DAY,
        }
    }
}

impl Default for DispatcherSection {
    fn default() -> Self {
        Self {
            poll_interval: Duration::from_secs(1),
            poll_limit: 500,
            max_in_flight: 4000,
            max_in_flight_per_tenant: 50,
            max_in_flight_per_target: 10,
            max_in_flight_per_host: 1000,
            claim: Duration::from_secs(30),
            lease: Duration::from_secs(15),
            drain_timeout: Duration::from_secs(15),
        }
    }
}

fn milliseconds<'de, D: Deserializer<'de>>(value: D) -> Result<Duration, D::Error> {
    u64::deserialize(value).map(Duration::from_millis)
}

fn days<'de, D: Deserializer<'de>>(value: D) -> Result<Duration, D::Error> {
    u32::deserialize(value).map(|days| days * DAY)
}

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error(transparent)]
    Syntax(#[from] toml::de::Error),
    #[error("{0}")]
    Invalid(String),
}

impl Config {
    /// Reads the text of a configuration file. A mistake in it stops the
    /// server at startup and not during an incident.
    pub fn parse(text: &str) -> Result<Self, ConfigError> {
        toml::from_str::<ConfigFile>(text)?.try_into()
    }

    /// How many threads the Tokio runtime needs for blocking calls, which here
    /// are lookups of host names. Each delivery makes one at most, so with this
    /// many no delivery ever waits for a lookup of another.
    pub fn blocking_threads(&self) -> usize {
        self.dispatcher
            .max_in_flight
            .saturating_add(OTHER_BLOCKING_THREADS)
    }
}

impl TryFrom<ConfigFile> for Config {
    type Error = ConfigError;

    fn try_from(file: ConfigFile) -> Result<Self, ConfigError> {
        file.check_limits()?;
        file.check_timing()?;
        let admin_keys = parse_admin_keys(&file.admin_keys)?;
        let ConfigFile {
            listen,
            store,
            admin_keys: _,
            api,
            delivery,
            dispatcher,
        } = file;
        Ok(Self {
            listen,
            store,
            max_connections: api.max_connections,
            api: api::Settings {
                request_timeout: api.request_timeout,
                max_concurrent_requests: api.max_concurrent_requests,
                max_concurrent_requests_per_tenant: api.max_concurrent_requests_per_tenant,
                requests_per_second: api.requests_per_second,
                burst: api.burst,
                target_policy: if delivery.allow_any_address {
                    TargetPolicy::Any
                } else {
                    TargetPolicy::Public
                },
                admin_keys,
            },
            dispatcher: dispatcher::Settings {
                poll_interval: dispatcher.poll_interval,
                poll_limit: dispatcher.poll_limit,
                max_in_flight: dispatcher.max_in_flight,
                max_in_flight_per_tenant: dispatcher.max_in_flight_per_tenant,
                max_in_flight_per_target: dispatcher.max_in_flight_per_target,
                max_in_flight_per_host: dispatcher.max_in_flight_per_host,
                delivery_timeout: delivery.timeout,
                claim_length: dispatcher.claim,
                lease_length: dispatcher.lease,
                drain_timeout: dispatcher.drain_timeout,
            },
            retention: delivery.retention,
        })
    }
}

impl ConfigFile {
    fn check_limits(&self) -> Result<(), ConfigError> {
        let (api, delivery, dispatcher) = (&self.api, &self.delivery, &self.dispatcher);
        let rate = api.requests_per_second;
        let positive = [
            ("api.request_timeout_ms", !api.request_timeout.is_zero()),
            (
                "api.max_concurrent_requests",
                api.max_concurrent_requests > 0,
            ),
            (
                "api.max_concurrent_requests_per_tenant",
                api.max_concurrent_requests_per_tenant > 0,
            ),
            ("api.max_connections", api.max_connections > 0),
            ("api.requests_per_second", rate > 0.0 && rate.is_finite()),
            ("api.burst", api.burst > 0),
            ("delivery.timeout_ms", !delivery.timeout.is_zero()),
            ("delivery.retention_days", !delivery.retention.is_zero()),
            (
                "dispatcher.poll_interval_ms",
                !dispatcher.poll_interval.is_zero(),
            ),
            ("dispatcher.lease_ms", !dispatcher.lease.is_zero()),
            ("dispatcher.max_in_flight", dispatcher.max_in_flight > 0),
            (
                "dispatcher.max_in_flight_per_tenant",
                dispatcher.max_in_flight_per_tenant > 0,
            ),
            (
                "dispatcher.max_in_flight_per_target",
                dispatcher.max_in_flight_per_target > 0,
            ),
            (
                "dispatcher.max_in_flight_per_host",
                dispatcher.max_in_flight_per_host > 0,
            ),
            (
                "store.call_timeout_ms",
                self.call_timeout() != Some(Duration::ZERO),
            ),
        ];
        for (name, is_valid) in positive {
            require(is_valid, || format!("{name} must be greater than 0"))?;
        }
        let at_most = [
            (
                "api.max_concurrent_requests",
                api.max_concurrent_requests,
                MOST_REQUESTS,
            ),
            ("api.max_connections", api.max_connections, MOST_REQUESTS),
            (
                "dispatcher.max_in_flight",
                dispatcher.max_in_flight,
                MOST_IN_FLIGHT,
            ),
        ];
        for (name, value, most) in at_most {
            require(value <= most, || format!("{name} must be at most {most}"))?;
        }
        require((1..=1000).contains(&dispatcher.poll_limit), || {
            "dispatcher.poll_limit must be between 1 and 1000".to_owned()
        })?;
        let leaves_room = api.max_concurrent_requests_per_tenant < api.max_concurrent_requests;
        require(leaves_room, || {
            "api.max_concurrent_requests_per_tenant must be less than \
             api.max_concurrent_requests, so that one tenant cannot use all of it"
                .to_owned()
        })?;
        // Otherwise one tenant with a slow target could take every slot, and
        // hold up all the others.
        let leaves_room = dispatcher.max_in_flight_per_tenant < dispatcher.max_in_flight;
        require(leaves_room, || {
            "dispatcher.max_in_flight_per_tenant must be less than \
             dispatcher.max_in_flight, so that one tenant cannot use all of it"
                .to_owned()
        })?;
        // Equal limits are fine for tenants that have one target each.
        let has_effect = dispatcher.max_in_flight_per_target <= dispatcher.max_in_flight_per_tenant;
        require(has_effect, || {
            "dispatcher.max_in_flight_per_target must not be greater than \
             dispatcher.max_in_flight_per_tenant"
                .to_owned()
        })?;
        let has_effect = dispatcher.max_in_flight_per_target <= dispatcher.max_in_flight_per_host;
        require(has_effect, || {
            "dispatcher.max_in_flight_per_target must not be greater than \
             dispatcher.max_in_flight_per_host"
                .to_owned()
        })?;
        // Many tenants can use the same host.
        let leaves_room = dispatcher.max_in_flight_per_host < dispatcher.max_in_flight;
        require(leaves_room, || {
            "dispatcher.max_in_flight_per_host must be less than \
             dispatcher.max_in_flight, so that a host that is down cannot use all of it"
                .to_owned()
        })
    }

    /// Checks the rules between times that the dispatcher relies on.
    fn check_timing(&self) -> Result<(), ConfigError> {
        let dispatcher = &self.dispatcher;
        let call_timeout = self.call_timeout().unwrap_or_default();
        // One write claims the schedule and another records the outcome. If the
        // claim gets no answer, up to two reads find out whether it worked.
        let calls = call_timeout.saturating_mul(4);
        let needed = self.delivery.timeout.saturating_add(calls);
        require(dispatcher.claim > needed, || {
            format!(
                "dispatcher.claim_ms must be greater than {}, which is \
                 delivery.timeout_ms plus four store calls; otherwise a second \
                 server could deliver an event while the first still is",
                needed.as_millis()
            )
        })?;
        // Leases are renewed every third of their length. That takes a query
        // and then a write, and has to end before the next renewal starts.
        let slowest_renewal = call_timeout.saturating_mul(2);
        require(dispatcher.lease / 3 >= slowest_renewal, || {
            "dispatcher.lease_ms must be at least six times store.call_timeout_ms".to_owned()
        })?;
        // After a crash, another server notices at its next renewal that the
        // leases have run out, and then polls. The 10% are for random timing.
        let takeover = dispatcher
            .lease
            .saturating_add(dispatcher.lease / 3)
            .saturating_add(dispatcher.poll_interval);
        require(takeover <= END_MARGIN.div_f64(1.1), || {
            format!(
                "dispatcher.lease_ms and dispatcher.poll_interval_ms are too long: another \
                 server has to take over within the {} seconds that are kept free at the \
                 end of a time window",
                END_MARGIN.as_secs()
            )
        })
    }

    /// `None` for a store that is never waited for.
    fn call_timeout(&self) -> Option<Duration> {
        match self.store {
            StoreConfig::Memory {} => None,
            StoreConfig::DynamoDb { call_timeout, .. } => Some(call_timeout),
        }
    }
}

/// There has to be one, because nobody could add the first tenant without it.
fn parse_admin_keys(hashes: &[String]) -> Result<HashSet<KeyHash>, ConfigError> {
    require(!hashes.is_empty(), || {
        "at least one entry in admin_keys is needed".to_owned()
    })?;
    let parse = |hash: &String| {
        KeyHash::try_from(hash.as_str())
            .map_err(|error| ConfigError::Invalid(format!("each entry in admin_keys {error}")))
    };
    hashes.iter().map(parse).collect()
}

fn require(condition: bool, message: impl FnOnce() -> String) -> Result<(), ConfigError> {
    if condition {
        Ok(())
    } else {
        Err(ConfigError::Invalid(message()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const EXAMPLE: &str = include_str!("../../../config.example.toml");

    /// The example with a hash in the place that it leaves open.
    fn example_text() -> String {
        EXAMPLE.replace("REPLACE-WITH-A-HASH", &"ab".repeat(32))
    }

    fn example() -> ConfigFile {
        toml::from_str(&example_text()).unwrap()
    }

    /// Whoever copies the file must not end up with a key that is public.
    #[test]
    fn the_example_has_no_key_that_works() {
        let error = Config::parse(EXAMPLE).unwrap_err().to_string();
        assert!(error.contains("admin_keys"), "{error}");
    }

    #[test]
    fn one_tenant_cannot_have_every_slot() {
        let message = error_after(|config| config.dispatcher.max_in_flight = 50);
        assert!(message.contains("max_in_flight_per_tenant"), "{message}");
    }

    #[test]
    fn one_host_cannot_have_every_slot() {
        let message = error_after(|config| config.dispatcher.max_in_flight = 1000);
        assert!(message.contains("max_in_flight_per_host"), "{message}");
        let message = error_after(|config| config.dispatcher.max_in_flight_per_host = 9);
        assert!(message.contains("max_in_flight_per_host"), "{message}");
    }

    #[test]
    fn a_target_cannot_have_more_than_its_tenant() {
        let message = error_after(|config| config.dispatcher.max_in_flight_per_target = 51);
        assert!(message.contains("max_in_flight_per_target"), "{message}");
    }

    fn error_after(change: impl FnOnce(&mut ConfigFile)) -> String {
        let mut file = example();
        change(&mut file);
        Config::try_from(file).unwrap_err().to_string()
    }

    /// The example shows every default, so its values have to match.
    #[test]
    fn the_example_file_is_valid_and_shows_the_defaults() {
        assert!(Config::parse(&example_text()).is_ok());
        let example = example();
        assert!(matches!(example.store, StoreConfig::DynamoDb { .. }));
        let debug = |value: &dyn std::fmt::Debug| format!("{value:?}");
        assert_eq!(debug(&example.api), debug(&ApiSection::default()));
        assert_eq!(debug(&example.delivery), debug(&DeliverySection::default()));
        assert_eq!(
            debug(&example.dispatcher),
            debug(&DispatcherSection::default())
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
        let message = error_after(|config| config.dispatcher.claim = Duration::from_secs(14));
        assert!(message.contains("claim_ms"), "{message}");
    }

    #[test]
    fn a_lease_has_to_outlast_its_renewal() {
        let message = error_after(|config| config.dispatcher.lease = Duration::from_secs(8));
        assert!(message.contains("lease_ms"), "{message}");
    }

    #[test]
    fn a_takeover_has_to_fit_in_the_margin_of_a_window() {
        let message = error_after(|config| config.dispatcher.lease = Duration::from_secs(25));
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
    fn one_tenant_cannot_have_all_requests() {
        let message = error_after(|config| config.api.max_concurrent_requests = 100);
        assert!(message.contains("requests_per_tenant"), "{message}");
    }

    #[test]
    fn enormous_limits_are_errors() {
        for (name, change) in [
            ("max_in_flight", |file: &mut ConfigFile| {
                file.dispatcher.max_in_flight = usize::MAX;
            }),
            ("max_connections", |file: &mut ConfigFile| {
                file.api.max_connections = usize::MAX;
            }),
            ("max_concurrent_requests", |file: &mut ConfigFile| {
                file.api.max_concurrent_requests = usize::MAX;
            }),
        ] as [(&str, fn(&mut ConfigFile)); 3]
        {
            let message = error_after(change);
            assert!(message.contains(name) && message.contains("at most"));
        }
    }

    /// The largest numbers that the file can hold must not cause a panic.
    #[test]
    fn enormous_times_are_checked_too() {
        let longest = Duration::from_millis(u64::MAX);
        for change in [
            |file: &mut ConfigFile, time| file.delivery.timeout = time,
            |file: &mut ConfigFile, time| file.dispatcher.poll_interval = time,
            |file: &mut ConfigFile, time| file.dispatcher.lease = time,
        ] {
            let message = error_after(|file| change(file, longest));
            assert!(message.contains("dispatcher."), "{message}");
        }
    }

    #[test]
    fn admin_keys_are_checked() {
        assert!(error_after(|config| config.admin_keys.clear()).contains("admin_keys"));
        let message = error_after(|config| config.admin_keys[0] = "xyz".to_owned());
        assert!(message.contains("hexadecimal"), "{message}");
    }
}
