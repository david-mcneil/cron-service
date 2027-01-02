//! Reads the configuration file of a server and checks it.
//!
//! Each part of the server defines and checks its own settings. This file puts
//! them together, and checks the rules between settings of different parts. For
//! example, the claim that a server has on an event has to last longer than an
//! attempt to deliver it can take. A [`Config`] can only be made by passing all
//! checks, so no other code has to check again.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use ipnet::IpNet;
use serde::de::Error as _;
use serde::{Deserialize, Deserializer};
use thiserror::Error;

use crate::api;
use crate::delivery::{AllowedAddresses, TargetPolicy};
use crate::dispatcher;
use crate::domain::{END_MARGIN, KeyHash};
use crate::host_rules::KnownHosts;
use crate::settings::{days, milliseconds, require, require_positive};
use crate::signing::SigningKey;
use crate::targets::CODES_AT_ONCE;

/// For the lookups that the store's client makes, for reading files, and for the
/// lookups when a target is registered.
const OTHER_BLOCKING_THREADS: usize = 50 + CODES_AT_ONCE;

/// What a server does. Servers that do different things share the work through the
/// table, and need nothing else from each other.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Role {
    /// Takes calls of the API and sends events.
    #[default]
    Both,
    /// Takes calls of the API. It sends no events, except for the codes with which
    /// tenants register targets.
    Api,
    /// Sends events.
    Worker,
}

/// The settings of a server. A value of this type has passed all checks.
#[derive(Debug, Clone)]
pub struct Config {
    #[cfg_attr(
        not(feature = "server"),
        expect(dead_code, reason = "only `server` can leave out a part")
    )]
    pub(crate) role: Role,
    #[cfg_attr(
        not(feature = "server"),
        expect(dead_code, reason = "only `server` listens")
    )]
    pub(crate) listen: SocketAddr,
    #[cfg_attr(
        not(feature = "server"),
        expect(dead_code, reason = "only `server` opens a store")
    )]
    pub(crate) store: StoreConfig,
    /// The keys that can manage the tenants' API keys.
    pub(crate) admin_keys: HashSet<KeyHash>,
    /// Every request to a target is signed with a secret from each of these.
    pub(crate) signing_keys: Vec<SigningKey>,
    pub(crate) api: api::Settings,
    pub(crate) delivery: DeliverySettings,
    pub(crate) dispatcher: dispatcher::Settings,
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
    #[serde(deserialize_with = "keys")]
    admin_keys: Vec<String>,
    /// The only secrets in the file, each of 64 hexadecimal digits.
    #[serde(deserialize_with = "keys")]
    signing_keys: Vec<String>,
    #[serde(default)]
    api: api::Settings,
    #[serde(default)]
    delivery: DeliverySettings,
    #[serde(default)]
    dispatcher: dispatcher::Settings,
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
        /// Whether to start even if the table can be deleted, or cannot be
        /// restored.
        #[serde(default)]
        allow_unprotected_table: bool,
        #[serde(
            rename = "call_timeout_ms",
            default = "default_call_timeout",
            deserialize_with = "milliseconds"
        )]
        call_timeout: Duration,
    },
}

/// Reads a list of keys. The error that the library would make repeats what was
/// written, and errors go to the log.
fn keys<'de, D: Deserializer<'de>>(value: D) -> Result<Vec<String>, D::Error> {
    Vec::deserialize(value)
        .map_err(|_| D::Error::custom("this has to be a list of texts, such as [\"...\"]"))
}

fn default_call_timeout() -> Duration {
    Duration::from_secs(2)
}

/// This section is about more than one part of the server.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DeliverySettings {
    #[serde(rename = "timeout_ms", deserialize_with = "milliseconds")]
    pub timeout: Duration,
    /// Allows plain HTTP and private addresses. For development only.
    pub allow_any_address: bool,
    /// Ranges of public addresses that events must not go to, such as those of
    /// internal services that have one.
    pub blocked_addresses: Vec<IpNet>,
    /// Refuses every host that the operator has not allowed.
    pub only_allowed_hosts: bool,
    /// Whether a tenant has to show that a target is theirs.
    pub require_registered_targets: bool,
    /// How long schedules are kept after they have finished.
    #[serde(rename = "retention_days", deserialize_with = "days")]
    pub retention: Duration,
}

impl Default for DeliverySettings {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(5),
            allow_any_address: false,
            blocked_addresses: Vec::new(),
            only_allowed_hosts: false,
            require_registered_targets: true,
            retention: Duration::from_secs(7 * 24 * 60 * 60),
        }
    }
}

impl DeliverySettings {
    /// The rules for target URLs, which come from this section and from
    /// `hosts`, the rules that operators have made. Later changes of those
    /// count too.
    pub fn target_policy(&self, hosts: Arc<KnownHosts>) -> TargetPolicy {
        TargetPolicy {
            addresses: if self.allow_any_address {
                AllowedAddresses::Any
            } else {
                AllowedAddresses::Public
            },
            blocked_addresses: self.blocked_addresses.clone(),
            hosts,
            only_allowed_hosts: self.only_allowed_hosts,
        }
    }

    fn check(&self) -> Result<(), String> {
        require_positive(&[
            ("delivery.timeout_ms", !self.timeout.is_zero()),
            ("delivery.retention_days", !self.retention.is_zero()),
        ])
    }
}

#[derive(Debug, Error)]
pub enum ConfigError {
    /// Does not quote the line, as the library would. It can have a key in it,
    /// and errors go to the log.
    #[error("line {line} of the configuration: {message}")]
    Unreadable { line: usize, message: String },
    #[error("{0}")]
    Invalid(String),
}

impl Config {
    /// Reads the text of a configuration file. A mistake in it stops the
    /// server at startup and not during an incident.
    pub fn parse(text: &str) -> Result<Self, ConfigError> {
        let file: ConfigFile = toml::from_str(text).map_err(|error| {
            let start = error.span().map_or(0, |span| span.start);
            let line_ends = text.bytes().take(start).filter(|byte| *byte == b'\n');
            ConfigError::Unreadable {
                line: line_ends.count() + 1,
                message: error.message().to_owned(),
            }
        })?;
        file.try_into()
    }

    /// The same settings for a server that does this.
    #[must_use]
    pub fn with_role(self, role: Role) -> Self {
        Self { role, ..self }
    }

    /// How many threads the Tokio runtime needs for blocking calls.
    pub fn blocking_threads(&self) -> usize {
        self.dispatcher
            .blocking_threads()
            .saturating_add(OTHER_BLOCKING_THREADS)
    }
}

impl TryFrom<ConfigFile> for Config {
    type Error = ConfigError;

    fn try_from(file: ConfigFile) -> Result<Self, ConfigError> {
        file.check().map_err(ConfigError::Invalid)?;
        let admin_keys = parse_admin_keys(&file.admin_keys).map_err(ConfigError::Invalid)?;
        let signing_keys = parse_signing_keys(&file.signing_keys).map_err(ConfigError::Invalid)?;
        Ok(Self {
            role: Role::default(),
            listen: file.listen,
            store: file.store,
            admin_keys,
            signing_keys,
            api: file.api,
            delivery: file.delivery,
            dispatcher: file.dispatcher,
        })
    }
}

impl ConfigFile {
    fn check(&self) -> Result<(), String> {
        self.api.check()?;
        self.delivery.check()?;
        self.dispatcher.check()?;
        let call_timeout = self.call_timeout();
        require_positive(&[(
            "store.call_timeout_ms",
            call_timeout != Some(Duration::ZERO),
        )])?;
        self.check_timing()
    }

    /// Checks the rules between times that the dispatcher relies on.
    fn check_timing(&self) -> Result<(), String> {
        let dispatcher = &self.dispatcher;
        let call_timeout = self.call_timeout().unwrap_or_default();
        // One write claims the schedule and another records the outcome. If the
        // claim gets no answer, up to two reads find out whether it worked.
        let calls = call_timeout.saturating_mul(4);
        let needed = self.delivery.timeout.saturating_add(calls);
        require(dispatcher.claim_length > needed, || {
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
        require(dispatcher.lease_length / 3 >= slowest_renewal, || {
            "dispatcher.lease_ms must be at least six times store.call_timeout_ms".to_owned()
        })?;
        // After a crash, another server notices at its next renewal that the
        // leases have run out, and then polls. The 10% are for random timing.
        let takeover = dispatcher
            .lease_length
            .saturating_add(dispatcher.lease_length / 3)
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
fn parse_admin_keys(hashes: &[String]) -> Result<HashSet<KeyHash>, String> {
    require(!hashes.is_empty(), || {
        "at least one entry in admin_keys is needed".to_owned()
    })?;
    let parse = |hash: &String| {
        KeyHash::try_from(hash.as_str())
            .map_err(|error| format!("each entry in admin_keys {error}"))
    };
    hashes.iter().map(parse).collect()
}

/// There has to be one, so that targets can rely on the signatures. The error
/// does not repeat what was written, because it goes to the log.
fn parse_signing_keys(keys: &[String]) -> Result<Vec<SigningKey>, String> {
    require(!keys.is_empty(), || {
        "at least one entry in signing_keys is needed".to_owned()
    })?;
    let parse = |key: &String| {
        SigningKey::try_from(key.as_str())
            .map_err(|error| format!("each entry in signing_keys {error}"))
    };
    keys.iter().map(parse).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::page;

    const EXAMPLE: &str = include_str!("../../../config.example.toml");

    /// The example with something in the places that it leaves open.
    fn example_text() -> String {
        with_admin_key().replace("REPLACE-WITH-A-KEY", &"cd".repeat(32))
    }

    fn with_admin_key() -> String {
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
        let error = Config::parse(&with_admin_key()).unwrap_err().to_string();
        assert!(error.contains("signing_keys"), "{error}");
        assert!(!error.contains("REPLACE"), "{error}");
    }

    /// The error goes to the log, whatever is wrong with the line.
    #[test]
    fn a_mistake_in_the_file_does_not_show_its_keys() {
        let text = example_text();
        for (name, part) in [("admin_keys", "abababab"), ("signing_keys", "cdcdcdcd")] {
            let start = text.find(&format!("\n{name} = [")).unwrap() + 1;
            let (before, rest) = text.split_at(start);
            let end = start + rest.find(']').unwrap() + 1;
            let line = before.lines().count() + 1;
            let mut errors = 0;
            for place in start..end {
                for other in ["", " ", "\"", "'", "[", "]", "=", ",", ".", "#", "\\", "\n"] {
                    let mut changed = text.clone();
                    changed.replace_range(place..=place, other);
                    if let Err(error) = Config::parse(&changed) {
                        let error = error.to_string();
                        assert!(!error.contains(part), "{error}");
                        errors += 1;
                    }
                }
            }
            assert!(errors > 500, "{errors}");

            let with = |value: &str| {
                let mut changed = text.clone();
                changed.replace_range(start..end, &value.replace("KEY", &part.repeat(8)));
                Config::parse(&changed).unwrap_err().to_string()
            };
            let message = with(&format!("{name} = \"KEY\""));
            let expected = format!("line {line} of the configuration: this has to be a list");
            assert!(message.starts_with(&expected), "{message}");
            let message = with(&format!("{name} = [\n  \"KEY\"\n  \"KEY\"\n]"));
            assert!(message.contains("missing comma"), "{message}");
            assert!(!message.contains(part), "{message}");
            let message = with(&format!("{name}x = [\"KEY\"]"));
            assert!(message.contains(&format!("`{name}x`")), "{message}");
            assert!(!message.contains(part), "{message}");
        }
    }

    #[test]
    fn one_tenant_cannot_have_every_slot() {
        let message = error_after(|config| config.dispatcher.delivery_slots = 50);
        assert!(message.contains("delivery_slots_per_tenant"), "{message}");
    }

    #[test]
    fn one_host_cannot_have_every_slot() {
        let message = error_after(|config| config.dispatcher.delivery_slots = 1000);
        assert!(message.contains("delivery_slots_per_host"), "{message}");
        let message = error_after(|config| config.dispatcher.delivery_slots_per_host = 9);
        assert!(message.contains("delivery_slots_per_host"), "{message}");
    }

    #[test]
    fn a_full_backlog_has_to_fill_every_slot() {
        let message = error_after(|config| config.dispatcher.backlog_limit = 3999);
        assert!(message.contains("backlog_limit"), "{message}");
    }

    #[test]
    fn a_target_cannot_have_more_than_its_tenant() {
        let message = error_after(|config| config.dispatcher.delivery_slots_per_target = 51);
        assert!(message.contains("delivery_slots_per_target"), "{message}");
    }

    fn error_after(change: impl FnOnce(&mut ConfigFile)) -> String {
        let mut file = example();
        change(&mut file);
        Config::try_from(file).unwrap_err().to_string()
    }

    /// Whoever builds a target relies on this time.
    #[test]
    fn the_documents_say_how_long_a_target_has_to_answer() {
        let seconds = DeliverySettings::default().timeout.as_secs();
        let sentence = format!("A target has {seconds} seconds to answer.");
        for file in [
            "api.html",
            "architecture.html",
            "README.md",
            "crates/try-it/page/guides.js",
        ] {
            assert!(page(file).contains(&sentence), "{file}");
        }
    }

    /// The example shows every default, so its values have to match.
    #[test]
    fn the_example_file_is_valid_and_shows_the_defaults() {
        assert!(Config::parse(&example_text()).is_ok());
        let example = example();
        assert!(matches!(example.store, StoreConfig::DynamoDb { .. }));
        let debug = |value: &dyn std::fmt::Debug| format!("{value:?}");
        assert_eq!(debug(&example.api), debug(&api::Settings::default()));
        assert_eq!(
            debug(&example.delivery),
            debug(&DeliverySettings::default())
        );
        assert_eq!(
            debug(&example.dispatcher),
            debug(&dispatcher::Settings::default())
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
            let mut text = example.clone();
            text.replace_range(start..end, &format!("\n{store}"));
            Config::parse(&text)
        };
        assert!(with_store("").is_err());
        assert!(with_store("[store]\nkind = \"memory\"\n").is_ok());
        assert!(with_store("[store]\nkind = \"memory\"\ntable = \"t\"\n").is_err());
    }

    /// By default, a delivery takes up to 5 seconds and a store call up to 2.
    #[test]
    fn a_claim_has_to_outlast_a_delivery() {
        let message =
            error_after(|config| config.dispatcher.claim_length = Duration::from_secs(5 + 4 * 2));
        assert!(message.contains("claim_ms"), "{message}");
    }

    #[test]
    fn a_lease_has_to_outlast_its_renewal() {
        let message = error_after(|config| config.dispatcher.lease_length = Duration::from_secs(8));
        assert!(message.contains("lease_ms"), "{message}");
    }

    #[test]
    fn a_takeover_has_to_fit_in_the_margin_of_a_window() {
        let message =
            error_after(|config| config.dispatcher.lease_length = Duration::from_secs(25));
        assert!(message.contains("take over"), "{message}");
    }

    #[test]
    fn zero_limits_are_errors() {
        let message = error_after(|config| config.dispatcher.delivery_slots = 0);
        assert!(message.contains("delivery_slots"), "{message}");
        let message = error_after(|config| config.api.requests_per_second = f64::NAN);
        assert!(message.contains("requests_per_second"), "{message}");
        let message = error_after(|config| config.api.max_runs_per_day = 0);
        assert!(message.contains("max_runs_per_day"), "{message}");
        let message = error_after(|config| config.api.max_stored_schedules = 0);
        assert!(message.contains("max_stored_schedules"), "{message}");
    }

    #[test]
    fn one_tenant_cannot_have_all_requests() {
        let message = error_after(|config| config.api.max_concurrent_requests = 100);
        assert!(message.contains("requests_per_tenant"), "{message}");
    }

    #[test]
    fn enormous_limits_are_errors() {
        for (name, change) in [
            ("delivery_slots", |file: &mut ConfigFile| {
                file.dispatcher.delivery_slots = usize::MAX;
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
            |file: &mut ConfigFile, time| file.dispatcher.lease_length = time,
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
        assert!(error_after(|config| config.signing_keys.clear()).contains("signing_keys"));
    }
}
