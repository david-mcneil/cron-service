//! Delivers events over HTTP at a requested time.
//!
//! A caller creates a schedule through the API: when, where to and what. When it
//! is due, the dispatcher sends an event to its target, which is a URL. Any
//! number of servers can run at once and share one table. The words of the
//! service have fixed meanings, which are in `governance/terms.md`.
//!
//! These are the main parts of a server. An arrow means "calls":
//!
//! ```text
//! api ──▶ service, api_keys, host_rules, targets, failure_messages ──▶ storage
//! dispatcher ──▶ failure_messages, storage ──▶ kv (memory, DynamoDB)
//! dispatcher, targets, failure_messages ──▶ delivery ──▶ the caller's URL
//! ```
//!
//! `service` and `failure_messages` ask `targets` whether a tenant may have something
//! sent to a URL. `delivery` asks `host_rules` whether the operator allows a host, and has
//! `signing` sign every request.
//!
//! `domain` holds the rules that all of these use and depends on none of them.
//! The API and the dispatcher exchange nothing except through the store, so any
//! server can deliver what another one accepted. Within a server they share the
//! process: if either of them stops, the server exits so that it is replaced.

mod api;
mod api_keys;
mod clock;
mod config;
#[cfg(feature = "server")]
mod connections;
mod delivery;
#[cfg(feature = "server")]
pub mod dev;
mod dispatcher;
mod domain;
mod failure_messages;
mod host_rules;
#[cfg(feature = "server")]
pub mod logs;
mod metered_store;
mod metrics;
mod parts;
mod random;
mod rate_limit;
#[cfg(feature = "server")]
mod server;
mod service;
mod settings;
mod signing;
mod slots;
mod storage;
mod targets;
#[cfg(test)]
mod test_support;
#[cfg(feature = "try-it")]
pub mod try_it;

pub use config::{Config, ConfigError, Role};
#[cfg(feature = "server")]
pub use server::{Server, StartError};
pub use storage::table_schema;
