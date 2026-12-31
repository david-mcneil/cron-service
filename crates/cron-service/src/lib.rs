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
//! api ──▶ service, api_keys, host_rules, targets ──▶ storage
//! dispatcher ──▶ storage ──▶ kv (memory, DynamoDB)
//! dispatcher, targets ──▶ delivery ──▶ the caller's URL
//! ```
//!
//! `service` asks `targets` whether a tenant may send events to a URL.
//! `delivery` asks `host_rules` whether the operator allows a host, and has
//! `signing` sign every request.
//!
//! `domain` holds the rules that all of these use and depends on none of them.
//! The API and the dispatcher exchange nothing except through the store, so any
//! server can deliver what another one accepted. Within a server they share the
//! process: if either of them stops, the server exits so that it is replaced.

#![cfg_attr(test, allow(clippy::unwrap_used))]

mod api;
mod api_keys;
mod clock;
mod config;
mod connections;
mod delivery;
pub mod dev;
mod dispatcher;
mod domain;
mod host_rules;
pub mod logs;
mod metered_store;
mod metrics;
mod random;
mod rate_limit;
mod server;
mod service;
mod settings;
mod signing;
mod slots;
mod storage;
mod targets;
#[cfg(test)]
mod test_support;

pub use config::{Config, ConfigError};
pub use server::{Server, StartError};
pub use storage::table_schema;
