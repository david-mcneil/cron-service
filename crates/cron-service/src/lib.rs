//! Delivers events over HTTP at a requested time.
//!
//! ```text
//! api ──▶ service ──▶ repository ──▶ kv (memory, DynamoDB)
//!                         ▲
//! dispatcher ─────────────┘
//!     └──▶ delivery ──▶ the caller's URL
//! ```
//!
//! `domain` holds the rules that all of these use and depends on none of them.
//! The API and the dispatcher share nothing but the store, so either can fail
//! or be busy without affecting the other.

#![cfg_attr(test, allow(clippy::unwrap_used))]

mod api;
mod clock;
mod config;
mod delivery;
pub mod dev;
mod dispatcher;
mod domain;
mod metrics;
mod random;
mod repository;
mod server;
mod service;
#[cfg(test)]
mod test_support;

pub use config::{Config, ConfigError};
pub use server::{Server, StartError};
