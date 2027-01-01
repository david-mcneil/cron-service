//! Starts a server on this machine and stops it.
//!
//! `parts` puts the server together. This file gives it what the machine offers,
//! which is the store that the configuration names, the clock of the system and the
//! network, and then answers requests until it is told to stop.

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use kv::{KvStore, MemoryStore};
use thiserror::Error;
use tokio::net::TcpListener;
use tokio::task::{JoinError, JoinHandle};
use tokio_util::sync::{CancellationToken, DropGuard};

use crate::clock::SystemClock;
use crate::config::{Config, ConfigError, Role, StoreConfig};
use crate::connections;
use crate::delivery::{self, HttpClient, SendRequest};
use crate::domain::{KeyHash, Name};
use crate::metrics::Metrics;
use crate::parts::{Outside, Parts};
use crate::random::Random;
use crate::storage::{StorageError, table_schema};

const MEMORY_TABLE: &str = "schedules";

/// Why a server did not start. The messages leave out the cause, which is in
/// [`source`](std::error::Error::source).
#[derive(Debug, Error)]
pub enum StartError {
    #[error("the configuration is invalid")]
    Config(#[from] ConfigError),
    #[error("the store is not ready")]
    Store(#[from] StorageError),
    #[error(
        "table {table:?} {problem}; turn that on, or set store.allow_unprotected_table \
         if losing the table would not matter"
    )]
    UnprotectedTable {
        table: String,
        problem: &'static str,
    },
    #[error(
        "a server that does only one of the two, taking calls of the API or sending events, \
         needs a store that other servers can reach, and not the one in memory"
    )]
    StoreNotShared,
    #[error("cannot add the API key for development")]
    DevelopmentKey(#[source] StorageError),
    #[error("this build has no DynamoDB support; build it with --features dynamodb")]
    NoDynamoDb,
    #[error("cannot listen on {address}")]
    Listen {
        address: SocketAddr,
        source: io::Error,
    },
    #[error("cannot set up the HTTP client")]
    HttpClient(#[from] reqwest::Error),
    #[error("cannot set up metrics")]
    Metrics(#[from] prometheus::Error),
}

/// A server that is accepting requests and delivering events, or one of the two.
///
/// Dropping it also stops it, in the background. Use [`Server::stop`] to wait
/// until the work in progress has finished.
pub struct Server {
    address: SocketAddr,
    /// Tells all parts to stop when it is dropped.
    stop: DropGuard,
    /// Takes requests. Every server has an address at which operators see how it
    /// is, also if it has no API for callers.
    connections: JoinHandle<()>,
    /// Only if the server sends events.
    dispatcher: Option<JoinHandle<()>>,
    /// Keeps the API keys up to date. Only if the server takes calls of the API.
    keys: Option<JoinHandle<()>>,
    /// Keeps the rules for hosts up to date.
    host_rules: JoinHandle<()>,
    /// Ends that when it is dropped. The dispatcher goes on sending events for a
    /// while after it was told to stop, and must not send any to a host that was
    /// blocked meanwhile.
    stop_host_rules: DropGuard,
    drain_timeout: Duration,
}

/// What development mode adds to a server.
#[derive(Default)]
pub(crate) struct Extras {
    pub routes: Router,
    /// A key that is valid from the start, and its tenant.
    pub api_key: Option<(KeyHash, Name)>,
}

impl Server {
    /// Starts a server with the store that the configuration names.
    pub async fn start(config: Config) -> Result<Self, StartError> {
        Self::start_with(config, Extras::default()).await
    }

    /// Uses `store` instead of the one in the configuration. Several servers can
    /// share it, which is how a load test runs them in one process.
    pub async fn start_on(config: Config, store: Arc<dyn KvStore>) -> Result<Self, StartError> {
        Self::assemble(config, store, Extras::default()).await
    }

    /// Also provides what development mode adds.
    pub(crate) async fn start_with(config: Config, extras: Extras) -> Result<Self, StartError> {
        // Events that one process accepts would never reach the one that sends them.
        if config.role != Role::Both && matches!(config.store, StoreConfig::Memory {}) {
            return Err(StartError::StoreNotShared);
        }
        let store = open_store(&config.store).await?;
        Self::assemble(config, store, extras).await
    }

    /// Builds a server on what this machine offers, and starts it.
    async fn assemble(
        config: Config,
        store: Arc<dyn KvStore>,
        extras: Extras,
    ) -> Result<Self, StartError> {
        let (role, listen) = (config.role, config.listen);
        let max_connections = config.api.max_connections;
        let drain_timeout = config.dispatcher.drain_timeout;
        let client_settings = delivery::Settings {
            timeout: config.delivery.timeout,
            max_idle: config.dispatcher.delivery_slots_per_target,
        };
        let random = Arc::new(Random::from_system());
        let outside = Outside {
            store,
            clock: Arc::new(SystemClock),
            random: random.clone(),
            metrics: Metrics::new()?,
        };
        let parts = Parts::new(config, outside, |policy| {
            let client = HttpClient::new(&client_settings, policy, random)?;
            Ok::<_, StartError>(Arc::new(client) as Arc<dyn SendRequest>)
        });
        let Parts {
            router,
            router_of_worker,
            dispatcher,
            keys,
            host_rules,
        } = parts.await?;
        if let Some((hash, tenant)) = extras.api_key {
            let added = keys.add(hash, tenant).await;
            added.map_err(StartError::DevelopmentKey)?;
        }
        let router = match role {
            Role::Both | Role::Api => router.merge(extras.routes),
            Role::Worker => router_of_worker,
        };
        let (stop, stop_host_rules) = (CancellationToken::new(), CancellationToken::new());

        let listen_error = |source| StartError::Listen {
            address: listen,
            source,
        };
        let listener = TcpListener::bind(listen).await.map_err(listen_error)?;
        let address = listener.local_addr().map_err(listen_error)?;
        let version = env!("CARGO_PKG_VERSION");
        tracing::info!(%address, version, ?role, "started");
        let connections = tokio::spawn(connections::serve(
            listener,
            router,
            connections::Limits {
                max_connections,
                header_timeout: connections::HEADER_TIMEOUT,
                write_timeout: connections::WRITE_TIMEOUT,
            },
            stop.clone(),
        ));
        Ok(Self {
            address,
            connections,
            dispatcher: (role != Role::Api).then(|| tokio::spawn(dispatcher.run(stop.clone()))),
            keys: (role != Role::Worker).then(|| tokio::spawn(keys.run(stop.clone()))),
            host_rules: tokio::spawn(host_rules.run(stop_host_rules.clone())),
            stop_host_rules: stop_host_rules.drop_guard(),
            stop: stop.drop_guard(),
            drain_timeout,
        })
    }

    /// The address it listens on, with the actual port if port 0 was asked for.
    pub fn address(&self) -> SocketAddr {
        self.address
    }

    /// Waits until a part of the server ends without being asked to. Without
    /// that part the process looks healthy and does nothing, so the caller
    /// should exit and let its supervisor start a new one.
    pub async fn failed(&mut self) {
        tokio::select! {
            result = &mut self.connections => tracing::error!(?result, "taking requests stopped"),
            result = end_of(&mut self.dispatcher) => {
                tracing::error!(?result, "the dispatcher stopped");
            }
            result = end_of(&mut self.keys) => {
                tracing::error!(?result, "reading the API keys stopped");
            }
            result = &mut self.host_rules => {
                tracing::error!(?result, "reading the rules for hosts stopped");
            }
        }
    }

    /// Stops taking requests, goes on sending events until the other servers have
    /// taken over, and gives work in progress some time to finish.
    ///
    /// This only makes a planned stop smoother. Nothing is lost if the process
    /// is killed instead: callers repeat unanswered requests, and unfinished
    /// deliveries come due again.
    pub async fn stop(self) {
        drop(self.stop);
        let close_connections = async {
            if tokio::time::timeout(self.drain_timeout, self.connections)
                .await
                .is_err()
            {
                tracing::warn!("stopped before all connections were closed");
            }
        };
        // The dispatcher limits its own time: a few store calls, each with a
        // timeout, one lease length at most, and then the drain.
        let finish_events = async {
            if let Some(dispatcher) = self.dispatcher
                && let Err(error) = dispatcher.await
            {
                tracing::error!(%error, "the dispatcher did not stop in an orderly way");
            }
        };
        tokio::join!(close_connections, finish_events);
        drop(self.stop_host_rules);
    }
}

/// Waits until a part ends. A part that the server does not have never does.
async fn end_of(part: &mut Option<JoinHandle<()>>) -> Result<(), JoinError> {
    match part {
        Some(part) => part.await,
        None => std::future::pending().await,
    }
}

/// Makes sure that one mistaken command cannot lose the schedules of all tenants.
/// Without this, nobody would notice that the table is unprotected until they need
/// the protection.
///
/// If DynamoDB does not say how the table is protected, the server starts. It has
/// to be possible to add servers while that part of DynamoDB is down.
#[cfg(feature = "dynamodb")]
async fn check_protection(
    store: &kv_dynamodb::DynamoDbStore,
    table: &str,
    allow_unprotected: bool,
) -> Result<(), StartError> {
    let (refuses_deletion, can_be_restored) =
        tokio::join!(store.refuses_deletion(), store.can_be_restored());
    for (is_protected, problem) in [
        (refuses_deletion, "has no deletion protection"),
        (can_be_restored, "has no point-in-time recovery"),
    ] {
        match is_protected {
            Ok(true) => {}
            Ok(false) if allow_unprotected => tracing::warn!(table, "the table {problem}"),
            Ok(false) => {
                return Err(StartError::UnprotectedTable {
                    table: table.to_owned(),
                    problem,
                });
            }
            Err(error) => {
                tracing::warn!(table, %error, "cannot find out whether the table {problem}");
            }
        }
    }
    Ok(())
}

/// Opens the store that the configuration names, and creates its table if the
/// configuration asks for that.
async fn open_store(config: &StoreConfig) -> Result<Arc<dyn KvStore>, StartError> {
    match config {
        StoreConfig::Memory {} => {
            tracing::warn!("schedules are kept in memory and are lost when this process stops");
            Ok(Arc::new(MemoryStore::new(table_schema(MEMORY_TABLE))))
        }
        #[cfg(feature = "dynamodb")]
        StoreConfig::DynamoDb {
            table,
            endpoint,
            create_table,
            allow_unprotected_table,
            call_timeout,
        } => {
            let store = kv_dynamodb::DynamoDbStore::connect(
                table_schema(table),
                endpoint.as_deref(),
                *call_timeout,
            )
            .await;
            if *create_table {
                let created = store.create_table_if_missing().await;
                created.map_err(StorageError::from)?;
            } else if store.expires_items().await != Ok(true) {
                tracing::warn!(
                    table,
                    "cannot confirm that the table deletes expired items; without that, \
                     finished schedules stay in it for ever"
                );
            }
            check_protection(&store, table, *allow_unprotected_table).await?;
            Ok(Arc::new(store))
        }
        #[cfg(not(feature = "dynamodb"))]
        StoreConfig::DynamoDb { .. } => Err(StartError::NoDynamoDb),
    }
}
