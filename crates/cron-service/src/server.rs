//! Builds a server out of its parts, starts it and stops it.
//!
//! This is the only file that knows all the parts. Each part is given what it
//! needs, such as the store and the clock, so tests can give it something else.

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use kv::{KvStore, MemoryStore};
use thiserror::Error;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_util::sync::{CancellationToken, DropGuard};

use crate::api;
use crate::api_keys::ApiKeys;
use crate::clock::{Clock, SystemClock};
use crate::config::{Config, ConfigError, StoreConfig};
use crate::connections;
use crate::delivery::{self, HttpDelivery};
use crate::dispatcher::{Dependencies, Dispatcher};
use crate::domain::{KeyHash, Name};
use crate::host_rules::HostRules;
use crate::metered_store::MeteredStore;
use crate::metrics::Metrics;
use crate::random::Random;
use crate::service::ScheduleService;
use crate::signing::Signer;
use crate::storage::{
    ApiKeyStorage, HostRuleStorage, LeaseStorage, ScheduleStorage, StorageError, TargetStorage,
    check_access, table_schema,
};
use crate::targets::Targets;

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

/// A server that is accepting requests and delivering events.
///
/// Dropping it also stops it, in the background. Use [`Server::stop`] to wait
/// until the work in progress has finished.
pub struct Server {
    address: SocketAddr,
    /// Tells all parts to stop when it is dropped.
    stop: DropGuard,
    api: JoinHandle<()>,
    dispatcher: JoinHandle<()>,
    /// Keeps the API keys up to date.
    keys: JoinHandle<()>,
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
        let store = open_store(&config.store).await?;
        Self::assemble(config, store, extras).await
    }

    /// Builds the parts of a server, gives each what it needs, and starts them.
    /// Every way to start a server leads here.
    async fn assemble(
        config: Config,
        store: Arc<dyn KvStore>,
        extras: Extras,
    ) -> Result<Self, StartError> {
        let metrics = Metrics::new()?;
        let store: Arc<dyn KvStore> = Arc::new(MeteredStore::new(store, metrics.clone()));
        // Without this, a server that cannot use the store would look healthy,
        // and a deployment could replace every working server with one.
        check_access(store.as_ref()).await?;
        let clock: Arc<dyn Clock> = Arc::new(SystemClock);
        let random = Arc::new(Random::from_system());
        let keys = ApiKeyStorage::new(store.clone());
        let keys = Arc::new(ApiKeys::load(keys, clock.clone(), random.clone()).await?);
        if let Some((hash, tenant)) = extras.api_key {
            let added = keys.add(hash, tenant).await;
            added.map_err(StartError::DevelopmentKey)?;
        }
        let host_rules = HostRuleStorage::new(store.clone());
        let host_rules = HostRules::load(host_rules, clock.clone(), random.clone()).await?;
        let host_rules = Arc::new(host_rules);
        let target_policy = Arc::new(config.delivery.target_policy(host_rules.known()));
        let (stop, stop_host_rules) = (CancellationToken::new(), CancellationToken::new());
        let schedules = Arc::new(ScheduleStorage::new(
            store.clone(),
            config.delivery.retention,
        ));

        let drain_timeout = config.dispatcher.drain_timeout;
        let http = HttpDelivery::new(
            &delivery::Settings {
                timeout: config.delivery.timeout,
                max_idle: config.dispatcher.delivery_slots_per_target,
            },
            delivery::Dependencies {
                policy: target_policy.clone(),
                signer: Arc::new(Signer::new(config.signing_keys)),
                clock: clock.clone(),
                random: random.clone(),
            },
        )?;
        let http = Arc::new(http);
        let targets = Arc::new(Targets::new(
            TargetStorage::new(store.clone()),
            http.clone(),
            target_policy,
            config.delivery.require_registered_targets,
            clock.clone(),
            random.clone(),
        ));
        let service = ScheduleService::new(
            schedules.clone(),
            config.api.max_unfinished_schedules,
            targets.clone(),
            clock.clone(),
            random.clone(),
            metrics.clone(),
        );
        let dispatcher = Dispatcher::new(
            config.dispatcher,
            Dependencies {
                schedules,
                leases: LeaseStorage::new(store),
                target: http,
                delivery_timeout: config.delivery.timeout,
                clock,
                random,
                metrics: metrics.clone(),
            },
        );
        let router = api::router(
            &config.api,
            api::Dependencies {
                service,
                keys: keys.clone(),
                host_rules: host_rules.clone(),
                admin_keys: config.admin_keys,
                targets,
                metrics,
            },
        )
        .merge(extras.routes);

        let listen_error = |source| StartError::Listen {
            address: config.listen,
            source,
        };
        let listener = TcpListener::bind(config.listen)
            .await
            .map_err(listen_error)?;
        let address = listener.local_addr().map_err(listen_error)?;
        let version = env!("CARGO_PKG_VERSION");
        tracing::info!(%address, version, "started");
        let api = tokio::spawn(connections::serve(
            listener,
            router,
            connections::Limits {
                max_connections: config.api.max_connections,
                header_timeout: connections::HEADER_TIMEOUT,
                write_timeout: connections::WRITE_TIMEOUT,
            },
            stop.clone(),
        ));
        Ok(Self {
            address,
            api,
            dispatcher: tokio::spawn(dispatcher.run(stop.clone())),
            keys: tokio::spawn(keys.run(stop.clone())),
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
            result = &mut self.api => tracing::error!(?result, "the API stopped"),
            result = &mut self.dispatcher => tracing::error!(?result, "the dispatcher stopped"),
            result = &mut self.keys => tracing::error!(?result, "reading the API keys stopped"),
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
            if tokio::time::timeout(self.drain_timeout, self.api)
                .await
                .is_err()
            {
                tracing::warn!("stopped before all connections were closed");
            }
        };
        // The dispatcher limits its own time: a few store calls, each with a
        // timeout, one lease length at most, and then the drain.
        let (_, dispatcher) = tokio::join!(close_connections, self.dispatcher);
        if let Err(error) = dispatcher {
            tracing::error!(%error, "the dispatcher did not stop in an orderly way");
        }
        drop(self.stop_host_rules);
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
