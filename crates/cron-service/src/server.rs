//! Puts the parts together and runs them.

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use kv::{KvError, KvStore, MemoryStore};
use thiserror::Error;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::api;
use crate::clock::{Clock, SystemClock};
use crate::config::{Config, ConfigError, StoreConfig};
use crate::delivery::HttpTarget;
use crate::dispatcher::{Dependencies, Dispatcher};
use crate::metrics::Metrics;
use crate::random::Random;
use crate::repository::{LeaseRepository, ScheduleRepository, table_schema};
use crate::service::ScheduleService;

const MEMORY_TABLE: &str = "schedules";

#[derive(Debug, Error)]
pub enum StartError {
    #[error("the configuration is invalid: {0}")]
    Config(#[from] ConfigError),
    #[error("the store is not ready: {0}")]
    Store(#[from] KvError),
    #[error("this build has no DynamoDB support; build it with --features dynamodb")]
    NoDynamoDb,
    #[error("cannot listen on {address}: {error}")]
    Listen {
        address: SocketAddr,
        error: io::Error,
    },
    #[error("cannot set up the HTTP client: {0}")]
    HttpClient(#[from] reqwest::Error),
    #[error("cannot set up metrics: {0}")]
    Metrics(#[from] prometheus::Error),
}

/// A server that is accepting requests and delivering events.
///
/// Dropping it leaves it running. Call [`Server::stop`] to stop it.
pub struct Server {
    address: SocketAddr,
    stop: CancellationToken,
    api: JoinHandle<io::Result<()>>,
    dispatcher: JoinHandle<()>,
    drain_timeout: Duration,
}

impl Server {
    pub async fn start(config: Config) -> Result<Self, StartError> {
        Self::start_with(config, Router::new()).await
    }

    /// Also serves `extra_routes`, which development mode uses.
    pub(crate) async fn start_with(
        config: Config,
        extra_routes: Router,
    ) -> Result<Self, StartError> {
        config.validate()?;
        let store = open_store(&config.store).await?;
        let clock: Arc<dyn Clock> = Arc::new(SystemClock);
        let random = Arc::new(Random::from_system());
        let metrics = Metrics::new()?;
        let stop = CancellationToken::new();
        let schedules = Arc::new(ScheduleRepository::new(store.clone(), config.retention()));

        let settings = config.dispatcher_settings();
        let drain_timeout = settings.drain_timeout;
        let target = HttpTarget::new(config.target_policy(), settings.delivery_timeout)?;
        let dispatcher = Dispatcher::new(
            settings,
            Dependencies {
                schedules: schedules.clone(),
                leases: LeaseRepository::new(store),
                target: Arc::new(target),
                clock: clock.clone(),
                random: random.clone(),
                metrics: metrics.clone(),
            },
        );
        let router = api::router(
            ScheduleService::new(schedules, clock, random),
            config.parsed_api_keys()?,
            metrics,
            api::Settings {
                request_timeout: Duration::from_millis(config.api.request_timeout_ms),
                max_concurrent_requests: config.api.max_concurrent_requests,
                requests_per_second: config.api.requests_per_second,
                burst: config.api.burst,
                target_policy: config.target_policy(),
            },
        )
        .merge(extra_routes);

        let listen_error = |error| StartError::Listen {
            address: config.listen,
            error,
        };
        let listener = TcpListener::bind(config.listen)
            .await
            .map_err(listen_error)?;
        let address = listener.local_addr().map_err(listen_error)?;
        let api = tokio::spawn(
            axum::serve(listener, router)
                .with_graceful_shutdown(stop.clone().cancelled_owned())
                .into_future(),
        );
        Ok(Self {
            address,
            api,
            dispatcher: tokio::spawn(dispatcher.run(stop.clone())),
            stop,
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
        }
    }

    /// Stops taking work and gives work in progress some time to finish.
    ///
    /// This only makes a planned stop smoother. Nothing is lost if the process
    /// is killed instead: callers repeat unanswered requests, and unfinished
    /// deliveries come due again.
    pub async fn stop(self) {
        self.stop.cancel();
        let finish = async { tokio::join!(self.api, self.dispatcher) };
        // The dispatcher has its own limit, so this one only applies to
        // connections that stay open.
        let limit = self.drain_timeout + Duration::from_secs(1);
        if tokio::time::timeout(limit, finish).await.is_err() {
            tracing::warn!("stopped before all connections were closed");
        }
    }
}

async fn open_store(config: &StoreConfig) -> Result<Arc<dyn KvStore>, StartError> {
    match config {
        StoreConfig::Memory => {
            tracing::warn!("schedules are kept in memory and are lost when this process stops");
            Ok(Arc::new(MemoryStore::new(table_schema(MEMORY_TABLE))))
        }
        #[cfg(feature = "dynamodb")]
        StoreConfig::DynamoDb {
            table,
            endpoint,
            create_table,
            call_timeout_ms,
        } => {
            let store = kv_dynamodb::DynamoDbStore::connect(
                table_schema(table),
                endpoint.as_deref(),
                Duration::from_millis(*call_timeout_ms),
            )
            .await;
            if *create_table {
                store.create_table_if_missing().await?;
            }
            Ok(Arc::new(store))
        }
        #[cfg(not(feature = "dynamodb"))]
        StoreConfig::DynamoDb { .. } => Err(StartError::NoDynamoDb),
    }
}
