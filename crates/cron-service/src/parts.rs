//! Puts the parts of a server together.
//!
//! Every way to run the service leads here, so all of them run the same one. What
//! comes from outside is passed in: the store, the time, random numbers and the way
//! to the targets. `server` takes these from the machine that it runs on. A program
//! that runs servers without a network passes in its own.

use std::sync::Arc;

use axum::Router;
use kv::KvStore;

use crate::api;
use crate::api_keys::ApiKeys;
use crate::clock::Clock;
use crate::config::Config;
use crate::delivery::{HttpDelivery, SendRequest, TargetPolicy};
use crate::dispatcher::{Dependencies, Dispatcher};
use crate::failure_messages::MessageSettings;
use crate::host_rules::HostRules;
use crate::metered_store::MeteredStore;
use crate::metrics::Metrics;
use crate::random::Random;
use crate::service::ScheduleService;
use crate::signing::Signer;
use crate::storage::{
    ApiKeyStorage, HostRuleStorage, LeaseStorage, MessageSettingStorage, ScheduleStorage,
    StorageError, TargetStorage, check_access,
};
use crate::targets::Targets;

/// What a server gets from outside.
pub struct Outside {
    pub store: Arc<dyn KvStore>,
    pub clock: Arc<dyn Clock>,
    pub random: Arc<Random>,
    pub metrics: Metrics,
}

/// The parts of a server that has not started yet. Whoever starts it answers
/// requests with the router, and runs the others until the server stops. A server
/// that does only one thing leaves out the parts for the other.
pub struct Parts {
    pub router: Router,
    /// Takes the place of the router in a server that only sends events.
    #[cfg_attr(
        not(feature = "server"),
        expect(dead_code, reason = "only `server` can leave out a part")
    )]
    pub router_of_worker: Router,
    pub dispatcher: Dispatcher,
    pub keys: Arc<ApiKeys>,
    pub host_rules: Arc<HostRules>,
}

impl Parts {
    /// Builds the parts and gives each what it needs. `connect` makes what brings
    /// requests to the targets. It gets the rules for where they may go.
    pub async fn new<E: From<StorageError>>(
        config: Config,
        outside: Outside,
        connect: impl FnOnce(Arc<TargetPolicy>) -> Result<Arc<dyn SendRequest>, E>,
    ) -> Result<Self, E> {
        let Outside {
            store,
            clock,
            random,
            metrics,
        } = outside;
        let store: Arc<dyn KvStore> = Arc::new(MeteredStore::new(store, metrics.clone()));
        // Without this, a server that cannot use the store would look healthy,
        // and a deployment could replace every working server with one.
        check_access(store.as_ref()).await?;
        let keys = ApiKeyStorage::new(store.clone());
        let keys = Arc::new(ApiKeys::load(keys, clock.clone(), random.clone()).await?);
        let host_rules = HostRuleStorage::new(store.clone());
        let host_rules = HostRules::load(host_rules, clock.clone(), random.clone()).await?;
        let host_rules = Arc::new(host_rules);
        let policy = Arc::new(config.delivery.target_policy(host_rules.known()));
        let schedules = Arc::new(ScheduleStorage::new(
            store.clone(),
            config.delivery.retention,
        ));
        let delivery = Arc::new(HttpDelivery::new(
            connect(policy.clone())?,
            policy.clone(),
            Arc::new(Signer::new(config.signing_keys)),
            clock.clone(),
        ));
        let targets = Arc::new(Targets::new(
            TargetStorage::new(store.clone()),
            delivery.clone(),
            policy,
            config.delivery.require_registered_targets,
            clock.clone(),
            random.clone(),
        ));
        let message_settings = Arc::new(MessageSettings::new(
            MessageSettingStorage::new(store.clone()),
            targets.clone(),
            clock.clone(),
            random.clone(),
        ));
        let service = ScheduleService::new(
            schedules.clone(),
            config.api.max_runs_per_day,
            config.api.max_stored_schedules,
            targets.clone(),
            clock.clone(),
            random.clone(),
            metrics.clone(),
        );
        let dispatcher = Dispatcher::new(
            config.dispatcher,
            Dependencies {
                schedules,
                leases: LeaseStorage::new(store.clone()),
                message_settings: MessageSettingStorage::new(store),
                target: delivery,
                delivery_timeout: config.delivery.timeout,
                clock,
                random,
                metrics: metrics.clone(),
            },
        );
        let router_of_worker = api::router_of_worker(metrics.clone());
        let router = api::router(
            &config.api,
            api::Dependencies {
                service,
                keys: keys.clone(),
                host_rules: host_rules.clone(),
                admin_keys: config.admin_keys,
                targets,
                message_settings,
                metrics,
            },
        );
        Ok(Self {
            router,
            router_of_worker,
            dispatcher,
            keys,
            host_rules,
        })
    }
}
